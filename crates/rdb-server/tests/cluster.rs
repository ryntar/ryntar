//! Three nodes as processes of their own (one process holds at most one node) over a shared file store: what a
//! client gets must not depend on the node it asks, nor on where the shards are.
// (the standard collections are kept out of the server, where memory may be refused)
#![allow(clippy::disallowed_types)]

use serde_json::{json, Value as J};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Cluster {
    nodes: Vec<Child>,
    ports: Vec<u16>,
    dir: PathBuf,
    /// The kv ports, when the nodes run the kv module.
    kv: Vec<u16>,
    /// More settings of the kv module.
    kv_args: Vec<String>,
    /// `Authorization` of the requests.
    auth: Option<&'static str>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for n in &mut self.nodes {
            let _ = n.kill();
            let _ = n.wait();
        }
        // (what the nodes did with the copies last, where a test fails)
        if std::thread::panicking() {
            for i in 0..self.nodes.len() {
                let log = std::fs::read_to_string(self.dir.join(format!("n{i}.log"))).unwrap_or_default();
                let told = |l: &&str| {
                    ["WARN", "ERROR", "routing change", "leader"]
                        .iter()
                        .any(|w| l.contains(w))
                };
                let lines: Vec<&str> = log.lines().filter(told).collect();
                for l in &lines[lines.len().saturating_sub(40)..] {
                    eprintln!("n{i}: {}", l.chars().take(600).collect::<String>());
                }
            }
        }
        // (a panic of a node is told, whatever the test failed of)
        for i in 0..self.nodes.len() {
            let log = std::fs::read_to_string(self.dir.join(format!("n{i}.log"))).unwrap_or_default();
            let lines: Vec<&str> = log.lines().collect();
            for (at, _) in lines
                .iter()
                .enumerate()
                .filter(|(_, l)| l.contains("panicked at"))
                .take(5)
            {
                eprintln!("n{i}: {}", lines[at..lines.len().min(at + 2)].join(" "));
            }
        }
        if std::env::var_os("KEEP").is_none() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

/// Ports nobody listens on. A port that was given to a test is not given to another one: the system may name it again
/// before the node that is to have it has started.
fn free_ports(n: usize) -> Vec<u16> {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    // (not from the range out of which the system numbers outgoing connections: such a port may be taken
    // by any connection between this check and the start of the node)
    const FIRST: u32 = 10_240;
    const PORTS: u32 = 32_768 - FIRST;
    let first = std::process::id().wrapping_mul(97);
    let free = |port: &u16| std::net::TcpListener::bind(("127.0.0.1", *port)).is_ok();
    (0..PORTS)
        .map(|_| (FIRST + first.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) % PORTS) as u16)
        .filter(free)
        .take(n)
        .collect()
}

impl Cluster {
    fn start(name: &str) -> Cluster {
        Cluster::start_with(name, false)
    }

    fn start_with(name: &str, kv: bool) -> Cluster {
        Cluster::start_kv(name, kv, &[])
    }

    fn start_kv(name: &str, kv: bool, kv_args: &[&str]) -> Cluster {
        Cluster::start_as(name, kv, kv_args, None, None)
    }

    /// With the users of the file `users`; `auth`: the one whose requests these are.
    fn start_users(name: &str, users: &str, auth: &'static str) -> Cluster {
        Cluster::start_as(name, true, &[], Some(users), Some(auth))
    }

    fn start_as(name: &str, kv: bool, kv_args: &[&str], users: Option<&str>, auth: Option<&'static str>) -> Cluster {
        // (a name that nobody can have prepared: there are passwords in it)
        use std::hash::{BuildHasher, RandomState};
        let any = RandomState::new().hash_one(name);
        let dir = std::env::temp_dir().join(format!("ryntar-cluster-{name}-{}-{any:x}", std::process::id()));
        std::fs::create_dir(&dir).expect("a new directory");
        std::fs::create_dir(dir.join("store")).expect("directory");
        let mut kv_args: Vec<String> = kv_args.iter().map(|a| a.to_string()).collect();
        if let Some(users) = users {
            let file = dir.join("users");
            std::fs::write(&file, users).expect("the users");
            kv_args.extend(["--auth-file".into(), file.display().to_string()]);
        }
        let ports = free_ports(if kv { 6 } else { 3 });
        let (ports, kv) = (ports[..3].to_vec(), ports[3..].to_vec());
        let mut c = Cluster {
            nodes: Vec::new(),
            ports,
            dir,
            kv,
            kv_args,
            auth,
        };
        c.nodes = (0..3).map(|i| c.spawn(i)).collect();
        let end = Instant::now() + Duration::from_secs(60);
        while !(0..3).all(|n| {
            c.try_call(n, "GET", "/_cluster/health", "")
                .is_some_and(|(_, h)| h["number_of_data_nodes"] == 3)
        }) {
            if Instant::now() > end {
                for i in 0..3 {
                    eprintln!(
                        "{}",
                        std::fs::read_to_string(c.dir.join(format!("n{i}.log"))).unwrap_or_default()
                    );
                }
                panic!("the nodes did not form a cluster");
            }
            // (the port of one may have become that of a connection of somebody else, for a moment)
            for i in 0..3 {
                if c.nodes[i].try_wait().is_ok_and(|e| e.is_some()) {
                    let log = std::fs::read_to_string(c.dir.join(format!("n{i}.log"))).unwrap_or_default();
                    assert!(log.contains("Address already in use"), "a node ended: {log}");
                    c.nodes[i] = c.spawn(i);
                }
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        c
    }

    /// Starts node `i` (again, after a kill: with the same data directory).
    fn spawn(&self, i: usize) -> Child {
        self.spawn_as(i, None)
    }

    /// Starts node `i`, which is no master; the first of its masters is what listens at `first`.
    fn spawn_data_node(&self, i: usize, first: u16) -> Child {
        self.spawn_as(i, Some(first))
    }

    fn spawn_as(&self, i: usize, first: Option<u16>) -> Child {
        self.spawn_with(i, first, None)
    }

    /// `only`: the address of node 0, the one master that node `i` knows then.
    fn spawn_with(&self, i: usize, first: Option<u16>, only: Option<u16>) -> Child {
        let (dir, ports, kv) = (&self.dir, &self.ports, &self.kv);
        let masters = (0..3).map(|i| format!("n{i}=127.0.0.1:{}", ports[i]));
        let first_of = first.map(|p| format!("a=127.0.0.1:{p}"));
        let masters: Vec<String> = match only {
            Some(p) => vec![format!("n0=127.0.0.1:{p}")],
            None => first_of.into_iter().chain(masters).collect(),
        };
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(format!("n{i}.log")))
            .expect("log");
        // (another build of the same version may be tried: the one that is published, release.yml)
        let program = std::env::var_os("RYNTAR_TEST_PROGRAM");
        let mut cmd = Command::new(program.unwrap_or_else(|| env!("CARGO_BIN_EXE_ryntar-server").into()));
        if let Some(p) = kv.get(i) {
            cmd.args(["--kv-addr", &format!("127.0.0.1:{p}")]);
            if !self.kv_args.iter().any(|a| a == "--kv-appendfsync") {
                cmd.args(["--kv-appendfsync", "always"]);
            }
            cmd.args(&self.kv_args);
        }
        if first.or(only).is_some() {
            cmd.args(["--roles", "data,coordinator"]);
        }
        cmd.args(["--http-addr", &format!("127.0.0.1:{}", ports[i])])
            .args(["--advertise", &format!("127.0.0.1:{}", ports[i])])
            .args(["--node-id", &format!("n{i}"), "--masters", &masters.join(",")])
            .arg("--data-dir")
            .arg(dir.join(format!("n{i}")))
            .args(["--store", &format!("file://{}", dir.join("store").display())])
            .arg("--path-repo")
            .arg(dir)
            .args(["--memory-limit", "200MB", "--inference-hosts", "127.0.0.1:*"])
            .env("RYNTAR_CLUSTER_SECRET", "a secret of this test only")
            .env("RYNTAR_DESTRUCTIVE_REQUIRES_NAME", "false")
            .stdout(log.try_clone().expect("log"))
            .stderr(Stdio::from(log))
            .spawn()
            .expect("start of a node")
    }

    fn try_call(&self, node: usize, method: &str, path: &str, body: &str) -> Option<(u16, J)> {
        self.try_send(node, method, path, body.as_bytes())
    }

    fn try_send(&self, node: usize, method: &str, path: &str, body: &[u8]) -> Option<(u16, J)> {
        let r = ureq::request(method, &format!("http://127.0.0.1:{}{path}", self.ports[node]))
            .set("content-type", "application/json")
            .set("authorization", self.auth.unwrap_or("none"))
            .timeout(Duration::from_secs(60));
        let r = match if body.is_empty() { r.call() } else { r.send_bytes(body) } {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r,
            Err(_) => return None,
        };
        let status = r.status();
        Some((status, serde_json::from_str(&r.into_string().ok()?).unwrap_or(J::Null)))
    }

    fn call(&self, node: usize, method: &str, path: &str, body: &str) -> J {
        let (status, r) = self.try_call(node, method, path, body).expect("an answer");
        assert!(status < 300, "{method} {path} {body}: {status} {r}");
        r
    }

    /// An index of six shards with the documents 1..=12, `k` is "x" for the odd ones; its alias `{name}x` shows these.
    fn filtered(&self, name: &str) -> String {
        let m = r#"{"settings":{"number_of_shards":6,"number_of_replicas":0},"mappings":{"properties":{"k":{"type":"keyword"},"n":{"type":"long"}}}}"#;
        self.call(0, "PUT", &format!("/{name}"), m);
        let docs: String = (1..=12)
            .map(|i| {
                format!(
                    "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"k\":\"{}\",\"n\":0}}\n",
                    if i % 2 == 1 { "x" } else { "y" }
                )
            })
            .collect();
        let r = self.call(1, "POST", &format!("/{name}/_bulk?refresh=true"), &docs);
        assert_eq!(r["errors"], json!(false), "{r}");
        let alias = format!("{name}x");
        self.call(
            2,
            "PUT",
            &format!("/{name}/_alias/{alias}"),
            r#"{"filter":{"term":{"k":"x"}}}"#,
        );
        self.known(&alias);
        alias
    }

    /// Waits until every node knows an alias.
    fn known(&self, alias: &str) {
        let end = Instant::now() + Duration::from_secs(20);
        while !(0..3).all(|n| {
            self.try_call(n, "GET", &format!("/_alias/{alias}"), "")
                .is_some_and(|r| r.0 == 200)
        }) {
            assert!(Instant::now() < end, "the alias did not reach every node");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// `_id` and `n` of every document of an index.
    fn docs(&self, index: &str) -> Vec<(u32, i64)> {
        self.call(0, "POST", &format!("/{index}/_refresh"), "");
        let r = self.call(0, "GET", &format!("/{index}/_search?size=100"), "");
        let mut l: Vec<_> = hits(&r)
            .map(|h| (id(h), h["_source"]["n"].as_i64().expect("n")))
            .collect();
        l.sort();
        l
    }
}

fn hits(r: &J) -> impl Iterator<Item = &J> {
    r["hits"]["hits"].as_array().expect("hits").iter()
}

fn id(h: &J) -> u32 {
    h["_id"].as_str().and_then(|i| i.parse().ok()).expect("_id")
}

fn ids(r: &J) -> Vec<u32> {
    let mut l: Vec<u32> = hits(r).map(id).collect();
    l.sort();
    l
}

const SEEN: [u32; 6] = [1, 3, 5, 7, 9, 11];

#[test]
fn a_filtered_alias_hides_its_documents_on_every_node() {
    let c = Cluster::start("alias");
    let a = c.filtered("a");
    let on: BTreeSet<String> = c.call(0, "GET", "/_cluster/state", "")["indices"]["a"]["routing"]
        .as_array()
        .expect("routing")
        .iter()
        .map(|r| r["primary"].to_string())
        .collect();
    assert!(on.len() > 1, "the shards are on one node: {on:?}");
    let all = r#"{"size":50,"query":{"match_all":{}}}"#;
    for n in 0..3 {
        for body in ["", "{}", all] {
            let r = c.call(n, "POST", &format!("/{a}/_search?size=50"), body);
            assert_eq!(
                (ids(&r), &r["hits"]["total"]["value"]),
                (SEEN.to_vec(), &json!(6)),
                "{body}"
            );
        }
        for body in ["", r#"{"query":{"match_all":{}}}"#] {
            assert_eq!(
                c.call(n, "POST", &format!("/{a}/_count"), body)["count"],
                json!(6),
                "{body}"
            );
        }
        let r = c.call(n, "GET", &format!("/_cat/count/{a}?format=json"), "");
        assert_eq!(r[0]["count"], json!("6"), "{r}");
        let r = c.call(
            n,
            "POST",
            &format!("/{a}/_search"),
            r#"{"size":0,"aggs":{"k":{"terms":{"field":"k"}},"g":{"global":{}}}}"#,
        );
        assert_eq!(r["aggregations"]["g"]["doc_count"], json!(6), "{r}");
        assert_eq!(
            r["aggregations"]["k"]["buckets"],
            json!([{"key": "x", "doc_count": 6}]),
            "{r}"
        );
        // pages of a scroll and of a point in time, each asked of the next node
        for body in ["", r#"{"query":{"match_all":{}}}"#] {
            let mut r = c.call(n, "POST", &format!("/{a}/_search?scroll=1m&size=4"), body);
            let mut got = Vec::new();
            while hits(&r).next().is_some() {
                got.extend(ids(&r));
                let next = json!({"scroll": "1m", "scroll_id": r["_scroll_id"]}).to_string();
                r = c.call((n + got.len()) % 3, "POST", "/_search/scroll", &next);
            }
            got.sort();
            assert_eq!(got, SEEN, "{body}");
        }
        // an id that looks like one of the cluster is judged as such; one Elasticsearch could not read is refused
        // as it refuses it
        let (_, r) = c
            .try_call(n, "POST", "/_search/scroll", r#"{"scroll_id":"cdbS00"}"#)
            .unwrap();
        assert_ne!(r["error"]["reason"], json!("Cannot parse scroll id"), "{r}");
        let (status, r) = c
            .try_call(n, "POST", "/_search/scroll", r#"{"scroll_id":"abc"}"#)
            .unwrap();
        assert_eq!(
            (status, &r["error"]["reason"]),
            (400, &json!("Cannot parse scroll id")),
            "{r}"
        );
        let pit = c.call(n, "POST", &format!("/{a}/_pit?keep_alive=1m"), "")["id"].clone();
        for more in [json!({}), json!({"query": {"match_all": {}}})] {
            let mut b = more.clone();
            b["pit"] = json!({"id": pit});
            b["size"] = json!(50);
            assert_eq!(
                ids(&c.call((n + 1) % 3, "POST", "/_search", &b.to_string())),
                SEEN,
                "{more}"
            );
        }
    }
    // what is asked is looked at, though the filter finds nothing
    let none = r#"{"actions":[{"add":{"index":"a","alias":"none","filter":{"term":{"missing":1}}}}]}"#;
    c.call(0, "POST", "/_aliases", none);
    c.known("none");
    for n in 0..3 {
        let pit = c.call(n, "POST", "/none/_pit?keep_alive=1m", "")["id"].clone();
        for (from, want) in [(json!("x"), 400), (json!(1), 200)] {
            let q = json!({"range": {"n": {"gte": from}}});
            for (path, body) in [
                ("/none/_search", json!({ "query": q })),
                ("/none/_search?scroll=1m", json!({ "query": q })),
                ("/none/_count", json!({ "query": q })),
                ("/_search", json!({"query": q, "pit": {"id": pit}})),
            ] {
                let (st, r) = c.try_call(n, "POST", path, &body.to_string()).unwrap();
                assert_eq!(st, want, "{path} {body}: {r}");
            }
        }
    }
}

/// Requests that are answered from documents see those of every node.
#[test]
fn the_dashboard_shows_the_cluster_on_every_node() {
    let mut c = Cluster::start("dashboard");
    let m = r#"{"settings":{"number_of_shards":6,"number_of_replicas":1}}"#;
    c.call(0, "PUT", "/d", m);
    let docs: String = (0..60)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{}}\n"))
        .collect();
    let r = c.call(1, "POST", "/d/_bulk?refresh=true", &docs);
    assert_eq!(r["errors"], json!(false), "{r}");
    let len = |v: &J| v.as_array().map_or(0, |l| l.len());
    for n in 0..3 {
        let v = c.call(n, "GET", "/_dashboard/nodes", "");
        let nodes = v["nodes"].as_array().expect("nodes");
        assert_eq!(
            (nodes.len(), &v["joined"], len(&v["away"])),
            (3, &json!(true), 0),
            "{v}"
        );
        assert!(
            nodes
                .iter()
                .all(|n| n["error"].is_null() && n["cores"].as_u64() > Some(0)),
            "{v}"
        );
        assert_eq!(nodes.iter().filter(|n| n["elected"] == json!(true)).count(), 1, "{v}");
        let v = c.call(n, "GET", "/_dashboard/indices", "");
        let shards = v["indices"][0]["shards"].as_array().expect("shards");
        let sum = |k: &str| shards.iter().filter_map(|s| s[k].as_u64()).sum::<u64>();
        assert_eq!((shards.len(), sum("docs"), sum("written")), (6, 60, 60), "{v}");
        assert!(shards.iter().all(|s| len(&s["copies"]) == 2), "{v}");
    }
    c.nodes[2].kill().expect("kill");
    let _ = c.nodes[2].wait();
    // it is told at every moment, whether the cluster has noticed or not
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let asked = Instant::now();
        let v = c.call(0, "GET", "/_dashboard/nodes", "");
        assert!(asked.elapsed() < Duration::from_secs(10), "{:?}", asked.elapsed());
        let silent = v["nodes"]
            .as_array()
            .expect("nodes")
            .iter()
            .any(|n| n["id"] == json!("n2") && !n["error"].is_null());
        let away = v["away"] == json!(["n2"]);
        assert!(silent || away, "{v}");
        if away {
            break;
        }
        assert!(Instant::now() < end, "{v}");
        std::thread::sleep(Duration::from_millis(300));
    }
}

#[test]
fn every_node_sees_the_documents_of_all() {
    let c = Cluster::start("reads");
    let a = c.filtered("r");
    let lines = format!("{{\"index\":\"r\"}}\n{{\"size\":50}}\n{{\"index\":\"{a}\"}}\n{{}}\n{{}}\n{{\"size\":50}}\n");
    for n in 0..3 {
        let r = c.call(n, "POST", "/_msearch", &lines);
        let got: Vec<usize> = r["responses"]
            .as_array()
            .expect("responses")
            .iter()
            .map(|r| ids(r).len())
            .collect();
        assert_eq!(got, [12, 6, 12], "{r}");
        for i in 1..=12 {
            let r = c.call(n, "GET", &format!("/r/_source/{i}"), "");
            assert_eq!(r["k"], json!(if i % 2 == 1 { "x" } else { "y" }));
        }
        let (status, r) = c.try_call(n, "GET", "/r/_source/13", "").expect("an answer");
        assert_eq!(
            (status, &r["error"]["type"]),
            (404, &json!("resource_not_found_exception"))
        );
        for path in ["/_cat/count?format=json", "/_cat/count/r?format=json"] {
            assert_eq!(c.call(n, "GET", path, "")[0]["count"], json!("12"), "{path}");
        }
        assert_eq!(ids(&c.call(n, "GET", "/_all/_search?size=50", "")).len(), 12);
        let r = c.call(n, "GET", "/_all/_stats/docs", "");
        assert_eq!(r["_all"]["primaries"]["docs"]["count"], json!(12), "{r}");
    }
}

#[test]
fn changes_by_query_stay_inside_a_filtered_alias() {
    let c = Cluster::start("byquery");
    let all = r#"{"query":{"match_all":{}}}"#;
    for (n, path, body) in [
        (0, "_delete_by_query", all),
        (1, "_delete_by_query?slices=2", all),
        (2, "_delete_by_query?q=*", ""),
    ] {
        let name = format!("d{n}");
        let a = c.filtered(&name);
        let r = c.call(n, "POST", &format!("/{a}/{path}"), body);
        assert_eq!((&r["total"], &r["deleted"]), (&json!(6), &json!(6)), "{path}: {r}");
        let left: Vec<u32> = c.docs(&name).into_iter().map(|d| d.0).collect();
        assert_eq!(left, [2, 4, 6, 8, 10, 12], "{path}");
    }
    let script = r#"{"script":{"source":"ctx._source.n = 7"}}"#;
    let both = r#"{"query":{"match_all":{}},"script":{"source":"ctx._source.n = 7"}}"#;
    for (n, path, body) in [
        (0, "_update_by_query", script),
        (1, "_update_by_query?slices=2", both),
        (2, "_update_by_query?q=*", script),
    ] {
        let name = format!("u{n}");
        let a = c.filtered(&name);
        let r = c.call(n, "POST", &format!("/{a}/{path}"), body);
        assert_eq!((&r["total"], &r["updated"]), (&json!(6), &json!(6)), "{path}: {r}");
        let want: Vec<_> = (1..=12).map(|i| (i, if i % 2 == 1 { 7 } else { 0 })).collect();
        assert_eq!(c.docs(&name), want, "{path}");
    }
}

/// Searches that read more than the matching documents: percolation, suggestions, statistics of the index.
#[test]
fn percolate_suggest_and_stats_cover_every_shard() {
    let c = Cluster::start("misc");
    let m = r#"{"settings":{"number_of_shards":6,"number_of_replicas":0},"mappings":{"properties":{"q":{"type":"percolator"},"t":{"type":"text"},"k":{"type":"keyword"}}}}"#;
    c.call(0, "PUT", "/p", m);
    let mut docs = String::new();
    for i in 1..=12 {
        docs += &format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n");
        docs += &json!({"q": {"match": {"t": format!("w{i}")}}, "t": format!("w{i} apple"), "k": format!("k{i}")})
            .to_string();
        docs += "\n";
    }
    let r = c.call(1, "POST", "/p/_bulk?refresh=true", &docs);
    assert_eq!(r["errors"], json!(false), "{r}");
    for n in 0..3 {
        let r = c.call(
            n,
            "POST",
            "/p/_search",
            r#"{"query":{"percolate":{"field":"q","document":{"t":"w3 w7 w11"}}}}"#,
        );
        assert_eq!(ids(&r), [3, 7, 11], "{r}");
        let r = c.call(
            n,
            "POST",
            "/p/_search",
            r#"{"size":0,"suggest":{"s":{"text":"appel","term":{"field":"t"}}}}"#,
        );
        let opts = &r["suggest"]["s"][0]["options"];
        assert_eq!(opts[0]["text"], json!("apple"), "{r}");
        assert_eq!(opts[0]["freq"], json!(12), "{r}");
        let r = c.call(n, "GET", "/p/_stats/docs", "");
        assert_eq!(r["_all"]["primaries"]["docs"]["count"], json!(12), "{r}");
        assert_eq!(r["indices"]["p"]["primaries"]["docs"]["count"], json!(12), "{r}");
        assert_eq!(r["_shards"]["total"], json!(6), "{r}");
    }
}

/// The block API changes the setting on every node: a write through any node is refused, and allowed again.
#[test]
fn an_index_block_holds_on_every_node() {
    let c = Cluster::start("block");
    c.filtered("b");
    let r = c.call(0, "PUT", "/b/_block/write", "");
    assert_eq!(r["indices"], json!([{"name": "b", "blocked": true}]), "{r}");
    for n in 0..3 {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            let (status, r) = c.try_call(n, "PUT", "/b/_doc/99", r#"{"k":"z"}"#).expect("an answer");
            if status == 403 {
                assert_eq!(r["error"]["type"], json!("cluster_block_exception"), "{r}");
                break;
            }
            assert!(Instant::now() < end, "node {n} still writes: {status} {r}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    let r = c.call(1, "DELETE", "/b/_block/write", "");
    assert_eq!(r["indices"], json!([{"name": "b", "unblocked": true}]), "{r}");
    let end = Instant::now() + Duration::from_secs(20);
    while c.try_call(2, "PUT", "/b/_doc/99", r#"{"k":"z"}"#).map(|r| r.0) != Some(201) {
        assert!(Instant::now() < end, "the block stayed");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// An index closed through one node is closed on all of them, also on one that starts again; what was acknowledged is
/// there when it is opened, and a snapshot takes the place of a closed index and of no open one.
#[test]
fn an_index_is_closed_and_opened_on_every_node() {
    let mut c = Cluster::start("closed");
    let made = r#"{"settings":{"number_of_shards":2,"number_of_replicas":1},"aliases":{"was":{}}}"#;
    c.call(0, "PUT", "/x", made);
    let def = json!({"type": "fs", "settings": {"location": c.dir.join("repo")}});
    c.call(0, "PUT", "/_snapshot/r", &def.to_string());
    for i in 0..20 {
        c.call(i % 3, "PUT", &format!("/x/_doc/{i}"), r#"{"n":1}"#);
    }
    c.call(
        0,
        "PUT",
        "/_snapshot/r/s?wait_for_completion=true",
        r#"{"indices":"x"}"#,
    );
    for i in 20..30 {
        c.call(i % 3, "PUT", &format!("/x/_doc/{i}"), r#"{"n":2}"#);
    }
    let status = |c: &Cluster, node: usize, method: &str, path: &str, want: u16| {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let body = match path.contains("/_update/") {
                true => r#"{"doc":{"n":3}}"#,
                false => r#"{"n":3}"#,
            };
            let r = c.try_call(node, method, path, body);
            if r.as_ref().is_some_and(|r| r.0 == want) {
                return r.expect("an answer").1;
            }
            assert!(
                Instant::now() < end,
                "node {node}: {method} {path} is not {want}: {r:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let r = c.call(1, "POST", "/x/_close", "");
    assert_eq!(r["indices"], json!({"x": {"closed": true}}), "{r}");
    c.nodes[2].kill().expect("kill");
    c.nodes[2].wait().expect("wait");
    c.nodes[2] = c.spawn(2);
    for n in 0..3 {
        let r = status(&c, n, "GET", "/x/_doc/1", 400);
        assert_eq!(r["error"]["type"], json!("index_closed_exception"), "{r}");
        status(&c, n, "PUT", "/x/_doc/99", 400);
        status(&c, n, "POST", "/x/_update/1", 403);
        let r = c.call(n, "GET", "/_cat/indices/x?format=json", "");
        assert_eq!(r[0]["status"], json!("close"), "{r}");
    }
    c.call(2, "POST", "/x/_open", "");
    for n in 0..3 {
        status(&c, n, "GET", "/x/_doc/29", 200);
    }
    // (a primary of the node that began again may still start)
    status(&c, 0, "POST", "/x/_refresh", 200);
    assert_eq!(c.call(1, "GET", "/x/_count", "")["count"], json!(30));
    let restore = "/_snapshot/r/s/_restore?wait_for_completion=true";
    let r = c.try_call(0, "POST", restore, r#"{"indices":"x"}"#).expect("an answer");
    assert_eq!(r.0, 500, "{}", r.1);
    c.call(0, "POST", "/x/_close", "");
    c.call(0, "POST", restore, r#"{"indices":"x"}"#);
    for n in 0..3 {
        status(&c, n, "GET", "/x/_doc/1", 200);
        status(&c, n, "GET", "/x/_doc/29", 404);
    }
    assert_eq!(c.call(1, "GET", "/was/_count", "")["count"], json!(20));
}

/// A node that begins again publishes its shards while the masters give them to other nodes: a `_refresh` that was
/// answered, and a bulk with `refresh`, show every document on every node, and nothing is done twice.
#[test]
fn a_refresh_follows_a_primary_that_moves() {
    const INDICES: usize = 10;
    let mut c = Cluster::start("moves");
    let def = r#"{"settings":{"number_of_shards":2,"number_of_replicas":1,"refresh_interval":"-1"},"mappings":{"properties":{"n":{"type":"long"}}}}"#;
    for x in 0..INDICES {
        c.call(0, "PUT", &format!("/m{x}"), def);
    }
    c.call(0, "GET", "/_cluster/health?wait_for_status=green&timeout=30s", "");
    let mut docs = 0;
    for round in 0..3 {
        let bulk = |from: usize, action: &str| -> String {
            (from..from + 10)
                .map(|i| format!("{{\"{action}\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i}}}\n"))
                .collect()
        };
        for x in 0..INDICES {
            let r = c.call(x % 3, "POST", &format!("/m{x}/_bulk"), &bulk(docs, "create"));
            assert_eq!(r["errors"], json!(false), "{r}");
        }
        docs += 10;
        c.nodes[2].kill().expect("kill");
        c.nodes[2].wait().expect("wait");
        c.nodes[2] = c.spawn(2);
        let (one, text) = (&c, bulk(docs, "create"));
        rdb_common::thread::scope(|s| {
            for x in 0..INDICES {
                let text = &text;
                s.spawn(move || {
                    let end = Instant::now() + Duration::from_secs(60);
                    let mut want = docs;
                    if x % 2 == 0 {
                        // (one half is refreshed by a bulk, in which each document is created once)
                        let path = format!("/m{x}/_bulk?refresh=true");
                        let r = one.call(x % 4 / 2, "POST", &path, text);
                        assert_eq!(r["errors"], json!(false), "round {round}: {r}");
                        want += 10;
                    }
                    loop {
                        let r = one.try_call(x % 2, "POST", &format!("/m{x}/_refresh"), "");
                        if r.as_ref().is_some_and(|r| r.0 == 200) {
                            break;
                        }
                        assert!(Instant::now() < end, "round {round}: {r:?}");
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    for n in 0..2 {
                        let r = one.call(n, "GET", &format!("/m{x}/_count"), "");
                        assert_eq!(r["count"], json!(want), "round {round}, m{x} of node {n}: {r}");
                    }
                });
            }
        });
        // (the other half gets the same documents, for the next round)
        for x in (1..INDICES).step_by(2) {
            c.call(0, "POST", &format!("/m{x}/_bulk?refresh=true"), &text);
        }
        docs += 10;
        c.call(0, "GET", "/_cluster/health?wait_for_status=green&timeout=30s", "");
    }
}

/// An index is closed while its shards are copied to other nodes, a node of them dies: it stays closed, and opened again
/// it has every document it had, on every copy.
#[test]
fn an_index_is_closed_while_its_shards_recover() {
    let mut c = Cluster::start("closerec");
    let made = r#"{"settings":{"number_of_shards":2,"number_of_replicas":0}}"#;
    c.call(0, "PUT", "/x", made);
    let mut written = 0;
    let settle = |c: &Cluster, method: &str, path: &str, body: &str| {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let r = c.try_call(0, method, path, body);
            if r.as_ref().is_some_and(|r| r.0 < 300) {
                return;
            }
            assert!(Instant::now() < end, "{method} {path}: {r:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    for round in 0..6 {
        let pad = "p".repeat(2000);
        let docs: String = (written..written + 1500)
            .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i},\"pad\":\"{pad}\"}}\n"))
            .collect();
        let r = c.call(0, "POST", "/x/_bulk", &docs);
        assert_eq!(r["errors"], json!(false), "{r}");
        written += 1500;
        let copies = |n: u8| format!("{{\"index.number_of_replicas\":{n}}}");
        settle(&c, "PUT", "/x/_settings", &copies(2));
        // (at another moment of the recovery every time)
        std::thread::sleep(Duration::from_millis(40 * round));
        settle(&c, "POST", "/x/_close", "");
        if round % 2 == 1 {
            let n = 1 + round as usize / 2 % 2;
            c.nodes[n].kill().expect("kill");
            c.nodes[n].wait().expect("wait");
            c.nodes[n] = c.spawn(n);
        }
        let (status, r) = c.try_call(0, "GET", "/x/_count", "").expect("an answer");
        assert_eq!(
            (status, &r["error"]["type"]),
            (400, &json!("index_closed_exception")),
            "{r}"
        );
        settle(&c, "POST", "/x/_open", "");
        settle(&c, "GET", "/_cluster/health/x?wait_for_status=green&timeout=20s", "");
        settle(&c, "POST", "/x/_refresh", "");
        for n in 0..3 {
            let end = Instant::now() + Duration::from_secs(30);
            loop {
                let r = c.try_call(n, "GET", "/x/_count?preference=_local", "");
                if r.as_ref().is_some_and(|(_, r)| r["count"] == json!(written)) {
                    break;
                }
                assert!(Instant::now() < end, "round {round}, node {n} has not {written}: {r:?}");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        settle(&c, "PUT", "/x/_settings", &copies(0));
    }
}

/// A node of 1.3 knows no views and no closed indices: while there may be one among the masters neither is made, or it
/// would give the name of a view to an alias, and write to the closed index.
#[test]
fn a_view_waits_for_the_last_master_that_may_be_old() {
    let mut c = Cluster::start("oldviews");
    c.call(0, "PUT", "/x", "");
    // (nobody heard of the third what it is, since the first began)
    for n in [2, 0] {
        c.nodes[n].kill().expect("kill");
        c.nodes[n].wait().expect("wait");
    }
    c.nodes[0] = c.spawn(0);
    let ask = |c: &Cluster, node: usize, (method, path, body): (&str, &str, &str), want: u16| {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let r = c.try_call(node, method, path, body);
            if let Some((status, r)) = r.as_ref().filter(|r| r.0 == want) {
                return (*status, r.clone());
            }
            // (one that must be refused is not accepted meanwhile either)
            assert!(
                want == 200 || r.as_ref().is_none_or(|r| r.0 >= 300),
                "{method} {path}: {r:?}"
            );
            assert!(Instant::now() < end, "{method} {path} is not {want}: {r:?}");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    let view = ("PUT", "/_query/view/v", r#"{"query":"FROM x"}"#);
    let close = ("POST", "/x/_close", "");
    let own = ("PUT", "/_data_stream/s/_settings", r#"{"index.refresh_interval":"1s"}"#);
    let change = r#"{"actions":[{"add_backing_index":{"data_stream":"s","index":"x"}}]}"#;
    let change = ("POST", "/_data_stream/_modify", change);
    // (what the masters alone have to know is asked of the version the third had when it joined)
    for (asked, said) in [
        (view, "older version"),
        (close, "older version"),
        (own, "older version"),
        (change, "data stream [s] not found"),
    ] {
        let (_, r) = ask(&c, 0, asked, 400);
        let why = r["error"]["reason"].as_str().unwrap_or("").to_string();
        assert!(why.contains(said), "{r}");
    }
    c.nodes[2] = c.spawn(2);
    ask(&c, 0, view, 200);
    for (n, asked) in [("PUT", "/x/_alias/v", ""), ("PUT", "/v", "")].into_iter().enumerate() {
        ask(&c, n + 1, asked, 400);
    }
    ask(&c, 0, close, 200);
}

/// What another node asks for its rows may be damaged on the way, or be of a version that is not known: it is refused, or
/// answered, and the node goes on.
#[test]
fn damaged_requests_for_rows_are_refused() {
    let mut c = Cluster::start("rowsforged");
    let made = r#"{"settings":{"number_of_shards":1,"number_of_replicas":2},"mappings":{"properties":{"n":{"type":"long"},"k":{"type":"keyword"},"t":{"type":"text"}}}}"#;
    c.call(0, "PUT", "/x", made);
    let docs: String = (0..50)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"n\":{i},\"k\":\"k{i}\",\"t\":\"some words\"}}\n"))
        .collect();
    c.call(0, "POST", "/x/_bulk?refresh=true", &docs);
    let uuid = c.call(0, "GET", "/x/_settings", "")["x"]["settings"]["index"]["uuid"].clone();
    let ask = |c: &Cluster, path: &str, body: &[u8]| -> (u16, Vec<u8>) {
        let r = ureq::post(&format!("http://127.0.0.1:{}{path}", c.ports[1]))
            .set("x-ryntar-cluster-auth", "a secret of this test only")
            .set("content-type", "application/json")
            .timeout(Duration::from_secs(30))
            .send_bytes(body);
        let r = match r {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r,
            Err(e) => panic!("the node is gone after {}: {e}", String::from_utf8_lossy(body)),
        };
        let (status, mut out) = (r.status(), vec![]);
        std::io::Read::read_to_end(&mut r.into_reader(), &mut out).expect("an answer");
        (status, out)
    };
    let open = |c: &Cluster| {
        let b = json!({"uuid": uuid, "shard": 0, "keep_alive_ms": 60_000});
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let (status, r) = ask(c, "/_internal/ctx/open", b.to_string().as_bytes());
            if status == 200 {
                return serde_json::from_slice::<J>(&r).expect("json")["id"].clone();
            }
            assert!(Instant::now() < end, "{status}");
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    let good = |ctx: J| {
        json!({"ctx": ctx, "after": 0, "most": 10, "bytes": 100_000, "asked": {
            "fields": [["n", "Long"], ["k", "Keyword"], ["t", "Text"]], "own": [false, false, false], "metas": 3,
            "search": {"query": {"range": {"n": {"gte": 5}}}}, "scored": false, "questions": []}})
    };
    let b = good(open(&c));
    let (status, page) = ask(&c, "/_internal/shard/rows", b.to_string().as_bytes());
    assert!(
        status == 200 && !page.is_empty(),
        "{status} {}",
        String::from_utf8_lossy(&page)
    );
    let max = json!(u64::MAX);
    let deep = {
        let mut q = json!({"match_all": {}});
        for _ in 0..90 {
            q = json!({"bool": {"must": [q]}});
        }
        q
    };
    let changes: Vec<(&str, J)> = vec![
        ("/ctx", json!("nothing")),
        ("/ctx", J::Null),
        ("/after", max.clone()),
        ("/after", json!(-1)),
        ("/after", json!("x")),
        ("/most", max.clone()),
        ("/most", json!(0)),
        ("/bytes", max.clone()),
        ("/bytes", json!(0)),
        ("/asked", J::Null),
        ("/asked", json!([])),
        ("/asked/metas", max),
        ("/asked/metas", json!(4)),
        ("/asked/metas", json!(0)),
        ("/asked/own", json!([])),
        ("/asked/own", json!([true, true, true])),
        ("/asked/fields", json!([])),
        (
            "/asked/fields",
            json!([["n", "Nothing"], ["k", "Keyword"], ["t", "Text"]]),
        ),
        ("/asked/fields", json!([["n", "Keyword"], ["k", "Long"], ["t", "Ip"]])),
        (
            "/asked/fields",
            json!([["gone", "Long"], ["", "Keyword"], ["_source", "Text"]]),
        ),
        (
            "/asked/fields",
            json!([["\u{0}answers", "Long"], ["_score", "Double"], ["_id", "Keyword"]]),
        ),
        ("/asked/scored", json!(true)),
        ("/asked/search", J::Null),
        ("/asked/search", json!({"query": {"nope": {}}})),
        ("/asked/search", json!({"query": deep})),
        ("/asked/search", json!({"size": u64::MAX, "from": u64::MAX})),
        ("/asked/questions", json!([[{"query": {"match_all": {}}}, true]])),
        ("/asked/questions", json!([[{"query": {"nope": {}}}, false]])),
        ("/asked/questions", json!([1])),
    ];
    for (at, v) in changes {
        let mut b = good(open(&c));
        *b.pointer_mut(at).expect("a place") = v.clone();
        let (status, r) = ask(&c, "/_internal/shard/rows", b.to_string().as_bytes());
        let r = String::from_utf8_lossy(&r);
        assert!(status != 500 || !r.contains("panic"), "{at} {v}: {status} {r}");
    }
    // bytes that changed, or did not come
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let mut next = |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x % n as u64) as usize
    };
    let ctx = open(&c);
    for i in 0..400 {
        let mut b = good(ctx.clone()).to_string().into_bytes();
        match i % 3 {
            0 => b.truncate(next(b.len())),
            1 => {
                let at = next(b.len());
                b[at] = b"0123456789{}[]\",:-e\x00\xff"[next(21)];
            }
            _ => {
                let (a, z) = (next(b.len()), next(b.len()));
                b.swap(a, z);
            }
        }
        ask(&c, "/_internal/shard/rows", &b);
    }
    assert!(c.nodes[1].try_wait().is_ok_and(|e| e.is_none()), "the node ended");
    let log = std::fs::read_to_string(c.dir.join("n1.log")).unwrap_or_default();
    assert!(!log.contains("panicked"), "{log}");
    for n in 0..3 {
        let r = c.call(
            n,
            "POST",
            "/_query",
            r#"{"query":"FROM x | WHERE n >= 5 | STATS c = COUNT(k), s = SUM(n)"}"#,
        );
        assert_eq!(r["values"], json!([[45, 1215]]), "{r}");
    }
}

/// The same of the other questions about a shard: each field of a good one is something else, or its bytes are. None of them
/// ends the node or a request by a panic, and the documents stay as they are.
#[test]
fn damaged_questions_about_shards_are_refused() {
    let mut c = Cluster::start("shardforged");
    let made = r#"{"settings":{"number_of_shards":1,"number_of_replicas":2,"refresh_interval":"-1"},"mappings":{"properties":{"n":{"type":"long"},"t":{"type":"text"}}}}"#;
    let docs: String = (0..50)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i},\"t\":\"some words\"}}\n"))
        .collect();
    // (`w` takes the writes)
    let [uuid, to] = ["x", "w"].map(|i| {
        c.call(0, "PUT", &format!("/{i}"), made);
        c.call(
            0,
            "GET",
            &format!("/_cluster/health/{i}?wait_for_status=green&timeout=30s"),
            "",
        );
        c.call(0, "POST", &format!("/{i}/_bulk?refresh=true"), &docs);
        c.call(0, "GET", &format!("/{i}/_settings"), "")[i]["settings"]["index"]["uuid"].clone()
    });
    let primary = |i: &str| -> usize {
        let p = c.call(0, "GET", "/_cluster/state", "")["indices"][i]["routing"][0]["primary"].clone();
        p.as_str().expect("a primary")[1..].parse().expect("its number")
    };
    let node = primary("w");
    // (over one connection: thousands of them would leave the other tests without ports)
    let client = ureq::Agent::new();
    let ask = |path: &str, body: &[u8]| -> (u16, String) {
        let r = client
            .post(&format!("http://127.0.0.1:{}/_internal/shard/{path}", c.ports[node]))
            .set("x-ryntar-cluster-auth", "a secret of this test only")
            .set("content-type", "application/json")
            .timeout(Duration::from_secs(60))
            .send_bytes(body);
        let r = match r {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r,
            Err(e) => panic!("no answer to {path} {}: {e}", String::from_utf8_lossy(body)),
        };
        let (status, mut out) = (r.status(), vec![]);
        std::io::Read::read_to_end(&mut r.into_reader(), &mut out).expect("an answer");
        (status, String::from_utf8_lossy(&out).into_owned())
    };
    let search = json!({"query": {"match": {"t": "words"}}, "aggs": {"n": {"avg": {"field": "n"}}}});
    let of = json!({"uuid": uuid, "shard": 0, "idx": 0, "body": search, "params": [["size", "5"]], "k": 5, "wire": 2,
                    "keep_alive_ms": 1000, "left_ms": 10_000});
    let op = json!({"action": "index", "id": "1", "src": "{\"n\":1,\"t\":\"some words\"}", "retry": 0, "routing": "1"});
    let good = [
        ("query", of.clone()),
        ("dfs", of),
        (
            "suggest",
            json!({"uuid": uuid, "shard": 0, "suggest": {"s": {"text": "wrds", "term": {"field": "t"}}}}),
        ),
        (
            "textstats",
            json!({"uuid": uuid, "shard": 0, "field": "t", "terms": ["some", "words"]}),
        ),
        ("numbers", json!({"uuid": uuid, "shard": 0})),
        ("numbers", json!({"all": [[uuid, 0], [to, 0]]})),
        ("segments", json!({"uuid": uuid, "shard": 0})),
        (
            "get",
            json!({"uuid": uuid, "id": "1", "routing": null, "realtime": true}),
        ),
        ("mget", json!({"docs": [{"uuid": uuid, "id": "1", "routing": null}]})),
        ("steps", json!({"uuid": uuid, "shard": 0})),
        ("free", json!({"tokens": ["a"]})),
        ("forcemerge", json!({"uuid": to, "shard": 0, "max_num_segments": 1})),
        ("publish", json!({"uuid": to, "shard": 0})),
        (
            "bulk",
            json!({"uuid": to, "name": "w", "shard": 0, "ops": [op], "refresh": false}),
        ),
    ];
    let odd = [
        J::Null,
        json!(-1),
        json!(1),
        json!(u64::MAX),
        json!(0.5),
        json!("x"),
        json!([]),
        json!([null, 1, "x"]),
        json!({}),
        json!({"a": {"a": 1}}),
    ];
    // (the places in a document, at most three levels deep)
    fn places(v: &J, at: &str, deep: usize, out: &mut Vec<String>) {
        let inner: Vec<(String, &J)> = match v {
            J::Object(o) => o.iter().map(|(k, v)| (format!("{at}/{k}"), v)).collect(),
            J::Array(a) => a.iter().enumerate().map(|(k, v)| (format!("{at}/{k}"), v)).collect(),
            _ => vec![],
        };
        for (at, v) in inner {
            if deep > 1 {
                places(v, &at, deep - 1, out);
            }
            out.push(at);
        }
    }
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let mut next = |n: usize| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x % n as u64) as usize
    };
    for (path, b) in &good {
        let (status, r) = ask(path, b.to_string().as_bytes());
        assert_eq!(status, 200, "{path} {b}: {r}");
        let mut at = Vec::new();
        places(b, "", 3, &mut at);
        for at in at {
            for v in &odd {
                let mut b = b.clone();
                *b.pointer_mut(&at).expect("a place") = v.clone();
                ask(path, b.to_string().as_bytes());
            }
        }
        for i in 0..60 {
            let mut b = b.to_string().into_bytes();
            let at = next(b.len());
            match i % 2 {
                0 => b.truncate(at),
                _ => b[at] = b"0123456789{}[]\",:-e\x00\xff"[next(21)],
            }
            ask(path, &b);
        }
    }
    // what changes a copy is refused if it is not whole
    for path in ["replicate", "apply_manifest", "ahead"] {
        for v in odd
            .iter()
            .chain([&json!({"uuid": to, "shard": 0, "term": 1, "ops": "00ff", "manifest": {}})])
        {
            let (status, r) = ask(path, v.to_string().as_bytes());
            assert!(status >= 400, "{path} {v}: {status} {r}");
        }
    }
    let log = std::fs::read_to_string(c.dir.join(format!("n{node}.log"))).unwrap_or_default();
    let at = log
        .find("panicked")
        .map(|i| &log[i.saturating_sub(300)..log.len().min(i + 600)]);
    assert!(at.is_none(), "{at:?}");
    assert!(c.nodes[node].try_wait().is_ok_and(|e| e.is_none()), "the node ended");
    for n in 0..3 {
        let r = c.call(
            n,
            "POST",
            "/_query",
            r#"{"query":"FROM x | STATS c = COUNT(t), s = SUM(n)"}"#,
        );
        assert_eq!(r["values"], json!([[50, 1225]]), "{r}");
    }
}

/// The blocks of the metadata hold in a cluster, whatever node is asked.
#[test]
fn metadata_blocks_hold_in_a_cluster() {
    let c = Cluster::start("metablock");
    c.filtered("m");
    c.call(0, "PUT", "/m/_settings", r#"{"index.blocks.metadata":true}"#);
    for (method, path, body) in [
        ("PUT", "/m/_mapping", r#"{"properties":{"z":{"type":"long"}}}"#),
        ("PUT", "/m/_settings", r#"{"index.number_of_replicas":1}"#),
        ("DELETE", "/m", ""),
    ] {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            let (status, r) = c.try_call(0, method, path, body).expect("an answer");
            if status == 403 {
                assert_eq!(r["error"]["type"], json!("cluster_block_exception"), "{r}");
                break;
            }
            assert!(status < 300 && method != "DELETE", "{method} {path}: {status} {r}");
            assert!(Instant::now() < end, "{method} {path} is not refused: {r}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    // the block itself can be taken away
    c.call(0, "PUT", "/m/_settings", r#"{"index.blocks.metadata":false}"#);
    let end = Instant::now() + Duration::from_secs(20);
    while c.try_call(1, "DELETE", "/m", "").map(|r| r.0) != Some(200) {
        assert!(Instant::now() < end, "the block stayed");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Rollover of an alias: the conditions see the documents of every node, the new index takes the alias.
#[test]
fn an_alias_rolls_over_on_the_numbers_of_all_nodes() {
    let c = Cluster::start("rollover");
    c.call(
        0,
        "PUT",
        "/logs-000001",
        r#"{"settings":{"number_of_shards":6,"number_of_replicas":0},"aliases":{"logs":{"is_write_index":true}}}"#,
    );
    let docs: String = (1..=12)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    c.call(1, "POST", "/logs/_bulk?refresh=true", &docs);
    // (what is not carried out is refused, and no index is made)
    let bad = r#"{"mappings":{"enabled":false}}"#;
    let (status, r) = c.try_call(2, "POST", "/logs/_rollover", bad).expect("an answer");
    assert_eq!(status, 400, "{r}");
    assert!(r.to_string().contains("not supported by this server"), "{r}");
    let r = c.call(2, "POST", "/logs/_rollover", r#"{"conditions":{"max_docs":13}}"#);
    assert_eq!(
        (&r["rolled_over"], &r["conditions"]["[max_docs: 13]"]),
        (&json!(false), &json!(false)),
        "{r}"
    );
    let r = c.call(2, "POST", "/logs/_rollover", r#"{"conditions":{"max_docs":12}}"#);
    assert_eq!(
        (&r["rolled_over"], &r["new_index"]),
        (&json!(true), &json!("logs-000002")),
        "{r}"
    );
    for n in 0..3 {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            let r = c.call(n, "PUT", "/logs/_doc/x", r#"{"n":0}"#);
            if r["_index"] == json!("logs-000002") {
                break;
            }
            assert!(Instant::now() < end, "node {n} writes to {r}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// An alias keeps its filter however it came with its index: by the request, a template, a rollover.
#[test]
fn an_alias_made_with_its_index_keeps_its_filter() {
    let c = Cluster::start("aliasnew");
    let own = r#"{"settings":{"number_of_replicas":0},"aliases":{"seen":{"filter":{"term":{"k":"x"}}},"all":{}}}"#;
    c.call(0, "PUT", "/a", own);
    let t = r#"{"index_patterns":["t-*"],"template":{"settings":{"number_of_replicas":0},"mappings":{"properties":{"k":{"type":"keyword"}}},"aliases":{"tseen":{"filter":{"term":{"k":"x"}}}}}}"#;
    c.call(1, "PUT", "/_index_template/t", t);
    c.call(
        2,
        "PUT",
        "/t-000001",
        r#"{"aliases":{"w":{"is_write_index":true,"filter":{"term":{"k":"x"}}}}}"#,
    );
    let r = c.call(
        1,
        "POST",
        "/w/_rollover",
        r#"{"aliases":{"rolled":{"filter":{"term":{"k":"x"}}}}}"#,
    );
    assert_eq!(r["new_index"], json!("t-000002"), "{r}");
    // (made by the write itself)
    c.call(0, "PUT", "/t-auto/_doc/1?refresh=true", r#"{"k":"y"}"#);
    for i in ["a", "t-000001", "t-000002"] {
        c.call(0, "PUT", &format!("/{i}/_doc/1"), r#"{"k":"x"}"#);
        c.call(0, "PUT", &format!("/{i}/_doc/2?refresh=true"), r#"{"k":"y"}"#);
        c.call(0, "POST", &format!("/{i}/_refresh"), "");
    }
    for n in 0..3 {
        for (alias, want) in [("seen", 1), ("all", 2), ("tseen", 2), ("rolled", 1)] {
            let r = c.call(n, "POST", &format!("/{alias}/_count"), "");
            assert_eq!(r["count"], json!(want), "{alias} on node {n}: {r}");
        }
        let r = c.call(n, "GET", "/t-000001/_alias", "");
        assert_eq!(
            r["t-000001"]["aliases"]["w"]["filter"],
            json!({"term": {"k": "x"}}),
            "{r}"
        );
    }
    let bad = r#"{"aliases":{"b":{"filter":{"nonsense":{}}}}}"#;
    assert_eq!(c.try_call(0, "PUT", "/bad", bad).map(|r| r.0), Some(400));
    assert_eq!(c.try_call(0, "HEAD", "/bad", "").map(|r| r.0), Some(404));
}

/// Both addresses of an update change every copy of the document, whichever node is asked.
#[test]
fn an_update_changes_every_copy() {
    let c = Cluster::start("updates");
    c.call(
        0,
        "PUT",
        "/u",
        r#"{"settings":{"number_of_shards":3,"number_of_replicas":2}}"#,
    );
    c.call(0, "GET", "/_cluster/health?wait_for_status=green&timeout=30s", "");
    for i in 0..6 {
        c.call(0, "PUT", &format!("/u/_doc/{i}"), r#"{"n":0}"#);
    }
    for i in 0..6 {
        for n in 0..3 {
            for (k, path) in ["_doc/{}/_update", "_update/{}"].iter().enumerate() {
                let want = n * 2 + k + 1;
                let r = c.call(
                    n,
                    "POST",
                    &format!("/u/{}?refresh=true", path.replace("{}", &i.to_string())),
                    &format!(r#"{{"doc":{{"n":{want}}}}}"#),
                );
                assert_eq!(
                    (&r["result"], &r["_version"]),
                    (&json!("updated"), &json!(want + 1)),
                    "{r}"
                );
                for m in 0..3 {
                    let r = c.call(m, "GET", &format!("/u/_doc/{i}"), "");
                    assert_eq!(r["_source"]["n"], json!(want), "{r}");
                }
            }
        }
    }
    c.call(1, "POST", "/u/_refresh", "");
    // (searches go around the copies)
    for k in 0..12 {
        let r = c.call(k % 3, "POST", "/u/_count", r#"{"query":{"term":{"n":6}}}"#);
        assert_eq!(r["count"], json!(6), "{r}");
    }
}

/// A service with vectors of two numbers: whether a text speaks of cats, and whether it does not.
fn embeddings() -> String {
    use std::io::{BufRead, BufReader, Read, Write};
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let url = format!("http://{}/v1/embeddings", l.local_addr().expect("address"));
    let serve = |mut to: std::net::TcpStream| -> Option<()> {
        let mut from = BufReader::new(to.try_clone().ok()?);
        loop {
            let (mut len, mut h) = (0, String::new());
            while h != "\r\n" {
                h.clear();
                if from.read_line(&mut h).ok()? == 0 {
                    return None;
                }
                if let Some(n) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = n.trim().parse().ok()?;
                }
            }
            let mut body = vec![0; len];
            from.read_exact(&mut body).ok()?;
            let body: J = serde_json::from_slice(&body).ok()?;
            let one = [body["input"].clone()];
            let texts = body["input"].as_array().map_or(&one[..], |a| &a[..]);
            let of = |t: &J| {
                if t.as_str().is_some_and(|t| t.contains("cat")) {
                    json!([1.0, 0.0])
                } else {
                    json!([0.0, 1.0])
                }
            };
            let data: Vec<J> = (texts.iter().enumerate())
                .map(|(i, t)| json!({"object": "embedding", "index": i, "embedding": of(t)}))
                .collect();
            let used = json!({"prompt_tokens": 1, "total_tokens": 1});
            let r = json!({"object": "list", "model": "m", "data": data, "usage": used}).to_string();
            write!(to, "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{r}", r.len()).ok()?;
        }
    };
    rdb_common::thread::spawn(move || {
        for s in l.incoming().flatten() {
            rdb_common::thread::spawn(move || serve(s));
        }
    });
    url
}

/// The vectors of a `semantic_text` are made by the node that is asked, and are those of every copy.
#[test]
fn a_semantic_field_is_searched_on_every_node() {
    let c = Cluster::start("semantic");
    let settings = json!({"api_key": "k", "model_id": "m", "url": embeddings()});
    c.call(
        1,
        "PUT",
        "/_inference/text_embedding/e",
        &json!({"service": "openai", "service_settings": settings}).to_string(),
    );
    let fields = json!({"s": {"type": "semantic_text", "inference_id": "e"}, "k": {"type": "keyword"}});
    let settings = json!({"number_of_shards": 3, "number_of_replicas": 2});
    c.call(
        2,
        "PUT",
        "/v",
        &json!({"settings": settings, "mappings": {"properties": fields}}).to_string(),
    );
    c.call(0, "GET", "/_cluster/health?wait_for_status=green&timeout=30s", "");
    let text = |i: u32| if i % 2 == 1 { "a cat" } else { "a dog" };
    let lines: String = (1..=8)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"s\":\"{}\"}}\n", text(i)))
        .collect();
    let r = c.call(1, "POST", "/v/_bulk?refresh=true", &lines);
    assert_eq!(r["errors"], json!(false), "{r}");
    for i in 9..=12 {
        c.call(
            i as usize % 3,
            "PUT",
            &format!("/v/_doc/{i}?refresh=true"),
            &json!({"s": text(i)}).to_string(),
        );
    }
    // a change of another field, and of the field, through nodes that may not have the shard
    c.call(0, "POST", "/v/_update/2?refresh=true", r#"{"doc":{"k":"x"}}"#);
    c.call(1, "POST", "/v/_update/4?refresh=true", r#"{"doc":{"s":"two cats"}}"#);
    c.call(
        2,
        "POST",
        "/v/_update/6?refresh=true",
        r#"{"script":{"source":"ctx._source.s = 'no cat'"}}"#,
    );
    let want = [1, 3, 4, 5, 6, 7, 9, 11];
    for k in 0..12 {
        for q in [
            json!({"semantic": {"field": "s", "query": "cat"}}),
            json!({"match": {"s": "cat"}}),
        ] {
            let r = c.call(k % 3, "POST", "/v/_search?size=20", &json!({"query": q}).to_string());
            assert_eq!((hits(&r).count(), &r["_shards"]["failed"]), (12, &json!(0)), "{r}");
            let mut near: Vec<u32> = hits(&r).filter(|h| h["_score"] == json!(1.0)).map(id).collect();
            near.sort();
            assert_eq!(near, want, "{r}");
            assert!(hits(&r).all(|h| h["_source"].get("_inference_fields").is_none()), "{r}");
        }
    }
    c.call(
        1,
        "POST",
        "/_reindex?refresh=true",
        r#"{"source":{"index":"v"},"dest":{"index":"w"}}"#,
    );
    assert_eq!(c.call(2, "GET", "/w/_count", "")["count"], json!(12));
}

/// Aliases changed on every node at once all stay, and an index removed with them is gone everywhere.
#[test]
fn alias_changes_of_several_nodes_do_not_undo_each_other() {
    let c = Cluster::start("aliases");
    for i in ["old", "new"] {
        c.call(0, "PUT", &format!("/{i}"), r#"{"settings":{"number_of_replicas":0}}"#);
    }
    c.call(0, "PUT", "/old/_doc/1?refresh=true", r#"{"n":1}"#);
    rdb_common::thread::scope(|s| {
        for n in 0..3 {
            let c = &c;
            s.spawn(move || {
                for k in 0..10 {
                    c.call(n, "PUT", &format!("/new/_alias/a{n}-{k}"), "");
                }
            });
        }
    });
    for n in 0..3 {
        let r = c.call(n, "GET", "/new/_alias", "");
        assert_eq!(r["new"]["aliases"].as_object().map(|a| a.len()), Some(30), "{r}");
    }
    let swap = r#"{"actions":[{"remove_index":{"index":"old"}},{"add":{"index":"new","alias":"x"}}]}"#;
    c.call(1, "POST", "/_aliases", swap);
    for n in 0..3 {
        assert_eq!(c.try_call(n, "GET", "/old/_doc/1", "").map(|r| r.0), Some(404));
        assert_eq!(c.call(n, "POST", "/x/_count", "")["count"], json!(0));
    }
}

/// A change of a set of synonyms reaches the searches of every node, and a node that was away has it when it is back.
#[test]
fn a_change_of_synonyms_reaches_every_node() {
    let mut c = Cluster::start("synonyms");
    c.call(
        0,
        "PUT",
        "/_synonyms/a",
        r#"{"synonyms_set":[{"id":"r","synonyms":"hello, hi"}]}"#,
    );
    let index = r#"{"settings":{"number_of_shards":3,"number_of_replicas":1,"analysis":{"filter":{"s":{"type":"synonym_graph","synonyms_set":"a","updateable":true}},"analyzer":{"a":{"tokenizer":"standard","filter":["s"]}}}},"mappings":{"properties":{"t":{"type":"text","analyzer":"standard","search_analyzer":"a"}}}}"#;
    c.call(1, "PUT", "/i", index);
    let docs: String = (0..12)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"t\":\"hi\"}}\n"))
        .collect();
    c.call(2, "POST", "/i/_bulk?refresh=true", &docs);
    let found = |c: &Cluster, n: usize, word: &str| {
        let body = json!({"query": {"match": {"t": word}}}).to_string();
        c.try_call(n, "POST", "/i/_count", &body).map(|r| r.1["count"].clone())
    };
    for n in 0..3 {
        assert_eq!(found(&c, n, "hello"), Some(json!(12)), "node {n}");
    }
    let r = c.call(2, "PUT", "/_synonyms/a/r", r#"{"synonyms":"hey, hi"}"#);
    assert_eq!(r["reload_analyzers_details"]["_shards"]["failed"], json!(0), "{r}");
    for n in 0..3 {
        assert_eq!(found(&c, n, "hello"), Some(json!(0)), "node {n}");
        assert_eq!(found(&c, n, "hey"), Some(json!(12)), "node {n}");
        let (status, r) = c.try_call(n, "DELETE", "/_synonyms/a", "").expect("an answer");
        assert_eq!(status, 400, "{r}");
    }
    c.nodes[1].kill().expect("killed");
    c.nodes[1].wait().expect("ended");
    c.call(0, "PUT", "/_synonyms/a/r", r#"{"synonyms":"salut, hi"}"#);
    c.nodes[1] = c.spawn(1);
    let end = Instant::now() + Duration::from_secs(60);
    while (0..3).any(|n| found(&c, n, "salut") != Some(json!(12)) || found(&c, n, "hey") != Some(json!(0))) {
        assert!(Instant::now() < end, "the nodes do not have the change");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Tiles, rated searches, searches of templates and vectors of terms are of the shards of every node.
#[test]
fn tiles_and_rated_searches_are_of_every_node() {
    let c = Cluster::start("tiles");
    let index = r#"{"settings":{"number_of_shards":4,"number_of_replicas":0},"mappings":{"properties":{"g":{"type":"geo_shape"},"t":{"type":"text"}}}}"#;
    c.call(0, "PUT", "/i", index);
    // (each square is larger than the one before it)
    let line = |i: u32| {
        let to = 1.0 + f64::from(i);
        let doc = json!({"g": {"type": "Envelope", "coordinates": [[1, to], [to, 1]]}, "t": format!("word w{i}")});
        format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{doc}\n")
    };
    c.call(
        1,
        "POST",
        "/i/_bulk?refresh=true",
        &(1..=12).map(line).collect::<String>(),
    );
    let tile = |n: usize| {
        let url = format!("http://127.0.0.1:{}/i/_mvt/g/2/2/1", c.ports[n]);
        let r = ureq::get(&url).call().expect("a tile");
        assert_eq!(r.header("content-type"), Some("application/vnd.mapbox-vector-tile"));
        let mut b = Vec::new();
        std::io::Read::read_to_end(&mut r.into_reader(), &mut b).expect("a tile");
        b
    };
    for n in 0..3 {
        let t = tile(n);
        // the values of the tags are there in the order of the features: the largest shape first
        let at = |i: u32| {
            let id = i.to_string();
            let value = [&[0x22, id.len() as u8 + 2, 0x0a, id.len() as u8], id.as_bytes()].concat();
            t.windows(value.len()).position(|w| w == value)
        };
        let places: Vec<usize> = (1..=12).rev().map(|i| at(i).expect("the shape")).collect();
        assert!(places.is_sorted(), "node {n}: {places:?}");

        let rating = |i: u32| json!({"_index": "i", "_id": i.to_string(), "rating": 1});
        let request =
            json!({"id": "q", "request": {"query": {"match": {"t": "word"}}}, "ratings": [rating(1), rating(12)]});
        let body = json!({"requests": [request], "metric": {"recall": {"k": 12}}});
        let r = c.call(n, "POST", "/i/_rank_eval", &body.to_string());
        assert_eq!(r["metric_score"], json!(1.0), "{r}");
        let body = "{}\n{\"source\":{\"query\":{\"match\":{\"t\":\"{{w}}\"}}},\"params\":{\"w\":\"word\"}}\n";
        let r = c.call(n, "POST", "/i/_msearch/template", body);
        assert_eq!(r["responses"][0]["hits"]["total"]["value"], json!(12), "{r}");
        let ids: Vec<String> = (1..=12).map(|i| i.to_string()).collect();
        let body = json!({"ids": ids, "parameters": {"fields": ["t"]}}).to_string();
        let r = c.call(n, "POST", "/i/_mtermvectors", &body);
        for i in 1..=12 {
            assert!(
                r["docs"][i - 1]["term_vectors"]["t"]["terms"][format!("w{i}")].is_object(),
                "{r}"
            );
        }
    }
}

#[test]
fn templates_and_settings_changed_at_once_are_all_kept() {
    let c = Cluster::start("templates");
    rdb_common::thread::scope(|s| {
        for n in 0..3 {
            let c = &c;
            s.spawn(move || {
                for k in 0..10 {
                    let body = format!(r#"{{"index_patterns":["t{n}-{k}-*"]}}"#);
                    c.call(n, "PUT", &format!("/_index_template/t{n}-{k}"), &body);
                    let body = format!(r#"{{"persistent":{{"logger.s{n}-{k}":"INFO"}}}}"#);
                    c.call(n, "PUT", "/_cluster/settings", &body);
                }
            });
        }
    });
    for n in 0..3 {
        let r = c.call(n, "GET", "/_index_template/t*", "");
        assert_eq!(r["index_templates"].as_array().map(|a| a.len()), Some(30), "{r}");
        let r = c.call(n, "GET", "/_cluster/settings?flat_settings=true", "");
        let all = r["persistent"].as_object().map(|a| a.len());
        assert_eq!(all, Some(30), "{r}");
    }
}

/// More at once than one of them would try again: Kibana puts all its templates together when it starts.
#[test]
fn many_templates_at_once_through_one_node() {
    let c = Cluster::start("manytemplates");
    rdb_common::thread::scope(|s| {
        for k in 0..100 {
            let c = &c;
            s.spawn(move || {
                let body = format!(r#"{{"template":{{"mappings":{{"properties":{{"f{k}":{{"type":"keyword"}}}}}}}}}}"#);
                c.call(0, "PUT", &format!("/_component_template/c{k}"), &body);
            });
        }
    });
    let r = c.call(1, "GET", "/_component_template/c*", "");
    assert_eq!(r["component_templates"].as_array().map(|a| a.len()), Some(100), "{r}");
}

/// Changes of templates that wait for one another do not wait for one who is not there: with the majority of the masters
/// gone all of them are told so when the first one is, or when their own time is over.
#[test]
fn templates_without_a_master_are_refused_in_time() {
    let mut c = Cluster::start("templatesalone");
    for n in 1..3 {
        let _ = c.nodes[n].kill();
        let _ = c.nodes[n].wait();
    }
    let put = |k: usize, limit: &str| {
        let started = Instant::now();
        let body = format!(r#"{{"index_patterns":["a{k}-*"]}}"#);
        let (status, r) = c
            .try_call(0, "PUT", &format!("/_index_template/a{k}{limit}"), &body)
            .expect("an answer");
        (started.elapsed(), status, r)
    };
    std::thread::sleep(Duration::from_secs(4));
    let put = &put;
    let limits = [
        "",
        "?master_timeout=2s",
        "",
        "?master_timeout=500ms",
        "",
        "?master_timeout=2s",
        "",
        "",
    ];
    let took: Vec<_> = rdb_common::thread::scope(|s| {
        let all: Vec<_> = (limits.iter().enumerate())
            .map(|(k, limit)| (*limit, s.spawn(move || put(k, limit))))
            .collect();
        all.into_iter()
            .map(|(limit, t)| (limit, t.join().expect("a request")))
            .collect()
    });
    for (limit, (took, status, r)) in took {
        assert_eq!(status, 503, "{r}");
        assert_eq!(r["error"]["type"], "master_not_discovered_exception", "{r}");
        // (they were answered after 15 s, 30 s, 45 s, ...)
        let most = if limit.is_empty() { 20 } else { 5 };
        assert!(took < Duration::from_secs(most), "{limit}: {took:?}");
    }
    // a change of anything else waits as long as it says, too
    let started = Instant::now();
    let r = c.try_call(0, "PUT", "/other?master_timeout=1s", "").expect("an answer");
    assert_eq!(r.0, 503, "{}", r.1);
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
}

/// A snapshot holds the kv keys of every shard, and a restore puts each where its slot is.
#[test]
fn a_snapshot_has_the_keys_of_every_kv_shard() {
    let c = Cluster::start_kv("kvsnap", true, &["--kv-shards", "2"]);
    let t0 = Instant::now();
    while !(0..3).all(|i| redis(c.kv[i], &["CLUSTER", "INFO"]).is_ok_and(|r| r == "cluster_state:ok")) {
        assert!(t0.elapsed() < Duration::from_secs(60), "the kv shards did not start");
        std::thread::sleep(Duration::from_millis(300));
    }
    wait_writable(&c);
    for i in 0..100 {
        let r = redis_routed(c.kv[0], &["SET", &format!("key{i}"), &i.to_string()]);
        assert_eq!(r.unwrap(), "+OK");
    }
    let def = json!({"type": "fs", "settings": {"location": c.dir.join("repo")}});
    c.call(0, "PUT", "/_snapshot/r", &def.to_string());
    let r = c.call(
        2,
        "PUT",
        "/_snapshot/r/s?wait_for_completion=true",
        r#"{"include_global_state":true}"#,
    );
    assert_eq!(r["snapshot"]["state"], json!("SUCCESS"), "{r}");
    for i in 0..100 {
        let r = redis_routed(c.kv[1], &["SET", &format!("key{i}"), "changed"]);
        assert_eq!(r.unwrap(), "+OK");
    }
    assert_eq!(redis_routed(c.kv[1], &["SET", "later", "1"]).unwrap(), "+OK");
    c.call(
        1,
        "POST",
        "/_snapshot/r/s/_restore?wait_for_completion=true",
        r#"{"include_global_state":true}"#,
    );
    for i in 0..100 {
        let r = redis_routed(c.kv[2], &["GET", &format!("key{i}")]).unwrap();
        assert_eq!(r, i.to_string(), "key{i}");
    }
    assert_eq!(redis_routed(c.kv[0], &["GET", "later"]).unwrap(), "(nil)");
    let left = std::fs::read_dir(c.dir.join("store/kv-snapshots")).map_or(0, |d| {
        d.flatten()
            .map(|d| std::fs::read_dir(d.path()).map_or(1, |f| f.count()))
            .sum()
    });
    assert_eq!(left, 0, "objects left in the store of the cluster");
}

/// Keys are restored while slots go to a new shard: every one of them is that of the snapshot, and none is lost.
#[test]
fn a_restore_of_kv_keys_holds_the_slots_in_their_places() {
    let c = Cluster::start_kv("kvheld", true, &["--kv-shards", "2"]);
    let t0 = Instant::now();
    while !(0..3).all(|i| redis(c.kv[i], &["CLUSTER", "INFO"]).is_ok_and(|r| r == "cluster_state:ok")) {
        assert!(t0.elapsed() < Duration::from_secs(60), "the kv shards did not start");
        std::thread::sleep(Duration::from_millis(300));
    }
    wait_writable(&c);
    // (a slot may move between the answer that names its node and the next question)
    let get = |i: usize| {
        let t0 = Instant::now();
        loop {
            let r = redis_routed(c.kv[i % 3], &["GET", &format!("key{i}")]).unwrap();
            if !["-MOVED", "-TRYAGAIN", "-CLUSTERDOWN"].iter().any(|e| r.starts_with(e)) {
                return r;
            }
            assert!(t0.elapsed() < Duration::from_secs(30), "{r}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let set = |v: &str| {
        for i in 0..300 {
            let t0 = Instant::now();
            loop {
                let r = redis_routed(c.kv[0], &["SET", &format!("key{i}"), v]);
                if r.as_ref().is_ok_and(|r| r == "+OK") {
                    break;
                }
                assert!(t0.elapsed() < Duration::from_secs(30), "{r:?}");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    };
    set("old");
    let def = json!({"type": "fs", "settings": {"location": c.dir.join("repo")}});
    c.call(0, "PUT", "/_snapshot/r", &def.to_string());
    let state = r#"{"include_global_state":true}"#;
    let r = c.call(2, "PUT", "/_snapshot/r/s?wait_for_completion=true", state);
    assert_eq!(r["snapshot"]["state"], json!("SUCCESS"), "{r}");
    set("new");
    c.call(0, "PUT", "/_kv/_shards", r#"{"count":3}"#);
    let moved = || {
        c.call(0, "GET", "/_kv/_shards", "")["shards"][2]["slot_count"]
            .as_u64()
            .unwrap_or(0)
    };
    let t0 = Instant::now();
    while moved() == 0 {
        assert!(t0.elapsed() < Duration::from_secs(60), "no slot moves");
        std::thread::sleep(Duration::from_millis(50));
    }
    // (some slots are there, the others on their way)
    for round in 0..3 {
        c.call(1, "POST", "/_snapshot/r/s/_restore?wait_for_completion=true", state);
        for i in 0..300 {
            assert_eq!(get(i), "old", "key{i} in round {round}, {} slots moved", moved());
        }
        set("new");
    }
    // the slots go on to where they belong, with their keys
    let t0 = Instant::now();
    while c.call(0, "GET", "/_kv/_shards", "")["balanced"] != json!(true) {
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "the slots stay where they were"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    for i in 0..300 {
        assert_eq!(get(i), "new", "key{i}");
    }
}

/// A data stream made by the first write, written and read through every node, rolled over and deleted.
#[test]
fn a_data_stream_works_through_every_node() {
    let c = Cluster::start("stream");
    c.call(
        0,
        "PUT",
        "/_index_template/t",
        r#"{"index_patterns":["logs-*"],"data_stream":{},"template":{"settings":{"number_of_shards":3,"number_of_replicas":0}}}"#,
    );
    let (status, r) = c
        .try_call(1, "PUT", "/logs-a/_doc/1", r#"{"@timestamp":"2026-01-01"}"#)
        .expect("an answer");
    assert_eq!(status, 400, "{r}");
    let mut docs = String::new();
    for i in 1..=9 {
        docs += &format!("{{\"create\":{{}}}}\n{{\"@timestamp\":\"2026-01-0{i}\",\"n\":{i}}}\n");
    }
    let r = c.call(1, "POST", "/logs-a/_bulk?refresh=true", &docs);
    assert_eq!(r["errors"], json!(false), "{r}");
    let (status, _) = c
        .try_call(2, "POST", "/logs-a/_doc?refresh=true", r#"{"n":0}"#)
        .expect("an answer");
    assert_eq!(status, 400);
    for n in 0..3 {
        assert_eq!(c.call(n, "POST", "/logs-a/_count", "")["count"], json!(9));
        let d = c.call(n, "GET", "/_data_stream/logs-a", "");
        assert_eq!(d["data_streams"][0]["generation"], json!(1), "{d}");
    }
    let r = c.call(0, "POST", "/logs-a/_rollover", r#"{"conditions":{"max_docs":9}}"#);
    assert_eq!(r["rolled_over"], json!(true), "{r}");
    let r = c.call(
        2,
        "POST",
        "/logs-a/_doc?refresh=true&op_type=create",
        r#"{"@timestamp":"2026-02-01"}"#,
    );
    assert!(r["_index"].as_str().is_some_and(|i| i.ends_with("-000002")), "{r}");
    for n in 0..3 {
        assert_eq!(c.call(n, "POST", "/logs-a/_count", "")["count"], json!(10));
    }
    c.call(1, "DELETE", "/_data_stream/logs-a", "");
    for n in 0..3 {
        let end = Instant::now() + Duration::from_secs(20);
        while c.try_call(n, "POST", "/logs-a/_count", "").map(|r| r.0) != Some(404) {
            assert!(Instant::now() < end, "node {n} still sees the stream");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// The indices of a stream are changed by several nodes at once, an alias becomes a stream, and the next index has the
/// settings the stream was given through another node.
#[test]
fn a_data_stream_is_changed_through_every_node() {
    let c = Cluster::start("streamchange");
    let t = r#"{"index_patterns":["logs-*"],"data_stream":{},"template":{"settings":{"number_of_shards":2,"number_of_replicas":0}}}"#;
    c.call(0, "PUT", "/_index_template/t", t);
    c.call(1, "PUT", "/_data_stream/logs-a", "");
    let timed = r#"{"settings":{"number_of_shards":2,"number_of_replicas":0},"mappings":{"properties":{"@timestamp":{"type":"date"}}}}"#;
    for i in 0..9 {
        c.call(i % 3, "PUT", &format!("/old-{i}"), timed);
        let doc = r#"{"@timestamp":"2026-01-01"}"#;
        c.call(i % 3, "PUT", &format!("/old-{i}/_doc/1?refresh=true"), doc);
    }
    c.call(
        2,
        "POST",
        "/_aliases",
        r#"{"actions":[{"add":{"index":"logs-a","alias":"al"}}]}"#,
    );
    let change = |kind: &str, i: usize| {
        let of = json!({"data_stream": "logs-a", "index": format!("old-{i}")});
        json!({"actions": [{ kind: of }]}).to_string()
    };
    rdb_common::thread::scope(|s| {
        for i in 0..9 {
            let (c, body) = (&c, change("add_backing_index", i));
            s.spawn(move || c.call(i % 3, "POST", "/_data_stream/_modify", &body));
        }
    });
    let until = |what: &str, f: &dyn Fn(usize) -> bool| {
        let end = Instant::now() + Duration::from_secs(20);
        while !(0..3).all(f) {
            assert!(Instant::now() < end, "{what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let count = |n: usize, of: &str| {
        c.try_call(n, "GET", &format!("/{of}/_count"), "")
            .map(|r| r.1["count"].clone())
    };
    until("every node has all indices", &|n| {
        count(n, "logs-a") == Some(json!(9)) && count(n, "al") == Some(json!(9))
    });
    let d = c.call(1, "GET", "/_data_stream/logs-a", "")["data_streams"][0].clone();
    assert_eq!(
        (&d["generation"], d["indices"].as_array().map(Vec::len)),
        (&json!(10), Some(10))
    );
    // one that cannot be done keeps the others from being done
    let both = r#"{"actions":[{"remove_backing_index":{"data_stream":"logs-a","index":"old-1"}},{"add_backing_index":{"data_stream":"logs-a","index":"nope"}}]}"#;
    let (status, r) = c.try_call(2, "POST", "/_data_stream/_modify", both).expect("an answer");
    assert_eq!((status, count(2, "logs-a")), (400, Some(json!(9))), "{r}");
    for i in 0..3 {
        c.call(i, "POST", "/_data_stream/_modify", &change("remove_backing_index", i));
    }
    until("six are left", &|n| {
        count(n, "logs-a") == Some(json!(6)) && count(n, "al") == Some(json!(6))
    });
    // an alias of two
    let aliases = r#"{"actions":[{"add":{"index":"old-0","alias":"logs-m"}},{"add":{"index":"old-1","alias":"logs-m","is_write_index":true}}]}"#;
    c.call(0, "POST", "/_aliases", aliases);
    c.call(1, "POST", "/_data_stream/_migrate/logs-m", "");
    until("the alias is a stream", &|n| {
        let r = c.try_call(n, "GET", "/_data_stream/logs-m", "");
        r.is_some_and(|r| r.1["data_streams"][0]["indices"][1]["index_name"] == "old-1")
            && count(n, "logs-m") == Some(json!(2))
    });
    // what the stream says itself
    let own = r#"{"index.number_of_shards":3,"index.refresh_interval":"7s"}"#;
    let r = c.call(2, "PUT", "/_data_stream/logs-m/_settings", own);
    assert_eq!(r["data_streams"][0]["applied_to_data_stream"], true, "{r}");
    c.call(
        0,
        "PUT",
        "/_data_stream/logs-m/_mappings",
        r#"{"properties":{"own":{"type":"keyword"}}}"#,
    );
    c.call(1, "POST", "/logs-m/_rollover", "");
    let d = c.call(1, "GET", "/_data_stream/logs-m", "");
    let new = d["data_streams"][0]["indices"][2]["index_name"]
        .as_str()
        .expect("an index")
        .to_string();
    let i = c.call(1, "GET", &format!("/{new}"), "")[&new].clone();
    assert_eq!(i["settings"]["index"]["number_of_shards"], "3", "{i}");
    assert_eq!(i["mappings"]["properties"]["own"]["type"], "keyword", "{i}");
    until("the indices there are have it, too", &|n| {
        let r = c.try_call(n, "GET", "/old-0/_settings", "");
        r.is_some_and(|r| r.1["old-0"]["settings"]["index"]["refresh_interval"] == "7s")
    });
    // the leader runs the lifecycle, and every node tells of it
    c.call(
        0,
        "PUT",
        "/_cluster/settings",
        r#"{"persistent":{"data_streams.lifecycle.poll_interval":"1s"}}"#,
    );
    c.call(1, "PUT", "/old-0/_settings", r#"{"index.blocks.read_only":true}"#);
    c.call(
        2,
        "PUT",
        "/_data_stream/logs-m/_lifecycle",
        r#"{"data_retention":"1ms"}"#,
    );
    until("the error of the lifecycle is told", &|n| {
        let stats = c.try_call(n, "GET", "/_lifecycle/stats", "");
        let told = c.try_call(n, "GET", "/old-0/_lifecycle/explain", "");
        stats.is_some_and(|r| r.1["data_streams"][0]["backing_indices_in_error"] == 1)
            && told.is_some_and(|r| r.1["indices"]["old-0"]["error"]["message"].is_string())
    });
}

/// A lifecycle policy runs once for the cluster: the index rolls over on the documents of every node.
#[test]
fn a_lifecycle_policy_rolls_over_in_a_cluster() {
    let c = Cluster::start("ilm");
    c.call(
        0,
        "PUT",
        "/_cluster/settings",
        r#"{"persistent":{"indices.lifecycle.poll_interval":"1s"}}"#,
    );
    c.call(
        1,
        "PUT",
        "/_ilm/policy/p",
        r#"{"policy":{"phases":{"hot":{"actions":{"rollover":{"max_docs":6},"forcemerge":{"max_num_segments":1}}}}}}"#,
    );
    c.call(
        2,
        "PUT",
        "/ilm-000001",
        r#"{"settings":{"number_of_shards":3,"number_of_replicas":0,"index.lifecycle.name":"p","index.lifecycle.rollover_alias":"ilm"},"aliases":{"ilm":{"is_write_index":true}}}"#,
    );
    let docs: String = (1..=6)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    c.call(0, "POST", "/ilm/_bulk?refresh=true", &docs);
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let r = c.call(1, "GET", "/ilm-000001/_ilm/explain", "");
        let e = &r["indices"]["ilm-000001"];
        if e["action"] == json!("complete") && e["phase"] == json!("hot") {
            break;
        }
        if Instant::now() > end {
            for i in 0..3 {
                let l = std::fs::read_to_string(c.dir.join(format!("n{i}.log"))).unwrap_or_default();
                eprintln!("== n{i}\n{}", l.lines().rev().take(8).collect::<Vec<_>>().join("\n"));
            }
            panic!("no rollover: {r}");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    for n in 0..3 {
        let r = c.call(n, "PUT", "/ilm/_doc/x", r#"{"n":0}"#);
        assert_eq!(r["_index"], json!("ilm-000002"), "{r}");
        let s = c.call(n, "GET", "/ilm-000001/_settings", "");
        assert_eq!(
            s["ilm-000001"]["settings"]["index"]["lifecycle"]["indexing_complete"],
            json!("true"),
            "{s}"
        );
    }
}

/// A transform goes on when the node that runs it is killed, in the middle of a pass and afterwards, and what it wrote is
/// what one that was left alone writes. Every node starts, stops and shows it.
#[test]
fn a_transform_survives_the_node_that_runs_it() {
    let mut c = Cluster::start("transform");
    let def = r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"mappings":{"properties":{"k":{"type":"keyword"},"v":{"type":"long"},"at":{"type":"date"}}}}"#;
    c.call(0, "PUT", "/src", def);
    c.call(0, "GET", "/_cluster/health?wait_for_status=green&timeout=30s", "");
    let now = || {
        let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        t.expect("a clock").as_millis() as u64
    };
    let bulk = |from: usize, at: u64| -> String {
        (from..from + 600)
            .map(|i| {
                let d = json!({"k": format!("k{}", i % 200), "v": i, "at": at});
                format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{d}\n")
            })
            .collect()
    };
    let r = c.call(1, "POST", "/src/_bulk?refresh=true", &bulk(0, now() - 1000));
    assert_eq!(r["errors"], json!(false), "{r}");
    let def = |dest: &str, slow: bool| {
        let mut d = json!({
            "source": {"index": "src"}, "dest": {"index": dest}, "frequency": "1s",
            "sync": {"time": {"field": "at", "delay": "0s"}},
            "pivot": {"group_by": {"k": {"terms": {"field": "k"}}}, "aggregations": {"v": {"sum": {"field": "v"}}}}
        });
        if slow {
            d["settings"] = json!({"max_page_search_size": 10, "docs_per_second": 150});
        }
        d.to_string()
    };
    c.call(2, "PUT", "/_transform/t", &def("out", true));
    c.call(1, "POST", "/_transform/t/_start", "");
    let stats = |c: &Cluster, node: usize| {
        let r = c.try_call(node, "GET", "/_transform/t/_stats", "");
        r.map_or(J::Null, |r| r.1["transforms"][0].clone())
    };
    let end = Instant::now() + Duration::from_secs(90);
    let node = loop {
        let s = stats(&c, 0);
        let n = s["node"]["name"]
            .as_str()
            .and_then(|n| n.strip_prefix('n')?.parse::<usize>().ok());
        if let Some(n) = n.filter(|_| s["state"] == "indexing") {
            break n;
        }
        assert!(Instant::now() < end, "it does not run: {s}");
        std::thread::sleep(Duration::from_millis(50));
    };
    std::thread::sleep(Duration::from_millis(700));
    c.nodes[node].kill().expect("kill");
    c.nodes[node].wait().expect("wait");
    let other = (node + 1) % 3;
    let reaches = |c: &Cluster, ask: usize, checkpoint: u64| {
        let end = Instant::now() + Duration::from_secs(90);
        loop {
            let s = stats(c, ask);
            if s["checkpointing"]["last"]["checkpoint"].as_u64() >= Some(checkpoint) {
                break;
            }
            assert_ne!(s["state"], "failed", "{s}");
            assert!(Instant::now() < end, "no checkpoint {checkpoint}: {s}");
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    reaches(&c, other, 1);
    c.nodes[node] = c.spawn(node);
    let all = "/_cluster/health?wait_for_status=green&wait_for_nodes=3&timeout=60s";
    c.call(other, "GET", all, "");
    // (between two passes: the node that has it then goes, too, and another one does the next)
    let end = Instant::now() + Duration::from_secs(60);
    let second = loop {
        let s = stats(&c, other);
        if let Some(n) = s["node"]["name"]
            .as_str()
            .and_then(|n| n.strip_prefix('n')?.parse::<usize>().ok())
        {
            break n;
        }
        assert!(Instant::now() < end, "nobody has it: {s}");
        std::thread::sleep(Duration::from_millis(50));
    };
    c.nodes[second].kill().expect("kill");
    c.nodes[second].wait().expect("wait");
    let stays = (second + 1) % 3;
    // (some of them wait for a new primary: a pass that began before the last is written would miss it, `delay` being none)
    let r = c.call(stays, "POST", "/src/_bulk?refresh=true", &bulk(600, now() + 15_000));
    assert_eq!(r["errors"], json!(false), "{r}");
    reaches(&c, stays, 2);
    c.nodes[second] = c.spawn(second);
    c.call(
        stays,
        "GET",
        "/_cluster/health?wait_for_status=green&wait_for_nodes=3&timeout=30s",
        "",
    );
    let end = Instant::now() + Duration::from_secs(90);
    while c
        .try_call(second, "GET", "/_transform/t/_stats", "")
        .is_none_or(|r| r.0 != 200)
    {
        assert!(Instant::now() < end, "the second node does not come back");
        std::thread::sleep(Duration::from_millis(100));
    }
    c.call(other, "POST", "/_transform/t/_stop?wait_for_completion=true", "");
    for n in 0..3 {
        let r = c.call(n, "GET", "/_transform/t/_stats", "");
        assert_eq!(r["transforms"][0]["state"], "stopped", "{r}");
    }
    c.call(other, "PUT", "/_transform/whole", &def("whole", false));
    c.call(other, "POST", "/_transform/whole/_start", "");
    while c.call(other, "GET", "/_transform/whole/_stats", "")["transforms"][0]["checkpointing"]["last"]["checkpoint"]
        != 1
    {
        assert!(Instant::now() < end, "the second one does not end");
        std::thread::sleep(Duration::from_millis(100));
    }
    let docs = |index: &str| -> Vec<(String, J)> {
        c.call(other, "POST", &format!("/{index}/_refresh"), "");
        let r = c.call(other, "GET", &format!("/{index}/_search?size=1000"), "");
        let mut all: Vec<_> = hits(&r).map(|h| (h["_id"].to_string(), h["_source"].clone())).collect();
        all.sort_by(|a, b| a.0.cmp(&b.0));
        all
    };
    let whole = docs("whole");
    assert_eq!(whole.len(), 200);
    assert_eq!(docs("out"), whole);
}

/// Each time of a policy has one snapshot, whichever node leads as it comes and whoever is killed meanwhile; and the
/// retention leaves what it did not make.
#[test]
fn a_snapshot_policy_runs_once_whoever_leads() {
    let mut c = Cluster::start("slm");
    c.call(
        0,
        "PUT",
        "/src",
        r#"{"settings":{"number_of_shards":2,"number_of_replicas":1}}"#,
    );
    c.call(0, "GET", "/_cluster/health?wait_for_status=green&timeout=30s", "");
    c.call(1, "POST", "/src/_doc?refresh=true", r#"{"a":1}"#);
    let def = json!({"type": "fs", "settings": {"location": c.dir.join("repo")}});
    c.call(0, "PUT", "/_snapshot/r", &def.to_string());
    let hand = r#"{"indices":"src","metadata":{"policy":"p"}}"#;
    c.call(1, "PUT", "/_snapshot/r/mine?wait_for_completion=true", hand);
    let least = r#"{"persistent":{"slm.minimum_interval":"1s","slm.retention_schedule":""}}"#;
    c.call(0, "PUT", "/_cluster/settings", least);
    // (every node asks for the same policy to be there, and it is one)
    let p = |schedule: &str, retention: J| {
        json!({"name": "s", "schedule": schedule, "repository": "r", "config": {"indices": "src"}, "retention": retention})
            .to_string()
    };
    c.call(2, "PUT", "/_slm/policy/p", &p("0/4 * * * * ?", json!({})));
    let shown = |c: &Cluster, node: usize| c.try_call(node, "GET", "/_slm/policy/p", "").map(|r| r.1["p"].clone());
    let taken = |c: &Cluster, node: usize| {
        let p = shown(c, node).unwrap_or(J::Null);
        p["stats"]["snapshots_taken"].as_u64().unwrap_or(0)
    };
    let wait_taken = |c: &Cluster, node: usize, n: u64| {
        let end = Instant::now() + Duration::from_secs(90);
        while taken(c, node) < n {
            assert!(Instant::now() < end, "not {n} snapshots: {:?}", shown(c, node));
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    wait_taken(&c, 0, 2);
    let uuids = |c: &Cluster| [0, 1, 2].map(|n| c.call(n, "GET", "/", "")["cluster_uuid"].to_string());
    let of_cluster = uuids(&c);
    assert!(
        of_cluster[0].len() > 20 && of_cluster.iter().all(|u| *u == of_cluster[0]),
        "{of_cluster:?}"
    );
    for _ in 0..2 {
        let alive = (0..3).find(|n| c.try_call(*n, "GET", "/_cluster/state/master_node", "").is_some());
        let s = c.call(alive.expect("a node"), "GET", "/_cluster/state/master_node", "");
        let leads = s["master_node"]
            .as_str()
            .and_then(|n| n.strip_prefix('n')?.parse::<usize>().ok());
        let leads = leads.expect("a master");
        c.nodes[leads].kill().expect("kill");
        c.nodes[leads].wait().expect("wait");
        let other = (leads + 1) % 3;
        let before = taken(&c, other);
        wait_taken(&c, other, before + 2);
        // (a master that is away is of the version it had)
        c.call(other, "PUT", "/_slm/policy/later", &p("0 0 1 1 1 ? 2090", json!({})));
        c.call(other, "DELETE", "/_slm/policy/later", "");
        c.nodes[leads] = c.spawn(leads);
        let all = "/_cluster/health?wait_for_status=green&wait_for_nodes=3&timeout=60s";
        c.call(other, "GET", all, "");
    }
    assert_eq!(uuids(&c), of_cluster, "a cluster keeps its id");
    c.call(
        0,
        "PUT",
        "/_slm/policy/p",
        &p("0 0 1 1 1 ? 2090", json!({"max_count": 1})),
    );
    let end = Instant::now() + Duration::from_secs(60);
    while !shown(&c, 1).is_some_and(|p| p["version"] == 2 && p["in_progress"].is_null()) {
        assert!(Instant::now() < end, "a run has no end: {:?}", shown(&c, 1));
        std::thread::sleep(Duration::from_millis(100));
    }
    let list = |c: &Cluster, node: usize| -> Vec<(String, u64)> {
        let all = c.call(node, "GET", "/_snapshot/r/_all", "");
        let all = all["snapshots"].as_array().expect("a list").iter();
        all.map(|s| {
            (
                s["snapshot"].to_string(),
                s["start_time_in_millis"].as_u64().unwrap_or(0),
            )
        })
        .collect()
    };
    // one for each of its times: none of them has two
    let mut times: Vec<u64> = list(&c, 2).iter().filter(|s| s.0 != "\"mine\"").map(|s| s.1).collect();
    times.sort();
    let mut last = 0;
    for t in &times {
        // (one may begin a moment after the next time has come)
        let late = t % 4000 < 1000 && t / 4000 - 1 > last;
        let of = t / 4000 - u64::from(late);
        assert!(of > last, "{times:?}");
        last = of;
    }
    assert!(times.len() >= 6, "{times:?}");
    // the retention, asked of any node
    c.call(1, "POST", "/_slm/_execute_retention", "");
    let end = Instant::now() + Duration::from_secs(60);
    while list(&c, 0).len() != 2 {
        assert!(Instant::now() < end, "{:?}", list(&c, 0));
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(list(&c, 0).iter().any(|s| s.0 == "\"mine\""));
    assert!(list(&c, 0).iter().any(|s| Some(&s.1) == times.last()));
}

/// A request that one node works on is listed, slowed down and cancelled through every other.
#[test]
fn a_task_is_cancelled_through_any_node() {
    let c = Cluster::start("cancel");
    let lines: String = (0..200)
        .map(|i| format!("{{\"index\":{{\"_index\":\"a\",\"_id\":\"{i}\"}}}}\n{{\"k\":{i}}}\n"))
        .collect();
    c.call(0, "POST", "/_bulk?refresh=true", &lines);
    let body = r#"{"source":{"index":"a","size":10},"dest":{"index":"b"}}"#;
    let begin = |node: usize| {
        let path = "/_reindex?wait_for_completion=false&requests_per_second=0.1";
        c.call(node, "POST", path, body)["task"]
            .as_str()
            .expect("a task")
            .to_string()
    };
    for node in 0..3 {
        let (id, next) = (begin(node), (node + 1) % 3);
        let of = id.split_once(':').expect("an id").0.to_string();
        let r = c.call(
            next,
            "POST",
            &format!("/_reindex/{id}/_rethrottle?requests_per_second=0.2"),
            "",
        );
        let shown = &r["nodes"][&of]["tasks"][&id];
        assert_eq!(shown["status"]["requests_per_second"], json!(0.2), "{r}");
        let path = match node {
            0 => format!("/_tasks/{id}/_cancel?wait_for_completion=true"),
            1 => "/_tasks/_cancel?actions=*reindex&wait_for_completion=true".to_string(),
            _ => format!("/_tasks/_cancel?nodes={of}&wait_for_completion=true"),
        };
        let r = c.call(next, "POST", &path, "");
        assert_eq!(r["nodes"][&of]["tasks"][&id]["cancelled"], true, "{r}");
        let r = c.call((node + 2) % 3, "GET", &format!("/_tasks/{id}"), "");
        assert_eq!(
            (&r["completed"], &r["response"]["canceled"]),
            (&json!(true), &json!("by user request")),
            "{r}"
        );
        let r = c.call(next, "POST", &format!("/_tasks/{id}/_cancel"), "");
        assert_eq!(
            r["node_failures"][0]["caused_by"]["reason"],
            format!("task [{id}] is not found"),
            "{r}"
        );
    }
    // all at once, wherever they are
    let ids: Vec<String> = (0..3).map(begin).collect();
    let r = c.call(
        1,
        "POST",
        "/_tasks/_cancel?actions=indices:data/write/*&group_by=parents&wait_for_completion=true",
        "",
    );
    assert_eq!(r["tasks"].as_object().expect("tasks").len(), 3, "{r}");
    for id in ids {
        assert_eq!(c.call(0, "GET", &format!("/_tasks/{id}"), "")["completed"], true);
    }
}

/// A query of ES|QL and a `_reindex` that one node works on are seen and ended through every other.
#[test]
fn a_query_at_work_is_stopped_through_any_node() {
    let c = Cluster::start("stopquery");
    c.call(
        0,
        "PUT",
        "/q",
        r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"mappings":{"properties":{"n":{"type":"long"}}}}"#,
    );
    let lines: String = (0..2000)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    c.call(0, "POST", "/q/_bulk?refresh=true", &lines);
    let ten = "[1,2,3,4,5,6,7,8,9,10]";
    let query = format!(
        "FROM q | EVAL a={ten}, b={ten}, c={ten}, d={ten} | MV_EXPAND a | MV_EXPAND b | MV_EXPAND c | MV_EXPAND d \
         | STATS n = COUNT(a)"
    );
    let asked = json!({"query": query, "wait_for_completion_timeout": "1ms", "keep_alive": "5m"}).to_string();
    for node in 0..3 {
        let (next, last) = ((node + 1) % 3, (node + 2) % 3);
        let id = c.call(node, "POST", "/_query/async", &asked)["id"]
            .as_str()
            .expect("an id")
            .to_string();
        let all = c.call(next, "GET", "/_query/queries", "");
        assert_eq!(all["queries"][&id]["query"], query, "{all}");
        let one = c.call(last, "GET", &format!("/_query/queries/{id}"), "");
        assert_eq!(one["query"], query, "{one}");
        let end = c.call(next, "POST", &format!("/_query/async/{id}/stop"), "");
        assert_eq!(
            (&end["is_running"], &end["is_partial"]),
            (&json!(false), &json!(true)),
            "{end}"
        );
        assert!(end["values"][0][0].as_u64() < Some(20_000_000), "{end}");
        let all = c.call(last, "GET", "/_query/queries", "");
        assert!(all["queries"].get(&id).is_none(), "{all}");
        // (the answer is kept where it was made)
        assert_eq!(c.call(last, "GET", &format!("/_query/async/{id}"), ""), end);
    }
    let body = r#"{"source":{"index":"q","size":10},"dest":{"index":"copy"}}"#;
    let path = "/_reindex?wait_for_completion=false&requests_per_second=0.1";
    let id = c.call(0, "POST", path, body)["task"]
        .as_str()
        .expect("a task")
        .to_string();
    let all = c.call(1, "GET", "/_reindex", "");
    assert!(
        all["reindex"]
            .as_array()
            .is_some_and(|a| a.iter().any(|t| t["id"] == id)),
        "{all}"
    );
    let end = c.call(2, "POST", &format!("/_reindex/{id}/_cancel"), "");
    assert_eq!(
        (&end["completed"], &end["cancelled"]),
        (&json!(true), &json!(true)),
        "{end}"
    );
}

/// The health report says of every node what the cluster is like, with a node less and without a master.
#[test]
fn the_health_report_follows_the_nodes() {
    let mut c = Cluster::start("healthrep");
    c.call(
        0,
        "PUT",
        "/i",
        r#"{"settings":{"number_of_shards":2,"number_of_replicas":2}}"#,
    );
    c.call(0, "GET", "/_cluster/health?wait_for_status=green&timeout=30s", "");
    for n in 0..3 {
        let r = c.call(n, "GET", "/_health_report", "");
        let i = &r["indicators"];
        for name in [
            "master_is_stable",
            "shards_availability",
            "shards_capacity",
            "ilm",
            "slm",
        ] {
            assert_eq!(i[name]["status"], "green", "{r}");
        }
        assert_eq!(i["shards_availability"]["details"]["started_replicas"], 4, "{r}");
        assert_eq!(
            i["shards_capacity"]["details"]["data"]["max_shards_in_cluster"], 3000,
            "{r}"
        );
        // (whatever the disk of this computer is like, all three tell of it)
        let d = i["disk"]["details"].as_object().expect("details");
        assert_eq!(d["nodes_with_unknown_disk_status"], 0, "{r}");
        assert_eq!(
            d.iter()
                .filter(|(k, _)| k.starts_with("nodes_"))
                .filter_map(|(_, v)| v.as_u64())
                .sum::<u64>(),
            3,
            "{r}"
        );
        let leads = c.call(n, "GET", "/_cluster/state/master_node", "")["master_node"].clone();
        assert_eq!(
            i["master_is_stable"]["details"]["current_master"]["node_id"], leads,
            "{r}"
        );
    }
    c.nodes[2].kill().expect("kill");
    c.nodes[2].wait().expect("wait");
    let until = |c: &Cluster, what: &str, f: &dyn Fn(&J) -> bool| {
        let end = Instant::now() + Duration::from_secs(90);
        loop {
            let r = c.try_call(0, "GET", "/_health_report", "").map_or(J::Null, |r| r.1);
            if f(&r["indicators"]) {
                return r;
            }
            assert!(Instant::now() < end, "{what}: {r}");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    let r = until(&c, "a node less", &|i| {
        i["master_is_stable"]["status"] == "green" && i["shards_availability"]["details"]["unassigned_replicas"] == 2
    });
    let shards = &r["indicators"]["shards_availability"];
    assert_eq!(
        (&r["indicators"]["disk"]["status"], &shards["status"]).1,
        "yellow",
        "{r}"
    );
    let id = shards["diagnosis"][0]["id"].as_str().unwrap_or("");
    assert!(id.ends_with("tier:data_content"), "{r}");
    c.nodes[1].kill().expect("kill");
    c.nodes[1].wait().expect("wait");
    let r = until(&c, "no master", &|i| i["master_is_stable"]["status"] == "red");
    assert_eq!(r["status"], "red");
    assert_eq!(r["indicators"]["slm"]["status"], "unknown", "{r}");
    assert_eq!(
        r["indicators"]["slm"]["details"]["reasons"]["master_is_stable"], "red",
        "{r}"
    );
}

/// A step that somebody asks for runs at once, whichever node was asked, and not when the policies are next looked at
/// (after ten minutes by default).
#[test]
fn a_lifecycle_step_that_is_asked_for_runs_at_once_in_a_cluster() {
    let c = Cluster::start("ilmask");
    let policy = r#"{"policy":{"phases":{"hot":{"actions":{}},"warm":{"min_age":"1d","actions":{"readonly":{}}}}}}"#;
    c.call(0, "PUT", "/_ilm/policy/p", policy);
    let until = |what: &str, index: &str, done: &dyn Fn(&J) -> bool| {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let r = c.call(0, "GET", &format!("/{index}/_ilm/explain"), "");
            if done(&r["indices"][index]) {
                break;
            }
            assert!(Instant::now() < end, "{what}: {r}");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    // (one of the nodes runs the policies: at least two of these are asked on another)
    for n in 0..3 {
        let index = format!("i{n}");
        let body = r#"{"settings":{"number_of_replicas":0,"index.lifecycle.name":"p"}}"#;
        c.call(n, "PUT", &format!("/{index}"), body);
        until("the first look", &index, &|e| {
            e["phase"] == json!("hot") && e["action"] == json!("complete")
        });
        let to =
            r#"{"current_step":{"phase":"hot","action":"complete","name":"complete"},"next_step":{"phase":"warm"}}"#;
        c.call(n, "POST", &format!("/_ilm/move/{index}"), to);
        until("the step asked for", &index, &|e| {
            e["phase"] == json!("warm") && e["action"] == json!("complete")
        });
    }
}

/// `DELETE /_all` takes the indices from the cluster, not from the node that was asked.
#[test]
fn deleting_all_indices_deletes_them_on_every_node() {
    let c = Cluster::start("delall");
    for i in ["d1", "d2"] {
        c.call(0, "PUT", &format!("/{i}"), r#"{"settings":{"number_of_replicas":0}}"#);
    }
    c.call(1, "DELETE", "/_all", "");
    // (the other nodes read the new state a moment later)
    let end = Instant::now() + Duration::from_secs(30);
    for n in 0..3 {
        for i in ["d1", "d2"] {
            while c.try_call(n, "GET", &format!("/{i}"), "").expect("an answer").0 != 404 {
                assert!(Instant::now() < end, "{i} is still on {n}");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
    // (none is left: nothing to do, as with a wildcard)
    c.call(2, "DELETE", "/_all", "");
}

/// Parents and children found through each other, with their inner hits, asked of every node.
#[test]
fn join_queries_give_inner_hits_on_every_node() {
    let c = Cluster::start("join");
    c.call(
        0,
        "PUT",
        "/j",
        r#"{"settings":{"number_of_shards":3,"number_of_replicas":0},"mappings":{"properties":{"rel":{"type":"join","relations":{"q":"a"}},"t":{"type":"keyword"}}}}"#,
    );
    let mut docs = String::new();
    for p in 1..=3 {
        docs += &format!("{{\"index\":{{\"_id\":\"q{p}\"}}}}\n{{\"rel\":\"q\",\"t\":\"q{p}\"}}\n");
        for a in 1..=p {
            docs += &format!(
                "{{\"index\":{{\"_id\":\"a{p}{a}\",\"routing\":\"q{p}\"}}}}\n{{\"rel\":{{\"name\":\"a\",\"parent\":\"q{p}\"}},\"t\":\"x\"}}\n"
            );
        }
    }
    let r = c.call(1, "POST", "/j/_bulk?refresh=true", &docs);
    assert_eq!(r["errors"], json!(false), "{r}");
    for n in 0..3 {
        let r = c.call(
            n,
            "POST",
            "/j/_search",
            r#"{"query":{"has_child":{"type":"a","query":{"term":{"t":"x"}},"inner_hits":{}}},"sort":["_doc"]}"#,
        );
        let mut got: Vec<(String, u64)> = hits(&r)
            .map(|h| {
                (
                    h["_id"].as_str().unwrap_or_default().to_string(),
                    h["inner_hits"]["a"]["hits"]["total"]["value"].as_u64().unwrap_or(0),
                )
            })
            .collect();
        got.sort();
        assert_eq!(got, [("q1".into(), 1), ("q2".into(), 2), ("q3".into(), 3)], "{r}");
        let r = c.call(
            n,
            "POST",
            "/j/_search",
            r#"{"query":{"has_parent":{"parent_type":"q","query":{"term":{"t":"q2"}},"inner_hits":{}}}}"#,
        );
        assert_eq!(r["hits"]["total"]["value"], json!(2), "{r}");
        for h in hits(&r) {
            assert_eq!(h["inner_hits"]["q"]["hits"]["hits"][0]["_id"], json!("q2"), "{r}");
        }
    }
}

/// What asks for more than one step through the cluster state, or for documents of other nodes.
#[test]
fn joined_buckets_sources_settings_and_rollovers_of_a_cluster() {
    let c = Cluster::start("steps");
    // aggregations of joined documents, on shards of all nodes
    let map = r#"{"settings":{"number_of_shards":3},"mappings":{"properties":{"k":{"type":"keyword"},
        "j":{"type":"join","relations":{"p":"c"}},"n":{"type":"long"}}}}"#;
    c.call(0, "PUT", "/fam", map);
    let mut docs = String::new();
    for p in 0..30 {
        docs += &format!("{{\"index\":{{\"_id\":\"p{p}\"}}}}\n{{\"j\":\"p\",\"k\":\"b{p:02}\"}}\n");
        for i in 0..p % 3 {
            docs += &format!(
                "{{\"index\":{{\"_id\":\"c{p}-{i}\",\"routing\":\"p{p}\"}}}}\n{{\"j\":{{\"name\":\"c\",\"parent\":\"p{p}\"}},\"n\":{p}}}\n"
            );
        }
    }
    let r = c.call(1, "POST", "/fam/_bulk?refresh=true", &docs);
    assert_eq!(r["errors"], json!(false), "{r}");
    let q = r#"{"size":0,"aggs":{"k":{"terms":{"field":"k","size":100,"order":{"_key":"asc"}},"aggs":{
        "c":{"children":{"type":"c"},"aggs":{"s":{"sum":{"field":"n"}}}}}}}}"#;
    for n in 0..3 {
        let r = c.call(n, "POST", "/fam/_search", q);
        let buckets = r["aggregations"]["k"]["buckets"].as_array().expect("buckets");
        assert_eq!(buckets.len(), 30, "{r}");
        for (p, b) in buckets.iter().enumerate() {
            let want = json!({"doc_count": p % 3, "s": {"value": (p % 3 * p) as f64}});
            assert_eq!(b["c"], want, "{p}");
        }
    }

    c.call(0, "PUT", "/doc/_doc/1?refresh=true", r#"{"a":{"b":1,"c":2}}"#);
    c.call(1, "PUT", "/doc/_settings", r#"{"index.max_result_window":55}"#);
    let new = r#"{"index":{"max_result_window":77,"refresh_interval":"7s","number_of_replicas":0}}"#;
    c.call(2, "PUT", "/doc,fam/_settings?preserve_existing=true", new);
    for n in 0..3 {
        let r = c.call(n, "GET", "/doc/_source/1?_source_excludes=a.c", "");
        assert_eq!(r, json!({"a": {"b": 1}}));
        let r = c.call(n, "GET", "/doc,fam/_settings", "");
        for (i, window) in [("doc", "55"), ("fam", "77")] {
            let s = &r[i]["settings"]["index"];
            assert_eq!(s["max_result_window"], json!(window), "{r}");
            assert_eq!(s["refresh_interval"], json!("7s"), "{r}");
            assert_eq!(s["number_of_replicas"], json!("1"), "{r}");
        }
    }

    // rollovers of the same alias through all nodes at once are done one after another
    c.call(0, "PUT", "/r-000001", r#"{"aliases":{"r":{"is_write_index":true}}}"#);
    let c = std::sync::Arc::new(c);
    let clients: Vec<_> = (0..6)
        .map(|i| {
            let c = c.clone();
            rdb_common::thread::spawn(move || c.call(i % 3, "POST", &format!("/r/_rollover/own-{i}0"), "{}"))
        })
        .collect();
    for t in clients {
        let r = t.join().expect("a rollover");
        assert_eq!(r["rolled_over"], json!(true), "{r}");
    }
    let r = c.call(0, "GET", "/_alias/r", "");
    let all = r.as_object().expect("indices");
    let writes = |i: &&J| i["aliases"]["r"]["is_write_index"] == json!(true);
    assert_eq!((all.len(), all.values().filter(writes).count()), (7, 1), "{r}");
}

/// Search contexts pinned on each node, from /_prometheus/metrics.
fn search_contexts(c: &Cluster, node: usize) -> u64 {
    let body = ureq::get(&format!("http://127.0.0.1:{}/_prometheus/metrics", c.ports[node]))
        .call()
        .expect("the metrics")
        .into_string()
        .expect("text");
    let value = body
        .lines()
        .find(|l| l.contains("node_search_contexts") && !l.starts_with('#'))
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse::<f64>().ok());
    value.unwrap_or_else(|| panic!("no number of search contexts in {body}")) as u64
}

#[test]
fn finished_searches_release_their_contexts_on_every_node() {
    let c = Cluster::start("ctx");
    c.filtered("cx");
    for n in 0..3 {
        for body in [
            r#"{"query":{"term":{"k":"x"}}}"#,
            r#"{"size":0,"aggs":{"k":{"terms":{"field":"k"}}}}"#,
            r#"{"size":1,"sort":["_doc"]}"#,
        ] {
            for _ in 0..20 {
                c.call(n, "POST", "/cx/_search", body);
            }
        }
    }
    // the remote releases are sent off the request path
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        let left: Vec<u64> = (0..3).map(|n| search_contexts(&c, n)).collect();
        if left.iter().all(|&x| x == 0) {
            break;
        }
        assert!(Instant::now() < end, "search contexts left pinned: {left:?}");
        std::thread::sleep(Duration::from_millis(100));
    }
    // a scroll keeps its own contexts
    let r = c.call(0, "POST", "/cx/_search?scroll=1m&size=2", "{}");
    assert!(r["_scroll_id"].is_string(), "{r}");
    std::thread::sleep(Duration::from_millis(300));
    assert!((0..3).map(|n| search_contexts(&c, n)).sum::<u64>() > 0);
    let r = c.call(
        0,
        "POST",
        "/_search/scroll",
        &json!({"scroll":"1m","scroll_id":r["_scroll_id"]}).to_string(),
    );
    assert_eq!(r["hits"]["hits"].as_array().map(|a| a.len()), Some(2), "{r}");
}

/// Connections to kv that are kept, one to each port, as clients keep theirs: one for every command would take all
/// the ports of the machine within seconds.
#[derive(Default)]
struct Kept(BTreeMap<u16, std::io::BufReader<std::net::TcpStream>>);

impl Kept {
    /// The answer to a command. After an error the next one gets a new connection.
    fn ask(&mut self, port: u16, args: &[&str]) -> Result<String, String> {
        let mut r = match self.0.remove(&port) {
            Some(r) => r,
            None => {
                let s = std::net::TcpStream::connect(("127.0.0.1", port)).map_err(|e| e.to_string())?;
                s.set_read_timeout(Some(Duration::from_secs(10)))
                    .map_err(|e| e.to_string())?;
                std::io::BufReader::new(s)
            }
        };
        let answer = Kept::answer(&mut r, args)?;
        self.0.insert(port, r);
        Ok(answer)
    }

    fn answer(r: &mut std::io::BufReader<std::net::TcpStream>, args: &[&str]) -> Result<String, String> {
        use std::io::{BufRead, Write};
        let mut b = format!("*{}\r\n", args.len());
        for a in args {
            b.push_str(&format!("${}\r\n{a}\r\n", a.len()));
        }
        r.get_mut().write_all(b.as_bytes()).map_err(|e| e.to_string())?;
        let mut line = String::new();
        if r.read_line(&mut line).map_err(|e| e.to_string())? == 0 {
            return Err("the connection closed".into());
        }
        if let Some(n) = line.strip_prefix('$').and_then(|n| n.trim().parse::<i64>().ok()) {
            if n < 0 {
                return Ok("(nil)".into());
            }
            let mut v = String::new();
            r.read_line(&mut v).map_err(|e| e.to_string())?;
            return Ok(v.trim_end().to_string());
        }
        Ok(line.trim_end().to_string())
    }

    /// [`Kept::ask`], at the node that a `MOVED` names.
    fn routed(&mut self, port: u16, args: &[&str]) -> Result<String, String> {
        let r = self.ask(port, args)?;
        match r.strip_prefix("-MOVED ") {
            Some(m) => {
                let p = m
                    .rsplit(':')
                    .next()
                    .and_then(|p| p.trim().parse::<u16>().ok())
                    .ok_or("a bad MOVED")?;
                self.ask(p, args)
            }
            None => Ok(r),
        }
    }
}

/// One command over the Redis protocol; the reply as its first line, or the error.
fn redis(port: u16, args: &[&str]) -> Result<String, String> {
    Kept::default().ask(port, args)
}

fn kv_primary(c: &Cluster, alive: &[usize]) -> Option<usize> {
    alive.iter().copied().find(|&i| {
        redis(c.kv[i], &["INFO", "replication"]).is_ok_and(|_| true)
            && redis(c.kv[i], &["SET", "probe", "1"]).is_ok_and(|r| r == "+OK")
    })
}

fn wait_primary(c: &Cluster, alive: &[usize], what: &str) -> usize {
    let t0 = Instant::now();
    loop {
        if let Some(p) = kv_primary(c, alive) {
            return p;
        }
        if t0.elapsed() > Duration::from_secs(60) {
            for n in 0..c.kv.len() {
                let log = std::fs::read_to_string(c.dir.join(format!("n{n}.log"))).unwrap_or_default();
                let lines: Vec<&str> = log.lines().collect();
                eprintln!("--- n{n}\n{}", lines[lines.len().saturating_sub(40)..].join("\n"));
                eprintln!("{:?}", redis(c.kv[n], &["SET", "probe", "1"]));
            }
            panic!("no kv primary {what}");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// The primary once another node may take its place: one without replicas, as in its first moments, says that it goes on
/// alone, and is waited for.
fn followed_primary(c: &Cluster) -> usize {
    let p = wait_primary(c, &[0, 1, 2], "at the start");
    let state = || {
        let r = ureq::get(&format!("http://127.0.0.1:{}/_internal/state", c.ports[p]))
            .set("x-ryntar-cluster-auth", "a secret of this test only")
            .call()
            .expect("the state");
        serde_json::from_str::<J>(&r.into_string().unwrap()).unwrap()["meta"]["kv"]["primary"].clone()
    };
    let mut kept = Kept::default();
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let _ = kept.ask(c.kv[p], &["SET", "probe", "1"]);
        let has = kept.ask(c.kv[p], &["WAIT", "1", "1000"]);
        let said = state();
        if has.as_ref().is_ok_and(|n| n.starts_with(':') && n != ":0")
            && said["history"].is_string()
            && said["alone"].is_null()
        {
            return p;
        }
        assert!(Instant::now() < end, "no replica has the keys: {has:?} {said}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// What a writer was told: the values of its counter and the ids of its stream.
type Acked = (Vec<u64>, Vec<String>);

/// Writers of counters and stream entries, each with a log of what was acknowledged; they move to the node
/// that takes writes when theirs refuses or goes.
fn writers(kv: Vec<u16>, stop: std::sync::Arc<std::sync::atomic::AtomicBool>) -> Vec<std::thread::JoinHandle<Acked>> {
    (0..4)
        .map(|w| {
            let (kv, stop) = (kv.clone(), stop.clone());
            rdb_common::thread::spawn(move || {
                let (mut counted, mut ids, mut at) = (Vec::new(), Vec::new(), w % kv.len());
                let (mut i, mut kept) = (0u64, Kept::default());
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    i += 1;
                    let r = if i.is_multiple_of(2) {
                        kept.ask(kv[at], &["INCR", &format!("c{w}")])
                    } else {
                        kept.ask(kv[at], &["XADD", &format!("s{w}"), "*", "i", &i.to_string()])
                    };
                    match r {
                        Ok(r) if r.starts_with(':') => counted.push(r[1..].parse().expect("a number")),
                        Ok(r) if !r.starts_with('-') && r != "(nil)" => ids.push(r),
                        _ => {
                            at = (at + 1) % kv.len();
                            std::thread::sleep(Duration::from_millis(20));
                        }
                    }
                }
                (counted, ids)
            })
        })
        .collect()
}

/// Every acknowledged write is there. (There may be more: writes of which no answer came.)
fn check_writes(what: &str, port: u16, results: &[Acked]) {
    for (w, (counted, ids)) in results.iter().enumerate() {
        // (a value told twice: the first of the two increments was lost, and one without an answer stands in its place)
        for v in counted.windows(2) {
            assert!(v[0] < v[1], "{what}: writer {w} was told {} after {}", v[1], v[0]);
        }
        let n: u64 = redis(port, &["GET", &format!("c{w}")]).unwrap().parse().unwrap_or(0);
        let last = counted.last().copied().unwrap_or(0);
        assert!(n >= last, "{what}: writer {w} was told {last}, the counter is {n}");
        let kept: BTreeSet<String> = redis_strings(port, &["XRANGE", &format!("s{w}"), "-", "+"]);
        let gone: Vec<&String> = ids.iter().filter(|id| !kept.contains(*id)).collect();
        assert!(
            gone.is_empty(),
            "{what}: writer {w}: {} entries acknowledged, {} kept; gone: {gone:?}",
            ids.len(),
            kept.len()
        );
    }
}

/// All strings of the reply to a command, however deep.
fn redis_strings(port: u16, args: &[&str]) -> BTreeSet<String> {
    use std::io::{BufRead, BufReader, Read, Write};
    let s = std::net::TcpStream::connect(("127.0.0.1", port)).expect("a connection");
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let words: String = args.iter().map(|a| format!("${}\r\n{a}\r\n", a.len())).collect();
    (&s).write_all(format!("*{}\r\n{words}", args.len()).as_bytes())
        .unwrap();
    let mut r = BufReader::new(s);
    let (mut left, mut all) = (1, BTreeSet::new());
    while left > 0 {
        left -= 1;
        let mut line = String::new();
        r.read_line(&mut line).unwrap();
        let n = line[1..].trim_end().parse::<usize>();
        match line.as_bytes()[0] {
            b'*' => left += n.expect("a length"),
            b'$' => {
                let mut v = vec![0; n.expect("a length") + 2];
                r.read_exact(&mut v).unwrap();
                v.truncate(v.len() - 2);
                all.insert(String::from_utf8(v).unwrap());
            }
            _ => panic!("{args:?}: {line}"),
        }
    }
    all
}

#[test]
fn the_kv_module_fails_over_without_losing_acknowledged_writes() {
    let mut c = Cluster::start_with("kv", true);
    let p = followed_primary(&c);
    let shards = c.call(1, "GET", "/_kv/_shards", "");
    assert_eq!(
        shards["shards"][0]["nodes"].as_array().map(Vec::len),
        Some(3),
        "{shards}"
    );
    // the others are replicas
    for i in (0..3).filter(|&i| i != p) {
        let r = redis(c.kv[i], &["SET", "x", "1"]).unwrap();
        assert!(r.starts_with("-READONLY"), "{r}");
    }
    for i in 0..300 {
        assert_eq!(
            redis(c.kv[p], &["SET", &format!("k{i}"), &i.to_string()]).unwrap(),
            "+OK"
        );
    }
    // kill -9 of the primary under writes: in `always` a write is acknowledged once a replica has it
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = writers(c.kv.clone(), stop.clone());
    std::thread::sleep(Duration::from_secs(2));
    let _ = c.nodes[p].kill();
    let _ = c.nodes[p].wait();
    let rest: Vec<usize> = (0..3).filter(|&i| i != p).collect();
    let q = wait_primary(&c, &rest, "after the kill");
    std::thread::sleep(Duration::from_secs(2));
    // the killed node comes back as a replica of the new primary
    c.nodes[p] = c.spawn(p);
    std::thread::sleep(Duration::from_secs(3));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let results: Vec<Acked> = w.into_iter().map(|h| h.join().unwrap()).collect();
    assert!(
        results.iter().all(|r| !r.0.is_empty() && !r.1.is_empty()),
        "the writers wrote nothing"
    );
    check_writes("after the kill", c.kv[q], &results);
    for i in 0..300 {
        assert_eq!(redis(c.kv[q], &["GET", &format!("k{i}")]).unwrap(), i.to_string());
    }
    let t0 = Instant::now();
    assert_eq!(redis(c.kv[q], &["SET", "after", "y"]).unwrap(), "+OK");
    while (0..3).any(|i| redis(c.kv[i], &["GET", "after"]).unwrap_or_default() != "y") {
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "a replica does not follow the new primary"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let r = redis(c.kv[p], &["SET", "x", "1"]).unwrap();
    assert!(r.starts_with("-READONLY"), "the old primary takes writes: {r}");
    // every node killed at once and started again: the journals keep it all
    for n in &mut c.nodes {
        let _ = n.kill();
        let _ = n.wait();
    }
    c.nodes = (0..3).map(|i| c.spawn(i)).collect();
    let r = wait_primary(&c, &[0, 1, 2], "after a restart of all");
    check_writes("after a restart of all", c.kv[r], &results);
    assert_eq!(redis(c.kv[r], &["GET", "after"]).unwrap(), "y");
    // a node by itself cannot have another primary chosen, and says so
    let quorum = |c: &Cluster| redis(c.kv[0], &["SENTINEL", "CKQUORUM", "ryntar"]).unwrap();
    // (the nodes join again one after the other)
    let t0 = Instant::now();
    while !quorum(&c).starts_with("+OK 3 usable") {
        assert!(t0.elapsed() < Duration::from_secs(30), "{}", quorum(&c));
        std::thread::sleep(Duration::from_millis(200));
    }
    for n in &mut c.nodes[1..] {
        let _ = n.kill();
        let _ = n.wait();
    }
    let t0 = Instant::now();
    while !quorum(&c).starts_with("-NOQUORUM") {
        assert!(t0.elapsed() < Duration::from_secs(30), "{}", quorum(&c));
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A client that reaches an index only through a filtered alias neither changes the documents the filter hides, however
/// their routing is written, nor sees their words.
#[test]
fn a_filtered_alias_holds_for_routed_writes_and_suggestions() {
    let users = "root:admin:pw\npart:write=ax:pw\n";
    // (root:pw, then part:pw)
    let mut c = Cluster::start_users("aliasauth", users, "Basic cm9vdDpwdw==");
    assert_eq!(c.filtered("a"), "ax");
    // the hidden document is on the shard of its routing, not on that of its id
    for i in 0..12 {
        let doc = r#"{"k":"y","n":0,"t":"topsecret"}"#;
        c.call(0, "PUT", &format!("/a/_doc/r{i}?routing=7&refresh=true"), doc);
    }
    c.auth = Some("Basic cGFydDpwdw==");
    let mut tried = 0;
    for i in 0..12 {
        for routing in [r#""routing":7"#, r#""routing":"7""#] {
            let meta = format!(r#""_index":"ax","_id":"r{i}",{routing}"#);
            let body = format!("{{\"index\":{{{meta}}}}}\n{{\"k\":\"x\",\"n\":5}}\n{{\"delete\":{{{meta}}}}}\n");
            let (_, r) = c.try_call(i % 3, "POST", "/_bulk", &body).unwrap();
            for item in r["items"].as_array().expect("items") {
                let one = item.as_object().unwrap().values().next().unwrap();
                assert_eq!(one["status"], 403, "{r}");
                tried += 1;
            }
        }
    }
    assert_eq!(tried, 48);
    let old = "{\"delete\":{\"_index\":\"ax\",\"_id\":\"r0\",\"_routing\":\"7\"}}\n";
    assert_eq!(c.try_call(0, "POST", "/_bulk", old).unwrap().0, 400);
    let suggest = r#"{"suggest":{"s":{"text":"topsecre","term":{"field":"t"}}}}"#;
    let pit = c.call(1, "POST", "/ax/_pit?keep_alive=1m", "")["id"].clone();
    let on_pit = suggest.replacen('{', &format!("{{\"pit\":{{\"id\":{pit}}},"), 1);
    for n in 0..3 {
        for (path, body) in [("/ax/_search", suggest), ("/_search", suggest), ("/_search", &on_pit)] {
            let (status, r) = c.try_call(n, "POST", path, body).unwrap();
            assert_eq!(status, 403, "{path} {r}");
        }
        assert_eq!(c.call(n, "POST", "/ax/_search", "")["hits"]["total"]["value"], 6);
    }
    c.auth = Some("Basic cm9vdDpwdw==");
    let r = c.call(0, "POST", "/a/_search", suggest);
    assert_eq!(r["suggest"]["s"][0]["options"][0]["text"], "topsecret", "{r}");
}

/// What Kibana needs to sign a user in: privileges of applications, roles that name them and profiles are those of the
/// cluster, whichever node is asked.
#[test]
fn users_sign_in_to_an_application_on_every_node() {
    let users = "root:admin:pw\n";
    // (root:pw, then ann:secret1)
    const ROOT: &str = "Basic cm9vdDpwdw==";
    let mut c = Cluster::start_users("profiles", users, ROOT);
    let many: Vec<String> = (0..9000).map(|i| format!("\"ui:some/feature/{i}\"")).collect();
    let all = format!(
        r#"{{"kibana-.kibana":{{"all":{{"actions":["login:",{}]}}}}}}"#,
        many.join(",")
    );
    c.call(0, "PUT", "/_security/privilege", &all);
    let role = r#"{"applications":[{"application":"kibana-.kibana","privileges":["all"],"resources":["space:a"]}]}"#;
    c.call(1, "PUT", "/_security/role/r", role);
    c.call(
        2,
        "PUT",
        "/_security/user/ann",
        r#"{"password":"secret1","roles":["r"]}"#,
    );
    let sign = r#"{"grant_type":"password","username":"ann","password":"secret1"}"#;
    let uid = c.call(0, "POST", "/_security/profile/_activate", sign)["uid"].clone();
    let uid = uid.as_str().unwrap();
    for n in 0..3 {
        let data = format!(r#"{{"data":{{"kibana":{{"n{n}":{n}}}}}}}"#);
        c.call(n, "POST", &format!("/_security/profile/{uid}/_data"), &data);
        assert_eq!(c.call(n, "POST", "/_security/profile/_activate", sign)["uid"], uid);
    }
    let asked = r#"{"application":[{"application":"kibana-.kibana","privileges":["login:","ui:some/feature/8999","ui:x"],"resources":["space:a","space:b"]}]}"#;
    let t0 = Instant::now();
    for n in 0..3 {
        // (a node may be behind the others for a moment)
        loop {
            c.auth = Some(ROOT);
            let p = c.call(n, "GET", &format!("/_security/profile/{uid}?data=kibana"), "");
            c.auth = Some("Basic YW5uOnNlY3JldDE=");
            let (_, has) = c.try_call(n, "POST", "/_security/user/_has_privileges", asked).unwrap();
            let of = &has["application"]["kibana-.kibana"];
            let yes = serde_json::json!({"login:": true, "ui:some/feature/8999": true, "ui:x": false});
            let no = serde_json::json!({"login:": false, "ui:some/feature/8999": false, "ui:x": false});
            let data = serde_json::json!({"kibana": {"n0": 0, "n1": 1, "n2": 2}});
            if p["profiles"][0]["data"] == data && of["space:a"] == yes && of["space:b"] == no {
                break;
            }
            assert!(t0.elapsed() < Duration::from_secs(20), "{p} {has}");
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(c.try_call(n, "GET", "/_security/privilege", "").unwrap().0, 403);
    }
    c.auth = Some(ROOT);
    // (nor is anything of it in the state of the cluster that is shown)
    assert!(!c
        .call(1, "GET", "/_cluster/state", "")
        .to_string()
        .contains("security_"));
    // a point in time over no index is closed like any other
    let pit = c.call(1, "POST", "/none/_pit?keep_alive=1m&ignore_unavailable=true", "")["id"].clone();
    let closed = c.call(2, "DELETE", "/_pit", &format!(r#"{{"id":{pit}}}"#));
    assert_eq!(closed, serde_json::json!({"succeeded": true, "num_freed": 0}));
}

/// A token of a service account signs in on every node and on none once it is deleted; role mappings and roles that were
/// put many at once are the same everywhere, also after a node was killed.
#[test]
fn service_accounts_and_role_mappings_are_those_of_the_cluster() {
    const ROOT: &str = "Basic cm9vdDpwdw==";
    let mut c = Cluster::start_users("service", "root:admin:pw\n", ROOT);
    let until = |c: &Cluster, node: usize, path: &str, want: u16| {
        let t0 = Instant::now();
        loop {
            // (a node may be behind the others for a moment)
            let (status, r) = c.try_call(node, "GET", path, "").unwrap_or_default();
            if status == want {
                return r;
            }
            assert!(t0.elapsed() < Duration::from_secs(40), "{node} {path}: {status} {r}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    const TOKEN: &str = "/_security/service/elastic/fleet-server/credential/token/t";
    let made = c.call(0, "POST", TOKEN, "");
    let token: &'static str = format!("Bearer {}", made["token"]["value"].as_str().unwrap()).leak();
    // (of two nodes that make the same one, one does)
    assert_eq!(c.try_call(1, "POST", TOKEN, "").unwrap().0, 409);
    let roles: serde_json::Map<String, J> = (0..600)
        .map(|i| (format!("r{i}"), json!({"cluster": ["monitor"]})))
        .collect();
    let r = c.call(1, "POST", "/_security/role", &json!({"roles": roles}).to_string());
    assert_eq!(r["created"].as_array().map(Vec::len), Some(600), "{r}");
    let r = c.call(
        2,
        "POST",
        "/_security/role",
        r#"{"roles":{"r0":{"cluster":["monitor"]},"r1":{},"superuser":{}}}"#,
    );
    let of = [&r["noop"], &r["updated"], &r["errors"]["count"]];
    assert_eq!(of, [&json!(["r0"]), &json!(["r1"]), &json!(1)], "{r}");
    let mapping = r#"{"roles":["r0"],"enabled":true,"rules":{"field":{"username":"*"}}}"#;
    c.call(2, "PUT", "/_security/role_mapping/m", mapping);
    for n in 0..3 {
        c.auth = Some(ROOT);
        until(&c, n, "/_security/role/r599", 200);
        let m = until(&c, n, "/_security/role_mapping/m", 200);
        assert_eq!(m["m"]["rules"], json!({"field": {"username": "*"}}));
        let r = c.call(n, "POST", "/_security/role/r0/_clear_cache", "");
        assert_eq!(
            (&r["_nodes"]["total"], &r["_nodes"]["failed"]),
            (&json!(3), &json!(0)),
            "{r}"
        );
        c.auth = Some(token);
        let r = until(&c, n, "/_security/_authenticate", 200);
        assert_eq!(r["username"], "elastic/fleet-server");
        assert_eq!(c.try_call(n, "GET", "/_security/role", "").unwrap().0, 403);
    }
    c.nodes[1].kill().expect("kill");
    let _ = c.nodes[1].wait();
    c.nodes[1] = c.spawn(1);
    until(&c, 1, "/_security/_authenticate", 200);
    c.auth = Some(ROOT);
    until(&c, 1, "/_security/role_mapping/m", 200);
    let state = c.call(1, "GET", "/_cluster/state", "").to_string();
    assert!(!state.contains("security_"));
    assert_eq!(c.call(2, "DELETE", TOKEN, ""), json!({"found": true}));
    c.auth = Some(token);
    for n in 0..3 {
        until(&c, n, "/_security/_authenticate", 401);
    }
}

/// An API key made on one node is good on every other, and of no use on any once it is invalidated.
#[test]
fn api_keys_are_those_of_the_cluster() {
    let users = "root:admin:pw\n";
    const ROOT: &str = "Basic cm9vdDpwdw==";
    let mut c = Cluster::start_users("keys", users, ROOT);
    c.call(0, "PUT", "/a/_doc/1?refresh=true", r#"{"x":1}"#);
    c.call(0, "PUT", "/b/_doc/1?refresh=true", r#"{"x":1}"#);
    let body = r#"{"name":"k","role_descriptors":{"r":{"indices":[{"names":["a"],"privileges":["read"]}]}}}"#;
    let made = c.call(0, "POST", "/_security/api_key", body);
    let key: &'static str = format!("ApiKey {}", made["encoded"].as_str().unwrap()).leak();
    let until = |c: &Cluster, node: usize, path: &str, want: u16| {
        let t0 = Instant::now();
        loop {
            // (a node may be behind the others for a moment)
            let (status, r) = c.try_call(node, "GET", path, "").unwrap();
            if status == want {
                break;
            }
            assert!(t0.elapsed() < Duration::from_secs(20), "{node} {path}: {status} {r}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    c.auth = Some(key);
    for n in 0..3 {
        until(&c, n, "/a/_search", 200);
        assert_eq!(c.try_call(n, "GET", "/b/_search", "").unwrap().0, 403);
        assert_eq!(c.try_call(n, "PUT", "/a/_doc/2", "{}").unwrap().0, 403);
    }
    c.auth = Some(ROOT);
    // (what a client that types its answers asks for is answered by every node too)
    let aggs = r#"{"size":0,"aggs":{"x":{"terms":{"field":"x"},"aggs":{"m":{"max":{"field":"x"}}}}}}"#;
    for (n, path) in [(0, "/a/_search"), (1, "/a,b/_search"), (2, "/b/_search")] {
        let r = c.call(n, "POST", &format!("{path}?typed_keys=true"), aggs);
        assert_eq!(
            r["aggregations"]["lterms#x"]["buckets"][0]["max#m"]["value"], 1.0,
            "{r}"
        );
    }
    let r = c.call(2, "DELETE", "/_security/api_key", r#"{"name":"k"}"#);
    assert_eq!(r["invalidated_api_keys"], json!([made["id"]]));
    let state = c.call(1, "GET", "/_cluster/state", "").to_string();
    assert!(!state.contains("security_"));
    c.auth = Some(key);
    for n in 0..3 {
        until(&c, n, "/a/_search", 401);
    }
}

/// The nodes of a cluster whose clients have credentials follow each other all the same.
#[test]
fn kv_replicas_follow_where_clients_sign_in() {
    let users = "root:admin:pw\n";
    // (root:pw)
    let c = Cluster::start_users("kvauth", users, "Basic cm9vdDpwdw==");
    // one command as `root`: the answer of AUTH, then that of the command
    let signed = |i: usize, args: &[&str]| -> String {
        use std::io::{BufRead, BufReader, Write};
        let Ok(s) = std::net::TcpStream::connect(("127.0.0.1", c.kv[i])) else {
            return "no connection".into();
        };
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        for a in [&["AUTH", "root", "pw"][..], args] {
            let parts: String = a.iter().map(|a| format!("${}\r\n{a}\r\n", a.len())).collect();
            (&s).write_all(format!("*{}\r\n{parts}", a.len()).as_bytes()).unwrap();
        }
        let mut r = BufReader::new(&s).lines().map_while(Result::ok);
        assert_eq!(r.next().as_deref(), Some("+OK"));
        match r.next() {
            Some(l) if l.starts_with('$') && l != "$-1" => r.next().unwrap_or_default(),
            l => l.unwrap_or_default(),
        }
    };
    assert!(redis(c.kv[0], &["GET", "a"]).unwrap().starts_with("-NOAUTH"));
    let t0 = Instant::now();
    while !(0..3).any(|i| signed(i, &["SET", "a", "1"]) == "+OK") {
        assert!(t0.elapsed() < Duration::from_secs(60), "no kv primary");
        std::thread::sleep(Duration::from_millis(200));
    }
    while !(0..3).all(|i| signed(i, &["GET", "a"]) == "1") {
        assert!(t0.elapsed() < Duration::from_secs(60), "a replica does not follow");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A primary that is asked to end while its replicas lag comes back to its shard: they do not take it without the last
/// writes that were acknowledged.
#[cfg(unix)]
#[test]
fn a_kv_primary_that_leaves_ahead_of_its_replicas_is_waited_for() {
    let mut c = Cluster::start_kv("kvahead", true, &["--kv-appendfsync", "everysec"]);
    let p = wait_primary(&c, &[0, 1, 2], "at the start");
    let rest: Vec<usize> = (0..3).filter(|&i| i != p).collect();
    let t0 = Instant::now();
    while rest
        .iter()
        .any(|&i| redis(c.kv[i], &["GET", "probe"]).unwrap_or_default() != "1")
    {
        assert!(t0.elapsed() < Duration::from_secs(30), "the replicas do not follow");
        std::thread::sleep(Duration::from_millis(100));
    }
    // (a script holds the shards of a replica: it applies nothing until the script is killed)
    let busy: Vec<_> = rest
        .iter()
        .map(|&i| {
            let port = c.kv[i];
            rdb_common::thread::spawn(move || {
                let s = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
                let mut s = std::io::BufReader::new(s);
                Kept::answer(&mut s, &["EVAL_RO", "while true do end", "0"])
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(500));
    let large = "v".repeat(1 << 20);
    for i in 0..60 {
        assert_eq!(redis(c.kv[p], &["SET", &format!("l{i}"), &large]).unwrap(), "+OK");
    }
    assert_eq!(redis(c.kv[p], &["SET", "last", "yes"]).unwrap(), "+OK");
    let ok = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -TERM {}", c.nodes[p].id()))
        .status()
        .unwrap();
    assert!(ok.success());
    let _ = c.nodes[p].wait();
    for &i in &rest {
        assert_eq!(
            redis(c.kv[i], &["SCRIPT", "KILL"]).as_deref(),
            Ok("+OK"),
            "n{i} was not held"
        );
    }
    for b in busy {
        let said = b.join().unwrap().expect("an answer");
        assert!(said.starts_with('-') && said.contains("killed"), "{said}");
    }
    std::thread::sleep(Duration::from_secs(5));
    c.nodes[p] = c.spawn(p);
    let q = wait_primary(&c, &[0, 1, 2], "after the restart");
    let last = redis(c.kv[q], &["GET", "last"]).unwrap();
    if last != "yes" {
        for i in 0..3 {
            let log = std::fs::read_to_string(c.dir.join(format!("n{i}.log"))).unwrap_or_default();
            let kv: Vec<&str> = log.lines().filter(|l| l.contains("kv")).collect();
            eprintln!("--- n{i}\n{}", kv.join("\n"));
        }
    }
    assert_eq!(last, "yes", "n{p} led, n{q} leads");
}

/// In `always` a primary goes on when its only replica is gone. That one, back alone, lacks what was acknowledged
/// meanwhile: it does not take the place of the primary, which is waited for.
#[test]
fn a_kv_replica_that_is_behind_does_not_lead() {
    let mut c = Cluster::start_with("kvalone", true);
    // (the third node is there for the majority of the masters)
    c.nodes[2].kill().unwrap();
    let _ = c.nodes[2].wait();
    let without = c.kv.split_off(2);
    c.nodes[2] = c.spawn(2);
    let p = wait_primary(&c, &[0, 1], "with two kv nodes");
    let q = 1 - p;
    let t0 = Instant::now();
    while redis(c.kv[q], &["GET", "probe"]).unwrap_or_default() != "1" {
        assert!(t0.elapsed() < Duration::from_secs(30), "the replica does not follow");
        std::thread::sleep(Duration::from_millis(100));
    }
    // (the history of the primary gets into the state)
    std::thread::sleep(Duration::from_secs(4));
    c.nodes[q].kill().unwrap();
    let _ = c.nodes[q].wait();
    let mut done = 0;
    let t0 = Instant::now();
    while done < 50 {
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "the primary does not go on alone"
        );
        let r = redis(c.kv[p], &["SET", &format!("alone{done}"), "1"]);
        done += usize::from(r.as_deref() == Ok("+OK"));
    }
    c.nodes[p].kill().unwrap();
    let _ = c.nodes[p].wait();
    c.nodes[q] = c.spawn(q);
    std::thread::sleep(Duration::from_secs(15));
    assert_ne!(redis(c.kv[q], &["SET", "x", "1"]).as_deref(), Ok("+OK"), "it leads");
    c.nodes[p] = c.spawn(p);
    let n = wait_primary(&c, &[0, 1], "after both are back");
    for i in 0..done {
        let got = redis(c.kv[n], &["GET", &format!("alone{i}")]);
        assert_eq!(got.as_deref(), Ok("1"), "write {i} is lost");
    }
    drop(without);
}

/// A node that starts says that it is ready only once it has the keys: a roll-out replaces the next one then.
#[test]
fn a_node_is_ready_once_it_has_the_keys() {
    let mut c = Cluster::start_kv("kvready", true, &["--kv-appendfsync", "everysec"]);
    let p = wait_primary(&c, &[0, 1, 2], "at the start");
    let q = (p + 1) % 3;
    let ready = |c: &Cluster| c.try_call(q, "GET", "/_health/ready", "").is_some_and(|r| r.0 == 200);
    let wait_ready = |c: &Cluster| {
        let t0 = Instant::now();
        while !ready(c) {
            assert!(t0.elapsed() < Duration::from_secs(60), "n{q} does not get ready");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    wait_ready(&c);
    let url = format!("http://127.0.0.1:{}/_prometheus/metrics", c.ports[p]);
    let told = ureq::get(&url).call().unwrap().into_string().unwrap();
    for line in [
        r#"ryntar_kv_shard_has_primary{shard="0"} 1"#,
        "ryntar_kv_journal_failed 0",
    ] {
        assert!(told.contains(line), "{line}: {told}");
    }
    c.nodes[q].kill().unwrap();
    let _ = c.nodes[q].wait();
    // (what it lacks takes a while to load)
    let large = "v".repeat(1 << 20);
    for i in 0..40 {
        assert_eq!(redis(c.kv[p], &["SET", &format!("l{i}"), &large]).unwrap(), "+OK");
    }
    assert_eq!(redis(c.kv[p], &["SET", "last", "yes"]).unwrap(), "+OK");
    c.nodes[q] = c.spawn(q);
    wait_ready(&c);
    assert_eq!(redis(c.kv[q], &["GET", "last"]).as_deref(), Ok("yes"));
}

/// A primary that freezes and wakes up after another node took its place acknowledges no write.
#[cfg(unix)]
#[test]
fn a_kv_primary_that_was_frozen_acknowledges_no_lost_writes() {
    let c = Cluster::start_with("kvfrozen", true);
    let p = followed_primary(&c);
    let signal = |s: &str| {
        // (the one of the shell: slim images have no program of this name)
        let ok = Command::new("sh")
            .args(["-c", &format!("kill {s} {}", c.nodes[p].id())])
            .status()
            .is_ok_and(|s| s.success());
        assert!(ok, "kill {s}");
    };
    signal("-STOP");
    // (writes that wait in its queue all this time: longer than another node needs to take its place)
    let port = c.kv[p];
    let write = move |i: usize| {
        let s = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
        let mut s = std::io::BufReader::new(s);
        (i, Kept::answer(&mut s, &["SET", &format!("old{i}"), "1"]))
    };
    let queued: Vec<_> = (0..4).map(|i| rdb_common::thread::spawn(move || write(i))).collect();
    let rest: Vec<usize> = (0..3).filter(|&i| i != p).collect();
    let q = wait_primary(&c, &rest, "after the freeze");
    let late: Vec<_> = (4..8).map(|i| rdb_common::thread::spawn(move || write(i))).collect();
    std::thread::sleep(Duration::from_millis(300));
    signal("-CONT");
    for (i, r) in queued.into_iter().chain(late).map(|h| h.join().unwrap()) {
        let r = r.unwrap_or_else(|e| panic!("write {i} has no answer: {e}"));
        if r == "+OK" {
            assert_eq!(
                redis(c.kv[q], &["GET", &format!("old{i}")]).unwrap(),
                "1",
                "write {i} is lost"
            );
        } else {
            assert!(r.starts_with('-'), "write {i}: {r}");
        }
    }
    let t0 = Instant::now();
    loop {
        let said = redis(port, &["SET", "x", "1"]);
        if said.as_ref().is_ok_and(|r| r.starts_with("-READONLY")) {
            break;
        }
        if t0.elapsed() > Duration::from_secs(20) {
            for i in 0..3 {
                let log = std::fs::read_to_string(c.dir.join(format!("n{i}.log"))).unwrap_or_default();
                eprintln!("--- n{i} (frozen: n{p})\n{log}");
            }
            panic!("it does not become a replica: {said:?}");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Tells writers to stop when it goes, by a panic too: a scope waits for them.
struct Ends<'a>(&'a std::sync::atomic::AtomicBool);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The same for the documents of a shard without replicas: a primary that wakes up after another node took its place finds
/// that in the store.
#[cfg(unix)]
#[test]
fn a_primary_without_replicas_that_was_frozen_acknowledges_no_lost_writes() {
    let c = Cluster::start("frozenshard");
    let settings = r#"{"settings":{"number_of_shards":1,"number_of_replicas":0}}"#;
    c.call(0, "PUT", "/f", settings);
    c.call(0, "PUT", "/f/_doc/first?refresh=true", r#"{"a":1}"#);
    let primary = |ask: usize| -> Option<usize> {
        // (what the node knows itself: `_cat/shards` asks the frozen one)
        let (_, r) = c.try_call(ask, "GET", "/_cluster/state/routing_table/f", "")?;
        let r = r["routing_table"]["indices"]["f"]["shards"]["0"].as_array()?.iter();
        let r = r
            .into_iter()
            .find(|x| x["state"] == "STARTED" && x["primary"] == true)?;
        r["node"].as_str()?[1..].parse().ok()
    };
    let p = primary(0).expect("a primary");
    let signal = |s: &str| {
        let ok = Command::new("sh")
            .args(["-c", &format!("kill {s} {}", c.nodes[p].id())])
            .status()
            .is_ok_and(|s| s.success());
        assert!(ok, "kill {s}");
    };
    signal("-STOP");
    let acked: Vec<usize> = rdb_common::thread::scope(|sc| {
        let queued: Vec<_> = (0..8)
            .map(|i| {
                let c = &c;
                sc.spawn(move || {
                    let r = c.try_call(p, "PUT", &format!("/f/_doc/old{i}"), r#"{"a":2}"#);
                    r.is_some_and(|r| r.0 < 300).then_some(i)
                })
            })
            .collect();
        let end = Instant::now() + Duration::from_secs(40);
        while primary((p + 1) % 3).is_none_or(|q| q == p) {
            if Instant::now() > end {
                signal("-CONT");
                let state = c.try_call((p + 1) % 3, "GET", "/_cat/shards/f?format=json", "");
                for i in 0..3 {
                    let log = std::fs::read_to_string(c.dir.join(format!("n{i}.log"))).unwrap_or_default();
                    eprintln!("--- n{i} (frozen: n{p})\n{log}");
                }
                panic!("no other node takes the shard: {state:?}");
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        signal("-CONT");
        queued.into_iter().filter_map(|h| h.join().unwrap()).collect()
    });
    let ask = (p + 1) % 3;
    c.call(ask, "GET", "/f/_doc/first", "");
    for i in acked {
        c.call(ask, "GET", &format!("/f/_doc/old{i}"), "");
    }
}

/// A primary takes writes once the masters gave it a lease, a moment after it has its slots.
fn wait_writable(c: &Cluster) {
    let t0 = Instant::now();
    while !(0..20).all(|i| redis_routed(c.kv[0], &["SET", &format!("key{i}"), "0"]).is_ok_and(|r| r == "+OK")) {
        assert!(t0.elapsed() < Duration::from_secs(60), "the primaries take no writes");
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// The reply of `port` to `args`, following `MOVED` once.
fn redis_routed(port: u16, args: &[&str]) -> Result<String, String> {
    Kept::default().routed(port, args)
}

/// A primary without a journal that is back at once has no keys: a replica takes its place, and is not emptied by it.
#[test]
fn a_kv_primary_in_memory_that_restarts_gives_way_to_its_replica() {
    let mut c = Cluster::start_kv("kvmem", true, &["--kv-persist", "false"]);
    let mut n = wait_primary(&c, &[0, 1, 2], "at the start");
    // (a node chosen before the others are there has them follow it first)
    std::thread::sleep(Duration::from_secs(3));
    for round in 0..3 {
        for i in 0..50 {
            let r = redis(c.kv[n], &["SET", &format!("r{round}k{i}"), "v"]);
            assert_eq!(r.unwrap(), "+OK");
        }
        redis(c.kv[n], &["WAIT", "2", "5000"]).unwrap();
        // (the history of the primary gets into the state)
        std::thread::sleep(Duration::from_secs(4));
        let _ = c.nodes[n].kill();
        let _ = c.nodes[n].wait();
        c.nodes[n] = c.spawn(n);
        n = wait_primary(&c, &[0, 1, 2], "after the restart");
        for r in 0..=round {
            for i in 0..50 {
                let got = redis(c.kv[n], &["GET", &format!("r{r}k{i}")]);
                assert_eq!(got.unwrap(), "v", "r{r}k{i} in round {round}");
            }
        }
    }
}

/// A master that is away is not an old one: changes of two nodes at once stay both.
#[test]
fn alias_changes_stay_while_a_master_is_away() {
    let mut c = Cluster::start("aliasaway");
    c.call(0, "PUT", "/x", r#"{"settings":{"number_of_replicas":0}}"#);
    let _ = c.nodes[2].kill();
    let _ = c.nodes[2].wait();
    let up = Instant::now() + Duration::from_secs(40);
    while c.try_call(0, "PUT", "/x/_alias/first", "").map(|r| r.0) != Some(200) {
        assert!(Instant::now() < up, "no leader");
        std::thread::sleep(Duration::from_millis(200));
    }
    rdb_common::thread::scope(|s| {
        for n in 0..2 {
            let c = &c;
            s.spawn(move || {
                for i in 0..15 {
                    c.call(n, "PUT", &format!("/x/_alias/n{n}a{i}"), "");
                }
            });
        }
    });
    std::thread::sleep(Duration::from_secs(1));
    let r = c.call(0, "GET", "/x/_alias", "");
    assert_eq!(r["x"]["aliases"].as_object().map(|a| a.len()), Some(31), "{r}");
}

/// Three nodes and two shards: one of the shards has a single node. A clean stop of it, as in an upgrade one node at a
/// time, must not give its shard to a node without the records.
#[test]
fn a_kv_shard_waits_for_its_only_node() {
    let mut c = Cluster::start_kv("kvonly", true, &["--kv-shards", "2"]);
    wait_writable(&c);
    let shard_of_one = |c: &Cluster, ask: usize| -> Option<usize> {
        let (_, s) = c.try_call(ask, "GET", "/_kv/_shards", "")?;
        let shards = s["shards"].as_array()?;
        let one = shards
            .iter()
            .find(|x| x["nodes"].as_array().is_some_and(|n| n.len() == 1))?;
        (shards
            .iter()
            .map(|x| x["nodes"].as_array().map_or(0, Vec::len))
            .sum::<usize>()
            == 3)
            .then_some(())?;
        one["primary"].as_str()?[1..].parse().ok()
    };
    for round in 0..2 {
        for i in 0..100 {
            let r = redis_routed(c.kv[0], &["SET", &format!("r{round}k{i}"), &i.to_string()]);
            assert_eq!(r.unwrap(), "+OK");
        }
        // (the history of the primaries gets into the state)
        std::thread::sleep(Duration::from_secs(4));
        let n = shard_of_one(&c, 0).expect("a shard of one node");
        let ok = Command::new("sh")
            .args(["-c", &format!("kill -TERM {}", c.nodes[n].id())])
            .status()
            .is_ok_and(|s| s.success());
        assert!(ok, "kill -TERM");
        c.nodes[n].wait().expect("the node ends");
        std::thread::sleep(Duration::from_secs(6));
        c.nodes[n] = c.spawn(n);
        wait_writable(&c);
        for r in 0..=round {
            for i in 0..100 {
                // (the other nodes hear of the one that is back a moment later than that one)
                let end = Instant::now() + Duration::from_secs(10);
                let got = loop {
                    let got = redis_routed(c.kv[(n + 1) % 3], &["GET", &format!("r{r}k{i}")]).unwrap();
                    if !got.starts_with("-CLUSTERDOWN") || Instant::now() > end {
                        break got;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                };
                assert_eq!(got, i.to_string(), "r{r}k{i} after the stop of n{n}");
            }
        }
    }
}

#[test]
fn kv_shards_split_the_slots_and_route_clients() {
    let c = Cluster::start_kv("kvshards", true, &["--kv-shards", "2"]);
    // (both shards get a primary, and every node says so)
    let t0 = Instant::now();
    loop {
        // (the first line of CLUSTER INFO; an error while the node is not in shards yet)
        let ok = (0..3).all(|i| redis(c.kv[i], &["CLUSTER", "INFO"]).is_ok_and(|r| r == "cluster_state:ok"))
            && (0..3).all(|i| {
                let r = redis_routed(c.kv[i], &["SET", &format!("probe{i}"), "1"]);
                r.as_deref() == Ok("+OK")
            });
        if ok {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(60), "the kv shards did not start");
        std::thread::sleep(Duration::from_millis(300));
    }
    // a key of the other shard is MOVED, and the node named takes it
    let mut moved = 0;
    for i in 0..60 {
        let k = format!("key{i}");
        let r = redis(c.kv[0], &["SET", &k, &i.to_string()]).unwrap();
        if r.starts_with("-MOVED ") {
            moved += 1;
        }
        assert_eq!(redis_routed(c.kv[0], &["SET", &k, &i.to_string()]).unwrap(), "+OK");
    }
    assert!(moved > 0 && moved < 60, "keys of both shards: {moved} of 60 moved");
    for i in 0..60 {
        for n in 0..3 {
            let r = redis_routed(c.kv[n], &["GET", &format!("key{i}")]);
            // (a replica answers MOVED to its primary as well, so the value comes from the primary)
            assert_eq!(r.unwrap(), i.to_string(), "key{i} from node {n}");
        }
    }
    // keys of two slots in one command
    let r = redis(c.kv[0], &["MSET", "{a}1", "x", "{b}1", "y"]).unwrap();
    assert!(r.starts_with("-CROSSSLOT") || r.starts_with("-MOVED"), "{r}");
    assert_eq!(
        redis_routed(c.kv[0], &["MSET", "{a}1", "x", "{a}2", "y"]).unwrap(),
        "+OK"
    );
}

#[test]
fn stats_segments_and_term_vectors_cover_every_shard() {
    let c = Cluster::start("stats");
    let m =
        r#"{"settings":{"number_of_shards":6,"number_of_replicas":0},"mappings":{"properties":{"t":{"type":"text"}}}}"#;
    c.call(0, "PUT", "/tv", m);
    let docs: String = (1..=30)
        .map(|i| {
            format!(
                "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"t\":\"quick fox {}\"}}\n",
                if i % 3 == 0 { "jumps" } else { "runs" }
            )
        })
        .collect();
    let r = c.call(1, "POST", "/tv/_bulk?refresh=true", &docs);
    assert_eq!(r["errors"], json!(false), "{r}");
    for n in 0..3 {
        let s = c.call(n, "GET", "/_cluster/stats", "");
        assert_eq!(s["indices"]["docs"]["count"], json!(30), "node {n}: {s}");
        assert_eq!(s["nodes"]["count"]["total"], json!(3), "node {n}");
        assert_eq!(s["indices"]["shards"]["primaries"], json!(6), "node {n}");
        let segs = c.call(n, "GET", "/_cat/segments/tv?format=json", "");
        let docs: u64 = segs
            .as_array()
            .expect("rows")
            .iter()
            .map(|r| r["docs.count"].as_str().unwrap_or("0").parse::<u64>().unwrap())
            .sum();
        assert_eq!(docs, 30, "node {n}: {segs}");
        let g = c.call(n, "GET", "/tv/_segments", "");
        assert_eq!(
            g["indices"]["tv"]["shards"].as_object().map(|o| o.len()),
            Some(6),
            "node {n}"
        );
        let shards = c.call(n, "GET", "/_cat/shards/tv?format=json", "");
        assert_eq!(shards.as_array().map(|a| a.len()), Some(6), "node {n}: {shards}");
        let v = c.call(n, "GET", "/tv/_termvectors/3?term_statistics=true", "");
        let t = &v["term_vectors"]["t"];
        assert_eq!(t["field_statistics"]["doc_count"], json!(30), "node {n}: {v}");
        assert_eq!(t["terms"]["jumps"]["doc_freq"], json!(10), "node {n}: {v}");
        assert_eq!(t["terms"]["fox"]["ttf"], json!(30), "node {n}: {v}");
    }
}

/// Every key is on one primary only: a slot that moved is gone from where it was.
fn no_key_twice(c: &Cluster, least: usize) {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let s = c.call(0, "GET", "/_kv/_shards", "");
        let primaries = s["shards"].as_array().expect("shards").iter();
        let primaries = primaries.map(|x| x["primary"].as_str().expect("a primary")[1..].parse::<usize>().unwrap());
        let (mut all, mut sum, mut size) = (BTreeSet::new(), 0, 0);
        for p in primaries {
            let keys = redis_strings(c.kv[p], &["KEYS", "*"]);
            let n = redis(c.kv[p], &["DBSIZE"]).unwrap();
            size += n.trim_start_matches(':').parse::<usize>().unwrap();
            sum += keys.len();
            all.extend(keys);
        }
        assert!(all.len() >= least, "{} keys of {least}", all.len());
        // (what has moved is deleted in the background)
        if sum == all.len() && size == sum {
            break;
        }
        assert!(
            Instant::now() < end,
            "{} keys, {sum} on the primaries, which count {size}",
            all.len()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A writer of the counters `w0` to `w49` for as long as slots move: how many `INCR` were acknowledged, and of how many
/// it is not known whether they were done. An error that says that nothing was done is tried again, as clients of Redis
/// Cluster do.
fn counting(kv: Vec<u16>, stop: std::sync::Arc<std::sync::atomic::AtomicBool>) -> std::thread::JoinHandle<(u64, u64)> {
    const AGAIN: [&str; 6] = ["-MOVED", "-ASK", "-TRYAGAIN", "-READONLY", "-CLUSTERDOWN", "-LOADING"];
    rdb_common::thread::spawn(move || {
        let (mut acked, mut unknown, mut n) = (0u64, 0u64, 0u64);
        let mut kept = Kept::default();
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            n += 1;
            let k = format!("w{}", n % 50);
            loop {
                match kept.routed(kv[(n % 3) as usize], &["INCR", &k]) {
                    Ok(r) if r.starts_with(':') => acked += 1,
                    Ok(r) if AGAIN.iter().any(|a| r.starts_with(a)) => {
                        if !stop.load(std::sync::atomic::Ordering::Relaxed) {
                            std::thread::sleep(Duration::from_millis(20));
                            continue;
                        }
                    }
                    // (a refusal is an answer: none but those above is right here)
                    Ok(r) => panic!("INCR {k}: {r}"),
                    Err(e) => {
                        eprintln!("INCR {k}: {e}");
                        unknown += 1;
                        assert!(unknown < 20, "the nodes do not answer");
                    }
                }
                break;
            }
        }
        (acked, unknown)
    })
}

#[test]
fn kv_shards_grow_and_shrink_and_their_slots_move_without_losing_keys() {
    let c = Cluster::start_kv("kvgrow", true, &["--kv-shards", "2"]);
    let t0 = Instant::now();
    while !(0..3).all(|i| redis(c.kv[i], &["CLUSTER", "INFO"]).is_ok_and(|r| r == "cluster_state:ok")) {
        assert!(t0.elapsed() < Duration::from_secs(60), "the kv shards did not start");
        std::thread::sleep(Duration::from_millis(300));
    }
    wait_writable(&c);
    for i in 0..300 {
        let k = format!("key{i}");
        assert_eq!(redis_routed(c.kv[0], &["SET", &k, &i.to_string()]).unwrap(), "+OK");
    }
    assert_eq!(
        redis_routed(c.kv[0], &["SET", "ttl1", "x", "EX", "1000"]).unwrap(),
        "+OK"
    );
    // (hashes that are documents too, whatever shard has them)
    assert_eq!(redis_routed(c.kv[0], &["HSET", "user:0", "f", "v"]).unwrap(), ":1");
    assert_eq!(redis_routed(c.kv[0], &["HSET", "user:1", "f", "v"]).unwrap(), ":1");
    c.call(1, "PUT", "/_kv/_index/users", r#"{"prefix":"user:"}"#);
    assert_eq!(c.call(2, "GET", "/_kv/_index", "")[0]["prefix"], json!("user:"));
    // (and streams of any shard, two of them into one index)
    for (n, stream) in [(0, "events"), (1, "clicks")] {
        let sink = json!({"stream": stream, "index": "log"}).to_string();
        c.call(n, "PUT", &format!("/_kv/_sink/{stream}"), &sink);
        let add = ["XADD", stream, "1-1", "from", stream];
        assert_eq!(redis_routed(c.kv[0], &add).unwrap(), "1-1");
    }
    for i in 0..200 {
        let k = format!("user:{i}");
        let n = redis_routed(c.kv[0], &["HSET", &k, "f", "v"]).unwrap();
        assert_eq!(n, if i < 2 { ":0" } else { ":1" });
    }
    let logged = |n: u64| {
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            c.try_call(0, "POST", "/log/_refresh", "");
            let r = c.try_call(0, "GET", "/log/_count", "");
            if r.as_ref().is_some_and(|r| r.1["count"] == json!(n)) {
                break;
            }
            assert!(Instant::now() < end, "{n} entries: {r:?}");
            std::thread::sleep(Duration::from_millis(300));
        }
    };
    logged(2);
    // (two sinks declared at once for one index: neither takes the ids of the other)
    for round in 0..5 {
        let (x, y, index) = (format!("x{round}"), format!("y{round}"), format!("both{round}"));
        rdb_common::thread::scope(|s| {
            for (n, stream) in [(0, &x), (1, &y)] {
                let (c, sink) = (&c, json!({"stream": stream, "index": index}).to_string());
                s.spawn(move || c.call(n, "PUT", &format!("/_kv/_sink/{stream}"), &sink));
            }
        });
        for stream in [&x, &y] {
            redis_routed(c.kv[0], &["XADD", stream, "5-5", "from", stream]).unwrap();
        }
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            c.try_call(0, "POST", &format!("/{index}/_refresh"), "");
            let r = c.try_call(0, "GET", &format!("/{index}/_count"), "");
            if r.as_ref().is_some_and(|r| r.1["count"] == json!(2)) {
                break;
            }
            assert!(Instant::now() < end, "{index}: {r:?}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }
    let other = c.try_call(0, "PUT", "/_kv/_index/users", r#"{"prefix":"u:"}"#).unwrap();
    assert_eq!(other.0, 400, "{}", other.1);
    let documents = |what: &str| {
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            c.try_call(0, "POST", "/users/_refresh", "");
            let r = c.try_call(0, "GET", "/users/_count", "");
            if r.as_ref().is_some_and(|r| r.1["count"] == json!(200)) {
                break;
            }
            assert!(Instant::now() < end, "{what}: {r:?}");
            std::thread::sleep(Duration::from_millis(300));
        }
    };
    documents("before the move");
    let r = c.call(0, "PUT", "/_kv/_shards", r#"{"count":3}"#);
    assert_eq!(r["count"], json!(3), "{r}");
    // writers keep going while slots move: TRYAGAIN is retried, as clients of Redis Cluster do
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = counting(c.kv.clone(), stop.clone());
    let t0 = Instant::now();
    loop {
        let s = c.call(0, "GET", "/_kv/_shards", "");
        if s["balanced"] == json!(true)
            && s["shards"]
                .as_array()
                .is_some_and(|a| a.iter().all(|x| !x["primary"].is_null()))
        {
            break;
        }
        if t0.elapsed() > Duration::from_secs(120) {
            for i in 0..3 {
                let log = std::fs::read_to_string(c.dir.join(format!("n{i}.log"))).unwrap_or_default();
                for l in log.lines().filter(|l| l.contains(" kv ") || l.contains("[kv")) {
                    eprintln!("n{i}: {l}");
                }
            }
            panic!("slots did not move: {s}");
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let (acked, unknown) = w.join().unwrap();
    // (every node knows the new owners)
    std::thread::sleep(Duration::from_secs(2));
    documents("after the move");
    for stream in ["events", "clicks"] {
        let add = ["XADD", stream, "1-2", "from", stream];
        assert_eq!(redis_routed(c.kv[0], &add).unwrap(), "1-2");
    }
    logged(4);
    for i in 0..300 {
        for n in 0..3 {
            assert_eq!(
                redis_routed(c.kv[n], &["GET", &format!("key{i}")]).unwrap(),
                i.to_string(),
                "key{i} from node {n}"
            );
        }
    }
    let ttl: i64 = redis_routed(c.kv[1], &["TTL", "ttl1"])
        .unwrap()
        .trim_start_matches(':')
        .parse()
        .unwrap();
    assert!(ttl > 900, "ttl {ttl}");
    let mut total = 0u64;
    for k in 0..50 {
        let v = redis_routed(c.kv[2], &["GET", &format!("w{k}")]).unwrap();
        total += v.parse::<u64>().unwrap_or(0);
    }
    assert!(acked > 0, "the writer wrote nothing");
    let all = acked..=acked + unknown;
    assert!(all.contains(&total), "INCR: {all:?} were done, {total} are there");
    no_key_twice(&c, 300 + 1 + 200 + 2);
    let s = c.call(0, "GET", "/_kv/_shards", "");
    let slots: Vec<u64> = s["shards"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["slot_count"].as_u64().unwrap())
        .collect();
    assert_eq!(slots.iter().sum::<u64>(), 16384, "{s}");
    assert!(slots.iter().all(|&n| n > 5000), "{s}");

    // fewer shards: the slots of the shard that goes move to the others first, then its node joins them
    let r = c.call(0, "PUT", "/_kv/_shards", r#"{"count":2}"#);
    assert_eq!(r["acknowledged"], json!(true), "{r}");
    let st = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = counting(c.kv.clone(), st.clone());
    let t0 = Instant::now();
    loop {
        let s = c.call(0, "GET", "/_kv/_shards", "");
        let ready = (0..3).all(|i| redis(c.kv[i], &["CLUSTER", "INFO"]).is_ok_and(|r| r == "cluster_state:ok"));
        if s["count"] == json!(2)
            && s["balanced"] == json!(true)
            && ready
            && s["shards"]
                .as_array()
                .is_some_and(|a| a.iter().all(|x| !x["primary"].is_null()))
        {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "the shard was not removed: {s}"
        );
        std::thread::sleep(Duration::from_millis(500));
    }
    st.store(true, std::sync::atomic::Ordering::Relaxed);
    let (acked2, unknown2) = w.join().unwrap();
    std::thread::sleep(Duration::from_secs(2));
    for i in 0..300 {
        for n in 0..3 {
            assert_eq!(
                redis_routed(c.kv[n], &["GET", &format!("key{i}")]).unwrap(),
                i.to_string(),
                "key{i} from node {n} after the shrink"
            );
        }
    }
    let mut total2 = 0u64;
    for k in 0..50 {
        let v = redis_routed(c.kv[0], &["GET", &format!("w{k}")]).unwrap();
        total2 += v.parse::<u64>().unwrap_or(0);
    }
    assert!(acked2 > 0, "the writer wrote nothing");
    let all = total + acked2..=total + acked2 + unknown2;
    assert!(
        all.contains(&total2),
        "INCR: {all:?} were done after the shrink, {total2} are there"
    );
    no_key_twice(&c, 300 + 1 + 200 + 2);
    let s = c.call(0, "GET", "/_kv/_shards", "");
    let slots: Vec<u64> = s["shards"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["slot_count"].as_u64().unwrap())
        .collect();
    assert_eq!(slots, vec![8192, 8192], "{s}");
    assert_eq!(c.try_call(0, "PUT", "/_kv/_shards", r#"{"count":1}"#).unwrap().0, 400);
}

/// The state of a `scripted_metric` goes from node to node, also from shards with few rows.
#[test]
fn a_scripted_metric_adds_up_the_shards_of_all_nodes() {
    let c = Cluster::start("scripted");
    c.call(
        0,
        "PUT",
        "/sm",
        r#"{"settings":{"number_of_shards":6,"number_of_replicas":0},"mappings":{"properties":{"n":{"type":"long"}}}}"#,
    );
    let docs: String = (1..=200)
        .map(|i| format!("{{\"index\":{{}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    c.call(1, "POST", "/sm/_bulk?refresh=true", &docs);
    let q = r#"{"size":0,"aggs":{"s":{"scripted_metric":{"init_script":"state.t = []",
        "map_script":"state.t.add(doc['n'].value)",
        "combine_script":"long s = 0; for (t in state.t) { s += t } return s",
        "reduce_script":"long s = 0; for (a in states) { s += a } return s"}}}}"#;
    for n in 0..3 {
        let r = c.call(n, "POST", "/sm/_search", &q.replace('\n', " "));
        assert_eq!(r["aggregations"]["s"]["value"], json!(20100), "{r}");
        assert_eq!(r["_shards"]["failed"], json!(0), "{r}");
    }
}

/// Values of scripts, and sets and maps in the state of a `scripted_metric`, meet from the shards of all nodes.
#[test]
fn the_scripts_of_aggregations_run_on_all_nodes() {
    let c = Cluster::start("agg-scripts");
    c.call(
        0,
        "PUT",
        "/as",
        r#"{"settings":{"number_of_shards":6,"number_of_replicas":0},"mappings":{"properties":{"n":{"type":"long"},"k":{"type":"keyword"},"d":{"type":"date"}}}}"#,
    );
    let docs: String = (0..300)
        .map(|i| {
            let (n, k, day) = (i % 100, i % 3, i % 4 + 1);
            format!("{{\"index\":{{}}}}\n{{\"n\":{n},\"k\":\"k{k}\",\"d\":\"2020-01-0{day}T10:00:00Z\"}}\n")
        })
        .collect();
    c.call(1, "POST", "/as/_bulk?refresh=true", &docs);
    let q = json!({"size": 0, "aggs": {
        "t": {"terms": {"script": "doc['k'].value.toUpperCase()"}, "aggs": {
            "m": {"max": {"field": "n", "script": {"source": "_value * params.x", "params": {"x": 2}}}},
            "u": {"scripted_metric": {
                "init_script": "state.s = new HashSet()", "map_script": "state.s.add(doc['n'].value)",
                "combine_script": "return state.s",
                "reduce_script": "Set s = new HashSet(); for (x in states) { s.addAll(x) } return s.size()"}}}},
        "h": {"histogram": {"script": "doc['n'].value / 10", "interval": 5}},
        "d": {"date_histogram": {"script": "doc['d'].value.plusDays(1)", "calendar_interval": "day"}},
        "c": {"cardinality": {"script": "doc['n'].value % 7"}},
        "p": {"scripted_metric": {
            "init_script": "state.m = new HashMap()",
            "map_script": "String k = doc['k'].value; Set s = state.m.get(k); \
                if (s == null) { s = new HashSet(); state.m.put(k, s) } s.add(doc['d'].value.getDayOfMonth())",
            "combine_script": "return state.m",
            "reduce_script": "Map m = new TreeMap(); for (x in states) { for (e in x.entrySet()) { \
                Set s = m.get(e.getKey()); if (s == null) { m.put(e.getKey(), e.getValue()) } \
                else { s.addAll(e.getValue()) } } } \
                List r = new ArrayList(); for (e in m.entrySet()) { r.add([e.getKey(), e.getValue().size()]) } return r"}}
    }});
    for n in 0..3 {
        let r = c.call(n, "POST", "/as/_search", &q.to_string());
        assert_eq!(r["_shards"]["failed"], json!(0), "{r}");
        let a = &r["aggregations"];
        for (i, k) in ["K0", "K1", "K2"].iter().enumerate() {
            let b = &a["t"]["buckets"][i];
            assert_eq!((&b["key"], &b["doc_count"]), (&json!(k), &json!(100)), "{r}");
            assert_eq!(
                (&b["m"]["value"], &b["u"]["value"]),
                (&json!(198.0), &json!(100)),
                "{r}"
            );
        }
        let counts = |of: &str| -> Vec<u64> {
            let b = a[of]["buckets"].as_array().unwrap();
            b.iter().map(|b| b["doc_count"].as_u64().unwrap()).collect()
        };
        assert_eq!((counts("h"), counts("d")), (vec![150, 150], vec![75; 4]), "{r}");
        assert_eq!(a["c"]["value"], json!(7), "{r}");
        assert_eq!(a["p"]["value"], json!([["k0", 4], ["k1", 4], ["k2", 4]]), "{r}");
    }
    // a script that fails on one node's document fails the search as on one node
    let bad = json!({"size": 0, "aggs": {"t": {"terms": {"script": "doc['k'].value.foo()"}}}});
    let (status, r) = c.try_call(0, "POST", "/as/_search", &bad.to_string()).unwrap();
    let why = &r["error"]["failed_shards"][0]["reason"]["caused_by"]["reason"];
    assert_eq!(
        (status, why),
        (400, &json!("dynamic method [java.lang.String, foo/0] not found")),
        "{r}"
    );
}

/// Scripts of queries, sorts, runtime fields and updates give the same from every node, their errors with places too.
#[test]
fn scripts_run_on_all_nodes_alike() {
    let c = Cluster::start("all-scripts");
    c.call(
        0,
        "PUT",
        "/sc",
        r#"{"settings":{"number_of_shards":6,"number_of_replicas":1},"mappings":{"properties":{"n":{"type":"integer"},"k":{"type":"keyword"}}}}"#,
    );
    let docs: String = (0..120)
        .map(|i| {
            format!(
                "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i},\"k\":\"a-{}\"}}\n",
                i % 7
            )
        })
        .collect();
    c.call(1, "POST", "/sc/_bulk?refresh=true", &docs);
    let q = json!({"size": 5, "track_scores": true, "fields": ["last"], "_source": false,
        "aggs": {"last": {"terms": {"field": "last"}}},
        "runtime_mappings": {"last": {"type": "long", "script": "Matcher m = /-(\\d)/.matcher(doc['k'].value); if (m.find()) { emit(Integer.parseInt(m.group(1))) }"}},
        "query": {"bool": {
            "must": {"script_score": {"query": {"match_all": {}}, "script": {"source": "int twice(int x) { return x * 2 } return twice((int) doc['n'].value)"}}},
            "filter": [{"script": {"script": "try { return 60 / (doc['n'].value - 4) >= 0 } catch (ArithmeticException e) { return true }"}},
                {"terms": {"last": [1, 4]}}]}},
        "sort": [{"_script": {"type": "string", "order": "desc", "script": "String.format('%03d', new def[] {doc['n'].value})"}}],
        "script_fields": {"s": {"script": "[3, 1, 2].stream().map(x -> x * doc['n'].value).sorted().collect(Collectors.toList())"}}});
    let bad = json!({"query": {"script": {"script": "def x = doc['n'].value; return x.foo > 1"}}});
    let mut all = Vec::new();
    for n in 0..3 {
        let r = c.call(n, "POST", "/sc/_search", &q.to_string());
        assert_eq!(r["_shards"]["failed"], json!(0), "{r}");
        let h = &r["hits"]["hits"];
        assert_eq!(
            (&h[0]["_id"], &h[0]["_score"], &h[0]["sort"], &h[0]["fields"]["s"]),
            (&json!("116"), &json!(232.0), &json!(["116"]), &json!([116, 232, 348])),
            "{r}"
        );
        assert_eq!(
            (&h[0]["fields"]["last"], &h[0]["_source"]),
            (&json!([4]), &J::Null),
            "{r}"
        );
        let last = &r["aggregations"]["last"]["buckets"];
        // (60 / (1 - 4) is below nothing)
        assert_eq!(
            last,
            &json!([{"key": 4, "doc_count": 17}, {"key": 1, "doc_count": 16}]),
            "{r}"
        );
        let (status, e) = c.try_call(n, "POST", "/sc/_search", &bad.to_string()).unwrap();
        let why = &e["error"]["failed_shards"][0]["reason"];
        assert_eq!((status, &why["type"]), (400, &json!("script_exception")), "{e}");
        assert!(
            why["position"]["offset"].is_number() && why["script_stack"].is_array() && why["caused_by"].is_object(),
            "{e}"
        );
        all.push((r["hits"].clone(), why["position"].clone()));
    }
    assert!(all.iter().all(|a| *a == all[0]));
    let wrong = json!({"runtime_mappings": {"r": {"type": "long", "script": "emit("}}, "fields": ["r"]});
    let (status, e) = c.try_call(1, "POST", "/sc/_search", &wrong.to_string()).unwrap();
    assert_eq!((status, &e["status"]), (400, &json!(400)), "{e}");
    for n in 0..3 {
        let up = r#"{"script":{"source":"int[] a = new int[] {1, 2, params.x}; for (v in a) { ctx._source.n += v }","params":{"x":3}}}"#;
        c.call(n, "POST", &format!("/sc/_update/{}?refresh=true", n * 10), up);
    }
    for n in 0..3 {
        let r = c.call(n, "GET", &format!("/sc/_doc/{}", n * 10), "");
        assert_eq!(r["_source"]["n"], json!(n * 10 + 6), "{r}");
    }
}

/// A stored script is the same on every node, also after it was put again, and the values JSON has not come from the
/// shards of other nodes as what they are.
#[test]
fn stored_scripts_and_odd_values_go_between_nodes() {
    let c = Cluster::start("stored-scripts");
    c.call(
        0,
        "PUT",
        "/st",
        r#"{"settings":{"number_of_shards":6,"number_of_replicas":0},"mappings":{"properties":{"n":{"type":"integer"}}}}"#,
    );
    let docs: String = (0..60)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    c.call(1, "POST", "/st/_bulk?refresh=true", &docs);
    for by in [2, 3] {
        let of = format!("doc['n'].value * {by} + params.x");
        let put = json!({"script": {"lang": "painless", "source": of}}).to_string();
        c.call(by % 3, "PUT", "/_scripts/times", &put);
        let sc = json!({"id": "times", "params": {"x": 1}});
        let q = json!({"size": 2, "query": {"script_score": {"query": {"match_all": {}}, "script": sc}},
            "script_fields": {"f": {"script": sc}}, "aggs": {"a": {"sum": {"script": sc}}}});
        for n in 0..3 {
            let r = c.call(n, "POST", "/st/_search", &q.to_string());
            assert_eq!(r["_shards"]["failed"], json!(0), "{r}");
            let h = &r["hits"]["hits"][0];
            assert_eq!(
                (&h["_score"], &h["fields"]["f"], &r["aggregations"]["a"]["value"]),
                (
                    &json!((59 * by + 1) as f64),
                    &json!([59 * by + 1]),
                    &json!((1770 * by + 60) as f64)
                ),
                "{r}"
            );
        }
    }
    let q = json!({"size": 0, "aggs": {"m": {"scripted_metric": {
        "init_script": "state.l = []",
        "map_script": "if (doc['n'].value == 7) { state.l.addAll([Double.NaN, Double.NEGATIVE_INFINITY, -0.0, \
            Long.MIN_VALUE, (short) 3, (byte) 4, 'c'.charAt(0), 1.5f, 'p\u{1}q', null, ['\u{1}date': 1], [[:]], \
            Instant.ofEpochMilli(5).atZone(ZoneId.of('Asia/Tokyo'))]) }",
        "combine_script": "return state.l",
        "reduce_script": "for (l in states) { if (l.size() > 0) { return [Double.isNaN(l[0]), l[1] < 0, \
            1 / l[2] < 0, l[3] == Long.MIN_VALUE, l[4] instanceof Short, l[5] instanceof Byte, l[6] instanceof Character, \
            l[7] instanceof Float, l[8].length(), l[9] == null, l[10].size(), l[11][0].size(), l[12].getHour(), \
            l[12].getZone().getId()] } }"}}}});
    for n in 0..3 {
        let r = c.call(n, "POST", "/st/_search", &q.to_string());
        assert_eq!(
            r["aggregations"]["m"]["value"],
            json!([
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                3,
                true,
                1,
                0,
                9,
                "Asia/Tokyo"
            ]),
            "{r}"
        );
    }
}

/// The first writes to a stream, from every node at once, all go to it. (A node that had heard of a stream, and had not
/// made its index yet, refused writes to it: the writes come one after another, so that some fall into that moment.)
#[test]
fn first_writes_to_a_stream_at_once_all_arrive() {
    let c = Cluster::start("streams-at-once");
    c.call(
        0,
        "PUT",
        "/_index_template/t",
        r#"{"index_patterns":["once-*"],"data_stream":{},"template":{"settings":{"number_of_replicas":0}}}"#,
    );
    const STREAMS: usize = 20;
    for stream in 0..STREAMS {
        rdb_common::thread::scope(|s| {
            for i in 0..9 {
                let c = &c;
                s.spawn(move || {
                    std::thread::sleep(Duration::from_millis((i * stream) as u64));
                    let r = c.call(
                        i % 3,
                        "POST",
                        &format!("/once-{stream}/_bulk"),
                        "{\"create\":{}}\n{\"@timestamp\":\"2026-01-01\"}\n",
                    );
                    assert_eq!(r["errors"], json!(false), "{stream} {i}: {r}");
                });
            }
        });
    }
    c.call(0, "POST", "/once-*/_refresh", "");
    let count = c.call(1, "POST", "/once-*/_count", "")["count"].clone();
    assert_eq!(count, json!(9 * STREAMS));
}

/// Fields that came with an update, and the dimensions of a vector field, were known to one node only: the next change
/// of the cluster state took them away, and their columns went to other fields.
#[test]
fn what_updates_add_to_the_mapping_every_node_keeps() {
    let c = Cluster::start("learned");
    c.call(
        0,
        "PUT",
        "/u",
        r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"mappings":{"properties":{"v":{"type":"dense_vector"}}}}"#,
    );
    for i in 0..12 {
        let (n, doc) = (i % 3, format!("/u/_doc/{i}"));
        c.call(n, "PUT", &doc, &format!(r#"{{"base":{i}}}"#));
        let up = format!("/u/_update/{i}");
        c.call(n, "POST", &up, &format!(r#"{{"doc":{{"by_doc":"d{i}"}}}}"#));
        let script = format!(r#"{{"script":"ctx._source.by_script = 's{i}'"}}"#);
        c.call((n + 1) % 3, "POST", &up, &script);
        let upsert = format!(r#"{{"doc":{{"x":1}},"upsert":{{"by_upsert":"u{i}"}}}}"#);
        c.call(n, "POST", &format!("/u/_update/new{i}"), &upsert);
        c.call(
            n,
            "PUT",
            &doc.replace("_doc/", "_doc/v"),
            &format!(r#"{{"v":[{i},1,2]}}"#),
        );
    }
    // (any change of the state)
    c.call(1, "PUT", "/other", "");
    for i in 0..12 {
        let later = format!(r#"{{"later":"l{i}","more":"m{i}"}}"#);
        c.call(i % 3, "PUT", &format!("/u/_doc/later{i}"), &later);
    }
    let (status, r) = c.try_call(0, "PUT", "/u/_doc/wide", r#"{"v":[1,2,3,4]}"#).unwrap();
    assert_eq!(status, 400, "a vector of another width was taken: {r}");
    c.call(0, "POST", "/u/_refresh", "");
    for n in 0..3 {
        let m = c.call(n, "GET", "/u/_mapping", "");
        let props = &m["u"]["mappings"]["properties"];
        assert_eq!(props["v"]["dims"], json!(3), "node {n}: {props}");
        for f in ["by_doc", "by_script", "by_upsert", "later", "more"] {
            assert!(props[f].is_object(), "node {n} does not know [{f}]: {props}");
            for i in 0..12 {
                let v = match f {
                    "later" => format!("l{i}"),
                    _ => format!("{}{i}", f.trim_start_matches("by_").chars().next().unwrap()),
                };
                let q = format!("/u/_count?q={f}:{v}");
                assert_eq!(c.call(n, "GET", &q, "")["count"], json!(1), "node {n}: {q}");
            }
        }
        let knn = r#"{"knn":{"field":"v","query_vector":[1,1,2],"k":12,"num_candidates":100},"size":20}"#;
        let r = c.call(n, "POST", "/u/_search", knn);
        assert_eq!(hits(&r).count(), 12, "node {n}: {r}");
    }
}

/// Fields that are only kept have no column, and the masters have to take them all the same.
#[test]
fn a_dynamic_template_may_make_a_field_that_is_only_kept() {
    let c = Cluster::start("kept");
    c.call(
        0,
        "PUT",
        "/b",
        r#"{"settings":{"number_of_replicas":2},"mappings":{"dynamic_templates":[{"b":{"match":"b_*","mapping":{"type":"binary"}}}]}}"#,
    );
    for n in 0..3 {
        let doc = format!(r#"{{"b_{n}":"aGVsbG8="}}"#);
        c.call(n, "PUT", &format!("/b/_doc/{n}"), &doc);
        c.call(n, "PUT", &format!("/b/_doc/again{n}"), &doc);
    }
    c.call(0, "POST", "/b/_refresh", "");
    for n in 0..3 {
        let m = c.call(n, "GET", "/b/_mapping", "");
        for f in ["b_0", "b_1", "b_2"] {
            assert_eq!(
                m["b"]["mappings"]["properties"][f]["type"],
                json!("binary"),
                "node {n}: {m}"
            );
        }
        assert_eq!(c.call(n, "GET", "/b/_count", "")["count"], json!(6), "node {n}");
    }
}

/// The keys of a `flattened` field that a template made are found on every node, as if the mapping had it.
#[test]
fn a_dynamic_template_may_make_a_flattened_field() {
    let c = Cluster::start("flat");
    let t = r#"{"settings":{"number_of_replicas":2},"mappings":{"dynamic_templates":[{"f":{"match":"f_*","mapping":{"type":"flattened"}}}],"properties":{"one":{"type":"constant_keyword"}}}}"#;
    c.call(0, "PUT", "/f", t);
    // (the first value of such a field is that of all documents, and the masters tell it to every node)
    c.call(1, "PUT", "/f/_doc/one?refresh=true", r#"{"one":"v"}"#);
    for n in 0..3 {
        let doc = format!(r#"{{"f_{n}":{{"a":"x","b":{{"c":"y{n}"}}}}}}"#);
        c.call(n, "PUT", &format!("/f/_doc/{n}"), &doc);
    }
    c.call(0, "POST", "/f/_refresh", "");
    for n in 0..3 {
        for k in 0..3 {
            let q = format!(r#"{{"query":{{"term":{{"f_{k}.b.c":"y{k}"}}}}}}"#);
            assert_eq!(
                c.call(n, "POST", "/f/_count", &q)["count"],
                json!(1),
                "node {n}, field {k}"
            );
        }
        let m = c.call(n, "GET", "/f/_mapping", "");
        assert_eq!(
            m["f"]["mappings"]["properties"]["f_1"],
            json!({"type": "flattened"}),
            "node {n}: {m}"
        );
        assert_eq!(m["f"]["mappings"]["properties"]["one"]["value"], "v", "node {n}: {m}");
        let q = r#"{"query":{"term":{"one":"v"}}}"#;
        assert_eq!(c.call(n, "POST", "/f/_count", q)["count"], json!(4), "node {n}");
    }
}

/// A primary that is stopped in order hands its shard over: it took writes for the rest of its lease after another
/// node had become the primary.
#[cfg(unix)]
#[test]
fn a_kv_primary_that_leaves_loses_no_writes() {
    let mut c = Cluster::start_with("kvleave", true);
    let p = followed_primary(&c);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = writers(c.kv.clone(), stop.clone());
    std::thread::sleep(Duration::from_secs(1));
    let ok = Command::new("sh")
        .args(["-c", &format!("kill -TERM {}", c.nodes[p].id())])
        .status()
        .is_ok_and(|s| s.success());
    assert!(ok, "kill -TERM");
    let _ = c.nodes[p].wait();
    let rest: Vec<usize> = (0..3).filter(|&i| i != p).collect();
    let q = wait_primary(&c, &rest, "after it left");
    std::thread::sleep(Duration::from_secs(1));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let results: Vec<Acked> = w.into_iter().map(|h| h.join().unwrap()).collect();
    // (without writes there is nothing to lose)
    assert!(
        results.iter().all(|(n, ids)| !n.is_empty() && !ids.is_empty()),
        "the writers wrote nothing"
    );
    check_writes("after it left", c.kv[q], &results);
}

/// A former primary that is cut off from the masters publishes under its old term what it could not replicate, with the
/// numbers of operations that the new primary has acknowledged since: when every copy is gone, these are there.
#[test]
fn a_late_manifest_of_an_older_term_hides_no_writes() {
    let mut c = Cluster::start("fence");
    let m = r#"{"settings":{"number_of_shards":1,"number_of_replicas":2,"refresh_interval":"-1"}}"#;
    c.call(0, "PUT", "/f", m);
    let green = |c: &Cluster, n: usize| {
        let h = c.try_call(n, "GET", "/_cluster/health/f?wait_for_status=green&timeout=60s", "");
        assert!(h.as_ref().is_some_and(|h| h.1["status"] == "green"), "{h:?}");
    };
    green(&c, 0);
    for i in 0..5 {
        c.call(0, "PUT", &format!("/f/_doc/a{i}"), "{}");
    }
    c.call(0, "POST", "/f/_refresh", "");
    let routing = |c: &Cluster, n: usize| {
        let r = c.call(n, "GET", "/_cat/shards/f?format=json&h=prirep,node", "");
        let p = r.as_array().unwrap().iter().find(|s| s["prirep"] == "p").unwrap();
        p["node"].as_str().unwrap()[1..].parse::<usize>().unwrap()
    };
    let shard = std::fs::read_dir(c.dir.join("store/idx"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path()
        .join("0");
    let manifests = |term: &str| {
        let names = std::fs::read_dir(&shard)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap());
        let mut names: Vec<String> = names.filter(|n| n.starts_with(&format!("manifest-{term}"))).collect();
        names.sort();
        names
    };
    let last = manifests("").pop().unwrap();
    let (term, gen) = last["manifest-".len()..]
        .trim_end_matches(".json")
        .split_once('-')
        .unwrap();
    let old = routing(&c, 0);
    let _ = c.nodes[old].kill();
    let _ = c.nodes[old].wait();
    let up = (old + 1) % 3;
    let end = Instant::now() + Duration::from_secs(60);
    while c
        .try_call(up, "GET", "/_cat/shards/f?format=json&h=prirep,node", "")
        .is_none()
        || routing(&c, up) == old
    {
        assert!(Instant::now() < end, "no other node leads the shard");
        std::thread::sleep(Duration::from_millis(200));
    }
    // (there is no node for a third copy, whose recovery would have the new primary publish)
    // the manifest the old primary writes now: as its last one, but up to a later operation
    let mut late: J = serde_json::from_slice(&std::fs::read(shard.join(&last)).unwrap()).unwrap();
    let write = |late: &mut J| {
        late["seq"] = json!(1000);
        let gen = gen.parse::<u64>().unwrap() + 1;
        std::fs::write(shard.join(format!("manifest-{term}-{gen:016}.json")), late.to_string()).unwrap();
    };
    write(&mut late);
    for i in 0..5 {
        c.call(up, "PUT", &format!("/f/_doc/b{i}"), "{}");
    }
    write(&mut late);
    for n in &mut c.nodes {
        let _ = n.kill();
        let _ = n.wait();
    }
    c.nodes = (0..3).map(|i| c.spawn(i)).collect();
    let end = Instant::now() + Duration::from_secs(60);
    while !c
        .try_call(0, "GET", "/_cluster/health/f?wait_for_status=green&timeout=10s", "")
        .is_some_and(|h| h.1["status"] == "green")
    {
        assert!(Instant::now() < end, "the shard is not back");
        std::thread::sleep(Duration::from_millis(200));
    }
    c.call(0, "POST", "/f/_refresh", "");
    let n = c.call(0, "GET", "/f/_count", "");
    assert_eq!(n["count"], 10, "{:?}", manifests(""));
}

/// Merges leave the texts out of sources that are not shown; every copy answers as before when the primary goes, when it
/// comes back with segments that the others merged in another way, and when all have started again.
#[test]
fn sources_without_their_texts_are_searched_after_a_failover() {
    let mut c = Cluster::start("bare");
    let m = r#"{"settings":{"number_of_shards":1,"number_of_replicas":2,"refresh_interval":"-1"},"mappings":{"_source":{"enabled":false},"properties":{"t":{"type":"text"},"n":{"type":"long"}}}}"#;
    c.call(0, "PUT", "/b", m);
    let green = |c: &Cluster, n: usize| {
        let end = Instant::now() + Duration::from_secs(90);
        while !c
            .try_call(n, "GET", "/_cluster/health/b?wait_for_status=green&timeout=10s", "")
            .is_some_and(|h| h.1["status"] == "green")
        {
            assert!(Instant::now() < end, "not green");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    green(&c, 0);
    let write = |c: &Cluster, node: usize, from: u32, to: u32| {
        for i in from..to {
            let end = Instant::now() + Duration::from_secs(60);
            let doc = json!({"t": format!("writtentext{i} common"), "n": i}).to_string();
            while !c
                .try_call(node, "PUT", &format!("/b/_doc/{i}"), &doc)
                .is_some_and(|r| r.0 < 300)
            {
                assert!(Instant::now() < end, "document {i} is not taken");
                std::thread::sleep(Duration::from_millis(200));
            }
            if i % 3 == 0 {
                c.call(node, "POST", "/b/_refresh", "");
            }
        }
    };
    let all_there = |c: &Cluster, nodes: &[usize], n: u32| {
        for &node in nodes {
            c.call(node, "POST", "/b/_refresh", "");
            // (a few times: the copies take turns)
            for k in 0..3 {
                let r = c.call(
                    node,
                    "POST",
                    "/b/_search?size=0",
                    r#"{"query":{"match":{"t":"common"}}}"#,
                );
                assert_eq!(r["hits"]["total"]["value"], json!(n), "node {node}: {r}");
                let one = json!({"query": {"match": {"t": format!("writtentext{}", (k * 7) % n)}}});
                let r = c.call(node, "POST", "/b/_search", &one.to_string());
                assert_eq!(hits(&r).map(id).collect::<Vec<_>>(), [(k * 7) % n], "node {node}: {r}");
            }
        }
    };
    let merge = |c: &Cluster, node: usize| {
        c.call(node, "POST", "/b/_forcemerge?max_num_segments=1", "");
    };
    write(&c, 0, 0, 10);
    merge(&c, 0);
    // (a merge can leave the texts out once the manifest with the documents is stored: they are gone from the files)
    write(&c, 1, 10, 12);
    merge(&c, 1);
    all_there(&c, &[0, 1, 2], 12);
    let r = c.call(0, "GET", "/_cat/shards/b?format=json&h=prirep,node", "");
    let p = r.as_array().unwrap().iter().find(|s| s["prirep"] == "p").unwrap();
    let old = p["node"].as_str().unwrap()[1..].parse::<usize>().unwrap();
    // operations that are in no manifest yet, then the primary goes
    write(&c, old, 12, 14);
    let _ = c.nodes[old].kill();
    let _ = c.nodes[old].wait();
    let rest: Vec<usize> = (0..3).filter(|i| *i != old).collect();
    write(&c, rest[0], 14, 20);
    merge(&c, rest[0]);
    all_there(&c, &rest, 20);
    let back = c.spawn(old);
    c.nodes[old] = back;
    green(&c, rest[0]);
    write(&c, rest[1], 20, 24);
    merge(&c, rest[1]);
    all_there(&c, &[0, 1, 2], 24);
    for n in &mut c.nodes {
        let _ = n.kill();
        let _ = n.wait();
    }
    c.nodes = (0..3).map(|i| c.spawn(i)).collect();
    green(&c, 0);
    all_there(&c, &[0, 1, 2], 24);
    assert!(c.call(0, "GET", "/b/_doc/3", "").get("_source").is_none());
    // the text indexes go with a snapshot
    let def = json!({"type": "fs", "settings": {"location": c.dir.join("repo")}});
    c.call(0, "PUT", "/_snapshot/r", &def.to_string());
    c.call(
        1,
        "PUT",
        "/_snapshot/r/s?wait_for_completion=true",
        r#"{"indices":"b"}"#,
    );
    c.call(0, "DELETE", "/b", "");
    c.call(
        2,
        "POST",
        "/_snapshot/r/s/_restore?wait_for_completion=true",
        r#"{"indices":"b"}"#,
    );
    green(&c, 0);
    all_there(&c, &[0, 1, 2], 24);
}

/// What one node refuses a cluster refuses with the same words, and what it understands a cluster does, too.
#[test]
fn a_cluster_reads_requests_as_one_node_does() {
    let c = Cluster::start("requests");
    let refused = |n: usize, line: &str, body: &[u8], status: u16, what: &str| {
        let (method, path) = line.split_once(' ').unwrap();
        let (st, r) = c.try_send(n, method, path, body).unwrap();
        assert!(st == status && r.to_string().contains(what), "{line}: {st} {r}");
    };
    // the limit of fields: of an index, and of a change of its mapping
    let few = br#"{"settings":{"index.mapping.total_fields.limit":2},"mappings":{"properties":{"a":{"type":"long"},"b":{"type":"long"},"c":{"type":"long"}}}}"#;
    refused(1, "PUT /few", few, 400, "Limit of total fields [2] has been exceeded");
    let m = r#"{"settings":{"number_of_shards":2,"number_of_replicas":0,"refresh_interval":"-1","index.mapping.total_fields.limit":4},"mappings":{"properties":{"a":{"type":"long"},"o":{"properties":{"x":{"type":"long"},"y":{"type":"long"}}}}}}"#;
    c.call(0, "PUT", "/r", m);
    c.call(0, "PUT", "/r/_alias/w", "");
    let more = br#"{"properties":{"z":{"type":"long"}}}"#;
    let limit = "Limit of total fields [4] has been exceeded";
    refused(2, "PUT /r/_mapping", more, 400, limit);
    // a document that would bring one more, too: it is not said that the masters are late
    refused(1, "PUT /r/_doc/7", br#"{"zz":1}"#, 400, "Limit of total fields [4]");
    refused(
        1,
        "PUT /r/_settings",
        br#"{"nosuch":1}"#,
        400,
        "unknown setting [index.nosuch]",
    );
    refused(
        1,
        "PUT /r/_settings",
        br#"{"index.codec":"default"}"#,
        400,
        "non dynamic",
    );
    // a body that is no JSON is not taken for none
    let eof = "EOF while parsing";
    for (line, body) in [
        ("POST /w/_rollover", r#"{"conditions":{"max_docs":1000000}"#),
        ("POST /r/_count", r#"{"query":{"term":{"a":1}}"#),
        ("PUT /r/_mapping", r#"{"properties":{"#),
        ("PUT /r/_settings", r#"{"index":{"#),
        ("DELETE /_pit", r#"{"id":"#),
    ] {
        refused(1, line, body.as_bytes(), 400, eof);
    }
    refused(1, "PUT /r/_mapping", b"", 400, "request body is required");
    let r = c.call(0, "GET", "/_alias/w", "");
    assert_eq!(r.as_object().unwrap().keys().collect::<Vec<_>>(), ["r"]);
    // documents of bytes that are no text
    let bad = b"{\"a\":1,\"o\":{\"x\":\"\xff\xfe\"}}";
    refused(1, "PUT /r/_doc/1", bad, 400, "document_parsing_exception");
    let mut bulk = b"{\"index\":{\"_index\":\"r\",\"_id\":\"1\"}}\n".to_vec();
    bulk.extend(bad);
    bulk.extend(b"\n{\"index\":{\"_index\":\"r\",\"_id\":\"2\"}}\n{\"a\":2,\"o\":{\"x\":1,\"y\":2}}\n");
    let (st, r) = c.try_send(2, "POST", "/_bulk", &bulk).unwrap();
    let of = |i: usize| r["items"][i]["index"]["status"].clone();
    assert_eq!((st, of(0), of(1)), (200, json!(400), json!(201)), "{r}");
    // a document as it was asked for
    for n in 0..3 {
        let r = c.call(n, "GET", "/r/_doc/2?_source_includes=o&_source_excludes=o.y", "");
        assert_eq!(r["_source"], json!({"o": {"x": 1}}), "{r}");
        let r = c.call(n, "GET", "/r/_doc/2?_source=a", "");
        assert_eq!(r["_source"], json!({"a": 2}), "{r}");
        let r = c.call(n, "GET", "/r/_doc/2?_source=false", "");
        assert!(r.get("_source").is_none() && r["found"] == true, "{r}");
        let (st, r) = c.try_call(n, "GET", "/r/_doc/2?realtime=false", "").unwrap();
        assert_eq!((st, &r["found"]), (404, &json!(false)), "{r}");
    }
    // an update of a document that has changed
    let at = c.call(0, "GET", "/r/_doc/2", "");
    let cas = format!("if_seq_no={}&if_primary_term={}", at["_seq_no"], at["_primary_term"]);
    let up = r#"{"doc":{"a":3}}"#;
    c.call(1, "POST", &format!("/r/_update/2?{cas}"), up);
    refused(
        2,
        &format!("POST /r/_update/2?{cas}"),
        up.as_bytes(),
        409,
        "version_conflict",
    );
    let line = json!({"update": {"_index": "r", "_id": "2", "if_seq_no": at["_seq_no"], "if_primary_term": at["_primary_term"]}});
    let r = c.call(0, "POST", "/_bulk", &format!("{line}\n{up}\n"));
    assert_eq!(r["items"][0]["update"]["status"], 409, "{r}");
    // ... with the condition in its body, too, and what an update answers with
    let up = json!({"doc": {"a": 4}, "if_seq_no": at["_seq_no"], "if_primary_term": at["_primary_term"]}).to_string();
    refused(1, "POST /r/_update/2", up.as_bytes(), 409, "version_conflict");
    for n in 0..3 {
        let line = r#"{"update":{"_index":"r","_id":"2","_source":"*.x"}}"#;
        let bulk = format!("{line}\n{{\"doc\":{{\"a\":3}},\"detect_noop\":\"true\"}} x\n");
        let r = c.call(n, "POST", "/_bulk?_source=a", &bulk);
        let u = &r["items"][0]["update"];
        assert_eq!(
            (&u["result"], &u["get"]["_source"]),
            (&json!("noop"), &json!({"o": {"x": 1}})),
            "{r}"
        );
        let up = br#"{"doc":{"a":3}}"#;
        let (_, r) = c.try_send(n, "POST", "/r/_update/2?_source_excludes=*.y", up).unwrap();
        assert_eq!(r["get"]["_source"], json!({"a": 3, "o": {"x": 1}}), "{r}");
        // one that is none refuses all of the request: no index is made for the rest of it
        let bulk =
            b"{\"index\":{\"_index\":\"fresh\"}}\n{}\n{\"update\":{\"_index\":\"r\",\"_id\":\"2\"}}\n{\"foo\":1}\n";
        refused(n, "POST /_bulk", bulk, 400, "[1:2] [UpdateRequest] unknown field [foo]");
        refused(n, "POST /fresh/_update/1", b"{}", 400, "script or doc is missing");
        let (st, _) = c.try_call(n, "GET", "/fresh", "").unwrap();
        assert_eq!(st, 404);
    }
    // segments: without a number as many as the policy leaves
    let count = |n: usize| {
        let r = c.call(n, "GET", "/_cat/segments/seg?format=json", "");
        r.as_array().unwrap().len()
    };
    c.call(0, "PUT", "/seg", r#"{"settings":{"number_of_replicas":1}}"#);
    for i in 0..4 {
        c.call(i % 3, "PUT", &format!("/seg/_doc/{i}?refresh=true"), r#"{"a":1}"#);
    }
    c.call(1, "POST", "/seg/_forcemerge", "");
    let before = count(0);
    assert!(before > 1, "{before}");
    let what = "Failed to parse int parameter [max_num_segments] with value [x]";
    refused(1, "POST /seg/_forcemerge?max_num_segments=x", b"", 400, what);
    let both = "POST /seg/_forcemerge?max_num_segments=1&only_expunge_deletes=true";
    refused(1, both, b"", 400, "mutually exclusive");
    c.call(1, "DELETE", "/seg/_doc/0?refresh=true", "");
    c.call(1, "POST", "/seg/_forcemerge?only_expunge_deletes=true", "");
    let r = c.call(2, "GET", "/_cat/indices/seg?format=json", "");
    assert_eq!(
        (&r[0]["docs.count"], &r[0]["docs.deleted"]),
        (&json!("3"), &json!("0")),
        "{r}"
    );
    c.call(1, "POST", "/seg/_forcemerge?max_num_segments=1", "");
    assert_eq!(count(2), 1);
}

/// A request makes the time of a scroll or a point in time longer, never shorter, and a search for neighbours in a point in time
/// stays in it.
#[test]
fn contexts_live_as_long_as_the_last_request_says() {
    let c = Cluster::start("contexts");
    let m = r#"{"settings":{"number_of_shards":2,"number_of_replicas":1},"mappings":{"properties":{"v":{"type":"dense_vector","dims":2}}}}"#;
    for index in ["in", "out"] {
        c.call(0, "PUT", &format!("/{index}"), m);
        let docs: String = (0..6)
            .map(|i| format!("{{\"index\":{{}}}}\n{{\"v\":[{i},1],\"n\":{i}}}\n"))
            .collect();
        c.call(1, "POST", &format!("/{index}/_bulk?refresh=true"), &docs);
    }
    let pit = c.call(0, "POST", "/in/_pit?keep_alive=2s", "")["id"].clone();
    let scroll = c.call(0, "POST", "/in/_search?scroll=2s&size=1", "")["_scroll_id"].clone();
    let near = json!({"pit": {"id": pit, "keep_alive": "5m"},
        "knn": {"field": "v", "query_vector": [1, 1], "k": 12, "num_candidates": 50}, "size": 20});
    let r = c.call(1, "POST", "/_search", &near.to_string());
    assert_eq!(hits(&r).count(), 6, "{r}");
    assert!(hits(&r).all(|h| h["_index"] == "in"), "{r}");
    let next = json!({"scroll_id": scroll, "scroll": "5m"}).to_string();
    c.call(2, "POST", "/_search/scroll", &next);
    std::thread::sleep(Duration::from_millis(3500));
    let r = c.call(2, "POST", "/_search", &json!({"pit": {"id": pit}}).to_string());
    assert_eq!(hits(&r).count(), 6, "{r}");
    assert_eq!(hits(&c.call(0, "POST", "/_search/scroll", &next)).count(), 1);
    for (path, body) in [
        ("/_search", json!({"pit": {"id": pit, "keep_alive": "x"}})),
        ("/_search/scroll", json!({"scroll_id": scroll, "scroll": "30d"})),
    ] {
        let (st, r) = c.try_call(1, "POST", path, &body.to_string()).unwrap();
        assert_eq!(st, 400, "{r}");
    }
}

/// A write whose way to the store fails is sent again until it is safe, and is done once.
#[cfg(unix)]
#[test]
fn a_write_the_store_does_not_take_at_first_is_done_once() {
    use std::os::unix::fs::PermissionsExt;
    let c = Cluster::start("once");
    let m = r#"{"settings":{"number_of_shards":1,"number_of_replicas":0,"refresh_interval":"-1"}}"#;
    c.call(0, "PUT", "/o", m);
    for i in 0..3 {
        c.call(0, "PUT", &format!("/o/_doc/{i}"), r#"{"n":0}"#);
    }
    let of = c.dir.join("store/idx");
    let uuid = std::fs::read_dir(&of).unwrap().next().unwrap().unwrap().path();
    // (the journal of the shard: what a write has to get there before it is answered)
    let wal = uuid.join("0/wal");
    let mode = |m: u32| std::fs::set_permissions(&wal, std::fs::Permissions::from_mode(m)).unwrap();
    let answered = std::sync::atomic::AtomicUsize::new(0);
    mode(0o500);
    let before = rdb_common::thread::scope(|s| {
        for n in 0..3 {
            let (c, answered) = (&c, &answered);
            s.spawn(move || {
                let up = r#"{"script":"ctx._source.n += 1"}"#;
                c.call(n, "POST", &format!("/o/_update/{n}"), up);
                answered.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            });
        }
        std::thread::sleep(Duration::from_millis(1500));
        let before = answered.load(std::sync::atomic::Ordering::SeqCst);
        mode(0o700);
        before
    });
    assert_eq!(
        before, 0,
        "the store took writes all the same (permissions do not hold for root)"
    );
    for i in 0..3 {
        let r = c.call(i, "GET", &format!("/o/_doc/{i}"), "");
        assert_eq!((&r["_source"]["n"], &r["_version"]), (&json!(1), &json!(2)), "{r}");
    }
}

/// Mappings changed from every node at once, while documents bring fields of their own: nothing is lost, and every field
/// has its own column.
#[test]
fn mappings_changed_at_once_keep_every_field_and_its_column() {
    let c = Cluster::start("columns");
    let m = r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"mappings":{"properties":{"k":{"type":"keyword"}}}}"#;
    c.call(0, "PUT", "/m", m);
    const EACH: usize = 6;
    rdb_common::thread::scope(|s| {
        for n in 0..3 {
            let c = &c;
            s.spawn(move || {
                for i in 0..EACH {
                    let f = json!({"properties": {format!("put{n}_{i}"): {"type": "keyword"}}, "_meta": {"last": i}});
                    c.call(n, "PUT", "/m/_mapping", &f.to_string());
                }
            });
            s.spawn(move || {
                for i in 0..EACH {
                    let d = json!({format!("dyn{n}_{i}"): 1000 * n + i});
                    c.call((n + 1) % 3, "PUT", &format!("/m/_doc/{n}_{i}"), &d.to_string());
                }
            });
        }
    });
    let all: String = (0..3)
        .flat_map(|n| (0..EACH).map(move |i| (n, i)))
        .map(|(n, i)| {
            let d = json!({format!("put{n}_{i}"): format!("p{n}{i}")});
            format!("{{\"index\":{{\"_id\":\"p{n}_{i}\"}}}}\n{d}\n")
        })
        .collect();
    let r = c.call(1, "POST", "/m/_bulk?refresh=true", &all);
    assert_eq!(r["errors"], json!(false), "{r}");
    for node in 0..3 {
        let m = c.call(node, "GET", "/m/_mapping", "");
        let props = &m["m"]["mappings"]["properties"];
        for (n, i) in (0..3).flat_map(|n| (0..EACH).map(move |i| (n, i))) {
            assert_eq!(props[format!("put{n}_{i}")]["type"], "keyword", "{node}: {props}");
            assert_eq!(props[format!("dyn{n}_{i}")]["type"], "long", "{node}: {props}");
            let q = json!({"size": 10, "query": {"bool": {"should": [
                {"term": {format!("put{n}_{i}"): format!("p{n}{i}")}},
                {"range": {format!("dyn{n}_{i}"): {"gte": 1000 * n + i, "lte": 1000 * n + i}}}]}}});
            let r = c.call(node, "POST", "/m/_search", &q.to_string());
            let mut ids: Vec<&str> = hits(&r).filter_map(|h| h["_id"].as_str()).collect();
            ids.sort();
            assert_eq!(ids, [format!("{n}_{i}"), format!("p{n}_{i}")], "{node}: {r}");
        }
    }
}

/// A node that is no master follows the cluster also when the first of its masters answers with an old state for ever.
#[test]
fn a_data_node_does_not_stay_with_a_master_that_stands_still() {
    use std::io::{Read, Write};
    let mut c = Cluster::start("standing");
    let stub = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = stub.local_addr().unwrap().port();
    rdb_common::thread::spawn(move || {
        for s in stub.incoming().flatten() {
            rdb_common::thread::spawn(move || {
                let mut s = s;
                let mut b = [0u8; 4096];
                while let Some(n) = s.read(&mut b).ok().filter(|n| *n > 0) {
                    // (it knows no leader, and has the state of long ago)
                    let (status, text) = match String::from_utf8_lossy(&b[..n]) {
                        r if r.contains("/state?since") => (
                            "200 OK",
                            r#"{"version":0,"nodes":{},"indices":{},"aliases":{},"repos":{}}"#,
                        ),
                        r if r.contains("/state/") => ("200 OK", "3"),
                        _ => (
                            "503 Service Unavailable",
                            r#"{"error":{"type":"master_not_discovered_exception","reason":"no elected master"},"status":503}"#,
                        ),
                    };
                    let head = format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\n\r\n", text.len());
                    let _ = s.write_all((head + text).as_bytes());
                }
            });
        }
    });
    c.ports.extend(free_ports(1));
    let node = c.spawn_data_node(3, at);
    c.nodes.push(node);
    let end = Instant::now() + Duration::from_secs(40);
    let seen = |c: &Cluster| {
        c.try_call(3, "GET", "/_cluster/health", "")
            .is_some_and(|(_, h)| h["number_of_data_nodes"] == 4)
    };
    while !seen(&c) {
        let log = || std::fs::read_to_string(c.dir.join("n3.log")).unwrap_or_default();
        let known = || c.call(0, "GET", "/_cat/nodes", "");
        assert!(
            Instant::now() < end,
            "the node does not know the cluster: {:?}\n{}",
            known(),
            log()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    c.call(0, "PUT", "/seen", "");
    c.call(3, "PUT", "/seen/_doc/1?refresh=true", "{}");
    assert_eq!(c.call(3, "GET", "/seen/_count", "")["count"], 1);
}

/// The hits of a group of `collapse` are those of the whole request, and what some shards refuse is said.
#[test]
fn groups_and_failed_shards_in_a_cluster() {
    let c = Cluster::start("groups");
    let m = r#"{"settings":{"number_of_shards":3,"number_of_replicas":0},"mappings":{"properties":{"b":{"type":"keyword"}}}}"#;
    c.call(0, "PUT", "/g", m);
    for i in 0..12 {
        let d = format!(r#"{{"n":{i},"b":"{}","c":{}}}"#, ["x", "y"][i % 2], i % 3);
        c.call(i % 3, "PUT", &format!("/g/_doc/{i}"), &d);
    }
    c.call(0, "POST", "/g/_refresh", "");
    let m =
        r#"{"settings":{"number_of_shards":2,"number_of_replicas":0},"mappings":{"properties":{"b":{"type":"text"}}}}"#;
    c.call(0, "PUT", "/t", m);
    c.call(0, "PUT", "/t/_doc/1?refresh=true", r#"{"b":"x"}"#);
    let body = r#"{"query":{"range":{"n":{"gte":2}}},
        "post_filter":{"term":{"c":0}},"sort":["n"],"collapse":{"field":"b","inner_hits":{"name":"g","size":9,"sort":["n"]}}}"#;
    for node in 0..3 {
        let r = c.call(node, "POST", "/g/_search", body);
        let of = |h: &J| ids(&h["inner_hits"]["g"]);
        let groups: Vec<Vec<u32>> = hits(&r).map(of).collect();
        assert_eq!(groups, [vec![3, 9], vec![6]], "{r}");
        let r = c.call(node, "POST", "/g,t/_search", r#"{"sort":["b"],"size":20}"#);
        assert_eq!(hits(&r).count(), 12);
        let sh = &r["_shards"];
        assert_eq!((&sh["total"], &sh["failed"]), (&json!(5), &json!(2)), "{sh}");
        assert_eq!(sh["failures"][0]["index"], "t");
        let strict = "/g,t/_search?allow_partial_search_results=false";
        let (status, r) = c.try_call(node, "POST", strict, r#"{"sort":["b"]}"#).unwrap();
        assert_eq!(
            (status, &r["error"]["reason"]),
            (400, &json!("Partial shards failure")),
            "{r}"
        );
        let (status, r) = c.try_call(node, "POST", "/t/_search", r#"{"sort":["b"]}"#).unwrap();
        assert_eq!(
            (status, &r["error"]["reason"]),
            (400, &json!("all shards failed")),
            "{r}"
        );
        let hl = r#"{"query":{"match":{"b":"x"}},"highlight":{"fields":{"b":{"foo":1}}}}"#;
        assert_eq!(c.try_call(node, "POST", "/t/_search", hl).unwrap().0, 400);
    }
}

/// What tells about nodes and shards tells about those of the whole cluster, whichever node is asked.
#[test]
fn every_node_and_copy_is_described() {
    let c = Cluster::start("described");
    let m = r#"{"settings":{"number_of_shards":2,"number_of_replicas":1,"refresh_interval":"-1"}}"#;
    c.call(0, "PUT", "/d", m);
    c.call(
        0,
        "PUT",
        "/far",
        r#"{"settings":{"number_of_shards":1,"number_of_replicas":5}}"#,
    );
    c.call(0, "PUT", "/d/_doc/1?refresh=true", r#"{"a":1}"#);
    let green = "/_cluster/health/d?wait_for_status=green&timeout=30s";
    assert_eq!(c.call(1, "GET", green, "")["timed_out"], false);
    let count = |v: &J| v.as_array().map_or(0, Vec::len);
    for n in 0..3 {
        let nodes = c.call(n, "GET", "/_cat/nodes?format=json&h=name,master,heap.percent", "");
        let masters = nodes.as_array().unwrap().iter().filter(|x| x["master"] == "*");
        assert_eq!((count(&nodes), masters.count()), (3, 1), "{nodes}");
        assert!(
            nodes.as_array().unwrap().iter().all(|x| x["heap.percent"] != ""),
            "{nodes}"
        );
        let h = c.call(n, "GET", "/_cat/health?format=json", "");
        let of = |k: &str| h[0][k].as_str().unwrap().to_string();
        assert_eq!(
            (of("node.total"), of("node.data"), of("pri")),
            ("3".into(), "3".into(), "3".into()),
            "{h}"
        );
        assert_eq!(of("status"), "yellow", "{h}");
        let master = c.call(n, "GET", "/_cat/master?format=json", "");
        assert!(master[0]["id"].as_str().is_some_and(|x| x != "-"), "{master}");
        for path in ["/_nodes", "/_nodes/stats"] {
            let r = c.call(n, "GET", path, "");
            assert_eq!(
                r["_nodes"],
                serde_json::json!({"total": 3, "successful": 3, "failed": 0}),
                "{r}"
            );
            assert_eq!(r["nodes"].as_object().unwrap().len(), 3);
        }
        assert_eq!(c.call(n, "GET", "/_nodes/_master/os", "")["_nodes"]["total"], 1);
        assert_eq!(c.call(n, "GET", "/_nodes/_local/stats/os", "")["_nodes"]["total"], 1);
        let r = c.call(n, "GET", "/d/_recovery", "");
        assert_eq!(count(&r["d"]["shards"]), 4, "{r}");
        let peers = r["d"]["shards"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|s| s["type"] == "PEER");
        assert!(
            peers.clone().all(|s| s["source"]["id"] != s["target"]["id"]) && peers.count() == 2,
            "{r}"
        );
        assert_eq!(count(&c.call(n, "GET", "/_cat/recovery/d?format=json", "")), 4);
        let r = c.call(n, "GET", "/d/_search_shards", "");
        assert!(r["shards"].as_array().unwrap().iter().all(|s| count(s) == 2), "{r}");
        let r = c.call(n, "GET", "/_cat/shards/d?format=json", "");
        let docs = |x: &J| x["docs"].as_str().unwrap().parse::<u64>().unwrap();
        assert_eq!(r.as_array().unwrap().iter().map(docs).sum::<u64>(), 2, "{r}");
        let r = c.call(n, "GET", "/_cat/allocation?format=json", "");
        let shards = |x: &J| x["shards"].as_str().unwrap().parse::<u64>().unwrap();
        assert_eq!(
            (count(&r), r.as_array().unwrap().iter().map(shards).sum::<u64>()),
            (4, 10),
            "{r}"
        );
        let r = c.call(n, "GET", "/_cluster/allocation/explain", "");
        assert_eq!(
            (r["index"].as_str(), r["primary"].as_bool()),
            (Some("far"), Some(false)),
            "{r}"
        );
        assert_eq!(count(&r["node_allocation_decisions"]), 3, "{r}");
        let one = r#"{"index":"d","shard":1,"primary":true}"#;
        let r = c.call(n, "GET", "/_cluster/allocation/explain", one);
        assert_eq!(r["current_state"], "started", "{r}");
    }
}

/// The statistics of all shards are used inside nested queries too: with them the scores are those of one shard.
#[test]
fn nested_queries_score_by_the_words_of_all_shards() {
    let c = Cluster::start("nesteddfs");
    for (index, shards) in [("one", 1), ("three", 3)] {
        let m = json!({"settings": {"number_of_shards": shards, "number_of_replicas": 0},
            "mappings": {"properties": {"o": {"type": "nested", "properties": {"t": {"type": "text"}, "k": {"type": "keyword"}}}}}});
        c.call(0, "PUT", &format!("/{index}"), &m.to_string());
        for i in 0..30 {
            let objects: Vec<J> = (0..=i % 3)
                .map(|j| json!({"t": format!("red {}", "blue ".repeat((i * j) % 5)), "k": format!("k{}", i % 7)}))
                .collect();
            c.call(
                0,
                "PUT",
                &format!("/{index}/_doc/{i}"),
                &json!({"o": objects}).to_string(),
            );
        }
        c.call(0, "POST", &format!("/{index}/_refresh"), "");
    }
    for q in [json!({"match": {"o.t": "red blue"}}), json!({"term": {"o.k": "k3"}})] {
        let q = json!({"size": 30, "query": {"nested": {"path": "o", "query": q}}});
        let of = |index: &str| {
            let r = c.call(
                1,
                "POST",
                &format!("/{index}/_search?search_type=dfs_query_then_fetch"),
                &q.to_string(),
            );
            let mut all: Vec<(u32, String)> = hits(&r).map(|h| (id(h), h["_score"].to_string())).collect();
            all.sort();
            all
        };
        let one = of("one");
        assert!(!one.is_empty());
        assert_eq!(of("three"), one, "{q}");
    }
}

/// `_all` closes the scrolls of every node, whichever is asked, and leaves the points in time.
#[test]
fn all_scrolls_are_closed_through_any_node() {
    let c = Cluster::start("scrollall");
    c.filtered("s");
    let (status, r) = c.try_call(0, "DELETE", "/_search/scroll/_all", "").unwrap();
    assert_eq!((status, &r["num_freed"]), (404, &json!(0)), "{r}");
    let open = |n: usize| c.call(n, "POST", "/s/_search?scroll=1m&size=2", "")["_scroll_id"].clone();
    let scrolls: Vec<J> = (0..3).map(open).collect();
    let pit = c.call(0, "POST", "/s/_pit?keep_alive=1m", "")["id"].clone();
    let r = c.call(1, "DELETE", "/_search/scroll/_all", "");
    assert_eq!((&r["succeeded"], &r["num_freed"]), (&json!(true), &json!(3)), "{r}");
    for (n, id) in scrolls.iter().enumerate() {
        let next = json!({"scroll": "1m", "scroll_id": id}).to_string();
        let (status, r) = c.try_call(n, "POST", "/_search/scroll", &next).unwrap();
        assert_eq!(status, 404, "{r}");
    }
    let on_pit = json!({"pit": {"id": pit}, "size": 50}).to_string();
    assert_eq!(hits(&c.call(2, "POST", "/_search", &on_pit)).count(), 12);
}

/// Every role holds on every node, also where the documents are on another one; the paths between the nodes are open to
/// nobody without the secret of the cluster.
#[test]
fn roles_hold_on_every_node() {
    let users = "root:admin:pw\nwrite:write:pw\nread:read:pw\nwatch:monitor:pw\npart:read=r*:pw\n";
    const ROOT: &str = "Basic cm9vdDpwdw==";
    let mut c = Cluster::start_users("roles", users, ROOT);
    c.filtered("r");
    c.filtered("other");
    let doc = r#"{"k":"z","n":1}"#;
    let line = "{\"index\":{\"_index\":\"r\",\"_id\":\"b\"}}\n{\"k\":\"z\"}\n";
    // (write, read, watch, part, nobody, a wrong password)
    let users = [
        ("Basic d3JpdGU6cHc=", 200, 200, 200, 403),
        ("Basic cmVhZDpwdw==", 200, 200, 403, 403),
        ("Basic d2F0Y2g6cHc=", 403, 403, 403, 403),
        ("Basic cGFydDpwdw==", 200, 403, 403, 403),
        ("none", 401, 401, 401, 401),
        ("Basic cmVhZDpubw==", 401, 401, 401, 401),
    ];
    for (user, read, other, write, manage) in users {
        c.auth = Some(user);
        for n in 0..3 {
            // (201 is the 200 of a document that is new)
            let status = |method: &str, path: &str, body: &str| {
                let (st, r) = c.try_call(n, method, path, body).unwrap();
                (if st == 201 { 200 } else { st }, r)
            };
            // (the documents of six shards: most of them are on other nodes)
            for i in 1..=6 {
                assert_eq!(status("GET", &format!("/r/_doc/{i}"), "").0, read, "{user} {n}");
                assert_eq!(status("GET", &format!("/other/_doc/{i}"), "").0, other, "{user} {n}");
                assert_eq!(status("PUT", &format!("/r/_doc/w{i}"), doc).0, write, "{user} {n}");
            }
            let (st, r) = status("POST", "/r/_search?size=0", "");
            assert_eq!(st, read, "{user} {n} {r}");
            assert_eq!(status("POST", "/_bulk", line).0, write, "{user} {n}");
            assert_eq!(status("PUT", "/r/_settings", r#"{"refresh_interval":"1s"}"#).0, manage);
            assert_eq!(status("DELETE", "/other", "").0, manage, "{user} {n}");
        }
    }
    // the paths between the nodes: with the role of an administrator too
    for user in [ROOT, "Basic cmVhZDpwdw==", "none"] {
        c.auth = Some(user);
        for n in 0..3 {
            for (method, path) in [
                ("GET", "/_internal/state"),
                ("GET", "/_internal/raft/status"),
                ("POST", "/_internal/raft/propose"),
                ("POST", "/_internal/raft/prevote"),
                ("POST", "/_internal/shard/bulk"),
                ("POST", "/_internal/shard/get"),
                ("POST", "/_internal/ctx/close"),
                ("POST", "//_internal/shard/get"),
            ] {
                let (st, r) = c.try_call(n, method, path, "{}").unwrap();
                assert!(matches!(st, 401 | 403), "{user} {method} {path}: {st} {r}");
            }
        }
    }
    c.auth = Some(ROOT);
    assert_eq!(c.docs("other").len(), 12);
}

/// Documents that a node acknowledged are found after `kill -9` of the node with the primaries, refreshed or not.
#[test]
fn acknowledged_documents_outlive_the_node_of_their_primary() {
    let mut c = Cluster::start("docskill");
    c.call(
        0,
        "PUT",
        "/d",
        r#"{"settings":{"number_of_shards":3,"number_of_replicas":1,"refresh_interval":"-1"}}"#,
    );
    let routing = |c: &Cluster, node: usize| {
        let s = c.try_call(node, "GET", "/_cluster/state", "")?.1;
        s["indices"]["d"]["routing"].as_array().cloned()
    };
    let end = Instant::now() + Duration::from_secs(60);
    while c
        .try_call(0, "GET", "/_cluster/health", "")
        .is_none_or(|r| r.1["status"] != "green")
    {
        assert!(Instant::now() < end, "the copies do not start");
        std::thread::sleep(Duration::from_millis(100));
    }
    let first = routing(&c, 0).expect("routing")[0]["primary"].clone();
    let p = (0..3)
        .find(|i| first == json!(format!("n{i}")))
        .expect("the node of the primary");
    let rest: Vec<usize> = (0..3).filter(|&i| i != p).collect();
    let stop = std::sync::atomic::AtomicBool::new(false);
    let acked = std::sync::atomic::AtomicUsize::new(0);
    let mut new = None;
    let ids: Vec<String> = rdb_common::thread::scope(|s| {
        let (c1, stop, acked, rest) = (&c, &stop, &acked, &rest);
        let _ends = Ends(stop);
        let writers: Vec<_> = (0..3)
            .map(|w| {
                s.spawn(move || {
                    let mut told = Vec::new();
                    for round in 0.. {
                        if stop.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        let ids: Vec<String> = (0..10).map(|i| format!("w{w}r{round}i{i}")).collect();
                        let body: String = ids
                            .iter()
                            .map(|id| format!("{{\"index\":{{\"_id\":\"{id}\"}}}}\n{{\"n\":{round}}}\n"))
                            .collect();
                        // (through a node that stays)
                        let r = c1.try_call(rest[w % 2], "POST", "/d/_bulk", &body);
                        let items = r.and_then(|r| r.1["items"].as_array().cloned()).unwrap_or_default();
                        for (id, it) in ids.into_iter().zip(items) {
                            if it["index"]["status"].as_u64().is_some_and(|s| s < 300) {
                                told.push(id);
                                acked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    }
                    told
                })
            })
            .collect();
        let wait = |n: usize, what: &str| {
            let end = Instant::now() + Duration::from_secs(90);
            while acked.load(std::sync::atomic::Ordering::Relaxed) < n {
                assert!(Instant::now() < end, "{what}: the writers do not get on");
                std::thread::sleep(Duration::from_millis(20));
            }
        };
        wait(300, "at the start");
        let killed = Command::new("sh")
            .args(["-c", &format!("kill -9 {}", c1.nodes[p].id())])
            .status();
        assert!(killed.is_ok_and(|s| s.success()));
        // (until another copy is the primary, and has taken writes)
        let end = Instant::now() + Duration::from_secs(90);
        loop {
            let now = routing(c1, rest[0]).unwrap_or_default();
            if !now.is_empty() && now.iter().all(|r| r["primary"].is_string() && r["primary"] != first) {
                new = Some(now);
                break;
            }
            assert!(Instant::now() < end, "no copy was promoted: {now:?}");
            std::thread::sleep(Duration::from_millis(100));
        }
        wait(acked.load(std::sync::atomic::Ordering::Relaxed) + 300, "after the kill");
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        writers.into_iter().flat_map(|w| w.join().unwrap()).collect()
    });
    assert!(new.is_some() && ids.len() >= 600);
    let lost = |c: &Cluster, node: usize| -> Vec<String> {
        let gone = |part: &[String]| {
            let r = c.call(node, "POST", "/d/_mget", &json!({"ids": part}).to_string());
            let docs = r["docs"].as_array().expect("docs").clone();
            assert_eq!(docs.len(), part.len());
            docs.into_iter()
                .filter(|d| d["found"] != json!(true))
                .map(|d| d.to_string())
                .collect::<Vec<_>>()
        };
        ids.chunks(1000).flat_map(gone).collect()
    };
    assert_eq!(lost(&c, rest[0]), Vec::<String>::new(), "of {}", ids.len());
    // and the searches find them
    c.call(rest[1], "POST", "/d/_refresh", "");
    let n = c.call(rest[1], "GET", "/d/_count", "")["count"]
        .as_u64()
        .expect("count");
    assert!(n >= ids.len() as u64, "{n} of {}", ids.len());
    // the node that was killed comes back: with what it has not heard of
    let _ = c.nodes[p].wait();
    c.nodes[p] = c.spawn(p);
    let end = Instant::now() + Duration::from_secs(90);
    while c
        .try_call(p, "GET", "/_cluster/health", "")
        .is_none_or(|r| r.1["status"] != "green")
    {
        assert!(Instant::now() < end, "the node does not come back");
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(lost(&c, p), Vec::<String>::new(), "after its return");
}

/// A master that stood still for longer than an election takes finds the leader and its term as they were.
#[cfg(unix)]
#[test]
fn a_master_that_was_frozen_does_not_depose_the_leader() {
    let c = Cluster::start("frozen");
    let status = |n: usize| {
        let r = ureq::get(&format!("http://127.0.0.1:{}/_internal/raft/status", c.ports[n]))
            .set("x-ryntar-cluster-auth", "a secret of this test only")
            .call()
            .expect("the status of a master");
        serde_json::from_str::<J>(&r.into_string().unwrap()).unwrap()
    };
    // (every node knows the leader)
    let end = Instant::now() + Duration::from_secs(30);
    let (leader, term) = loop {
        let all: Vec<J> = (0..3).map(status).collect();
        if all[0]["leader"].is_string() && (1..3).all(|i| all[i]["leader"] == all[0]["leader"]) {
            break (all[0]["leader"].clone(), all[0]["term"].clone());
        }
        assert!(Instant::now() < end, "no leader: {all:?}");
        std::thread::sleep(Duration::from_millis(50));
    };
    let frozen = (0..3).find(|i| leader != json!(format!("n{i}"))).unwrap();
    let signal = |s: &str| {
        let ok = Command::new("sh")
            .args(["-c", &format!("kill {s} {}", c.nodes[frozen].id())])
            .status();
        assert!(ok.is_ok_and(|s| s.success()), "kill {s}");
    };
    for _ in 0..3 {
        signal("-STOP");
        std::thread::sleep(Duration::from_secs(4));
        signal("-CONT");
        std::thread::sleep(Duration::from_secs(2));
        for n in 0..3 {
            let s = status(n);
            assert_eq!((&s["leader"], &s["term"]), (&leader, &term), "n{n}: {s}");
        }
    }
}

/// What Kibana asks of a cluster: the options of index expressions, scripted fields, tasks, searches that go on without
/// their client, streams and templates, asked of every node.
#[test]
fn a_cluster_answers_a_client_as_one_node_does() {
    let c = Cluster::start("client");
    let m = r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"aliases":{"al":{}},
        "mappings":{"properties":{"k":{"type":"keyword"},"n":{"type":"long"},"at":{"type":"date"}}}}"#;
    c.call(0, "PUT", "/d", m);
    for i in 0..12 {
        let d = json!({"k": format!("k{}", i % 3), "n": i, "at": format!("2026-01-{:02}T00:00:00Z", i + 1)});
        c.call(i % 3, "PUT", &format!("/d/_doc/{i}"), &d.to_string());
    }
    c.call(0, "POST", "/d/_refresh", "");
    let auto = r#"{"settings":{"number_of_shards":1,"auto_expand_replicas":"0-1"}}"#;
    c.call(1, "PUT", "/auto", auto);
    let r = c.call(2, "GET", "/auto/_settings", "");
    assert_eq!(r["auto"]["settings"]["index"]["number_of_replicas"], "1", "{r}");
    let lz = r#"{"index_patterns":["lz*"],"data_stream":{},"template":{"settings":{"hidden":true}}}"#;
    c.call(0, "PUT", "/_index_template/lz", lz);
    c.call(1, "PUT", "/_data_stream/lz1", "");
    for n in 0..3 {
        // options
        let status = |path: &str| c.try_call(n, "GET", path, "").expect("an answer").0;
        assert_eq!(c.call(n, "GET", "/nope,.nope_1?ignore_unavailable=true", ""), json!({}));
        assert_eq!(status("/nope"), 404);
        assert_eq!(status("/d,nope/_search"), 404);
        let r = c.call(n, "GET", "/d,nope/_search?ignore_unavailable=true&size=0", "");
        assert_eq!(r["hits"]["total"]["value"], 12, "{r}");
        assert_eq!(status("/no*/_count?allow_no_indices=false"), 404);
        let forced = |refresh: &str| {
            c.call(n, "PUT", &format!("/auto/_doc/w?refresh={refresh}"), "{}")["forced_refresh"].clone()
        };
        assert_eq!((forced("wait_for"), forced("true")), (J::Null, json!(true)));
        let child = r#"{"query":{"has_child":{"type":"x","query":{"match_all":{}}}}}"#;
        for path in ["/d/_count", "/d/_search"] {
            let (status, r) = c.try_call(n, "POST", path, child).expect("an answer");
            let (error, of) = (&r["error"]["type"], &r["error"]["failed_shards"][0]["reason"]["type"]);
            assert_eq!(
                (status, error, of),
                (
                    400,
                    &json!("search_phase_execution_exception"),
                    &json!("query_shard_exception")
                ),
                "{path} {r}"
            );
        }
        let r = c.call(n, "GET", "/d/_segments", "");
        assert_eq!(r["indices"]["d"]["shards"].as_object().map(|s| s.len()), Some(3), "{r}");
        assert_eq!(r["_shards"]["failed"], 0, "{r}");
        // (a name that is not there keeps the others from being deleted, unless it may be missing)
        c.call(n, "PUT", "/gone", "");
        let delete = |path: &str| c.try_call(n, "DELETE", path, "").expect("an answer").0;
        assert_eq!((delete("/gone,nope"), status("/gone")), (404, 200));
        assert_eq!(delete("/gone,nope?ignore_unavailable=true"), 200);
        assert_eq!(
            (
                status("/gone"),
                delete("/nope?ignore_unavailable=true"),
                delete("/nope")
            ),
            (404, 200, 404)
        );
        let r = c.call(n, "GET", "/no*/_search?rest_total_hits_as_int=true", "");
        assert_eq!((&r["hits"]["total"], &r["_shards"]["total"]), (&json!(0), &json!(0)));
        assert!(c.call(n, "GET", "/d,nope?ignore_unavailable=true", "")["d"].is_object());
        assert_eq!(
            c.call(n, "GET", "/_alias/al", ""),
            json!({"d": {"aliases": {"al": {}}}})
        );
        // runtime fields and dates as bounds
        let q = json!({
            "size": 0, "runtime_mappings": {"twice": {"type": "long",
                "script": "if (doc['n'].size() == 0) { return; } long x = doc['n'].value; emit(x * 2);"}},
            "query": {"range": {"twice": {"gte": 10}}},
            "aggs": {"s": {"sum": {"field": "twice"}},
                "r": {"range": {"field": "at", "ranges": [{"from": "2026-01-07", "to": "now+100y"}]}}}
        });
        let r = c.call(n, "POST", "/d/_search", &q.to_string());
        assert_eq!(r["hits"]["total"]["value"], 7, "{r}");
        assert_eq!(r["aggregations"]["s"]["value"], 112.0, "{r}");
        assert_eq!(r["aggregations"]["r"]["buckets"][0]["doc_count"], 6, "{r}");
        // an update answers with the document
        let up = r#"{"script":{"source":"ctx._source.m = params.v","params":{"v":7}},"_source":["m"]}"#;
        let r = c.call(n, "POST", &format!("/d/_update/{n}"), up);
        assert_eq!(r["get"]["_source"], json!({"m": 7}), "{r}");
        // a search kept for later
        let r = c.call(
            n,
            "POST",
            "/d/_async_search?wait_for_completion_timeout=10s&keep_on_completion=true",
            r#"{"size":0,"aggs":{"k":{"terms":{"field":"k"}}}}"#,
        );
        assert_eq!(
            r["response"]["aggregations"]["k"]["buckets"].as_array().unwrap().len(),
            3,
            "{r}"
        );
        let id = r["id"].as_str().expect("an id");
        assert_eq!(
            c.call(n, "GET", &format!("/_async_search/{id}"), "")["is_running"],
            false
        );
        c.call(n, "DELETE", &format!("/_async_search/{id}"), "");
        // a task
        let r = c.call(
            n,
            "POST",
            "/d/_update_by_query?wait_for_completion=false&refresh=true&conflicts=proceed",
            "",
        );
        let task = r["task"].as_str().expect("a task");
        let r = c.call(
            n,
            "GET",
            &format!("/_tasks/{task}?wait_for_completion=true&timeout=30s"),
            "",
        );
        assert_eq!(
            (&r["completed"], &r["response"]["total"]),
            (&json!(true), &json!(12)),
            "{r}"
        );
        // a stream that rolls over with its next write, at whatever node
        let next = format!("-{:06}", n + 2);
        let r = c.call(n, "POST", "/lz1/_rollover?lazy=true", "");
        assert_eq!((&r["lazy"], &r["rolled_over"]), (&json!(true), &json!(false)), "{r}");
        let r = c.call(
            (n + 1) % 3,
            "POST",
            "/lz1/_doc",
            r#"{"@timestamp":"2026-12-25T00:00:00Z"}"#,
        );
        assert!(r["_index"].as_str().unwrap().ends_with(&next), "{r}");
        let r = c.call(n, "GET", "/_index_template/lz", "");
        let t = &r["index_templates"][0]["index_template"];
        assert_eq!(t["template"]["settings"]["index"]["hidden"], "true", "{r}");
    }
}

/// Each page of `_sql` may be asked of another node than the one before, and so may what is kept of a statement.
#[test]
fn pages_of_sql_are_read_at_any_node() {
    let c = Cluster::start("sqlpages");
    c.call(
        0,
        "PUT",
        "/p",
        r#"{"settings":{"number_of_shards":5,"number_of_replicas":0},
            "mappings":{"properties":{"k":{"type":"keyword"},"n":{"type":"long"}}}}"#,
    );
    let docs: String = (0..40)
        .map(|i| {
            format!(
                "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"k\":\"k{:02}\",\"n\":{i}}}\n",
                i % 13
            )
        })
        .collect();
    assert_eq!(c.call(1, "POST", "/p/_bulk?refresh=true", &docs)["errors"], false);
    for q in [
        "SELECT n, k FROM p ORDER BY n DESC",
        "SELECT k, SUM(n) FROM p GROUP BY k",
        "SELECT k, SUM(n) s FROM p GROUP BY k ORDER BY s DESC",
    ] {
        let whole = c.call(0, "POST", "/_sql", &json!({ "query": q }).to_string())["rows"].clone();
        let first = json!({"query": q, "fetch_size": 4}).to_string();
        let (mut v, mut rows, mut node) = (c.call(0, "POST", "/_sql", &first), vec![], 0);
        loop {
            rows.extend(v["rows"].as_array().unwrap().iter().cloned());
            let Some(cursor) = v["cursor"].as_str() else { break };
            node += 1;
            v = c.call(node % 3, "POST", "/_sql", &json!({ "cursor": cursor }).to_string());
        }
        assert!(node > 2, "{q}");
        assert_eq!(json!(rows), whole, "{q}");
        // (a cursor that was closed is there at no node)
        let v = c.call(1, "POST", "/_sql", &first);
        let cursor = json!({ "cursor": v["cursor"] }).to_string();
        assert_eq!(c.call(2, "POST", "/_sql/close", &cursor)["succeeded"], true, "{q}");
        for n in 0..3 {
            assert_eq!(c.try_call(n, "POST", "/_sql", &cursor).unwrap().0, 404, "{q}");
        }
    }
    let body = json!({"query": "SELECT n FROM p ORDER BY n", "fetch_size": 3, "keep_on_completion": true,
        "wait_for_completion_timeout": "20s"});
    for n in 0..3 {
        let v = c.call(n, "POST", "/_sql", &body.to_string());
        let id = v["id"].as_str().unwrap();
        for other in 0..3 {
            let got = c.call(other, "GET", &format!("/_sql/async/{id}?format=json"), "");
            assert_eq!(got["rows"], json!([[0], [1], [2]]), "{got}");
            let got = c.call(other, "GET", &format!("/_sql/async/status/{id}"), "");
            assert_eq!(got["completion_status"], 200, "{got}");
        }
        c.call((n + 1) % 3, "DELETE", &format!("/_sql/async/delete/{id}"), "");
        let path = format!("/_sql/async/{id}?format=json");
        assert_eq!(c.try_call(n, "GET", &path, "").unwrap().0, 404);
    }
}

/// ES|QL reads the columns of a shard on the node that has it: the rows are those of the `_source` of every document,
/// whichever node is asked, also through aliases with a filter or a routing, and no context is left behind.
#[test]
fn rows_of_esql_come_from_the_shards_of_all_nodes() {
    let c = Cluster::start("esqlrows");
    let props = json!({
        "n": {"type": "long"}, "k": {"type": "keyword"}, "at": {"type": "date"}, "t": {"type": "text"},
        "sc": {"type": "scaled_float", "scaling_factor": 100}, "g": {"type": "geo_point"}, "ip": {"type": "ip"},
        "b": {"type": "boolean"}, "d": {"type": "double"}, "u": {"type": "unsigned_long"}
    });
    let settings = json!({"number_of_shards": 5, "number_of_replicas": 1});
    let made = json!({"settings": settings, "mappings": {"properties": props}});
    c.call(0, "PUT", "/r1", &made.to_string());
    c.call(
        1,
        "PUT",
        "/r2",
        r#"{"mappings":{"properties":{"n":{"type":"integer"},"k":{"type":"text"}}}}"#,
    );
    let mut docs = String::new();
    for i in 0..3000 {
        let mut d = json!({"n": i, "k": [format!("k{}", i % 7), "all"], "at": 1767225600000i64 + i * 1000, "t": format!("word{} of", i % 3),
            "sc": i as f64 / 7.0, "g": {"lat": 1.5, "lon": i % 90}, "ip": format!("10.0.0.{}", i % 250), "b": i % 2 == 0, "d": i as f64 / 4.0, "u": 9_000_000_000_000_000_000u64});
        if i % 11 == 0 {
            d = json!({"n": i});
        }
        docs += &format!("{{\"index\":{{\"_index\":\"r1\",\"_id\":\"{i}\"}}}}\n{d}\n");
        if i % 10 == 0 {
            docs +=
                &format!("{{\"index\":{{\"_index\":\"r2\",\"_id\":\"{i}\"}}}}\n{{\"n\":{i},\"k\":\"some text\"}}\n");
        }
    }
    assert_eq!(c.call(2, "POST", "/_bulk?refresh=true", &docs)["errors"], false);
    c.call(
        0,
        "POST",
        "/r1/_delete_by_query?refresh=true",
        r#"{"query":{"term":{"n":17}}}"#,
    );
    let aliases = json!({"actions": [
        {"add": {"index": "r1", "alias": "some", "filter": {"term": {"k": "k3"}}}},
        {"add": {"index": "r1", "alias": "part", "search_routing": "7"}}
    ]});
    c.call(1, "POST", "/_aliases", &aliases.to_string());
    let esql = |node: usize, q: &str| c.call(node, "POST", "/_query", &json!({ "query": q }).to_string());
    for node in 0..3 {
        // (all of the rows once, with what each document has)
        let r = esql(node, "FROM r1 METADATA _id, _index, _source | KEEP _id, _index, n, k, at, t, sc, g, ip, b, d, u, _source | SORT n | LIMIT 5000");
        let rows = r["values"].as_array().unwrap();
        assert_eq!(rows.len(), 2999);
        for (row, i) in rows.iter().zip((0..3000).filter(|i| *i != 17)) {
            assert_eq!(
                (&row[0], &row[1], &row[2]),
                (&json!(i.to_string()), &json!("r1"), &json!(i))
            );
            assert_eq!(row[12]["n"], i, "{row}");
            if i % 11 == 0 {
                assert!((3..12).all(|k| row[k].is_null()), "{row}");
                continue;
            }
            assert_eq!(row[3], json!(["all", format!("k{}", i % 7)]));
            assert_eq!(row[4], format!("2026-01-01T00:{:02}:{:02}.000Z", i / 60, i % 60));
            assert_eq!(row[5], format!("word{} of", i % 3));
            assert_eq!(row[8], format!("10.0.0.{}", i % 250));
            assert_eq!(row[6], json!((i as f64 / 7.0 * 100.0).round() / 100.0));
            assert_eq!(row[7], format!("POINT ({}.0 1.5)", i % 90));
            assert_eq!((&row[9], &row[10]), (&json!(i % 2 == 0), &json!(i as f64 / 4.0)));
            assert_eq!(row[11], json!(9_000_000_000_000_000_000u64));
        }
        let r = esql(node, "FROM some | STATS c = COUNT(*), s = SUM(n)");
        let of = (0..3000i64).filter(|i| i % 7 == 3 && i % 11 != 0 && *i != 17);
        assert_eq!(r["values"], json!([[of.clone().count(), of.sum::<i64>()]]));
        let part = c.call(node, "GET", "/part/_count", "")["count"].clone();
        assert!(part.as_u64().is_some_and(|n| n > 0 && n < 2999));
        assert_eq!(esql(node, "FROM part | STATS COUNT(*)")["values"], json!([[part]]));
        // (a field of two types)
        let r = esql(node, "FROM r* METADATA _index | EVAL m = n::LONG, w = k::STRING | WHERE m == 20 | KEEP _index, m, w | SORT _index");
        assert_eq!(r["values"], json!([["r1", 20, ["all", "k6"]], ["r2", 20, "some text"]]));
        assert_eq!(esql(node, "FROM r1 | LIMIT 3 | STATS COUNT(*)")["values"], json!([[3]]));
    }
    // a field made after a document has nothing of it, with `_source` and without; views stand beside indices
    let made =
        r#"{"settings":{"number_of_shards":2},"mappings":{"dynamic":false,"properties":{"id":{"type":"long"}}}}"#;
    c.call(0, "PUT", "/late", made);
    c.call(
        1,
        "PUT",
        "/late/_doc/1?refresh=true",
        r#"{"id":1,"k":"x","z":5,"sc":1.25}"#,
    );
    let fields = r#"{"properties":{"k":{"type":"keyword"},"z":{"type":"long"},"sc":{"type":"scaled_float","scaling_factor":100}}}"#;
    c.call(2, "PUT", "/late/_mapping", fields);
    c.call(
        1,
        "PUT",
        "/late/_doc/2?refresh=true",
        r#"{"id":2,"k":"x","z":5,"sc":1.25}"#,
    );
    c.call(
        0,
        "PUT",
        "/_query/view/lv",
        r#"{"query":"FROM late | STATS n = COUNT(z)"}"#,
    );
    for node in 0..3 {
        for more in ["", " METADATA _id", " METADATA _source"] {
            let r = esql(node, &format!("FROM late{more} | SORT id | KEEP id, k, z, sc"));
            let want = json!([[1, null, null, null], [2, "x", 5, 1.25]]);
            assert_eq!(r["values"], want, "node {node}{more}");
        }
        let r = esql(node, "FROM late, lv | SORT id | KEEP id, n");
        assert_eq!(r["values"], json!([[1, null], [2, null], [null, 1]]), "node {node}");
    }
    let end = Instant::now() + Duration::from_secs(20);
    while (0..3).any(|n| search_contexts(&c, n) > 0) {
        assert!(Instant::now() < end, "contexts are left");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// `MATCH` and its like are searches on the nodes of the shards, with the scores these give.
#[test]
fn full_text_of_esql_is_asked_of_all_shards() {
    let c = Cluster::start("esqltext");
    let made = r#"{"settings":{"number_of_shards":3,"number_of_replicas":0},"mappings":{"properties":{"id":{"type":"long"},"t":{"type":"text"},"k":{"type":"keyword"}}}}"#;
    c.call(0, "PUT", "/ft", made);
    let words = [
        "quick brown fox",
        "lazy dog",
        "quick quick",
        "a brown dog and a fox",
        "nothing",
    ];
    let docs: String = (0..500)
        .map(|i| {
            let (t, k) = (words[i % 5], i % 3);
            format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"id\":{i},\"t\":\"{t}\",\"k\":\"k{k}\"}}\n")
        })
        .collect();
    assert_eq!(
        c.call(1, "POST", "/ft/_bulk?refresh=true", &docs)["errors"],
        json!(false)
    );
    let alias = r#"{"actions":[{"add":{"index":"ft","alias":"some","filter":{"term":{"k":"k1"}}}}]}"#;
    c.call(0, "POST", "/_aliases", alias);
    let view = r#"{"query":"FROM ft | WHERE k == \"k2\" | KEEP id, t"}"#;
    c.call(0, "PUT", "/_query/view/fv", view);
    for node in 0..3 {
        let esql = |q: &str| c.call(node, "POST", "/_query", &json!({ "query": q }).to_string());
        // the documents and the scores of a search with `query`, by `id`
        let found = |index: &str, query: J| {
            let body = json!({"size": 1000, "sort": ["id"], "track_scores": true, "query": query});
            let r = c.call(node, "POST", &format!("/{index}/_search"), &body.to_string());
            let hits = r["hits"]["hits"].as_array().unwrap().clone();
            assert!(!hits.is_empty(), "{r}");
            let one = |h: &J| (h["_source"]["id"].as_i64().unwrap(), h["_score"].as_f64().unwrap());
            hits.iter().map(one).collect::<Vec<_>>()
        };
        let rows = |q: &str| {
            let r = esql(q);
            let Some(all) = r["values"].as_array() else {
                panic!("{q}: {r}")
            };
            let one = |r: &J| (r[0].as_i64().unwrap(), r[1].as_f64().unwrap());
            all.iter().map(one).collect::<Vec<_>>()
        };
        let same = |a: Vec<(i64, f64)>, b: Vec<(i64, f64)>, what: &str| {
            assert_eq!(a.len(), b.len(), "node {node} {what}");
            for (a, b) in a.iter().zip(&b) {
                assert!(
                    a.0 == b.0 && (a.1 - b.1).abs() < 1e-5,
                    "node {node} {what}: {a:?} {b:?}"
                );
            }
        };
        let text = |t: &str| json!({"match": {"t": t}});
        for index in ["ft", "some"] {
            for (of, query) in [
                ("t:\"quick fox\"", text("quick fox")),
                (
                    "MATCH_PHRASE(t, \"brown fox\")",
                    json!({"match_phrase": {"t": "brown fox"}}),
                ),
                (
                    "KQL(\"t:dog and not k:k0\")",
                    json!({"kql": {"query": "t:dog and not k:k0"}}),
                ),
                ("QSTR(\"t:do* fox\")", json!({"query_string": {"query": "t:do* fox"}})),
            ] {
                let q = format!("FROM {index} METADATA _score | WHERE {of} | SORT id | KEEP id, _score");
                same(rows(&q), found(index, query), &q);
            }
            // (one that the shards cannot decide alone, and a score beside the search)
            let q =
                format!("FROM {index} METADATA _score | WHERE t:\"fox\" OR LENGTH(k) > 5 | SORT id | KEEP id, _score");
            same(rows(&q), found(index, text("fox")), &q);
            let q = format!("FROM {index} | WHERE t:\"fox\" | EVAL s = SCORE(t:\"fox\") | SORT id | KEEP id, s");
            same(rows(&q), found(index, text("fox")), &q);
        }
        let r = esql("FROM ft | STATS a = COUNT(*) WHERE t:\"quick\", b = COUNT(*) WHERE NOT t:\"dog\", c = COUNT(*)");
        assert_eq!(r["values"], json!([[200, 300, 500]]), "node {node}: {r}");
        let r = esql("FROM ft, fv | WHERE t:\"lazy\" | STATS c = COUNT(*)");
        let more = (0..500).filter(|i| i % 5 == 1 && i % 3 == 2).count();
        assert_eq!(r["values"], json!([[100 + more]]), "node {node}: {r}");
        let bad = r#"{"query":"FROM ft | LIMIT 1 | WHERE t:\"x\""}"#;
        assert_eq!(c.try_call(node, "POST", "/_query", bad).unwrap().0, 400);
    }
}

/// A query that looks at no field, or at points only, is answered from the columns of the node that is asked: only
/// where that node has all of the index.
#[test]
fn esql_counts_the_rows_of_all_nodes() {
    let c = Cluster::start("esqlcount");
    let made = r#"{"settings":{"number_of_shards":3,"number_of_replicas":0},"mappings":{"properties":{"p":{"type":"geo_point"}}}}"#;
    c.call(0, "PUT", "/g1", made);
    let docs: String = (0..300)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"p\":[{}, 1.5]}}\n", i % 3))
        .collect();
    assert_eq!(c.call(1, "POST", "/g1/_bulk?refresh=true", &docs)["errors"], false);
    for node in 0..3 {
        let esql = |q: &str| {
            let r = c.call(node, "POST", "/_query", &json!({ "query": q }).to_string());
            r["values"].clone()
        };
        assert_eq!(esql("FROM g1 | STATS c = COUNT(*)"), json!([[300]]), "node {node}");
        assert_eq!(
            esql("FROM g1 | EVAL x = 1 | STATS SUM(x)"),
            json!([[300]]),
            "node {node}"
        );
        assert_eq!(esql("FROM g1 | STATS COUNT(p)"), json!([[300]]), "node {node}");
        let rows = esql("FROM g1 | KEEP p | LIMIT 1000");
        assert_eq!(rows.as_array().map(Vec::len), Some(300), "node {node}");
        let near = esql("FROM g1 | WHERE ST_X(p) > 1.5 | STATS c = ST_CENTROID_AGG(p), n = COUNT(*)");
        assert_eq!(near[0][1], 100, "node {node}");
        let sorted = esql(
            r#"FROM g1 | EVAL d = ST_DISTANCE(p, TO_GEOPOINT("POINT (0 1.5)")) | SORT d DESC | LIMIT 150 | STATS MIN(d), COUNT(*)"#,
        );
        assert_eq!(sorted[0][1], 150, "node {node}");
        assert!(
            sorted[0][0].as_f64().is_some_and(|d| d > 100_000.0),
            "node {node}: {sorted}"
        );
    }
}

/// A policy that one node made is there for the pipelines of all, and so is what it holds after the next run.
#[test]
fn a_policy_enriches_documents_through_every_node() {
    let c = Cluster::start("enrich");
    let made = r#"{"settings":{"number_of_shards":3,"number_of_replicas":0},"mappings":{"properties":{"k":{"type":"keyword"}}}}"#;
    c.call(0, "PUT", "/users", made);
    let users = |of: std::ops::Range<u32>, name: &str| -> String {
        of.map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"k\":\"u{i}\",\"name\":\"{name} {i}\"}}\n"))
            .collect()
    };
    assert_eq!(
        c.call(1, "POST", "/users/_bulk?refresh=true", &users(0..200, "first"))["errors"],
        false
    );
    let policy = r#"{"match":{"indices":"users","match_field":"k","enrich_fields":["name"]}}"#;
    c.call(1, "PUT", "/_enrich/policy/p", policy);
    assert_eq!(c.try_call(2, "PUT", "/_enrich/policy/p", policy).unwrap().0, 400);
    let run = |node: usize| {
        let r = c.call(node, "POST", "/_enrich/policy/p/_execute", "");
        assert_eq!(r["status"]["phase"], "COMPLETE", "{r}");
    };
    run(2);
    let line = r#"{"processors":[{"enrich":{"policy_name":"p","field":"u","target_field":"user"}}]}"#;
    c.call(0, "PUT", "/_ingest/pipeline/e", line);
    let check = |round: &str, name: &str| {
        for node in 0..3 {
            let docs: String = (0..200)
                .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"u\":\"u{i}\"}}\n"))
                .collect();
            let to = format!("/out-{round}-{node}");
            let r = c.call(node, "POST", &format!("{to}/_bulk?refresh=true&pipeline=e"), &docs);
            assert_eq!(r["errors"], false, "{r}");
            for i in [0, 99, 199] {
                let d = c.call(node, "GET", &format!("{to}/_doc/{i}"), "");
                assert_eq!(d["_source"]["user"]["name"], format!("{name} {i}"), "node {node}: {d}");
            }
            let q = r#"{"query":{"exists":{"field":"user.name"}}}"#;
            assert_eq!(c.call(node, "POST", &format!("{to}/_count"), q)["count"], 200);
        }
    };
    check("a", "first");
    c.call(0, "POST", "/users/_bulk?refresh=true", &users(0..200, "second"));
    run(1);
    check("b", "second");
    // (the index before is gone, and the policy stays while the pipeline is there)
    let left = c.call(0, "GET", "/.enrich-p*?expand_wildcards=all", "");
    assert_eq!(left.as_object().map(|o| o.len()), Some(1), "{left}");
    assert_eq!(c.try_call(2, "DELETE", "/_enrich/policy/p", "").unwrap().0, 409);
    c.call(1, "DELETE", "/_ingest/pipeline/e", "");
    c.call(2, "DELETE", "/_enrich/policy/p", "");
    for node in 0..3 {
        let r = c.call(node, "GET", "/_enrich/policy", "");
        assert_eq!(r["policies"], json!([]), "node {node}");
    }
}

/// The addresses of nodes change hands: a connection made to the address of the master leads to another node, which is none,
/// and stays open. (Seen in Kubernetes after a restart of all pods: the nodes asked the wrong one for ever.)
#[test]
fn a_node_that_reached_the_wrong_one_finds_the_master() {
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
    use std::sync::Arc;
    let mut c = Cluster::start("misdirected");
    c.call(0, "PUT", "/a/_doc/1?refresh=true", r#"{"n":1}"#);
    let _ = c.nodes[2].kill();
    let _ = c.nodes[2].wait();
    // a connection goes where the address leads when it is made, and stays there
    let front = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let port = front.local_addr().expect("address").port();
    let (leads_to, made) = (Arc::new(AtomicU16::new(c.ports[2])), Arc::new(AtomicUsize::new(0)));
    let (to, count) = (leads_to.clone(), made.clone());
    rdb_common::thread::spawn(move || {
        for from in front.incoming().map_while(Result::ok) {
            let Ok(there) = TcpStream::connect(("127.0.0.1", to.load(Ordering::SeqCst))) else {
                continue;
            };
            count.fetch_add(1, Ordering::SeqCst);
            let (Ok(from2), Ok(there2)) = (from.try_clone(), there.try_clone()) else {
                continue;
            };
            for (mut r, mut w) in [(from, there), (there2, from2)] {
                rdb_common::thread::spawn(move || {
                    let _ = std::io::copy(&mut r, &mut w);
                    let _ = w.shutdown(Shutdown::Write);
                });
            }
        }
    });
    c.nodes[2] = c.spawn_with(2, None, Some(port));
    let end = Instant::now() + Duration::from_secs(30);
    while made.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < end, "the node asked no master");
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_secs(1));
    leads_to.store(c.ports[0], Ordering::SeqCst);
    let end = Instant::now() + Duration::from_secs(30);
    let joined = |r: &(u16, J)| r.1["number_of_data_nodes"] == 3;
    while !c
        .try_call(2, "GET", "/_cluster/health", "")
        .as_ref()
        .is_some_and(joined)
    {
        assert!(Instant::now() < end, "the node goes on asking the wrong one");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(c.call(2, "GET", "/a/_doc/1", "")["_source"]["n"], json!(1));
}

/// What the settings make of a mapping (a normalizer, a constant) stays when documents bring new fields.
#[test]
fn a_new_field_leaves_the_others_as_they_were() {
    let c = Cluster::start("resolved");
    let m = r#"{"settings":{"number_of_shards":3,"number_of_replicas":1,"analysis":{"normalizer":{"low":{"type":"custom","filter":["lowercase"]}}}},"mappings":{"properties":{"k":{"type":"keyword","normalizer":"low"},"b":{"type":"keyword","normalizer":"lowercase"},"c":{"type":"constant_keyword","value":"one"}}}}"#;
    c.call(0, "PUT", "/h", m);
    for i in 0..12 {
        c.call(
            i % 3,
            "PUT",
            &format!("/h/_doc/{i}"),
            &format!("{{\"k\":\"ABC\",\"b\":\"ABC\",\"new{i}\":1}}"),
        );
    }
    c.call(0, "POST", "/h/_refresh", "");
    for n in 0..3 {
        for q in [
            r#"{"term":{"k":"abc"}}"#,
            r#"{"term":{"k":"ABC"}}"#,
            r#"{"term":{"b":"abc"}}"#,
            r#"{"term":{"b":"ABC"}}"#,
            r#"{"exists":{"field":"c"}}"#,
        ] {
            let r = c.call(n, "POST", "/h/_search", &format!("{{\"query\":{q}}}"));
            assert_eq!(r["hits"]["total"]["value"], json!(12), "node {n}, {q}: {r}");
        }
        let r = c.call(
            n,
            "POST",
            "/h/_search",
            r#"{"size":0,"aggs":{"k":{"terms":{"field":"k"}},"c":{"value_count":{"field":"c"}}}}"#,
        );
        assert_eq!(
            r["aggregations"]["k"]["buckets"],
            json!([{"key": "abc", "doc_count": 12}]),
            "{r}"
        );
        assert_eq!(r["aggregations"]["c"]["value"], json!(12), "{r}");
    }
}

/// The values a script gives a field are there on every node, also in a copy that has to answer alone.
#[test]
fn a_field_with_a_script_is_the_same_on_every_node() {
    let mut c = Cluster::start("fieldscript");
    let m = r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"mappings":{"properties":{"n":{"type":"long"},"x":{"type":"long","script":"emit(doc['n'].value * 2)"}}}}"#;
    c.call(0, "PUT", "/h", m);
    let mut lines = String::new();
    for i in 0..30 {
        lines += &format!("{{\"index\":{{\"_index\":\"h\",\"_id\":\"{i}\"}}}}\n{{\"n\":{i},\"new{i}\":1}}\n");
    }
    lines += "{\"index\":{\"_index\":\"h\",\"_id\":\"none\"}}\n{}\n";
    let r = c.call(1, "POST", "/_bulk?refresh=true", &lines);
    let bad = |i: &&J| i["index"]["status"] != 201;
    let failed: Vec<&J> = r["items"].as_array().expect("items").iter().filter(bad).collect();
    assert_eq!(failed.len(), 1, "{r}");
    let why = "Error executing script on field [x]";
    assert_eq!(failed[0]["index"]["error"]["reason"], json!(why));
    let look = |c: &Cluster, n: usize| {
        let q = r#"{"size":2,"query":{"range":{"x":{"gte":20}}},"sort":[{"x":"desc"}],"fields":["x"],"aggs":{"s":{"sum":{"field":"x"}}}}"#;
        let (s, r) = c.try_call(n, "POST", "/h/_search", q).unwrap_or_default();
        s == 200
            && r["_shards"]["failed"] == 0
            && r["hits"]["total"]["value"] == 20
            && r["hits"]["hits"][0]["fields"]["x"] == json!([58])
            && r["aggregations"]["s"]["value"] == 780.0
    };
    for n in 0..3 {
        assert!(look(&c, n), "node {n}");
        let (status, r) = c.try_call(n, "PUT", "/h/_doc/1", r#"{"x":1}"#).expect("an answer");
        assert!(
            status == 400 && r.to_string().contains("Cannot index data directly"),
            "{r}"
        );
    }
    // (the copies answer now)
    c.nodes[2].kill().expect("kill");
    let _ = c.nodes[2].wait();
    let end = Instant::now() + Duration::from_secs(60);
    while !(0..2).all(|n| look(&c, n)) {
        assert!(Instant::now() < end, "the copies do not have the values");
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// `_source` and `_routing` of a mapping hold on every node, and a copy has also what is not shown.
#[test]
fn what_a_mapping_hides_is_hidden_on_every_node() {
    let mut c = Cluster::start("keptsource");
    let m = r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"mappings":{"_source":{"excludes":["t"]},"_routing":{"required":true},"properties":{"t":{"type":"text"}}}}"#;
    c.call(0, "PUT", "/h", m);
    let off = r#"{"settings":{"number_of_shards":3,"number_of_replicas":1,"index.mapping.source.mode":"disabled"}}"#;
    c.call(0, "PUT", "/off", off);
    let mut lines = String::from("{\"index\":{\"_index\":\"h\",\"_id\":\"none\"}}\n{\"n\":1}\n");
    for i in 0..30 {
        lines += &format!(
            "{{\"index\":{{\"_index\":\"h\",\"_id\":\"{i}\",\"routing\":\"r{i}\"}}}}\n{{\"t\":\"fox\",\"n\":{i}}}\n"
        );
        lines += &format!("{{\"index\":{{\"_index\":\"off\",\"_id\":\"{i}\"}}}}\n{{\"t\":\"fox\",\"n\":{i}}}\n");
    }
    let r = c.call(1, "POST", "/_bulk?refresh=true", &lines);
    let failed: Vec<&J> = r["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter(|i| i["index"]["status"] != 201)
        .collect();
    assert_eq!(failed.len(), 1, "{r}");
    assert_eq!(failed[0]["index"]["error"]["type"], json!("routing_missing_exception"));
    let check = |c: &Cluster, n: usize| {
        for (index, shown) in [("h", true), ("off", false)] {
            let r = c.call(
                n,
                "POST",
                &format!("/{index}/_search"),
                r#"{"size":50,"query":{"match":{"t":"fox"}}}"#,
            );
            assert_eq!(r["hits"]["total"]["value"], json!(30), "{r}");
            for h in r["hits"]["hits"].as_array().expect("hits") {
                assert!(
                    h.get("_source").is_some() == shown && h["_source"].get("t").is_none(),
                    "{h}"
                );
            }
        }
        for i in 0..6 {
            let r = c.call(n, "GET", &format!("/h/_doc/{i}?routing=r{i}"), "");
            assert_eq!(r["_source"], json!({ "n": i }), "{r}");
            assert!(c.call(n, "GET", &format!("/off/_doc/{i}"), "").get("_source").is_none());
        }
        for (method, path, body, kind) in [
            ("GET", "/h/_doc/1", "", "routing_missing_exception"),
            ("GET", "/h/_source/1", "", "routing_missing_exception"),
            ("PUT", "/h/_doc/1", "{}", "routing_missing_exception"),
            ("DELETE", "/h/_doc/1", "", "routing_missing_exception"),
            ("POST", "/h/_update/1", r#"{"doc":{}}"#, "routing_missing_exception"),
            ("GET", "/off/_source/1", "", "resource_not_found_exception"),
            (
                "POST",
                "/off/_update/1",
                r#"{"doc":{}}"#,
                "document_source_missing_exception",
            ),
        ] {
            let (status, r) = c.try_call(n, method, path, body).expect("an answer");
            assert!(
                status >= 400 && r["error"]["type"] == json!(kind),
                "{method} {path}: {r}"
            );
        }
    };
    (0..3).for_each(|n| check(&c, n));
    // (the copies answer now)
    c.nodes[2].kill().expect("kill");
    let _ = c.nodes[2].wait();
    let end = Instant::now() + Duration::from_secs(60);
    while c.call(0, "GET", "/_cluster/health", "")["number_of_data_nodes"] != 2
        || !["h", "off"].iter().all(|i| {
            let (s, r) = c
                .try_call(0, "POST", &format!("/{i}/_search"), "{}")
                .unwrap_or_default();
            s == 200 && r["_shards"]["failed"] == 0 && r["hits"]["total"]["value"] == 30
        })
    {
        assert!(Instant::now() < end, "the copies do not answer");
        std::thread::sleep(Duration::from_millis(300));
    }
    (0..2).for_each(|n| check(&c, n));
}

/// What is asked of the cluster is told of all its nodes, whichever is asked.
#[test]
fn state_and_stats_tell_of_all_nodes() {
    let c = Cluster::start("allnodes");
    c.filtered("s");
    let master = c.call(0, "GET", "/_cluster/state/master_node,version,nodes", "");
    assert_eq!(master["nodes"].as_object().map(|n| n.len()), Some(3), "{master}");
    for n in 0..3 {
        let r = c.call(n, "GET", "/_cluster/state/master_node", "");
        assert_eq!(r["master_node"], master["master_node"], "{r}");
        let r = c.call(n, "GET", "/_cluster/state/routing_table,routing_nodes/s", "");
        let shards = r["routing_table"]["indices"]["s"]["shards"].as_object().unwrap();
        let primaries = shards
            .values()
            .flat_map(|s| s.as_array().unwrap())
            .filter(|s| s["primary"] == true);
        assert_eq!(primaries.count(), shards.len(), "{r}");
        assert!(r["routing_nodes"]["nodes"].as_object().unwrap().len() > 1, "{r}");
        let r = c.call(n, "GET", "/s/_stats?level=shards", "");
        assert_eq!(r["_shards"]["failed"], 0, "{r}");
        let of = r["indices"]["s"]["shards"].as_object().unwrap();
        let nodes: std::collections::BTreeSet<&str> =
            of.values().map(|s| s[0]["routing"]["node"].as_str().unwrap()).collect();
        assert!(nodes.len() > 1, "{r}");
        c.call(n, "GET", "/_tasks?detailed=true", "");
    }
}

/// The results of shards are kept for the next request, and never served once the documents or the question are others.
#[test]
fn kept_results_of_shards_are_never_stale() {
    let c = Cluster::start("kept-results");
    c.call(
        0,
        "PUT",
        "/kr",
        r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"mappings":{"properties":{"n":{"type":"long"},"k":{"type":"keyword"}}},"aliases":{"odd":{"filter":{"term":{"k":"1"}}}}}"#,
    );
    let q = r#"{"size":0,"aggs":{"s":{"sum":{"field":"n"}}}}"#;
    let sums = |of: &str, want: i64| {
        // (twice of each node: from the copies, and from what they kept)
        for n in [0, 1, 2, 0, 1, 2] {
            let r = c.call(n, "POST", &format!("/{of}/_search"), q);
            assert_eq!(r["aggregations"]["s"]["value"].as_f64(), Some(want as f64), "{of}: {r}");
        }
    };
    let docs: String = (0..30)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":1,\"k\":\"{}\"}}\n", i % 2))
        .collect();
    c.call(1, "POST", "/kr/_bulk?refresh=true", &docs);
    sums("kr", 30);
    sums("odd", 15);
    for round in 1..=3 {
        c.call(
            2,
            "PUT",
            "/kr/_doc/1?refresh=true",
            &format!(r#"{{"n":{},"k":"1"}}"#, 1 + round),
        );
        sums("kr", 30 + round);
        sums("odd", 15 + round);
    }
    c.call(0, "DELETE", "/kr/_doc/1?refresh=true", "");
    sums("kr", 29);
    sums("odd", 14);
    c.call(0, "POST", "/kr/_forcemerge?max_num_segments=1", "");
    sums("kr", 29);
}

/// Waits until every copy of the index has started.
fn wait_green(c: &Cluster, node: usize, index: &str) {
    let end = Instant::now() + Duration::from_secs(90);
    let path = format!("/_cluster/health/{index}?wait_for_status=green&timeout=10s");
    while !c
        .try_call(node, "GET", &path, "")
        .is_some_and(|h| h.1["status"] == "green")
    {
        assert!(Instant::now() < end, "[{index}] is not green");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The node a name of the cluster state stands for.
fn number(name: &J) -> usize {
    name.as_str().and_then(|n| n[1..].parse().ok()).expect("a node")
}

/// A node that is there and says nothing, as one whose power is gone, is waited for until the masters do not see it any
/// more, and no longer.
#[test]
fn a_node_that_falls_silent_is_not_waited_for() {
    let c = Cluster::start("silent");
    let m = r#"{"settings":{"number_of_shards":6,"number_of_replicas":1,"refresh_interval":"-1"}}"#;
    c.call(0, "PUT", "/s", m);
    wait_green(&c, 0, "s");
    let bulk = |n: usize| -> String {
        (0..24)
            .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{n}}}\n"))
            .collect()
    };
    let r = c.call(0, "POST", "/s/_bulk", &bulk(1));
    assert_eq!(r["errors"], json!(false), "{r}");
    let routing = c.call(0, "GET", "/_cluster/state", "")["indices"]["s"]["routing"].clone();
    let routing = routing.as_array().expect("routing");
    // (one that has primaries and replicas)
    let silent = (0..3)
        .find(|n| {
            let has = |k: &dyn Fn(&J) -> bool| routing.iter().any(k);
            has(&|r| number(&r["primary"]) == *n) && has(&|r| number(&r["replicas"][0]) == *n)
        })
        .expect("a node with both");
    let kill = |s: &str| {
        let ok = Command::new("sh")
            .args(["-c", &format!("kill {s} {}", c.nodes[silent].id())])
            .status();
        assert!(ok.is_ok_and(|s| s.success()), "kill {s}");
    };
    kill("-STOP");
    let t = Instant::now();
    let took = rdb_common::thread::scope(|sc| {
        let c = &c;
        let bulk = bulk(2);
        let write = sc.spawn(move || {
            let r = c
                .try_call((silent + 1) % 3, "POST", "/s/_bulk", &bulk)
                .expect("an answer");
            assert_eq!(r.1["errors"], json!(false), "{}", r.1);
            t.elapsed()
        });
        let read = sc.spawn(move || {
            for i in 0..24 {
                let path = format!("/s/_doc/{i}");
                let end = Instant::now() + Duration::from_secs(30);
                // (a shard may be between two primaries)
                while c.try_call((silent + 2) % 3, "GET", &path, "").expect("an answer").0 != 200 {
                    assert!(Instant::now() < end, "{path}");
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
            t.elapsed()
        });
        [write.join().expect("the writer"), read.join().expect("the reader")]
    });
    kill("-CONT");
    assert!(took.iter().all(|t| *t < Duration::from_secs(25)), "{took:?}");
}

/// Who sends a request gives up when the node has been started again: the later start does not take it, or it would be
/// done beside the same request sent once more.
#[test]
fn a_request_for_an_earlier_start_is_not_taken() {
    let mut c = Cluster::start("starts");
    let run = |c: &Cluster| {
        let r = ureq::get(&format!("http://127.0.0.1:{}/_internal/state", c.ports[0]))
            .set("x-ryntar-cluster-auth", "a secret of this test only")
            .call()
            .expect("the state");
        serde_json::from_str::<J>(&r.into_string().unwrap()).unwrap()["nodes"]["n2"]["incarnation"]
            .as_str()
            .map(String::from)
    };
    let ask = |c: &Cluster, run: &str| {
        let url = format!("http://127.0.0.1:{}/_internal/shard/steps", c.ports[2]);
        let r = ureq::post(&url)
            .set("x-ryntar-cluster-auth", "a secret of this test only")
            .set("content-type", "application/json")
            .set("x-ryntar-run", run);
        match r.send_string("{}") {
            Ok(r) => r.status(),
            Err(ureq::Error::Status(code, _)) => code,
            Err(e) => panic!("{e}"),
        }
    };
    let first = run(&c).expect("a start");
    assert_eq!(ask(&c, &first), 200);
    c.nodes[2].kill().expect("kill");
    c.nodes[2].wait().expect("wait");
    c.nodes[2] = c.spawn(2);
    let end = Instant::now() + Duration::from_secs(30);
    let second = loop {
        match run(&c).filter(|r| *r != first) {
            Some(r) => break r,
            None => assert!(Instant::now() < end, "no second start"),
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!((ask(&c, &first), ask(&c, &second)), (421, 200));
}

/// A replica that answers but does not get on with the segments it is to take is given up: until then it holds up the
/// writes of the shard.
#[test]
fn a_replica_that_stands_still_does_not_hold_up_the_writes() {
    let c = Cluster::start("still");
    let m = r#"{"settings":{"number_of_shards":1,"number_of_replicas":1,"refresh_interval":"-1"}}"#;
    c.call(0, "PUT", "/s", m);
    wait_green(&c, 0, "s");
    c.call(0, "PUT", "/s/_doc/1?refresh=true", "{}");
    let im = c.call(0, "GET", "/_cluster/state", "")["indices"]["s"].clone();
    let (uuid, r) = (im["uuid"].as_str().expect("uuid"), &im["routing"][0]);
    let (primary, replica) = (number(&r["primary"]), number(&r["replicas"][0]));
    // (whoever opens it for writing waits for a reader, as for a disk that does not answer)
    let found = Command::new("find")
        .arg(c.dir.join(format!("n{replica}")))
        .args(["-path", &format!("*{uuid}/0/manifest.json")])
        .output()
        .expect("find");
    let at = String::from_utf8(found.stdout).expect("a path");
    assert_eq!(at.lines().count(), 1, "{at}");
    let made = Command::new("mkfifo").arg(format!("{}.tmp", at.trim())).status();
    assert!(made.is_ok_and(|s| s.success()));
    c.call(primary, "PUT", "/s/_doc/2", "{}");
    let t = Instant::now();
    rdb_common::thread::scope(|sc| {
        let c = &c;
        sc.spawn(move || c.try_call(primary, "POST", "/s/_refresh", ""));
        std::thread::sleep(Duration::from_secs(1));
        // (the replica is given up after a minute, in a debug build after ten seconds: the time of one call)
        let r = (0..2).find_map(|_| c.try_call(primary, "PUT", "/s/_doc/3", "{}"));
        let r = r.expect("an answer");
        assert!(r.0 < 300, "{}", r.1);
    });
    let most = Duration::from_secs(if cfg!(debug_assertions) { 40 } else { 100 });
    assert!(t.elapsed() < most, "{:?}", t.elapsed());
    c.call(primary, "POST", "/s/_refresh", "");
    assert_eq!(c.call(primary, "GET", "/s/_count", "")["count"], 3);
}

/// The only copies of shards move to a node that comes, while they are written to: no acknowledged document is lost.
#[test]
fn shards_without_replicas_move_to_a_node_that_comes() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut c = Cluster::start("spread");
    c.nodes[2].kill().expect("kill");
    c.nodes[2].wait().expect("wait");
    let end = Instant::now() + Duration::from_secs(60);
    let wait = |what: &str, done: &dyn Fn() -> bool| {
        while !done() {
            assert!(Instant::now() < end, "{what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let nodes = |c: &Cluster| c.call(0, "GET", "/_cluster/health", "")["number_of_data_nodes"].clone();
    wait("the node is there still", &|| nodes(&c) == 2);
    let m = r#"{"settings":{"number_of_shards":6,"number_of_replicas":0}}"#;
    c.call(0, "PUT", "/p", m);
    wait_green(&c, 0, "p");
    c.nodes[2] = c.spawn(2);
    let primaries = |c: &Cluster| -> Vec<usize> {
        let r = c.call(0, "GET", "/_cluster/state", "")["indices"]["p"]["routing"].clone();
        let of: Vec<&J> = r.as_array().expect("routing").iter().collect();
        let on = |n: usize| of.iter().filter(|r| r["primary"] == json!(format!("n{n}"))).count();
        let extra = of.iter().any(|r| r["replicas"] != json!([]));
        if extra {
            vec![]
        } else {
            (0..3).map(on).collect()
        }
    };
    let stop = AtomicBool::new(false);
    let acked = rdb_common::thread::scope(|sc| {
        let (one, stop) = (&c, &stop);
        let writes = sc.spawn(move || {
            let mut acked = Vec::new();
            for i in 0.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let r = one.try_call(i % 2, "PUT", &format!("/p/_doc/{i}"), &format!("{{\"n\":{i}}}"));
                if r.is_some_and(|r| r.0 < 300) {
                    acked.push(i);
                }
            }
            acked
        });
        while primaries(&c) != [2, 2, 2] && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(50));
        }
        stop.store(true, Ordering::Relaxed);
        writes.join().expect("the writes")
    });
    assert_eq!(primaries(&c), [2, 2, 2]);
    assert!(!acked.is_empty());
    c.call(0, "POST", "/p/_refresh", "");
    for ids in acked.chunks(1000) {
        let ids: Vec<String> = ids.iter().map(usize::to_string).collect();
        let r = c.call(1, "POST", "/p/_mget", &json!({ "ids": ids }).to_string());
        let lost = r["docs"]
            .as_array()
            .expect("docs")
            .iter()
            .filter(|d| d["found"] != true);
        assert_eq!(lost.count(), 0);
    }
    let found = c.call(1, "GET", "/p/_count", "")["count"].as_u64().expect("a count");
    assert!(found >= acked.len() as u64, "{found} of {}", acked.len());
}

/// `_mget` asks each node once for all the documents it has of them.
#[test]
fn many_documents_are_asked_of_each_node_at_once() {
    let c = Cluster::start("mget");
    let m = r#"{"settings":{"number_of_shards":6,"number_of_replicas":0,"refresh_interval":"-1"}}"#;
    c.call(0, "PUT", "/m", m);
    wait_green(&c, 0, "m");
    let mut docs: String = (0..300)
        .map(|i| format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"n\":{i}}}\n"))
        .collect();
    docs += "{\"index\":{\"_id\":\"routed\",\"routing\":\"a\"}}\n{\"n\":-1}\n";
    let r = c.call(0, "POST", "/m/_bulk", &docs);
    assert_eq!(r["errors"], json!(false), "{r}");
    let asked = || -> f64 {
        let of = |n: usize| {
            let r = ureq::get(&format!("http://127.0.0.1:{}/_prometheus/metrics", c.ports[n])).call();
            let text = r.expect("metrics").into_string().expect("a text");
            let of_shards = |l: &&str| l.contains("http_requests_total") && l.contains("\"internal_shard\"");
            let lines = text.lines().filter(of_shards);
            lines
                .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
                .sum::<f64>()
        };
        (0..3).map(of).sum()
    };
    let mut want: Vec<J> = (0..300).map(|i| json!({"_id": i.to_string()})).collect();
    want.push(json!({"_id": "none"}));
    want.push(json!({"_id": "7"}));
    want.push(json!({"_id": "routed", "routing": "a"}));
    want.push(json!({"_index": "nowhere", "_id": "1"}));
    let before = asked();
    let r = c.call(1, "POST", "/m/_mget", &json!({ "docs": want }).to_string());
    let took = asked() - before;
    assert!(took <= 3.0, "{took} requests");
    let got = r["docs"].as_array().expect("docs");
    assert_eq!(got.len(), 304);
    for (i, d) in got[..300].iter().enumerate() {
        assert_eq!(
            (&d["_id"], &d["_source"]["n"]),
            (&json!(i.to_string()), &json!(i)),
            "{d}"
        );
    }
    assert_eq!(got[300]["found"], json!(false), "{}", got[300]);
    assert_eq!(got[301], got[7]);
    assert_eq!(
        (&got[302]["_source"]["n"], &got[302]["_routing"]),
        (&json!(-1), &json!("a"))
    );
    assert_eq!(got[303]["error"]["type"], "index_not_found_exception", "{}", got[303]);
}

/// `_id`, `_version`, `_seq_no`, routing and source of every document, as the search gives them.
fn whole_docs(c: &Cluster, node: usize, index: &str) -> Vec<String> {
    c.call(node, "POST", &format!("/{index}/_refresh"), "");
    let path = format!("/{index}/_search?size=1000&version=true&seq_no_primary_term=true");
    let r = c.call(node, "GET", &path, "");
    assert_eq!(r["_shards"]["failed"], json!(0), "{r}");
    let mut l: Vec<String> = hits(&r)
        .map(|h| {
            format!(
                "{} {} {} {} {}",
                h["_id"], h["_version"], h["_seq_no"], h["_routing"], h["_source"]
            )
        })
        .collect();
    l.sort();
    l
}

/// An index is cloned, split and shrunk through every node, and a node that is killed while it copies leaves the source
/// as it was and no half of a copy.
#[test]
fn an_index_is_copied_through_every_node() {
    let mut c = Cluster::start("resize");
    c.call(
        0,
        "PUT",
        "/s",
        r#"{"settings":{"number_of_shards":2,"number_of_replicas":1},"mappings":{"properties":{"n":{"type":"long"},"t":{"type":"text"}}}}"#,
    );
    let doc = |i: u32| format!("{{\"n\":{i},\"t\":\"word{} common\"}}", i % 7);
    let body: String = (0..400)
        .map(|i| {
            let routing = if i % 5 == 0 {
                format!(",\"routing\":\"r{}\"", i % 3)
            } else {
                String::new()
            };
            format!("{{\"index\":{{\"_id\":\"{i}\"{routing}}}}}\n{}\n", doc(i))
        })
        .collect();
    assert_eq!(
        c.call(1, "POST", "/s/_bulk?refresh=true", &body)["errors"],
        json!(false)
    );
    // (versions and deleted documents, some of them in no refreshed segment)
    for i in [1, 2, 3, 4, 6] {
        c.call(2, "PUT", &format!("/s/_doc/{i}"), &doc(i + 1000));
        c.call(0, "DELETE", &format!("/s/_doc/{}", i + 10), "");
    }
    let (status, r) = c.try_call(1, "PUT", "/s/_clone/early", "").expect("an answer");
    assert_eq!(status, 500, "{r}");
    c.call(0, "PUT", "/s/_settings", r#"{"index.blocks.write":true}"#);
    wait_green(&c, 0, "s");
    let was = whole_docs(&c, 0, "s");
    assert_eq!(was.len(), 395);

    for node in 0..3 {
        for (what, shards) in [("_clone", 2), ("_split", 4), ("_shrink", 1)] {
            let to = format!("c{node}{}", &what[1..]);
            let body = format!(r#"{{"settings":{{"index.number_of_shards":{shards},"index.blocks.write":null}}}}"#);
            let r = c.call(node, "POST", &format!("/s/{what}/{to}"), &body);
            assert_eq!(r["acknowledged"], json!(true), "{r}");
            for other in 0..3 {
                let end = Instant::now() + Duration::from_secs(20);
                while c
                    .try_call(other, "GET", &format!("/{to}"), "")
                    .is_none_or(|r| r.0 != 200)
                {
                    assert!(Instant::now() < end, "node {other} does not know [{to}]");
                    std::thread::sleep(Duration::from_millis(50));
                }
                assert_eq!(whole_docs(&c, other, &to), was, "{to} on node {other}");
            }
            // (each document is where a read by its id looks for it)
            for i in [0, 1, 5, 20, 399] {
                let routing = if i % 5 == 0 {
                    format!("?routing=r{}", i % 3)
                } else {
                    String::new()
                };
                c.call((node + 1) % 3, "GET", &format!("/{to}/_doc/{i}{routing}"), "");
            }
            // a write into the copy is none into the source
            c.call(node, "PUT", &format!("/{to}/_doc/1?refresh=true"), r#"{"n":-1}"#);
            c.call(node, "DELETE", &format!("/{to}/_doc/2?refresh=true"), "");
            c.call(node, "POST", &format!("/{to}/_forcemerge?max_num_segments=1"), "");
            assert_eq!(whole_docs(&c, node, "s"), was);
            c.call(node, "DELETE", &format!("/{to}"), "");
            assert_eq!(whole_docs(&c, (node + 2) % 3, "s"), was);
        }
    }

    for (round, wait) in [(0, 3), (1, 25), (2, 80)] {
        let (p, to) = (2, format!("k{round}"));
        let path = format!("/s/_split/{to}");
        let body = r#"{"settings":{"index.number_of_shards":8}}"#;
        rdb_common::thread::scope(|s| {
            let c = &c;
            let (path, pid) = (&path, c.nodes[p].id());
            s.spawn(move || c.try_call(p, "POST", path, body));
            std::thread::sleep(Duration::from_millis(wait));
            let killed = Command::new("sh").args(["-c", &format!("kill -9 {pid}")]).status();
            assert!(killed.is_ok_and(|s| s.success()));
        });
        let _ = c.nodes[p].wait();
        c.nodes[p] = c.spawn(p);
        wait_green(&c, 0, "s");
        wait_green(&c, p, "s");
        assert_eq!(whole_docs(&c, 0, "s"), was, "round {round}");
        // the copy is whole, or is not there and can be made
        let end = Instant::now() + Duration::from_secs(120);
        loop {
            let there = c.try_call(0, "GET", &format!("/{to}"), "").is_some_and(|r| r.0 == 200);
            if there || c.try_call(0, "POST", &path, body).is_some_and(|r| r.0 == 200) {
                break;
            }
            assert!(Instant::now() < end, "[{to}] cannot be made again");
            std::thread::sleep(Duration::from_millis(500));
        }
        wait_green(&c, 0, &to);
        assert_eq!(whole_docs(&c, 0, &to), was, "round {round}");
    }
}

/// The documents and the sums of a downsampled index: `hosts` hosts with `points` points each.
fn downsampled_whole(c: &Cluster, node: usize, index: &str, hosts: u64, points: u64) {
    let of = r#"{"size":0,"aggs":{"h":{"terms":{"field":"host","size":100},"aggs":{"n":{"value_count":{"field":"cpu"}},"s":{"sum":{"field":"cpu"}}}}}}"#;
    c.call(node, "POST", &format!("/{index}/_refresh"), "");
    let r = c.call(node, "POST", &format!("/{index}/_search"), of);
    let b = r["aggregations"]["h"]["buckets"].as_array().unwrap();
    assert_eq!(b.len() as u64, hosts, "{r}");
    for b in b {
        assert_eq!(b["doc_count"], json!(points), "{b}");
        assert_eq!(b["n"]["value"], json!(points), "{b}");
        assert_eq!(b["s"]["value"], json!((points * (points - 1) / 2) as f64), "{b}");
    }
}

/// A time series index is downsampled through every node and by a policy, and a node that is killed meanwhile leaves the
/// source as it was and no half of a target.
#[test]
fn an_index_is_downsampled_through_every_node() {
    let mut c = Cluster::start("downsample");
    let made = r#"{"settings":{"index":{"mode":"time_series","routing_path":["host"],"number_of_shards":3,"number_of_replicas":1,
        "time_series":{"start_time":"2026-01-01T00:00:00Z","end_time":"2026-01-03T00:00:00Z"}}},
        "mappings":{"properties":{"@timestamp":{"type":"date"},"host":{"type":"keyword","time_series_dimension":true},
        "cpu":{"type":"double","time_series_metric":"gauge"}}}}"#;
    c.call(0, "PUT", "/s", made);
    for h in 0..8 {
        let body: String = (0..120)
            .map(|i| {
                let (hour, minute) = (i / 12, i % 12 * 5);
                let (day, hour) = (1 + hour / 24, hour % 24);
                format!("{{\"create\":{{}}}}\n{{\"@timestamp\":\"2026-01-0{day}T{hour:02}:{minute:02}:00Z\",\"host\":\"h{h}\",\"cpu\":{i}}}\n")
            })
            .collect();
        let r = c.call(h % 3, "POST", "/s/_bulk?refresh=true", &body);
        assert_eq!(r["errors"], json!(false));
    }
    c.call(0, "PUT", "/s/_settings", r#"{"index.blocks.write":true}"#);
    wait_green(&c, 0, "s");
    let was = whole_docs(&c, 0, "s");
    assert_eq!(was.len(), 960);
    for node in 0..3 {
        let to = format!("d{node}");
        let r = c.call(
            node,
            "POST",
            &format!("/s/_downsample/{to}"),
            r#"{"fixed_interval":"1h"}"#,
        );
        assert_eq!(r["acknowledged"], json!(true), "{r}");
        wait_green(&c, (node + 1) % 3, &to);
        for other in 0..3 {
            downsampled_whole(&c, other, &to, 8, 120);
        }
        assert_eq!(whole_docs(&c, node, "s"), was);
    }
    for (round, wait) in [(0, 5), (1, 60), (2, 200)] {
        let (p, to) = (2, format!("k{round}"));
        let path = format!("/s/_downsample/{to}");
        let body = r#"{"fixed_interval":"10m"}"#;
        rdb_common::thread::scope(|s| {
            let c = &c;
            let (path, pid) = (&path, c.nodes[p].id());
            s.spawn(move || c.try_call(p, "POST", path, body));
            std::thread::sleep(Duration::from_millis(wait));
            let killed = Command::new("sh").args(["-c", &format!("kill -9 {pid}")]).status();
            assert!(killed.is_ok_and(|s| s.success()));
        });
        let _ = c.nodes[p].wait();
        c.nodes[p] = c.spawn(p);
        wait_green(&c, 0, "s");
        wait_green(&c, p, "s");
        assert_eq!(whole_docs(&c, 0, "s"), was, "round {round}");
        let end = Instant::now() + Duration::from_secs(120);
        // (one that is there already is the same answer)
        while c.try_call(0, "POST", &path, body).is_none_or(|r| r.0 != 200) {
            assert!(Instant::now() < end, "[{to}] cannot be made again");
            std::thread::sleep(Duration::from_millis(500));
        }
        wait_green(&c, 0, &to);
        downsampled_whole(&c, 1, &to, 8, 120);
    }
    // a policy of two phases: the source is replaced twice
    c.call(
        0,
        "PUT",
        "/_cluster/settings",
        r#"{"persistent":{"indices.lifecycle.poll_interval":"1s"}}"#,
    );
    let policy = r#"{"policy":{"phases":{"warm":{"min_age":"0ms","actions":{"downsample":{"fixed_interval":"1h"}}},
        "cold":{"min_age":"0ms","actions":{"downsample":{"fixed_interval":"2h"}}}}}}"#;
    c.call(1, "PUT", "/_ilm/policy/p", policy);
    c.call(
        1,
        "POST",
        "/_aliases",
        r#"{"actions":[{"add":{"index":"s","alias":"all"}}]}"#,
    );
    c.call(1, "PUT", "/s/_settings", r#"{"index.lifecycle.name":"p"}"#);
    let end = Instant::now() + Duration::from_secs(120);
    let there = |i: &str| c.try_call(0, "GET", &format!("/{i}"), "").map(|r| r.0);
    while there("downsample-2h-s") != Some(200) || there("downsample-1h-s") != Some(404) || there("s") != Some(404) {
        let now = c.try_call(0, "GET", "/_all/_ilm/explain", "");
        assert!(Instant::now() < end, "{now:?}");
        std::thread::sleep(Duration::from_millis(300));
    }
    downsampled_whole(&c, 1, "all", 8, 120);
}

/// An analysis of a repository writes and reads on every node and leaves nothing; its integrity is checked, and a snapshot
/// cloned, on any of them. A node that dies meanwhile fails the analysis, and what was written is deleted.
#[test]
fn a_repository_is_checked_by_every_node() {
    let mut c = Cluster::start("repochecks");
    let def = json!({"type": "fs", "settings": {"location": c.dir.join("repo"), "max_snapshot_bytes_per_sec": "0"}});
    c.call(0, "PUT", "/_snapshot/r", &def.to_string());
    let left = |c: &Cluster| {
        let all = std::fs::read_dir(c.dir.join("repo")).expect("the repository").flatten();
        all.filter(|e| e.file_name().to_string_lossy().starts_with("temp-"))
            .count()
    };
    let path =
        "/_snapshot/r/_analyze?detailed=true&blob_count=60&max_blob_size=200kb&rare_action_probability=0.3&seed=4";
    let r = c.call(1, "POST", &format!("{path}&timeout=2m"), "");
    let details = r["details"].as_array().expect("details");
    let (mut writers, mut readers) = (BTreeSet::new(), BTreeSet::new());
    for d in details {
        writers.insert(d["writer_node"]["id"].to_string());
        let reads = d["reads"].as_array().expect("reads").iter();
        readers.extend(
            reads
                .filter(|r| r["found"] == true)
                .map(|r| r["node"]["id"].to_string()),
        );
    }
    assert_eq!((details.len(), writers.len(), readers.len()), (60, 3, 3), "{r}");
    assert_eq!(left(&c), 0);

    c.call(
        0,
        "PUT",
        "/x",
        r#"{"settings":{"number_of_shards":2,"number_of_replicas":1}}"#,
    );
    for i in 0..10 {
        c.call(i % 3, "PUT", &format!("/x/_doc/{i}"), r#"{"n":1}"#);
    }
    c.call(
        0,
        "PUT",
        "/_snapshot/r/s?wait_for_completion=true",
        r#"{"indices":"x"}"#,
    );
    c.call(1, "PUT", "/_snapshot/r/s/_clone/t", r#"{"indices":"x"}"#);
    c.call(2, "DELETE", "/_snapshot/r/s", "");
    for n in 0..3 {
        let r = c.call(
            n,
            "POST",
            "/_snapshot/r/_verify_integrity?verify_blob_contents=true",
            "",
        );
        assert_eq!(r["results"]["result"], json!("pass"), "{r}");
        assert_eq!(r["results"]["status"]["snapshots"], json!({"verified": 1, "total": 1}));
    }
    c.call(0, "DELETE", "/x", "");
    c.call(0, "POST", "/_snapshot/r/t/_restore?wait_for_completion=true", "");
    c.call(0, "POST", "/x/_refresh", "");
    assert_eq!(c.call(1, "GET", "/x/_count", "")["count"], json!(10));

    // slow enough to be met by the death of a node
    let slow = json!({"type": "fs", "settings": {"location": c.dir.join("repo"), "max_snapshot_bytes_per_sec": "1mb"}});
    c.call(0, "PUT", "/_snapshot/r", &slow.to_string());
    let t = {
        let (addr, path) = (
            format!("http://127.0.0.1:{}", c.ports[0]),
            "/_snapshot/r/_analyze?timeout=5m&seed=4",
        );
        rdb_common::thread::spawn(move || {
            let r = ureq::post(&format!("{addr}{path}")).call();
            match r {
                Err(ureq::Error::Status(s, r)) => (s, r.into_string().unwrap_or_default()),
                r => panic!("{r:?}"),
            }
        })
    };
    let end = Instant::now() + Duration::from_secs(30);
    while left(&c) == 0 {
        assert!(Instant::now() < end, "it does not begin");
        std::thread::sleep(Duration::from_millis(20));
    }
    c.nodes[2].kill().expect("kill");
    c.nodes[2].wait().expect("wait");
    let (status, text) = t.join().expect("an answer");
    assert!(status == 500 && text.contains("failure processing"), "{status} {text}");
    assert_eq!(left(&c), 0);
}

/// Waits until `is` holds.
fn until(what: &str, is: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(90);
    while !is() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The primary, the copies that have started and all copies of a shard, as `_cluster/state` of a node has them.
fn copies(c: &Cluster, node: usize, index: &str, shard: usize) -> (String, BTreeSet<String>, usize) {
    let s = c.try_call(node, "GET", "/_cluster/state", "").map_or(J::Null, |r| r.1);
    let r = &s["indices"][index]["routing"][shard];
    let list = |v: &J| -> Vec<String> {
        let all = v.as_array().into_iter().flatten();
        all.filter_map(|x| x.as_str().map(String::from)).collect()
    };
    let primary = r["primary"].as_str().unwrap_or("").to_string();
    (
        primary,
        list(&r["started"]).into_iter().collect(),
        1 + list(&r["replicas"]).len(),
    )
}

fn nth(node: &str) -> usize {
    node[1..].parse().expect("n0, n1 or n2")
}

/// Copies are moved by request while documents are written, and the nodes a move is from and to are killed on the way:
/// every document that was acknowledged is there, and a copy that was moved stays where it was put.
#[test]
fn shards_are_moved_by_request_without_losing_writes() {
    let mut c = Cluster::start("rerouted");
    c.call(
        0,
        "PUT",
        "/d",
        r#"{"settings":{"number_of_shards":1,"number_of_replicas":1,"refresh_interval":"-1"}}"#,
    );
    let settled = |c: &Cluster, node: usize| {
        until("two copies that have started", || {
            let (_, started, all) = copies(c, node, "d", 0);
            (started.len(), all) == (2, 2)
        })
    };
    settled(&c, 0);
    let moves = |from: &str, to: &str| {
        json!({"commands": [{"move": {"index": "d", "shard": 0, "from_node": from, "to_node": to}}]}).to_string()
    };
    // what one may not do
    let (p, started, _) = copies(&c, 0, "d", 0);
    let replica = started.iter().find(|n| **n != p).unwrap().clone();
    let free = (0..3).map(|i| format!("n{i}")).find(|n| !started.contains(n)).unwrap();
    for (body, why) in [
        (
            moves(&p, &replica),
            "a copy of this shard is already allocated to this node [[d][0]",
        ),
        (moves(&free, &p), "failed to find it on node {"),
        (moves(&p, "n9"), "failed to resolve [n9], no matching nodes"),
    ] {
        let (status, r) = c.try_call(1, "POST", "/_cluster/reroute", &body).unwrap();
        let reason = r["error"]["reason"].as_str().unwrap_or("").to_string();
        assert!(status == 400 && reason.contains(why), "{body}: {r}");
    }
    let r = c.call(
        1,
        "POST",
        "/_cluster/reroute?dry_run=true&explain=true",
        &moves(&p, &free),
    );
    let told = &r["explanations"][0]["decisions"];
    assert!(
        told.as_array()
            .is_some_and(|l| l.iter().all(|d| d["decision"] == "YES")),
        "{r}"
    );
    assert_eq!(copies(&c, 0, "d", 0).1, started, "a dry run");

    let stop = std::sync::atomic::AtomicBool::new(false);
    let acked = std::sync::atomic::AtomicUsize::new(0);
    // (one node stays all the time: documents are written and the masters are asked through it)
    let mut told: Vec<String> = Vec::new();
    let mut n = 0;
    for round in 0..6 {
        settled(&c, 0);
        let (p, started, _) = copies(&c, 0, "d", 0);
        let free = (0..3).map(|i| format!("n{i}")).find(|n| !started.contains(n)).unwrap();
        // the primary is moved, or a replica
        let from = match round % 2 {
            0 => p.clone(),
            _ => started.iter().find(|n| **n != p).unwrap().clone(),
        };
        // (round 2: the node the copy is moved from is killed; round 3: the one it is moved to. Not the one that stays)
        let victim = match round {
            2 => Some(from.clone()),
            3 => Some(free.clone()),
            _ => None,
        };
        let victim = victim.map(|v| nth(&v));
        let stays = (0..3).find(|i| Some(*i) != victim).unwrap();
        stop.store(false, std::sync::atomic::Ordering::Relaxed);
        rdb_common::thread::scope(|s| {
            let (c1, stop, acked) = (&c, &stop, &acked);
            let _ends = Ends(stop);
            let first = n;
            let writer = s.spawn(move || {
                let (mut ids, mut n) = (Vec::new(), first);
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let some: Vec<String> = (0..10).map(|i| format!("r{}", n + i)).collect();
                    n += 10;
                    let body: String = some
                        .iter()
                        .map(|id| format!("{{\"index\":{{\"_id\":\"{id}\"}}}}\n{{\"n\":{round}}}\n"))
                        .collect();
                    let r = c1.try_call(stays, "POST", "/d/_bulk", &body);
                    let items = r.and_then(|r| r.1["items"].as_array().cloned()).unwrap_or_default();
                    for (id, it) in some.into_iter().zip(items) {
                        if it["index"]["status"].as_u64().is_some_and(|s| s < 300) {
                            ids.push(id);
                            acked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                }
                (ids, n)
            });
            let more = |n: usize| {
                let goal = acked.load(std::sync::atomic::Ordering::Relaxed) + n;
                until("the writers get on", || {
                    acked.load(std::sync::atomic::Ordering::Relaxed) >= goal
                });
            };
            more(200);
            let r = c1.call(stays, "POST", "/_cluster/reroute", &moves(&from, &free));
            assert_eq!(r, json!({"acknowledged": true}));
            if let Some(v) = victim {
                let killed = Command::new("sh")
                    .args(["-c", &format!("kill -9 {}", c1.nodes[v].id())])
                    .status();
                assert!(killed.is_ok_and(|s| s.success()));
                until("the cluster goes on with two copies elsewhere", || {
                    let (_, started, all) = copies(c1, stays, "d", 0);
                    (started.len(), all) == (2, 2) && !started.contains(&format!("n{v}"))
                });
            } else {
                until("the copy has moved", || {
                    let (now, started, all) = copies(c1, stays, "d", 0);
                    let role = if from == p { &free } else { &p };
                    all == 2 && started.contains(&free) && !started.contains(&from) && now == *role
                });
            }
            more(200);
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            let (ids, next) = writer.join().unwrap();
            told.extend(ids);
            n = next;
        });
        if let Some(v) = victim {
            let _ = c.nodes[v].wait();
            c.nodes[v] = c.spawn(v);
            until("the node is back", || {
                c.try_call(v, "GET", "/_cluster/health", "")
                    .is_some_and(|r| r.1["number_of_data_nodes"] == 3 && r.1["status"] == "green")
            });
        }
    }
    assert!(told.len() >= 2400);
    for part in told.chunks(1000) {
        let r = c.call(1, "POST", "/d/_mget", &json!({"ids": part}).to_string());
        let lost: Vec<&J> = r["docs"]
            .as_array()
            .expect("docs")
            .iter()
            .filter(|d| d["found"] != true)
            .collect();
        assert!(lost.is_empty(), "{} of {}: {lost:?}", lost.len(), told.len());
    }
    c.call(2, "POST", "/d/_refresh", "");
    let count = c.call(2, "GET", "/d/_count", "")["count"].as_u64().expect("count");
    assert!(count >= told.len() as u64, "{count} of {}", told.len());

    // other shards on the same node, which the balancer would like to have elsewhere: the copy stays
    settled(&c, 0);
    let (_, before, _) = copies(&c, 0, "d", 0);
    for k in 0..3 {
        let body = r#"{"settings":{"number_of_shards":2,"number_of_replicas":0}}"#;
        c.call(0, "PUT", &format!("/e{k}"), body);
    }
    std::thread::sleep(Duration::from_secs(4));
    settled(&c, 0);
    let last = copies(&c, 0, "d", 0).1;
    assert!(last.is_subset(&before) && last.len() == 2, "{before:?}: {last:?}");

    // a replica is given up and made anew, a primary only when another copy can take its place
    let (p, started, _) = copies(&c, 0, "d", 0);
    let cancel = |index: &str, node: &str, primary: bool| {
        json!({"commands": [{"cancel": {"index": index, "shard": 0, "node": node, "allow_primary": primary}}]})
            .to_string()
    };
    assert_eq!(
        c.try_call(0, "POST", "/_cluster/reroute", &cancel("d", &p, false))
            .unwrap()
            .0,
        400
    );
    c.call(0, "POST", "/_cluster/reroute", &cancel("d", &p, true));
    let other = started.iter().find(|n| **n != p).unwrap();
    until("the replica has taken over", || copies(&c, 0, "d", 0).0 == *other);
    settled(&c, 0);
    let alone = copies(&c, 0, "e0", 0).0;
    let (status, r) = c
        .try_call(0, "POST", "/_cluster/reroute", &cancel("e0", &alone, true))
        .unwrap();
    assert!(status == 400, "{r}");
    let count = c.call(0, "GET", "/d/_count", "")["count"].as_u64().expect("count");
    assert!(count >= told.len() as u64, "{count} of {}", told.len());
}

/// Masters are excluded from voting one after another and may then be stopped: the last one goes on alone. Nobody can
/// exclude all of them, and those that are back vote again.
#[test]
fn excluded_masters_may_be_stopped() {
    let mut c = Cluster::start("excluded");
    const PATH: &str = "/_cluster/voting_config_exclusions";
    let status = |c: &Cluster, n: usize| {
        let r = ureq::get(&format!("http://127.0.0.1:{}/_internal/raft/status", c.ports[n]))
            .set("x-ryntar-cluster-auth", "a secret of this test only")
            .timeout(Duration::from_secs(2))
            .call();
        let text = r.ok().and_then(|r| r.into_string().ok()).unwrap_or_default();
        serde_json::from_str::<J>(&text).unwrap_or(J::Null)
    };
    until("a leader", || status(&c, 0)["leader"].is_string());
    let leader = nth(status(&c, 0)["leader"].as_str().unwrap());
    let others: Vec<usize> = (0..3).filter(|i| *i != leader).collect();
    let (last, second) = (others[0], others[1]);

    // all of them: refused in the end, and everybody still votes
    let all = c
        .try_call(0, "POST", &format!("{PATH}?node_names=n0,n1,n2&timeout=2s"), "")
        .unwrap();
    assert_eq!(
        (all.0, &all.1["error"]["type"]),
        (503, &json!("timeout_exception")),
        "{}",
        all.1
    );
    assert_eq!(status(&c, last)["voters"].as_array().map(Vec::len), Some(3));
    c.try_call(1, "DELETE", &format!("{PATH}?wait_for_removal=false"), "")
        .unwrap();

    // one that only follows, then the leader itself
    for n in [second, leader] {
        let (st, r) = c
            .try_call(last, "POST", &format!("{PATH}?node_names=n{n}&timeout=60s"), "")
            .unwrap();
        assert_eq!(st, 200, "{r}");
    }
    until("the last one leads", || {
        status(&c, last)["leader"] == json!(format!("n{last}"))
    });
    assert_eq!(status(&c, last)["voters"], json!([format!("n{last}")]));
    let s = c.call(last, "GET", "/_cluster/state/metadata", "");
    let told = &s["metadata"]["cluster_coordination"];
    assert_eq!(told["last_committed_config"], json!([format!("n{last}")]), "{told}");
    assert_eq!(
        told["voting_config_exclusions"].as_array().map(Vec::len),
        Some(2),
        "{told}"
    );
    for n in [second, leader] {
        let _ = c.nodes[n].kill();
        let _ = c.nodes[n].wait();
    }
    // (longer than a leader without a majority goes on)
    std::thread::sleep(Duration::from_secs(5));
    c.call(
        last,
        "PUT",
        "/alone",
        r#"{"settings":{"number_of_shards":1,"number_of_replicas":0}}"#,
    );
    // it starts again by itself
    let _ = c.nodes[last].kill();
    let _ = c.nodes[last].wait();
    c.nodes[last] = c.spawn(last);
    until("it leads again", || {
        status(&c, last)["leader"] == json!(format!("n{last}"))
    });
    until("it takes changes", || {
        c.try_call(
            last,
            "PUT",
            "/alone/_mapping",
            r#"{"properties":{"k":{"type":"keyword"}}}"#,
        )
        .is_some_and(|r| r.0 == 200)
    });

    // those that are not there do not vote, whoever is excluded; with the log they do
    let (st, r) = c.try_call(last, "DELETE", PATH, "").unwrap();
    assert_eq!(st, 200, "{r}");
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(status(&c, last)["voters"].as_array().map(Vec::len), Some(1));
    for n in [second, leader] {
        c.nodes[n] = c.spawn(n);
    }
    until("all vote again", || {
        (0..3).all(|n| status(&c, n)["voters"].as_array().is_some_and(|v| v.len() == 3))
    });
    let _ = c.nodes[last].kill();
    let _ = c.nodes[last].wait();
    until("the others go on", || {
        c.try_call(
            second,
            "PUT",
            "/alone/_mapping",
            r#"{"properties":{"l":{"type":"keyword"}}}"#,
        )
        .is_some_and(|r| r.0 == 200)
    });
}

/// What a shard takes on disk, what searches read of it and who has it is told through every node, of all copies.
#[test]
fn the_use_of_shards_is_told_by_every_node() {
    let c = Cluster::start("shardsuse");
    c.call(
        0,
        "PUT",
        "/u",
        r#"{"settings":{"number_of_shards":3,"number_of_replicas":1},"mappings":{"properties":{"t":{"type":"text"},"k":{"type":"keyword"},"n":{"type":"long"}}}}"#,
    );
    let docs: String = (0..60)
        .map(|i| {
            format!(
                "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"t\":\"some words {i}\",\"k\":\"k{}\",\"n\":{i}}}\n",
                i % 7
            )
        })
        .collect();
    c.call(0, "POST", "/u/_bulk?refresh=true", &docs);
    until("green", || {
        c.try_call(0, "GET", "/_cluster/health/u", "")
            .is_some_and(|r| r.1["status"] == "green")
    });
    for n in 0..3 {
        let r = c.call(n, "POST", "/u/_disk_usage?run_expensive_tasks=true", "");
        assert_eq!(r["_shards"], json!({"total": 3, "successful": 3, "failed": 0}));
        let (all, parts) = (&r["u"]["all_fields"]["total_in_bytes"], &r["u"]["fields"]);
        assert_eq!(*all, r["u"]["store_size_in_bytes"]);
        let sum: u64 = parts
            .as_object()
            .unwrap()
            .values()
            .filter_map(|f| f["total_in_bytes"].as_u64())
            .sum();
        assert_eq!(json!(sum), *all);
        let stores = c.call(n, "GET", "/u/_shard_stores?status=all", "");
        let of = |s: usize| {
            stores["indices"]["u"]["shards"][s.to_string()]["stores"]
                .as_array()
                .map(Vec::len)
        };
        assert_eq!([of(0), of(1), of(2)], [Some(2); 3], "{stores}");
    }
    let reads = |n: usize| {
        let r = c.call(n, "GET", "/u/_field_usage_stats?fields=k", "");
        let shards = r["u"]["shards"].as_array().unwrap().clone();
        assert_eq!(shards.len(), 6, "{r}");
        let one = |s: &J| s["stats"]["fields"]["k"]["doc_values"].as_u64().unwrap_or(0);
        shards.iter().map(one).sum::<u64>()
    };
    let before = reads(0);
    for n in 0..3 {
        let body = r#"{"size":0,"aggs":{"k":{"terms":{"field":"k"}}}}"#;
        c.call(n, "POST", "/u/_search?request_cache=false", body);
    }
    assert_eq!([reads(0), reads(1), reads(2)], [before + 9; 3]);
}
