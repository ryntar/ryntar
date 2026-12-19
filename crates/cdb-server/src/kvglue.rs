//! The kv module (`cdb-kv`, the Redis protocol) inside the server: its users are the server's, its memory is
//! carved out of the server's limit, its data lives in `<data dir>/kv`; hashes under a declared prefix are
//! documents of a search index, and a stream can feed an index (a sink); `/_kv` and `/_queue` reach it over HTTP.
use crate::auth::{self, Role};
use crate::embed::Core;
use crate::http::{Request, Response};
use crate::settings::{Config, Error, KvConfig, Memory};
use cdb_common::log::{Level, Module};
use cdb_kv::ctx::HashChange;
use cdb_kv::resp::Reply;
use serde_json::{json, Value as J};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

/// Gives the kv module its memory: `maxmemory` (default a quarter of the limit) comes off the server's limit and,
/// in proportion, off the parts of it that were set.
pub fn carve_memory(cfg: &mut Config) -> Result<(), Error> {
    let Some(k) = cfg.kv.clone() else { return Ok(()) };
    let full = Memory::of(cfg)?.limit;
    let kv = k.maxmemory.unwrap_or(full / 4);
    if kv + (64 << 20) > full {
        return Err(Error::Config(format!(
            "kv maxmemory ({kv} bytes) leaves less than 64MB of memory_limit ({full} bytes)"
        )));
    }
    let rest = full - kv;
    let scale = |v: Option<usize>| v.map(|x| (x as u128 * rest as u128 / full as u128) as usize);
    cfg.memory_limit = Some(rest);
    cfg.block_cache_size = scale(cfg.block_cache_size);
    cfg.query_memory = scale(cfg.query_memory);
    cfg.ingest_memory = scale(cfg.ingest_memory);
    if let Some(k) = cfg.kv.as_mut() {
        k.maxmemory = Some(kv);
    }
    Ok(())
}

/// The running module.
pub struct Running {
    server: Option<cdb_kv::Server>,
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl Running {
    pub fn addr(&self) -> std::net::SocketAddr {
        self.server
            .as_ref()
            .map(|s| s.addr)
            .unwrap_or_else(|| ([0, 0, 0, 0], 0).into())
    }

    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
        if let Some(s) = self.server.take() {
            s.stop();
        }
    }
}

/// The user nodes of a cluster replicate with; its password is the cluster secret.
const CLUSTER_USER: &str = "_ryntar_cluster";

fn auth_fn(secret: Option<String>) -> Option<Arc<cdb_kv::AuthFn>> {
    if !auth::clients_enabled() {
        return None;
    }
    Some(Arc::new(move |user: &str, pass: &str| {
        if user == CLUSTER_USER {
            return match &secret {
                Some(s) if crate::auth::ct_eq(s.as_bytes(), pass.as_bytes()) => Some(true),
                _ => None,
            };
        }
        auth::verify(user, pass).map(|r| r >= Role::Write)
    }))
}

/// Hash changes go to a thread that indexes them in batches (a command does not wait for the index).
struct Indexer(Mutex<mpsc::Sender<HashChange>>);

impl cdb_kv::Hooks for Indexer {
    fn hashes(&self, changes: Vec<HashChange>) {
        let tx = self.0.lock().unwrap_or_else(|p| p.into_inner());
        for c in changes {
            let _ = tx.send(c);
        }
    }
}

fn bulk(core: &Core, body: Vec<u8>) -> Result<J, String> {
    let req = Request {
        method: "POST".into(),
        path: "/_bulk".into(),
        query: vec![],
        headers: vec![("content-type".into(), "application/x-ndjson".into())],
        body,
    };
    let r = core.execute(&req);
    let v: J = serde_json::from_slice(&r.body).map_err(|e| e.to_string())?;
    if r.status >= 300 {
        return Err(v.to_string());
    }
    Ok(v)
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// The bulk lines of hash changes: each is indexed with the version of the key, so an older change that arrives
/// late cannot overwrite a newer one.
fn hash_lines(changes: &[HashChange]) -> Vec<u8> {
    let mut out = Vec::new();
    for c in changes {
        let meta = json!({"_index": c.index, "_id": text(&c.key), "version": c.ver, "version_type": "external"});
        match &c.fields {
            Some(f) => {
                out.extend(serde_json::to_vec(&json!({ "index": meta })).unwrap_or_default());
                out.push(b'\n');
                let doc: serde_json::Map<String, J> = f.iter().map(|(k, v)| (text(k), J::String(text(v)))).collect();
                out.extend(serde_json::to_vec(&J::Object(doc)).unwrap_or_default());
                out.push(b'\n');
            }
            None => {
                out.extend(serde_json::to_vec(&json!({ "delete": meta })).unwrap_or_default());
                out.push(b'\n');
            }
        }
    }
    out
}

fn indexer(core: Weak<Core>, rx: mpsc::Receiver<HashChange>, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        let first = match rx.recv_timeout(Duration::from_millis(200)) {
            Ok(c) => c,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(_) => return,
        };
        let mut batch = vec![first];
        while batch.len() < 1000 {
            match rx.try_recv() {
                Ok(c) => batch.push(c),
                Err(_) => break,
            }
        }
        let Some(core) = core.upgrade() else { return };
        // (a version conflict means a newer change is in already: that is the point of the versions)
        if let Err(e) = bulk(&core, hash_lines(&batch)) {
            cdb_common::log!(Module::Ingest, Level::Warn, "kv: indexing hashes failed"; error = e.as_str());
        }
    }
}

/// A sink: entries of a stream become documents of an index; the consumer group is the cursor, an entry is
/// acknowledged once its document is in.
#[derive(Clone, Debug, PartialEq)]
pub struct Sink {
    pub name: String,
    pub stream: String,
    pub index: String,
}

fn sink_group(s: &Sink) -> String {
    format!("ryntar-sink-{}", s.name)
}

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

/// The document of a stream entry: its fields, or the JSON object of a single field `doc`.
fn entry_doc(fields: &[Reply]) -> J {
    let pairs: Vec<(String, String)> = fields
        .chunks(2)
        .filter_map(|p| match (&p[0], p.get(1)) {
            (Reply::Bulk(k), Some(Reply::Bulk(v))) => Some((text(k), text(v))),
            _ => None,
        })
        .collect();
    if pairs.len() == 1 && pairs[0].0 == "doc" {
        if let Ok(v @ J::Object(_)) = serde_json::from_str::<J>(&pairs[0].1) {
            return v;
        }
    }
    J::Object(pairs.into_iter().map(|(k, v)| (k, J::String(v))).collect())
}

/// Moves what the sink's group has to the index: pending entries first (a crash between the index and the
/// acknowledgement sends them again, under the same ids), then new ones. Returns how many went.
fn sink_step(kv: &Arc<cdb_kv::Kv>, core: &Core, s: &Sink, pending: bool) -> Result<usize, String> {
    let g = sink_group(s);
    let id = if pending { "0" } else { ">" };
    let r = kv.call(vec![
        b("XREADGROUP"),
        b("GROUP"),
        b(&g),
        b("sink"),
        b("COUNT"),
        b("500"),
        b("STREAMS"),
        b(&s.stream),
        b(id),
    ]);
    let entries = match r {
        Reply::Array(v) => match v.into_iter().next() {
            Some(Reply::Array(kv)) if kv.len() == 2 => match kv.into_iter().nth(1) {
                Some(Reply::Array(e)) => e,
                _ => vec![],
            },
            _ => vec![],
        },
        Reply::Err(e) if e.starts_with("NOGROUP") => {
            kv.call(vec![
                b("XGROUP"),
                b("CREATE"),
                b(&s.stream),
                b(&g),
                b("0"),
                b("MKSTREAM"),
            ]);
            return Ok(0);
        }
        Reply::Err(e) => return Err(e),
        _ => vec![],
    };
    if entries.is_empty() {
        return Ok(0);
    }
    let mut body = Vec::new();
    let mut ids = Vec::new();
    for e in &entries {
        let Reply::Array(p) = e else { continue };
        let (Some(Reply::Bulk(id)), Some(f)) = (p.first(), p.get(1)) else {
            continue;
        };
        ids.push(id.clone());
        // (an entry deleted from the stream while pending has no fields: nothing to index)
        if let Reply::Array(fields) = f {
            body.extend(
                serde_json::to_vec(&json!({"index": {"_index": s.index, "_id": text(id)}})).unwrap_or_default(),
            );
            body.push(b'\n');
            body.extend(serde_json::to_vec(&entry_doc(fields)).unwrap_or_default());
            body.push(b'\n');
        }
    }
    if !body.is_empty() {
        let r = bulk(core, body)?;
        if r["errors"].as_bool() == Some(true) {
            return Err(format!(
                "bulk had errors: {}",
                r["items"].to_string().chars().take(300).collect::<String>()
            ));
        }
    }
    let mut ack = vec![b("XACK"), b(&s.stream), b(&g)];
    ack.extend(ids.iter().cloned());
    kv.call(ack);
    Ok(ids.len())
}

fn sinks_of(kv: &cdb_kv::Kv) -> Vec<Sink> {
    kv.meta()
        .into_iter()
        .filter_map(|(k, v)| {
            let name = k.strip_prefix("sink:")?.to_string();
            let j: J = serde_json::from_str(&v).ok()?;
            Some(Sink {
                name,
                stream: j["stream"].as_str()?.to_string(),
                index: j["index"].as_str()?.to_string(),
            })
        })
        .collect()
}

fn sinks(kv: Arc<cdb_kv::Kv>, core: Weak<Core>, stop: Arc<AtomicBool>) {
    let mut started: Vec<String> = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        let Some(c) = core.upgrade() else { return };
        // (sinks run on the primary: a replica follows its groups)
        if kv.repl.replica.load(Ordering::Relaxed) {
            started.clear();
            drop(c);
            std::thread::sleep(Duration::from_millis(200));
            continue;
        }
        let mut moved = 0;
        for s in sinks_of(&kv) {
            let first = !started.contains(&s.name);
            match sink_step(&kv, &c, &s, first) {
                Ok(n) => {
                    moved += n;
                    if first && n == 0 {
                        started.push(s.name.clone());
                    }
                }
                Err(e) => {
                    cdb_common::log!(Module::Ingest, Level::Warn, "kv: stream sink failed"; sink = s.name.as_str(), error = e.as_str());
                    std::thread::sleep(Duration::from_millis(500));
                }
            }
        }
        drop(c);
        if moved == 0 {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

// --- cluster ---

/// The offset of the records a kv module at `addr` has (`INFO replication`), None when it does not answer.
fn offset_of(addr: &str, auth: Option<&(String, String)>) -> Option<u64> {
    use std::io::{BufRead, BufReader, Write};
    let sa = std::net::ToSocketAddrs::to_socket_addrs(addr).ok()?.next()?;
    let s = std::net::TcpStream::connect_timeout(&sa, Duration::from_secs(1)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let mut w = s.try_clone().ok()?;
    let mut b = Vec::new();
    if let Some((u, p)) = auth {
        cdb_kv::resp::encode_cmd(
            &mut b,
            &[b"AUTH".to_vec(), u.as_bytes().to_vec(), p.as_bytes().to_vec()],
        );
    }
    cdb_kv::resp::encode_cmd(&mut b, &[b"INFO".to_vec(), b"replication".to_vec()]);
    w.write_all(&b).ok()?;
    let mut r = BufReader::new(s);
    let mut line = String::new();
    if auth.is_some() {
        r.read_line(&mut line).ok()?;
        if !line.starts_with("+OK") {
            return None;
        }
    }
    for _ in 0..64 {
        line.clear();
        if r.read_line(&mut line).ok()? == 0 {
            return None;
        }
        if let Some(v) = line.trim().strip_prefix("master_repl_offset:") {
            return v.parse().ok();
        }
    }
    None
}

/// The leader of the masters chooses the primary of the kv modules and keeps it in the cluster state: when
/// there is none, or its node is gone, the node with the most records (the replica that acknowledged the
/// most writes). Runs on every cluster node; only the leader acts.
pub(crate) fn elect(node: Arc<crate::cluster::Node>) {
    let auth = auth::clients_enabled()
        .then(|| auth::cluster_secret().map(|s| (CLUSTER_USER.to_string(), s)))
        .flatten();
    // (a choice waits for every live kv node to say its offset, at most this long)
    let mut unsure_since: Option<std::time::Instant> = None;
    while !node.stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(500));
        if !node.raft.as_ref().is_some_and(|r| r.is_leader()) {
            unsure_since = None;
            continue;
        }
        let s = node.sm.get();
        let primary = s
            .meta
            .get("kv")
            .and_then(|m| m.get("primary"))
            .and_then(|v| v["node"].as_str())
            .map(String::from);
        let ok = primary
            .as_ref()
            .and_then(|p| s.nodes.get(p))
            .is_some_and(|n| n.alive && !n.kv.is_empty());
        if ok {
            unsure_since = None;
            continue;
        }
        let live: Vec<(String, Option<u64>)> = s
            .nodes
            .iter()
            .filter(|(_, n)| n.alive && !n.kv.is_empty())
            .map(|(name, n)| (name.clone(), offset_of(&n.kv, auth.as_ref())))
            .collect();
        if live.iter().any(|(_, o)| o.is_none()) {
            let t = *unsure_since.get_or_insert_with(std::time::Instant::now);
            if t.elapsed() < Duration::from_secs(30) {
                continue;
            }
        }
        unsure_since = None;
        let best = live
            .into_iter()
            .filter_map(|(name, o)| Some((o?, name)))
            .max_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
        if let Some((off, name)) = best {
            cdb_common::log!(Module::Core, Level::Info, "kv primary chosen"; node = name.as_str(), offset = off, previous = primary.as_deref().unwrap_or(""));
            let _ = node.server.meta_put("kv", "primary", json!({"node": name}));
        }
    }
}

/// The kv module of a cluster node: the primary the cluster chose takes writes, the others replicate from it.
fn cluster(kv: Arc<cdb_kv::Kv>, core: Weak<Core>, port: u16, auth: Option<(String, String)>, stop: Arc<AtomicBool>) {
    let mut follow: Option<(String, Arc<AtomicBool>, JoinHandle<()>)> = None;
    let end = |f: &mut Option<(String, Arc<AtomicBool>, JoinHandle<()>)>| {
        if let Some((_, s, h)) = f.take() {
            s.store(true, Ordering::Relaxed);
            let _ = h.join();
        }
    };
    while !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(300));
        let Some(c) = core.upgrade() else { break };
        let Some(node) = c.api().node.get().cloned() else {
            continue;
        };
        drop(c);
        let host = node
            .conf
            .addr
            .rsplit_once(':')
            .map_or(node.conf.addr.as_str(), |(h, _)| h);
        let _ = node.kv_addr.set(format!("{host}:{port}"));
        let me = node.conf.id.clone();
        let s = node.sm.get();
        let primary = s
            .meta
            .get("kv")
            .and_then(|m| m.get("primary"))
            .and_then(|v| v["node"].as_str())
            .map(String::from);
        match primary {
            Some(p) if p == me => {
                if kv.repl.replica.load(Ordering::Relaxed) {
                    end(&mut follow);
                    kv.repl.promote();
                    cdb_common::log!(Module::Core, Level::Info, "kv primary on this node"; offset = kv.repl.end());
                }
            }
            Some(p) => {
                let Some(addr) = s.nodes.get(&p).map(|n| n.kv.clone()).filter(|a| !a.is_empty()) else {
                    continue;
                };
                if follow.as_ref().is_some_and(|f| f.0 == addr && !f.2.is_finished()) {
                    continue;
                }
                end(&mut follow);
                kv.repl.replica.store(true, Ordering::Relaxed);
                let (k2, a2, au, flag) = (kv.clone(), addr.clone(), auth.clone(), Arc::new(AtomicBool::new(false)));
                let f2 = flag.clone();
                if let Ok(h) = std::thread::Builder::new()
                    .name("kv-replica".into())
                    .spawn(move || k2.replicate(a2, au, f2))
                {
                    follow = Some((addr, flag, h));
                }
            }
            None => {}
        }
    }
    end(&mut follow);
}

/// Starts the module of `k`, with the data directory of `cfg`.
pub fn start(k: &KvConfig, cfg: &Config, core: &Arc<Core>) -> Result<Running, Error> {
    let bad = |what: &str, v: &str| Error::Config(format!("kv {what}: unknown value [{v}]"));
    let policy = cdb_kv::Policy::parse(&k.policy).ok_or_else(|| bad("maxmemory policy", &k.policy))?;
    let fsync = cdb_kv::aof::Fsync::parse(&k.appendfsync).ok_or_else(|| bad("appendfsync", &k.appendfsync))?;
    let kcfg = cdb_kv::Config {
        addr: k.addr.clone(),
        maxmemory: k.maxmemory.unwrap_or(0),
        policy,
        dir: k.persist.then(|| cfg.data_dir.join("kv")),
        fsync,
        auth: auth_fn(cfg.cluster_secret.clone()),
        maxclients: k.maxclients,
        // (in a cluster a write in `always` is acknowledged once a replica has it too)
        min_replicas: usize::from(cfg.cluster.is_some() && fsync == cdb_kv::aof::Fsync::Always),
        ..Default::default()
    };
    let kv = cdb_kv::Kv::open(kcfg).map_err(|e| Error::Start(format!("kv: {e}")))?;
    if cfg.cluster.is_some() {
        // (a node takes writes only once the cluster made it the primary)
        kv.repl.replica.store(true, Ordering::Relaxed);
    }
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel();
    kv.set_hooks(Arc::new(Indexer(Mutex::new(tx))));
    let mut threads = Vec::new();
    let (w, st) = (Arc::downgrade(core), stop.clone());
    threads.push(
        std::thread::Builder::new()
            .name("kv-indexer".into())
            .spawn(move || indexer(w, rx, st))
            .map_err(|e| Error::Start(e.to_string()))?,
    );
    let (k2, w, st) = (kv.clone(), Arc::downgrade(core), stop.clone());
    threads.push(
        std::thread::Builder::new()
            .name("kv-sinks".into())
            .spawn(move || sinks(k2, w, st))
            .map_err(|e| Error::Start(e.to_string()))?,
    );
    let server =
        cdb_kv::Server::serve(kv.clone()).map_err(|e| Error::Listen(format!("listen {} (kv): {e}", k.addr)))?;
    if cfg.cluster.is_some() {
        let (k2, w, st, port) = (kv.clone(), Arc::downgrade(core), stop.clone(), server.addr.port());
        let auth = auth::clients_enabled()
            .then(|| cfg.cluster_secret.clone().map(|s| (CLUSTER_USER.to_string(), s)))
            .flatten();
        threads.push(
            std::thread::Builder::new()
                .name("kv-cluster".into())
                .spawn(move || cluster(k2, w, port, auth, st))
                .map_err(|e| Error::Start(e.to_string()))?,
        );
    }
    let _ = core.set_kv(kv);
    cdb_common::log!(Module::Core, Level::Info, "kv listening (Redis protocol)"; addr = server.addr.to_string().as_str(), maxmemory = k.maxmemory.unwrap_or(0) as u64, persist = k.persist);
    Ok(Running {
        server: Some(server),
        stop,
        threads,
    })
}

// --- HTTP ---

/// A reply as JSON: strings for bulk strings (lossy UTF-8), numbers, arrays, objects for maps, null.
pub fn reply_json(r: &Reply) -> J {
    match r {
        Reply::Ok => json!("OK"),
        Reply::Simple(s) | Reply::Verbatim(s) => json!(s),
        Reply::Err(e) => json!({ "error": e }),
        Reply::Int(i) => json!(i),
        Reply::Bulk(b) => json!(text(b)),
        Reply::Nil | Reply::NilArray => J::Null,
        Reply::Array(a) | Reply::Set(a) | Reply::Push(a) => J::Array(a.iter().map(reply_json).collect()),
        Reply::Map(m) => J::Object(
            m.iter()
                .map(|(k, v)| {
                    let k = match k {
                        Reply::Bulk(b) => text(b),
                        o => reply_json(o).to_string(),
                    };
                    (k, reply_json(v))
                })
                .collect(),
        ),
        Reply::Double(d) => json!(d),
    }
}

fn out(status: u16, v: J) -> Response {
    Response::json(status, serde_json::to_vec(&v).unwrap_or_default())
}

fn err(status: u16, typ: &str, reason: impl Into<String>) -> Response {
    Response::json(status, crate::http::error_body(status, typ, &reason.into()))
}

fn kv_reply(r: Reply) -> Response {
    match r {
        Reply::Err(e) => err(400, "kv_exception", e),
        r => out(200, json!({ "result": reply_json(&r) })),
    }
}

fn param<'a>(req: &'a Request, name: &str) -> Option<&'a str> {
    req.query.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
}

pub fn is_kv_path(path: &str) -> bool {
    let p = path.trim_start_matches('/');
    let first = p.split('/').next().unwrap_or("");
    first == "_kv" || first == "_queue"
}

/// `/_kv` and `/_queue`; None when the path is neither.
pub fn http(core: &Arc<Core>, req: &Request, role: Role) -> Option<Response> {
    let seg = req.segments();
    let first = seg.first().map(|s| s.as_str())?;
    if first != "_kv" && first != "_queue" {
        return None;
    }
    let Some(kv) = core.kv() else {
        return Some(err(
            400,
            "illegal_argument_exception",
            "the kv module is off: start the server with --kv-addr",
        ));
    };
    let m = req.method.as_str();
    let need = match (m, seg.get(1).map(|s| s.as_str())) {
        (_, Some("_index" | "_sink")) if m != "GET" => Role::Admin,
        // (a writing command needs Write: checked with the command)
        ("POST", Some("_command")) => Role::Read,
        ("GET" | "HEAD", _) => Role::Read,
        _ => Role::Write,
    };
    if role < need {
        return Some(err(
            403,
            "security_exception",
            format!("action [kv {m} {}] needs the role [{need:?}]", req.path),
        ));
    }
    let parts: Vec<&str> = seg.iter().map(|s| s.as_str()).collect();
    Some(match (m, parts.as_slice()) {
        ("POST", ["_kv", "_command"]) => {
            let Ok(J::Array(a)) = serde_json::from_slice::<J>(&req.body) else {
                return Some(err(
                    400,
                    "parse_exception",
                    "the body must be a JSON array of strings: [\"SET\", \"key\", \"value\"]",
                ));
            };
            let argv: Vec<Vec<u8>> = a
                .iter()
                .map(|x| match x {
                    J::String(s) => s.as_bytes().to_vec(),
                    o => o.to_string().into_bytes(),
                })
                .collect();
            if argv.is_empty() {
                return Some(err(400, "parse_exception", "empty command"));
            }
            if role < Role::Write && cdb_kv::cmd::lookup(&argv[0]).is_none_or(|s| s.write()) {
                return Some(err(403, "security_exception", "writing commands need the role [Write]"));
            }
            kv_reply(kv.call(argv))
        }
        ("GET", ["_kv", "_index"]) => out(
            200,
            json!(kv
                .indices()
                .into_iter()
                .map(|(n, p)| json!({"name": n, "prefix": text(&p)}))
                .collect::<Vec<_>>()),
        ),
        ("PUT", ["_kv", "_index", name]) => {
            let body: J = serde_json::from_slice(&req.body).unwrap_or(J::Null);
            let Some(prefix) = body["prefix"].as_str() else {
                return Some(err(
                    400,
                    "illegal_argument_exception",
                    "[prefix] is required: the key prefix of the hashes of the index",
                ));
            };
            let now = kv.declare_index(name, prefix.as_bytes());
            let n = now.len();
            for chunk in now.chunks(1000) {
                if let Err(e) = bulk(core, hash_lines(chunk)) {
                    return Some(err(
                        500,
                        "kv_exception",
                        format!("indexing the hashes there are failed: {e}"),
                    ));
                }
            }
            out(200, json!({"acknowledged": true, "indexed": n}))
        }
        ("DELETE", ["_kv", "_index", name]) => {
            kv.drop_index(name);
            out(200, json!({"acknowledged": true}))
        }
        ("GET", ["_kv", "_sink"]) => out(
            200,
            json!(sinks_of(&kv)
                .into_iter()
                .map(|s| json!({"name": s.name, "stream": s.stream, "index": s.index}))
                .collect::<Vec<_>>()),
        ),
        ("PUT", ["_kv", "_sink", name]) => {
            let body: J = serde_json::from_slice(&req.body).unwrap_or(J::Null);
            let (Some(stream), Some(index)) = (body["stream"].as_str(), body["index"].as_str()) else {
                return Some(err(
                    400,
                    "illegal_argument_exception",
                    "[stream] and [index] are required",
                ));
            };
            let s = Sink {
                name: name.to_string(),
                stream: stream.into(),
                index: index.into(),
            };
            kv.call(vec![
                b("XGROUP"),
                b("CREATE"),
                b(&s.stream),
                b(&sink_group(&s)),
                b("0"),
                b("MKSTREAM"),
            ]);
            kv.set_meta(
                &format!("sink:{name}"),
                &json!({"stream": stream, "index": index}).to_string(),
            );
            out(200, json!({"acknowledged": true}))
        }
        ("DELETE", ["_kv", "_sink", name]) => {
            kv.del_meta(&format!("sink:{name}"));
            out(200, json!({"acknowledged": true}))
        }
        ("GET" | "HEAD", ["_kv", key]) => match kv.call(vec![b("GET"), b(key)]) {
            Reply::Bulk(v) => {
                let mut r = Response::json(200, v);
                r.content_type = "application/octet-stream";
                r
            }
            Reply::Nil => err(404, "resource_not_found_exception", format!("no key [{key}]")),
            o => kv_reply(o),
        },
        ("PUT" | "POST", ["_kv", key]) => {
            let mut argv = vec![b("SET"), b(key), req.body.clone()];
            if let Some(t) = param(req, "ttl") {
                match crate::util::parse_duration(t) {
                    Some(d) if d.as_millis() > 0 => {
                        argv.push(b("PX"));
                        argv.push(d.as_millis().to_string().into_bytes());
                    }
                    _ => {
                        return Some(err(
                            400,
                            "illegal_argument_exception",
                            format!("[ttl] is not a duration: [{t}]"),
                        ))
                    }
                }
            }
            kv_reply(kv.call(argv))
        }
        ("DELETE", ["_kv", key]) => kv_reply(kv.call(vec![b("DEL"), b(key)])),
        ("POST" | "PUT", ["_queue", name]) => match kv.call(vec![b("RPUSH"), b(name), req.body.clone()]) {
            Reply::Int(n) => out(200, json!({"length": n})),
            o => kv_reply(o),
        },
        ("POST", ["_queue", name, "_pop"]) => match kv.call(vec![b("LPOP"), b(name)]) {
            Reply::Bulk(v) => {
                let mut r = Response::json(200, v);
                r.content_type = "application/octet-stream";
                r
            }
            Reply::Nil => Response::json(204, Vec::new()),
            o => kv_reply(o),
        },
        ("GET", ["_queue", name]) => kv_reply(kv.call(vec![b("LLEN"), b(name)])),
        _ => err(
            405,
            "illegal_argument_exception",
            format!("no kv endpoint for [{m} {}]", req.path),
        ),
    })
}
