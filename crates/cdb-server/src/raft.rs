//! Raft for cluster metadata (ADR-0023): leader election, log replication, state snapshot.
//! Only master nodes vote (a static membership from settings). Transport — JSON over the internal HTTP API.
//! State (term, vote, snapshot, log tail) is saved to disk before replying to an RPC.
use crate::error::{EsError, EsResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as J};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// State machine: commands are applied strictly in log order.
pub trait StateMachine: Send + Sync {
    fn apply(&self, cmd: &J) -> J;
    fn snapshot(&self) -> J;
    fn restore(&self, snap: &J);
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Entry {
    pub term: u64,
    pub cmd: J,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Serialize, Deserialize, Default)]
struct Persist {
    term: u64,
    voted_for: Option<String>,
    snap_index: u64,
    snap_term: u64,
    snap: J,
    log: Vec<Entry>,
}

struct Inner {
    p: Persist,
    role: Role,
    leader: Option<String>,
    commit: u64,
    applied: u64,
    deadline: Instant,
    next: HashMap<String, u64>,
    matched: HashMap<String, u64>,
    results: HashMap<u64, J>,
}

impl Inner {
    fn last_index(&self) -> u64 {
        self.p.snap_index + self.p.log.len() as u64
    }
    fn term_at(&self, i: u64) -> Option<u64> {
        if i == self.p.snap_index {
            return Some(self.p.snap_term);
        }
        if i < self.p.snap_index {
            return None;
        }
        self.p.log.get((i - self.p.snap_index - 1) as usize).map(|e| e.term)
    }
}

pub struct Raft {
    pub id: String,
    /// voting nodes: id → address
    pub peers: Vec<(String, String)>,
    inner: Mutex<Inner>,
    cv: Condvar,
    sm: Arc<dyn StateMachine>,
    path: PathBuf,
    agent: ureq::Agent,
    stop: Arc<AtomicBool>,
}

const HEARTBEAT: Duration = Duration::from_millis(150);
const COMPACT_EVERY: usize = 64;

fn election_timeout() -> Duration {
    // 1.0–2.0 s: with headroom for scheduler delays in containers
    let r = (crate::util::now_ms() as u64)
        .wrapping_mul(6364136223846793005)
        .rotate_left(17)
        % 1000;
    Duration::from_millis(1000 + r)
}

impl Raft {
    pub fn new(
        id: String,
        peers: Vec<(String, String)>,
        dir: PathBuf,
        sm: Arc<dyn StateMachine>,
        stop: Arc<AtomicBool>,
    ) -> EsResult<Arc<Raft>> {
        std::fs::create_dir_all(&dir).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
        let path = dir.join("raft.json");
        let p: Persist = match std::fs::read(&path) {
            Ok(b) => {
                serde_json::from_slice(&b).map_err(|e| EsError::new(500, "exception", format!("raft state: {e}")))?
            }
            Err(_) => Persist::default(),
        };
        if p.snap_index > 0 {
            sm.restore(&p.snap);
        }
        let applied = p.snap_index;
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_millis(500))
            .timeout(Duration::from_secs(3))
            .build();
        let r = Arc::new(Raft {
            id,
            peers,
            inner: Mutex::new(Inner {
                p,
                role: Role::Follower,
                leader: None,
                commit: applied,
                applied,
                deadline: Instant::now() + election_timeout(),
                next: HashMap::new(),
                matched: HashMap::new(),
                results: HashMap::new(),
            }),
            cv: Condvar::new(),
            sm,
            path,
            agent,
            stop,
        });
        let rr = r.clone();
        std::thread::Builder::new()
            .name("raft".into())
            .spawn(move || rr.run())
            .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
        Ok(r)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn save(&self, i: &Inner) {
        if let Ok(b) = serde_json::to_vec(&i.p) {
            let tmp = self.path.with_extension("tmp");
            if std::fs::write(&tmp, b).is_ok() {
                let _ = std::fs::rename(&tmp, &self.path);
            }
        }
    }

    fn quorum(&self) -> usize {
        self.peers.len() / 2 + 1
    }

    pub fn status(&self) -> J {
        let i = self.lock();
        json!({"id": self.id, "role": i.role, "term": i.p.term, "leader": i.leader, "commit": i.commit, "applied": i.applied,
               "last_index": i.last_index(), "voters": self.peers.iter().map(|p| p.0.clone()).collect::<Vec<_>>()})
    }

    pub fn leader(&self) -> Option<(String, String)> {
        let i = self.lock();
        let l = i.leader.clone()?;
        self.peers.iter().find(|p| p.0 == l).cloned()
    }

    pub fn is_leader(&self) -> bool {
        self.lock().role == Role::Leader
    }

    // ------------------------------------------------------------ main loop

    fn run(self: Arc<Self>) {
        while !self.stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(50));
            let (role, expired) = {
                let i = self.lock();
                (i.role, Instant::now() > i.deadline)
            };
            match role {
                Role::Leader => self.broadcast(),
                _ if expired => self.campaign(),
                _ => {}
            }
            self.apply_committed();
        }
    }

    fn campaign(self: &Arc<Self>) {
        let (term, li, lt) = {
            let mut i = self.lock();
            i.p.term += 1;
            i.p.voted_for = Some(self.id.clone());
            i.role = Role::Candidate;
            i.leader = None;
            i.deadline = Instant::now() + election_timeout();
            self.save(&i);
            let li = i.last_index();
            (i.p.term, li, i.term_at(li).unwrap_or(0))
        };
        let req = json!({"term": term, "candidate": self.id, "last_index": li, "last_term": lt});
        let votes = Arc::new(Mutex::new(1usize));
        let mut hs = Vec::new();
        for (pid, addr) in self.peers.iter().filter(|p| p.0 != self.id) {
            let (pid, addr) = (pid.clone(), addr.clone());
            let me = self.clone();
            let req = req.clone();
            let votes = votes.clone();
            hs.push(std::thread::spawn(move || {
                let _ = pid;
                if let Some(r) = me.rpc(&addr, "vote", &req) {
                    let rt = r["term"].as_u64().unwrap_or(0);
                    let mut i = me.lock();
                    if rt > i.p.term {
                        i.p.term = rt;
                        i.p.voted_for = None;
                        i.role = Role::Follower;
                        me.save(&i);
                    } else if r["granted"].as_bool() == Some(true) && i.role == Role::Candidate && i.p.term == term {
                        *votes.lock().unwrap_or_else(|p| p.into_inner()) += 1;
                    }
                }
            }));
        }
        for h in hs {
            let _ = h.join();
        }
        let won = *votes.lock().unwrap_or_else(|p| p.into_inner()) >= self.quorum();
        let mut i = self.lock();
        if won && i.role == Role::Candidate && i.p.term == term {
            i.role = Role::Leader;
            i.leader = Some(self.id.clone());
            let li = i.last_index();
            for (pid, _) in &self.peers {
                i.next.insert(pid.clone(), li + 1);
                i.matched.insert(pid.clone(), 0);
            }
            i.matched.insert(self.id.clone(), li);
            // an empty entry of the current term: commits entries of previous terms
            let t = i.p.term;
            i.p.log.push(Entry {
                term: t,
                cmd: json!({"noop": true}),
            });
            let li = i.last_index();
            i.matched.insert(self.id.clone(), li);
            self.save(&i);
            cdb_common::log!(cdb_common::log::Module::Core, cdb_common::log::Level::Info, "raft: became leader"; term = t);
        }
    }

    fn broadcast(self: &Arc<Self>) {
        let mut hs = Vec::new();
        for (pid, addr) in self.peers.iter().filter(|p| p.0 != self.id) {
            let (pid, addr) = (pid.clone(), addr.clone());
            let me = self.clone();
            hs.push(std::thread::spawn(move || me.replicate(&pid, &addr)));
        }
        for h in hs {
            let _ = h.join();
        }
        self.advance_commit();
        std::thread::sleep(HEARTBEAT.saturating_sub(Duration::from_millis(50)));
    }

    fn replicate(&self, pid: &str, addr: &str) {
        let req = {
            let i = self.lock();
            if i.role != Role::Leader {
                return;
            }
            let next = *i.next.get(pid).unwrap_or(&(i.last_index() + 1));
            if next <= i.p.snap_index {
                json!({"term": i.p.term, "leader": self.id, "snapshot": {"index": i.p.snap_index, "term": i.p.snap_term, "state": i.p.snap}, "commit": i.commit})
            } else {
                let prev = next - 1;
                let from = (next - i.p.snap_index - 1) as usize;
                let entries: Vec<&Entry> = i.p.log.iter().skip(from).take(256).collect();
                json!({"term": i.p.term, "leader": self.id, "prev_index": prev, "prev_term": i.term_at(prev).unwrap_or(0), "entries": entries, "commit": i.commit})
            }
        };
        let Some(r) = self.rpc(addr, "append", &req) else {
            return;
        };
        let mut i = self.lock();
        let rt = r["term"].as_u64().unwrap_or(0);
        if rt > i.p.term {
            i.p.term = rt;
            i.p.voted_for = None;
            i.role = Role::Follower;
            i.leader = None;
            i.deadline = Instant::now() + election_timeout();
            self.save(&i);
            return;
        }
        let m = r["match"].as_u64().unwrap_or(0);
        if r["ok"].as_bool() == Some(true) {
            i.matched.insert(pid.to_string(), m);
            i.next.insert(pid.to_string(), m + 1);
        } else {
            // rollback: the follower reports its last index
            let n = i.next.get(pid).copied().unwrap_or(1);
            i.next.insert(pid.to_string(), (m + 1).min(n.saturating_sub(1)).max(1));
        }
    }

    fn advance_commit(&self) {
        let mut i = self.lock();
        if i.role != Role::Leader {
            return;
        }
        let mut ms: Vec<u64> = self.peers.iter().map(|p| *i.matched.get(&p.0).unwrap_or(&0)).collect();
        ms.sort_unstable_by(|a, b| b.cmp(a));
        let n = ms[self.quorum() - 1];
        if n > i.commit && i.term_at(n) == Some(i.p.term) {
            i.commit = n;
            self.cv.notify_all();
        }
    }

    fn apply_committed(&self) {
        let mut i = self.lock();
        while i.applied < i.commit {
            let idx = i.applied + 1;
            let Some(e) = i.p.log.get((idx - i.p.snap_index - 1) as usize).cloned() else {
                break;
            };
            let res = if e.cmd.get("noop").is_some() {
                J::Null
            } else {
                self.sm.apply(&e.cmd)
            };
            i.applied = idx;
            if i.role == Role::Leader {
                i.results.insert(idx, res);
            }
        }
        // log compaction by snapshot
        if i.p.log.len() > COMPACT_EVERY && i.applied > i.p.snap_index {
            let upto = i.applied;
            let t = i.term_at(upto).unwrap_or(0);
            let drop_n = (upto - i.p.snap_index) as usize;
            i.p.snap = self.sm.snapshot();
            i.p.log.drain(..drop_n);
            i.p.snap_index = upto;
            i.p.snap_term = t;
            self.save(&i);
        }
        self.cv.notify_all();
    }

    fn rpc(&self, addr: &str, what: &str, body: &J) -> Option<J> {
        let r = self
            .agent
            .post(&format!("http://{addr}/_internal/raft/{what}"))
            .set("content-type", "application/json")
            .send_string(&body.to_string())
            .ok()?;
        serde_json::from_str(&r.into_string().ok()?).ok()
    }

    // ------------------------------------------------------------ RPC handlers

    pub fn on_vote(&self, req: &J) -> J {
        let term = req["term"].as_u64().unwrap_or(0);
        let cand = req["candidate"].as_str().unwrap_or("").to_string();
        let mut i = self.lock();
        if term > i.p.term {
            i.p.term = term;
            i.p.voted_for = None;
            i.role = Role::Follower;
            i.leader = None;
        }
        let li = i.last_index();
        let lt = i.term_at(li).unwrap_or(0);
        let up_to_date = (
            req["last_term"].as_u64().unwrap_or(0),
            req["last_index"].as_u64().unwrap_or(0),
        ) >= (lt, li);
        let granted = term == i.p.term && up_to_date && i.p.voted_for.as_ref().is_none_or(|v| *v == cand);
        if granted {
            i.p.voted_for = Some(cand);
            i.deadline = Instant::now() + election_timeout();
        }
        self.save(&i);
        json!({"term": i.p.term, "granted": granted})
    }

    pub fn on_append(&self, req: &J) -> J {
        let term = req["term"].as_u64().unwrap_or(0);
        let mut i = self.lock();
        if term < i.p.term {
            return json!({"term": i.p.term, "ok": false, "match": i.last_index()});
        }
        if term > i.p.term || i.role != Role::Follower {
            i.p.term = term;
            i.role = Role::Follower;
            if term > i.p.term {
                i.p.voted_for = None;
            }
        }
        i.leader = req["leader"].as_str().map(String::from);
        i.deadline = Instant::now() + election_timeout();
        if let Some(s) = req.get("snapshot") {
            let si = s["index"].as_u64().unwrap_or(0);
            if si > i.p.snap_index {
                i.p.snap_index = si;
                i.p.snap_term = s["term"].as_u64().unwrap_or(0);
                i.p.snap = s["state"].clone();
                i.p.log.clear();
                self.sm.restore(&i.p.snap);
                i.applied = si;
                i.commit = i.commit.max(si);
            }
            self.save(&i);
            return json!({"term": i.p.term, "ok": true, "match": i.last_index()});
        }
        let prev = req["prev_index"].as_u64().unwrap_or(0);
        let prev_term = req["prev_term"].as_u64().unwrap_or(0);
        if prev > i.last_index() || i.term_at(prev).is_some_and(|t| t != prev_term) {
            let m = i.last_index().min(prev.saturating_sub(1));
            self.save(&i);
            return json!({"term": i.p.term, "ok": false, "match": m});
        }
        let entries: Vec<Entry> = serde_json::from_value(req["entries"].clone()).unwrap_or_default();
        let mut idx = prev;
        for e in entries {
            idx += 1;
            match i.term_at(idx) {
                Some(t) if t == e.term => continue,
                Some(_) => {
                    let keep = (idx - i.p.snap_index - 1) as usize;
                    i.p.log.truncate(keep);
                    i.p.log.push(e);
                }
                None => i.p.log.push(e),
            }
        }
        let c = req["commit"].as_u64().unwrap_or(0).min(idx.max(i.commit));
        if c > i.commit {
            i.commit = c.min(i.last_index());
        }
        self.save(&i);
        json!({"term": i.p.term, "ok": true, "match": idx})
    }

    /// Propose a command. On the leader — append and wait for it to be applied; otherwise — forward to the leader.
    pub fn propose(&self, cmd: J) -> EsResult<J> {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let (role, leader) = {
                let i = self.lock();
                (i.role, i.leader.clone())
            };
            if role == Role::Leader {
                let idx = {
                    let mut i = self.lock();
                    let t = i.p.term;
                    i.p.log.push(Entry {
                        term: t,
                        cmd: cmd.clone(),
                    });
                    let li = i.last_index();
                    i.matched.insert(self.id.clone(), li);
                    self.save(&i);
                    li
                };
                let mut i = self.lock();
                while i.applied < idx {
                    if Instant::now() > deadline || i.role != Role::Leader {
                        return Err(EsError::new(
                            503,
                            "process_cluster_event_timeout_exception",
                            "failed to commit cluster state update",
                        ));
                    }
                    i = self
                        .cv
                        .wait_timeout(i, Duration::from_millis(100))
                        .map(|r| r.0)
                        .unwrap_or_else(|p| p.into_inner().0);
                }
                return Ok(i.results.remove(&idx).unwrap_or(J::Null));
            }
            if let Some(addr) = leader.and_then(|l| self.peers.iter().find(|p| p.0 == l).map(|p| p.1.clone())) {
                if let Ok(r) = self
                    .agent
                    .post(&format!("http://{addr}/_internal/raft/propose"))
                    .timeout(Duration::from_secs(20))
                    .send_string(&cmd.to_string())
                {
                    let v: J = serde_json::from_str(&r.into_string().unwrap_or_default()).unwrap_or(J::Null);
                    return Ok(v["result"].clone());
                }
            }
            if Instant::now() > deadline {
                return Err(EsError::new(
                    503,
                    "master_not_discovered_exception",
                    "no elected master",
                ));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}
