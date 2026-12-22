//! What one client does to the others: `CLIENT KILL`, `CLIENT PAUSE`/`UNPAUSE`, and client-side caching
//! (`CLIENT TRACKING`, `CLIENT CACHING`): the keys a client read, and invalidation messages when they change.
use crate::pubsub::Conn;
use crate::resp::Reply;
use crate::types::Bytes;
use indexmap::IndexMap;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// How a client tracks.
#[derive(Clone, Default)]
pub struct Track {
    /// The client that gets the messages (`REDIRECT`), 0: the client itself.
    pub redirect: u64,
    pub bcast: bool,
    pub prefixes: Vec<Bytes>,
    pub optin: bool,
    pub optout: bool,
    pub noloop: bool,
    /// `CLIENT CACHING yes|no` for the next command.
    pub caching: Option<bool>,
    /// The redirect client went away (reported once).
    pub broken: bool,
}

#[derive(Default)]
struct Tables {
    clients: HashMap<u64, Track>,
    /// Key (stored name) → clients that read it.
    keys: IndexMap<Bytes, HashSet<u64>, std::hash::RandomState>,
    /// About the bytes of `keys`.
    size: usize,
    /// Messages for a client that come after its current reply: client → messages (keys, or null: flush).
    later: HashMap<u64, Vec<Reply>>,
}

#[derive(Default)]
pub struct Ctl {
    conns: Mutex<HashMap<u64, Arc<Conn>>>,
    /// Some client tracks: the tables are looked at for every write.
    tracking: AtomicBool,
    t: Mutex<Tables>,
    /// `CLIENT PAUSE`: until (ms), and whether every command waits (else the writing ones).
    pause_end: AtomicI64,
    pause_all: AtomicBool,
    /// Clients waiting for the pause to end (`blocked_clients`).
    pub paused: AtomicUsize,
}

/// The most keys, and bytes of them, that are remembered for clients that track (`tracking-table-max-keys`).
const MAX_TRACKED: usize = 1_000_000;
const MAX_TRACKED_BYTES: usize = 128 << 20;

fn tracked(k: &[u8]) -> usize {
    160 + k.len()
}

fn key_reply(k: &[u8]) -> Reply {
    Reply::Bulk(crate::dbs::user(k).to_vec())
}

impl Ctl {
    pub fn add_conn(&self, c: Arc<Conn>) {
        self.conns.lock().unwrap_or_else(|p| p.into_inner()).insert(c.id, c);
    }

    pub fn remove_conn(&self, id: u64) {
        self.conns.lock().unwrap_or_else(|p| p.into_inner()).remove(&id);
        self.untrack(id);
    }

    pub fn conn(&self, id: u64) -> Option<Arc<Conn>> {
        self.conns.lock().unwrap_or_else(|p| p.into_inner()).get(&id).cloned()
    }

    // ---- pause

    pub fn pause(&self, until: i64, all: bool) {
        let all =
            all || (self.pause_all.load(Ordering::Relaxed) && self.pause_end.load(Ordering::Relaxed) > crate::now_ms());
        self.pause_all.store(all, Ordering::Relaxed);
        if self.pause_end.load(Ordering::Relaxed) < until {
            self.pause_end.store(until, Ordering::Relaxed);
        }
    }

    pub fn unpause(&self) {
        self.pause_end.store(0, Ordering::Relaxed);
        self.pause_all.store(false, Ordering::Relaxed);
    }

    /// Whether a command waits now: every one under PAUSE ALL, those that may write under PAUSE WRITE.
    /// A pause was set (cheap: read before working out whether a command may write).
    pub fn pause_on(&self) -> bool {
        self.pause_end.load(Ordering::Relaxed) != 0
    }

    pub fn paused_for(&self, may_write: bool) -> bool {
        let end = self.pause_end.load(Ordering::Relaxed);
        if end == 0 {
            return false;
        }
        if end <= crate::now_ms() {
            self.unpause();
            return false;
        }
        self.pause_all.load(Ordering::Relaxed) || may_write
    }

    // ---- tracking

    pub fn tracks(&self) -> bool {
        self.tracking.load(Ordering::Relaxed)
    }

    pub fn tracking_of(&self, id: u64) -> Option<Track> {
        if !self.tracking.load(Ordering::Relaxed) {
            return None;
        }
        self.t
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clients
            .get(&id)
            .cloned()
    }

    pub fn track(&self, id: u64, t: Track) {
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        // (keys read before BCAST give no messages afterwards)
        if t.bcast {
            for set in g.keys.values_mut() {
                set.remove(&id);
            }
            g.keys.retain(|_, s| !s.is_empty());
            g.size = g.keys.keys().map(|k| tracked(k)).sum();
        }
        g.clients.insert(id, t);
        self.tracking.store(true, Ordering::Relaxed);
    }

    pub fn untrack(&self, id: u64) {
        if !self.tracking.load(Ordering::Relaxed) {
            return;
        }
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        if g.clients.remove(&id).is_none() {
            return;
        }
        for set in g.keys.values_mut() {
            set.remove(&id);
        }
        g.keys.retain(|_, s| !s.is_empty());
        g.size = g.keys.keys().map(|k| tracked(k)).sum();
        g.later.remove(&id);
        if g.clients.is_empty() {
            self.tracking.store(false, Ordering::Relaxed);
        }
    }

    pub fn set_caching(&self, id: u64, v: Option<bool>) {
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(t) = g.clients.get_mut(&id) {
            t.caching = v;
        }
    }

    /// After a read-only command of `id`: its keys are remembered (unless OPTIN/OPTOUT say no); the one-shot
    /// `CLIENT CACHING` is used up.
    pub fn read(&self, id: u64, keys: &[Bytes], is_caching_cmd: bool) {
        if !self.tracking.load(Ordering::Relaxed) {
            return;
        }
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        let Some(t) = g.clients.get_mut(&id) else { return };
        if t.bcast {
            return;
        }
        let want = if t.optin {
            t.caching == Some(true)
        } else if t.optout {
            t.caching != Some(false)
        } else {
            true
        };
        if !is_caching_cmd {
            t.caching = None;
        }
        if !want {
            return;
        }
        for k in keys {
            if !g.keys.contains_key(k) {
                g.size += tracked(k);
            }
            g.keys.entry(k.clone()).or_default().insert(id);
        }
        // (too many: some are forgotten, as if they had changed)
        while g.keys.len() > 1 && (g.keys.len() > MAX_TRACKED || g.size > MAX_TRACKED_BYTES) {
            let Some((k, ids)) = g.keys.swap_remove_index(0) else {
                break;
            };
            g.size = g.size.saturating_sub(tracked(&k));
            for id in ids {
                self.deliver(&mut g, id, Reply::Array(vec![key_reply(&k)]));
            }
        }
    }

    /// The command of `id` is over (not CLIENT CACHING): a CACHING yes/no not used by a read goes.
    pub fn command_done(&self, id: u64) {
        if !self.tracking.load(Ordering::Relaxed) {
            return;
        }
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(t) = g.clients.get_mut(&id) {
            t.caching = None;
        }
    }

    /// Keys written by client `by`: the clients that read them, and BCAST clients of their prefixes, get
    /// invalidation messages. A message for `by` itself comes after its reply.
    pub fn changed(&self, keys: &[Bytes], by: u64) {
        if !self.tracking.load(Ordering::Relaxed) || keys.is_empty() {
            return;
        }
        let mut send: HashMap<u64, Vec<Reply>> = HashMap::new();
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        for k in keys {
            if let Some(ids) = g.keys.swap_remove(k) {
                g.size = g.size.saturating_sub(tracked(k));
                for id in ids {
                    if id == by && g.clients.get(&id).is_some_and(|t| t.noloop) {
                        continue;
                    }
                    send.entry(id).or_default().push(key_reply(k));
                }
            }
        }
        // (BCAST: one message for every prefix, as Redis sends them)
        let user = |k: &Bytes| crate::dbs::user(k).to_vec();
        let mut bcast: Vec<(u64, Vec<Reply>)> = Vec::new();
        for (id, t) in &g.clients {
            if !t.bcast || (t.noloop && *id == by) {
                continue;
            }
            for p in &t.prefixes {
                let ks: Vec<Reply> = keys
                    .iter()
                    .map(user)
                    .filter(|u| u.starts_with(p))
                    .map(Reply::Bulk)
                    .collect();
                if !ks.is_empty() {
                    bcast.push((*id, ks));
                }
            }
        }
        for (id, ks) in bcast {
            if id == by {
                g.later.entry(id).or_default().push(Reply::Array(ks));
            } else {
                self.deliver(&mut g, id, Reply::Array(ks));
            }
        }
        for (id, ks) in send {
            if id == by {
                g.later.entry(id).or_default().push(Reply::Array(ks));
                continue;
            }
            self.deliver(&mut g, id, Reply::Array(ks));
        }
    }

    /// FLUSHALL/FLUSHDB: every tracking client gets an invalidation of all keys (null).
    pub fn flushed(&self, by: u64) {
        if !self.tracking.load(Ordering::Relaxed) {
            return;
        }
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        g.keys.clear();
        g.size = 0;
        let ids: Vec<u64> = g.clients.keys().copied().collect();
        for id in ids {
            if id == by {
                g.later.entry(id).or_default().push(Reply::Nil);
                continue;
            }
            self.deliver(&mut g, id, Reply::Nil);
        }
    }

    /// Messages for `id` that wait for the end of its reply.
    pub fn take_later(&self, id: u64) -> Vec<Reply> {
        if !self.tracking.load(Ordering::Relaxed) {
            return Vec::new();
        }
        self.t
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .later
            .remove(&id)
            .unwrap_or_default()
    }

    /// The message for a client that tracks: to itself (RESP3) or to its redirect client.
    fn deliver(&self, g: &mut Tables, id: u64, keys: Reply) {
        let Some(t) = g.clients.get_mut(&id) else { return };
        let target = if t.redirect != 0 { t.redirect } else { id };
        let me = self.conn(id);
        let Some(c) = self.conn(target) else {
            if t.redirect != 0 && !t.broken {
                t.broken = true;
                if let Some(me) = me.filter(|m| m.v3()) {
                    me.push(vec![
                        Reply::Bulk(b"tracking-redir-broken".to_vec()),
                        Reply::Int(t.redirect as i64),
                    ]);
                }
            }
            return;
        };
        if c.v3() {
            c.push(vec![Reply::Bulk(b"invalidate".to_vec()), keys]);
        } else if t.redirect != 0 {
            c.push(vec![
                Reply::Bulk(b"message".to_vec()),
                Reply::Bulk(b"__redis__:invalidate".to_vec()),
                keys,
            ]);
        }
    }

    /// The message itself for the client's own connection (after its reply).
    pub fn later_message(&self, id: u64, keys: Reply) -> Option<(Arc<Conn>, Vec<Reply>)> {
        let g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        let t = g.clients.get(&id)?;
        let target = if t.redirect != 0 { t.redirect } else { id };
        let c = self.conn(target)?;
        if c.v3() {
            Some((c, vec![Reply::Bulk(b"invalidate".to_vec()), keys]))
        } else if t.redirect != 0 {
            Some((
                c,
                vec![
                    Reply::Bulk(b"message".to_vec()),
                    Reply::Bulk(b"__redis__:invalidate".to_vec()),
                    keys,
                ],
            ))
        } else {
            None
        }
    }

    /// `INFO`: tracked keys, (key, client) pairs, BCAST prefixes, tracking clients.
    pub fn stats(&self) -> (usize, usize, usize, usize) {
        let g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        let items = g.keys.values().map(|s| s.len()).sum();
        let mut prefixes: HashSet<&Bytes> = HashSet::new();
        for t in g.clients.values().filter(|t| t.bcast) {
            prefixes.extend(t.prefixes.iter());
        }
        (g.keys.len(), items, prefixes.len(), g.clients.len())
    }
}
