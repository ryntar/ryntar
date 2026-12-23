//! What one client does to the others: `CLIENT KILL`, `CLIENT PAUSE`/`UNPAUSE`, and client-side caching
//! (`CLIENT TRACKING`, `CLIENT CACHING`): the keys a client read, and invalidation messages when they change.
use crate::pubsub::{Conn, Message};
use crate::resp::{self, Reply};
use crate::types::Bytes;
use cdb_common::sync::Mutex;
use indexmap::IndexMap;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;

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
    /// Messages for a client that come after its current reply.
    later: HashMap<u64, Vec<Note>>,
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

/// An invalidation message as it is sent: for a client that others are redirected to (RESP2), and in RESP3. All that get the
/// same share it.
pub type Note = [Message; 2];

/// The message about `keys` (stored names); None: about all there are.
fn note(keys: Option<&[&Bytes]>) -> Note {
    let bytes = 64 + keys.map_or(0, |k| k.iter().map(|k| k.len() + 16).sum::<usize>());
    let (mut two, mut three) = (Vec::with_capacity(bytes), Vec::with_capacity(bytes));
    resp::line(&mut two, b'*', b"3");
    resp::bulk(&mut two, b"message");
    resp::bulk(&mut two, b"__redis__:invalidate");
    resp::line(&mut three, b'>', b"2");
    resp::bulk(&mut three, b"invalidate");
    match keys {
        Some(keys) => {
            let n = keys.len().to_string();
            resp::line(&mut two, b'*', n.as_bytes());
            resp::line(&mut three, b'*', n.as_bytes());
            for k in keys {
                let k = crate::dbs::user(k);
                resp::bulk(&mut two, k);
                resp::bulk(&mut three, k);
            }
        }
        None => {
            resp::write(&mut two, &Reply::Nil, false);
            resp::write(&mut three, &Reply::Nil, true);
        }
    }
    [Arc::new(two), Arc::new(three)]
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
    pub fn read<'a>(&self, id: u64, keys: impl Iterator<Item = &'a Bytes>, is_caching_cmd: bool) {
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
            if let Some(ids) = g.keys.get_mut(k) {
                ids.insert(id);
                continue;
            }
            // (too many, or too little memory: some are forgotten, as if they had changed)
            loop {
                // (a table that is full is made anew, twice as large)
                let table = match g.keys.len() == g.keys.capacity() {
                    true => 2 * 160 * g.keys.len(),
                    false => 0,
                };
                if g.keys.len() < MAX_TRACKED
                    && g.size + tracked(k) <= MAX_TRACKED_BYTES
                    && crate::refuse::left() >= 2 * tracked(k) + table
                {
                    g.size += tracked(k);
                    g.keys.insert(k.clone(), HashSet::from([id]));
                    break;
                }
                let Some((old, ids)) = g.keys.swap_remove_index(0) else {
                    self.deliver(&mut g, id, &note(Some(&[k])));
                    break;
                };
                g.size = g.size.saturating_sub(tracked(&old));
                let n = note(Some(&[&old]));
                for id in ids {
                    self.deliver(&mut g, id, &n);
                }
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
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        // (keys that the same clients have read go in one message, which they share)
        let mut same: Option<(HashSet<u64>, Vec<&Bytes>)> = None;
        for k in keys {
            let Some(ids) = g.keys.swap_remove(k) else { continue };
            g.size = g.size.saturating_sub(tracked(k));
            match &mut same {
                Some((of, ks)) if *of == ids => ks.push(k),
                _ => {
                    if let Some((of, ks)) = same.replace((ids, vec![k])) {
                        self.tell(&mut g, of, &note(Some(&ks)), by);
                    }
                }
            }
        }
        if let Some((of, ks)) = same {
            self.tell(&mut g, of, &note(Some(&ks)), by);
        }
        // (BCAST: one message for every prefix, as Redis sends them)
        let mut bcast: Vec<(&Bytes, u64, usize)> = Vec::new();
        for (id, t) in g.clients.iter().filter(|(_, t)| t.bcast) {
            for (i, p) in t.prefixes.iter().enumerate() {
                if keys.iter().any(|k| crate::dbs::user(k).starts_with(p)) {
                    bcast.push((p, *id, i));
                }
            }
        }
        bcast.sort_unstable();
        let bcast: Vec<(u64, usize)> = bcast.into_iter().map(|(_, id, i)| (id, i)).collect();
        // (prefixes of the same keys share one, too. There is one at a time, beside those that wait for clients that do not
        // read.)
        let mut last: Option<(Vec<&Bytes>, Note)> = None;
        for (id, i) in bcast {
            let Some(p) = g.clients.get(&id).and_then(|t| t.prefixes.get(i)) else {
                continue;
            };
            let ks: Vec<&Bytes> = keys.iter().filter(|k| crate::dbs::user(k).starts_with(p)).collect();
            if ks.is_empty() {
                continue;
            }
            let known = |(l, _): &(Vec<&Bytes>, Note)| {
                l.len() == ks.len() && l.iter().zip(&ks).all(|(a, b)| std::ptr::eq(*a, *b))
            };
            let (ks, n) = match last.take_if(|l| known(l)) {
                Some(l) => l,
                None => {
                    // (the one before goes first)
                    drop(last.take());
                    let n = note(Some(&ks));
                    (ks, n)
                }
            };
            self.tell(&mut g, [id], &n, by);
            last = Some((ks, n));
        }
    }

    /// Sends a message to `ids`; the one for `by`, whose command it is about, comes after its reply.
    fn tell(&self, g: &mut Tables, ids: impl IntoIterator<Item = u64>, n: &Note, by: u64) {
        for id in ids {
            if id != by {
                self.deliver(g, id, n);
            } else if !g.clients.get(&id).is_some_and(|t| t.noloop) {
                g.later.entry(id).or_default().push(n.clone());
            }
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
        let n = note(None);
        for id in ids {
            if id == by {
                g.later.entry(id).or_default().push(n.clone());
                continue;
            }
            self.deliver(&mut g, id, &n);
        }
    }

    /// Messages for `id` that wait for the end of its reply.
    pub fn take_later(&self, id: u64) -> Vec<Note> {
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
    fn deliver(&self, g: &mut Tables, id: u64, n: &Note) {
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
            c.post(&n[1]);
        } else if t.redirect != 0 {
            c.post(&n[0]);
        }
    }

    /// The message itself for the client's own connection (after its reply).
    pub fn later_message<'n>(&self, id: u64, n: &'n Note) -> Option<(Arc<Conn>, &'n Message)> {
        let g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        let t = g.clients.get(&id)?;
        let target = if t.redirect != 0 { t.redirect } else { id };
        let c = self.conn(target)?;
        if c.v3() {
            Some((c, &n[1]))
        } else if t.redirect != 0 {
            Some((c, &n[0]))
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
