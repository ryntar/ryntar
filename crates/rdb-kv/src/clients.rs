//! What one client does to the others: `CLIENT KILL`, `CLIENT PAUSE`/`UNPAUSE`, and client-side caching
//! (`CLIENT TRACKING`, `CLIENT CACHING`): the keys a client read, and invalidation messages when they change.
use crate::pubsub::{Conn, Message};
use crate::resp::{self, Reply};
use crate::types::Bytes;
use indexmap::IndexMap;
use rdb_common::btree::{BTreeMap, BTreeSet};
use rdb_common::sync::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;

/// How a client tracks.
#[derive(Clone, Default)]
pub struct Track {
    /// The client that gets the messages (`REDIRECT`), 0: the client itself.
    pub redirect: u64,
    pub bcast: bool,
    /// Of BCAST, none of which begins with another. (The table of all has the same ones: a long name is there once.)
    pub prefixes: BTreeSet<Arc<[u8]>>,
    pub optin: bool,
    pub optout: bool,
    pub noloop: bool,
    /// `CLIENT CACHING yes|no` for the next command.
    pub caching: Option<bool>,
    /// The redirect client went away (reported once).
    pub broken: bool,
    /// A command of the client runs, or replies wait to be sent: what the client is told meanwhile comes after them.
    /// (Before them it would keep the old value for good.)
    busy: bool,
    later: Later,
}

/// What a client is still to be told. (A copy of how it tracks has none of it.)
#[derive(Default)]
pub struct Later {
    notes: crate::queue::Queue<Note>,
    bytes: crate::refuse::Waiting,
}

/// What a note takes while it waits.
fn size(m: &Message) -> usize {
    m.len() + 200
}

impl Later {
    /// The next one to write, the one before it is written.
    pub fn take(&mut self) -> Option<Note> {
        let n = self.notes.pop()?;
        self.bytes.sub(size(&n[1]));
        Some(n)
    }
    pub fn bytes(&self) -> usize {
        self.bytes.bytes()
    }
}

impl Clone for Later {
    fn clone(&self) -> Later {
        Later::default()
    }
}

/// A prefix, and the place of the longest other one that it begins with.
type Nested = (Arc<[u8]>, Option<usize>);

#[derive(Default)]
struct Tables {
    clients: HashMap<u64, Track>,
    /// Key (stored name) → clients that read it, in order.
    keys: IndexMap<Bytes, Vec<u64>, std::hash::RandomState>,
    /// About the bytes of `keys`.
    size: usize,
    /// The prefixes of BCAST clients, with those of each.
    prefixes: BTreeMap<Arc<[u8]>, Vec<u64>>,
    /// `prefixes` in order, once a write asked for them.
    nested: Option<Vec<Nested>>,
}

impl Tables {
    fn without_prefixes(&mut self, id: u64) {
        let had = self.clients.get_mut(&id).map(|t| std::mem::take(&mut t.prefixes));
        for p in had.unwrap_or_default() {
            if let Some(ids) = self.prefixes.get_mut(&p) {
                ids.retain(|x| *x != id);
                if ids.is_empty() {
                    self.prefixes.remove(&p);
                    self.nested = None;
                }
            }
        }
    }

    /// The prefixes that any of `keys` (names of the user) begins with, in order.
    ///
    /// Those of a key come before it in the order, and whatever is between one of them and the key begins with it, too: so
    /// the last one before the key begins with all of them, and only that is compared with the key.
    fn prefixes_of(&mut self, keys: &[&[u8]]) -> Vec<Arc<[u8]>> {
        let prefixes = &self.prefixes;
        let nested = self.nested.get_or_insert_with(|| {
            let mut all: Vec<Nested> = Vec::with_capacity(prefixes.len());
            let mut open: Vec<usize> = Vec::new();
            for p in prefixes.keys() {
                while open.last().is_some_and(|i| !p.starts_with(&all[*i].0)) {
                    open.pop();
                }
                all.push((p.clone(), open.last().copied()));
                open.push(all.len() - 1);
            }
            all
        });
        let mut hit = BTreeSet::new();
        for k in keys {
            let mut at = nested.partition_point(|(p, _)| &p[..] <= *k).checked_sub(1);
            let same = at.map_or(0, |i| nested[i].0.iter().zip(*k).take_while(|(a, b)| a == b).count());
            while let Some(i) = at {
                // (those that one begins with were found with it before)
                if nested[i].0.len() <= same && !hit.insert(i) {
                    break;
                }
                at = nested[i].1;
            }
        }
        hit.iter().map(|i| nested[*i].0.clone()).collect()
    }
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
const MAX_TRACKED: usize = if cfg!(test) { 1000 } else { 1_000_000 };
const MAX_TRACKED_BYTES: usize = 128 << 20;

/// About what a key with a list for `n` clients takes.
fn tracked(k: &[u8], n: usize) -> usize {
    160 + k.len() + 8 * n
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
            let _ = self
                .pause_end
                .compare_exchange(end, 0, Ordering::Relaxed, Ordering::Relaxed);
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

    /// `CLIENT TRACKING ON` with the options `t`, and of BCAST with `prefixes` beside those the client has; the bytes that
    /// the new ones among them take.
    pub fn track(&self, id: u64, t: Track, prefixes: &[&[u8]]) -> Result<usize, String> {
        use std::ops::Bound::{Excluded, Unbounded};
        let show = String::from_utf8_lossy;
        let mut new = prefixes.to_vec();
        new.sort_unstable();
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        let g = &mut *g;
        let old = g.clients.get(&id);
        if let Some(o) = old {
            if o.bcast != t.bcast {
                return Err("ERR You can't switch BCAST mode on/off before disabling tracking for this client, and then re-enabling it with a different mode.".into());
            }
        }
        if t.bcast && (t.optin || t.optout) {
            return Err("ERR OPTIN and OPTOUT are not compatible with BCAST".into());
        }
        if t.optin && t.optout {
            return Err("ERR You can't specify both OPTIN mode and OPTOUT mode".into());
        }
        // (in order, what begins with a prefix comes right after it)
        if let Some(w) = new.windows(2).find(|w| w[1].starts_with(w[0])) {
            return Err(format!("ERR Prefix '{}' overlaps with another provided prefix '{}'. Prefixes for a single client must not overlap.", show(w[0]), show(w[1])));
        }
        if let Some(o) = old {
            if (t.optin && o.optout) || (t.optout && o.optin) {
                return Err("ERR You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, and then re-enabling it with a different mode.".into());
            }
            for p in &new {
                // (those of the client do not begin with each other: the one before is the only one this may begin with)
                let before = o.prefixes.range::<[u8], _>((Unbounded, Excluded(*p))).next_back();
                let after = o.prefixes.range::<[u8], _>((Excluded(*p), Unbounded)).next();
                let over = before
                    .filter(|h| p.starts_with(h))
                    .or(after.filter(|h| h.starts_with(p)));
                if let Some(h) = over {
                    return Err(format!("ERR Prefix '{}' overlaps with an existing prefix '{}'. Prefixes for a single client must not overlap.", show(p), show(h)));
                }
            }
        }
        if t.bcast && new.is_empty() {
            new.push(b"");
        }
        let mine = g.clients.entry(id).or_default();
        // (what it has, and what it is still to be told, stays)
        *mine = Track {
            prefixes: std::mem::take(&mut mine.prefixes),
            // (a command of the client runs: what it is told waits for the reply, see `told`)
            busy: true,
            later: std::mem::take(&mut mine.later),
            ..t
        };
        let mut bytes = 0;
        for p in new {
            if mine.prefixes.contains(p) {
                continue;
            }
            bytes += 200 + p.len();
            let p = g
                .prefixes
                .get_key_value(p)
                .map_or_else(|| Arc::from(p), |(p, _)| p.clone());
            mine.prefixes.insert(p.clone());
            let ids = g.prefixes.entry(p).or_insert_with(|| {
                g.nested = None;
                Vec::new()
            });
            if let Err(i) = ids.binary_search(&id) {
                ids.insert(i, id);
            }
        }
        self.tracking.store(true, Ordering::Relaxed);
        Ok(bytes)
    }

    pub fn untrack(&self, id: u64) {
        if !self.tracking.load(Ordering::Relaxed) {
            return;
        }
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        g.without_prefixes(id);
        if g.clients.remove(&id).is_none() {
            return;
        }
        // (what it read stays there until the keys change or make room: to look for it would go over all of them, while no
        // client could write. Of one that is gone, or has BCAST now, nobody is told)
        if g.clients.is_empty() {
            g.keys = IndexMap::default();
            g.size = 0;
            self.tracking.store(false, Ordering::Relaxed);
        }
    }

    /// The client begins a command: what it is to be told from now on waits for [`Ctl::told`].
    pub fn begin(&self, id: u64) {
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(t) = g.clients.get_mut(&id) {
            t.busy = true;
        }
    }

    /// What the client was to be told meanwhile; `over`: its replies are sent, and it is told at once again.
    pub fn told(&self, id: u64, over: bool) -> Later {
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        let Some(t) = g.clients.get_mut(&id) else {
            return Later::default();
        };
        t.busy = !over;
        std::mem::take(&mut t.later)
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
        // (too many, or too little memory: some are forgotten, as if they had changed. Only a few: where that makes no room
        // the client is told of the key at once, and the others keep theirs)
        let mut scarce = 16;
        for k in keys {
            let mut tries = 16;
            loop {
                let there = g
                    .keys
                    .get(k)
                    .map(|ids| (ids.binary_search(&id), ids.len(), ids.capacity()));
                let (more, table) = match there {
                    Some((Ok(_), ..)) => break,
                    // (a list that is full is made anew, twice as long, and so is the table)
                    Some((Err(_), len, cap)) if len == cap => (8 * cap.max(1), 0),
                    Some(_) => (0, 0),
                    None if g.keys.len() == g.keys.capacity() => (tracked(k, 1), 2 * 160 * g.keys.len()),
                    None => (tracked(k, 1), 0),
                };
                let room = more == 0 || crate::refuse::left() >= 2 * more + table;
                let fits = g.size + more <= MAX_TRACKED_BYTES && (there.is_some() || g.keys.len() < MAX_TRACKED);
                if fits && room {
                    if more > 0 {
                        crate::refuse::found(2 * more + table);
                    }
                    g.size += more;
                    match (there, g.keys.get_mut(k)) {
                        (Some((Err(i), ..)), Some(ids)) => {
                            if more > 0 {
                                ids.reserve_exact(ids.len().max(1));
                            }
                            ids.insert(i, id);
                        }
                        _ => {
                            g.keys.insert(k.clone(), vec![id]);
                        }
                    }
                    break;
                }
                // (any of them, as Redis does. The last key takes its place: at a fixed one that would be the key read
                // before this, again and again, while the old ones stay)
                let left = if room { &mut tries } else { &mut scarce };
                let old = (*left > 0).then(|| {
                    *left -= 1;
                    {
                        let at = crate::rand_below(g.keys.len().max(1));
                        g.keys.swap_remove_index(at)
                    }
                });
                let Some((old, ids)) = old.flatten() else {
                    self.deliver(&mut g, id, &note(Some(&[k])), true);
                    break;
                };
                g.size = g.size.saturating_sub(tracked(&old, ids.capacity()));
                let n = note(Some(&[&old]));
                for id in ids {
                    self.deliver(&mut g, id, &n, true);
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
        let mut same: Option<(Vec<u64>, Vec<&Bytes>)> = None;
        for k in keys {
            let Some(ids) = g.keys.swap_remove(k) else { continue };
            g.size = g.size.saturating_sub(tracked(k, ids.capacity()));
            match &mut same {
                Some((of, ks)) if *of == ids => ks.push(k),
                _ => {
                    if let Some((of, ks)) = same.replace((ids, vec![k])) {
                        self.tell(&mut g, of, &note(Some(&ks)), by, true);
                    }
                }
            }
        }
        if let Some((of, ks)) = same {
            self.tell(&mut g, of, &note(Some(&ks)), by, true);
        }
        // (BCAST: one message for every prefix, as Redis sends them. There may be very many of both: the keys are in order,
        // so that those of a prefix are next to one another)
        if g.prefixes.is_empty() {
            return;
        }
        let mut ks: Vec<(&[u8], &Bytes)> = keys.iter().map(|k| (crate::dbs::user(k), k)).collect();
        ks.sort_unstable();
        ks.dedup();
        let names: Vec<&[u8]> = ks.iter().map(|k| k.0).collect();
        let hits: Vec<(std::ops::Range<usize>, Vec<u64>)> = g
            .prefixes_of(&names)
            .into_iter()
            .map(|p| {
                let from = names.partition_point(|k| *k < &p[..]);
                let n = names[from..].partition_point(|k| k.starts_with(&p));
                (from..from + n, g.prefixes.get(&p).cloned().unwrap_or_default())
            })
            .collect();
        // (prefixes of the same keys share one, too. There is one at a time, beside those that wait for clients that do not
        // read.)
        let mut last: Option<(std::ops::Range<usize>, Note)> = None;
        for (of, ids) in hits {
            let n = match last.take_if(|l| l.0 == of) {
                Some((_, n)) => n,
                None => {
                    // (the one before goes first)
                    drop(last.take());
                    let ks: Vec<&Bytes> = ks[of.clone()].iter().map(|k| k.1).collect();
                    note(Some(&ks))
                }
            };
            self.tell(&mut g, ids, &n, by, false);
            last = Some((of, n));
        }
    }

    /// Sends a message to `ids`, which client `by` gave rise to.
    fn tell(&self, g: &mut Tables, ids: impl IntoIterator<Item = u64>, n: &Note, by: u64, read: bool) {
        for id in ids {
            if id != by || !g.clients.get(&id).is_some_and(|t| t.noloop) {
                self.deliver(g, id, n, read);
            }
        }
    }

    /// FLUSHALL/FLUSHDB: every tracking client gets an invalidation of all keys (null).
    pub fn flushed(&self) {
        if !self.tracking.load(Ordering::Relaxed) {
            return;
        }
        let mut g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        g.keys.clear();
        g.size = 0;
        let ids: Vec<u64> = g.clients.keys().copied().collect();
        let n = note(None);
        for id in ids {
            self.deliver(&mut g, id, &n, false);
        }
    }

    /// The message for a client that tracks: to itself (RESP3) or to its redirect client.
    /// Sends the client a message; `read`: about keys it read (else by a prefix).
    fn deliver(&self, g: &mut Tables, id: u64, n: &Note, read: bool) {
        let Some(t) = g.clients.get_mut(&id) else { return };
        if t.bcast && read {
            return;
        }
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
        let m = match (c.v3(), t.redirect) {
            (true, _) => &n[1],
            (false, 0) => return,
            // (any client may name any other here: one that has not subscribed would take it for an answer)
            _ if !c.subscribed.load(Ordering::Relaxed) => return,
            _ => &n[0],
        };
        if !t.busy || target != id {
            c.post(m);
            return;
        }
        // (it waits, as what a client does not read does: see `Conn::post`)
        let more = size(m);
        let waits = t.later.bytes.bytes() + more;
        if waits > crate::pubsub::MAX_QUEUE || crate::refuse::clogged(more) && !crate::pubsub::end_longest(waits) {
            t.later = Later::default();
            c.kill();
            return;
        }
        t.later.bytes.add(more);
        t.later.notes.push(n.clone());
    }

    /// `INFO`: tracked keys, (key, client) pairs, BCAST prefixes, tracking clients.
    pub fn stats(&self) -> (usize, usize, usize, usize) {
        let g = self.t.lock().unwrap_or_else(|p| p.into_inner());
        let items = g.keys.values().map(|s| s.len()).sum();
        (g.keys.len(), items, g.prefixes.len(), g.clients.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_are_found_in_order() {
        let c = Ctl::default();
        for (id, ps) in [(1, vec!["", "zz"]), (2, vec!["a", "abc"]), (3, vec!["ab", "abd", "b"])] {
            // (these begin with each other, which one client cannot ask for)
            for p in ps {
                let ids = &mut c.t.lock().unwrap().prefixes;
                ids.entry(Arc::from(p.as_bytes())).or_default().push(id);
            }
        }
        let mut g = c.t.lock().unwrap();
        let mut of = |ks: &[&str]| -> Vec<String> {
            let ks: Vec<&[u8]> = ks.iter().map(|k| k.as_bytes()).collect();
            let of = |p: Arc<[u8]>| String::from_utf8(p.to_vec()).unwrap();
            g.prefixes_of(&ks).into_iter().map(of).collect()
        };
        assert_eq!(of(&["abcd"]), ["", "a", "ab", "abc"]);
        assert_eq!(of(&["abcc", "abz", "az"]), ["", "a", "ab", "abc"]);
        assert_eq!(of(&["abca", "abd"]), ["", "a", "ab", "abc", "abd"]);
        assert_eq!(of(&["x"]), [""]);
        assert_eq!(of(&["zz", "b1"]), ["", "b", "zz"]);
        drop(g);
        let c = Ctl::default();
        let with = |id: u64, ps: &[&str]| {
            let t = Track {
                bcast: true,
                ..Default::default()
            };
            c.track(id, t, &ps.iter().map(|p| p.as_bytes()).collect::<Vec<_>>())
        };
        with(1, &["b", "ad"]).unwrap();
        with(1, &["ac", "b"]).unwrap();
        with(2, &["b"]).unwrap();
        for bad in [&["a"][..], &["bx"], &["acc"], &["x", "xy"]] {
            assert!(with(1, bad).unwrap_err().contains("overlaps"), "{bad:?}");
        }
        assert_eq!(c.stats().2, 3);
        c.untrack(1);
        assert_eq!(c.stats().2, 1);
        c.untrack(2);
        assert_eq!(c.stats().2, 0);
    }

    #[test]
    fn a_full_table_forgets_old_keys_too() {
        let c = Ctl::default();
        c.track(1, Track::default(), &[]).unwrap();
        for i in 0..2 * MAX_TRACKED {
            c.read(1, [format!("k{i}").into_bytes()].iter(), false);
        }
        assert_eq!(c.stats().0, MAX_TRACKED);
        // (of the last thousand read about six in ten are left; with one that only makes way for the next, one)
        let g = c.t.lock().unwrap();
        let new = (MAX_TRACKED..2 * MAX_TRACKED).filter(|i| g.keys.contains_key(format!("k{i}").as_bytes()));
        assert!(new.count() > MAX_TRACKED / 3);
    }

    /// A client that turns tracking on and off does not have the prefixes of others put in order again.
    #[test]
    fn prefixes_are_put_in_order_when_they_change() {
        let c = Ctl::default();
        let on = |id: u64, ps: &[&[u8]]| {
            let t = Track {
                bcast: !ps.is_empty(),
                ..Default::default()
            };
            c.track(id, t, ps).unwrap();
        };
        let ready = || c.t.lock().unwrap().nested.is_some();
        on(1, &[b"a", b"b"]);
        c.changed(&[b"a1".to_vec()], 0);
        assert!(ready());
        on(2, &[]);
        c.untrack(2);
        on(3, &[b"a"]);
        c.untrack(3);
        assert!(ready());
        on(3, &[b"c"]);
        assert!(!ready());
        c.changed(&[b"a1".to_vec()], 0);
        c.untrack(3);
        assert!(!ready());
    }

    /// A key that has no room even alone costs the others a few of theirs, not all.
    #[test]
    fn a_key_without_room_does_not_empty_the_table() {
        let c = Ctl::default();
        c.track(1, Track::default(), &[]).unwrap();
        for i in 0..500 {
            c.read(1, [format!("k{i}").into_bytes()].iter(), false);
        }
        c.read(1, [vec![b'x'; MAX_TRACKED_BYTES + 1]].iter(), false);
        assert!(c.stats().0 >= 500 - 16);
    }

    #[test]
    fn readers_are_counted_and_forgotten() {
        let c = Ctl::default();
        let ks: Vec<Bytes> = (0..100).map(|i| format!("k{i}").into_bytes()).collect();
        for id in 1..=50 {
            c.track(id, Track::default(), &[]).unwrap();
            c.read(id, ks.iter(), false);
            c.read(id, ks.iter(), false);
        }
        assert_eq!((c.stats().0, c.stats().1), (100, 5000));
        let size = |c: &Ctl| {
            let g = c.t.lock().unwrap();
            (
                g.size,
                g.keys.iter().map(|(k, i)| tracked(k, i.capacity())).sum::<usize>(),
            )
        };
        assert_eq!(size(&c).0, size(&c).1);
        c.untrack(7);
        c.changed(&ks[..10], 0);
        assert_eq!((c.stats().0, c.stats().1), (90, 90 * 50));
        assert_eq!(size(&c).0, size(&c).1);
    }
}
