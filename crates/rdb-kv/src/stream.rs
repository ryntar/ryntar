//! Streams: an ordered log of entries with ids `ms-seq`, and consumer groups that deliver each entry until it is
//! acknowledged.
use crate::types::Bytes;
use indexmap::IndexMap;
use rdb_common::btree::{BTreeMap, BTreeSet};

use std::ops::Bound;
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Debug, Hash)]
pub struct Sid {
    pub ms: u64,
    pub seq: u64,
}

impl Sid {
    pub const MIN: Sid = Sid { ms: 0, seq: 0 };
    pub const MAX: Sid = Sid {
        ms: u64::MAX,
        seq: u64::MAX,
    };

    pub fn new(ms: u64, seq: u64) -> Sid {
        Sid { ms, seq }
    }
    pub fn is_zero(&self) -> bool {
        self.ms == 0 && self.seq == 0
    }
    pub fn fmt(&self) -> Bytes {
        format!("{}-{}", self.ms, self.seq).into_bytes()
    }
    pub fn next(&self) -> Option<Sid> {
        if self.seq < u64::MAX {
            Some(Sid::new(self.ms, self.seq + 1))
        } else if self.ms < u64::MAX {
            Some(Sid::new(self.ms + 1, 0))
        } else {
            None
        }
    }
    pub fn prev(&self) -> Option<Sid> {
        if self.seq > 0 {
            Some(Sid::new(self.ms, self.seq - 1))
        } else if self.ms > 0 {
            Some(Sid::new(self.ms - 1, u64::MAX))
        } else {
            None
        }
    }
    /// `ms-seq`, or `ms` alone with `missing` as the sequence.
    /// As `parse`, and `-` / `+` for the smallest and the largest id (the non-strict parse of Redis).
    pub fn parse_loose(b: &[u8], missing: u64) -> Option<Sid> {
        match b {
            b"-" => Some(Sid::MIN),
            b"+" => Some(Sid::MAX),
            _ => Sid::parse(b, missing),
        }
    }
    pub fn parse(b: &[u8], missing: u64) -> Option<Sid> {
        let s = std::str::from_utf8(b).ok()?;
        let (ms, seq) = match s.split_once('-') {
            Some((m, q)) => (m, Some(q)),
            None => (s, None),
        };
        let digits = |x: &str| !x.is_empty() && x.bytes().all(|c| c.is_ascii_digit());
        if !digits(ms) {
            return None;
        }
        let ms: u64 = ms.parse().ok()?;
        let seq = match seq {
            Some(q) if digits(q) => q.parse().ok()?,
            Some(_) => return None,
            None => missing,
        };
        Some(Sid::new(ms, seq))
    }
}

#[derive(Clone, Debug)]
pub struct Pend {
    /// (shared: one consumer may have a million of them)
    pub consumer: Arc<[u8]>,
    /// When it was last delivered, ms.
    pub time: i64,
    pub count: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Consumer {
    /// Last time the consumer was seen by any command, ms.
    pub seen: i64,
    /// Last time it read or claimed something; -1: never.
    pub active: i64,
    pub pel: BTreeSet<Sid>,
}

/// An `entries-read` that cannot be known (`SCG_INVALID_ENTRIES_READ`).
pub const INVALID: i64 = -1;

#[derive(Clone, Debug, Default)]
pub struct Group {
    pub last: Sid,
    pub read: i64,
    pub pel: BTreeMap<Sid, Pend>,
    pub consumers: IndexMap<Bytes, Consumer>,
    /// The bytes of the names of `consumers`.
    pub(crate) names: usize,
    /// Places in `consumers`, see [`crate::types::most`].
    pub(crate) places: usize,
}

impl Group {
    pub fn consumer(&mut self, name: &[u8], now: i64) -> (&mut Consumer, bool) {
        let created = !self.consumers.contains_key(name);
        if created {
            self.names += name.len();
            self.consumers.reserve(1);
            crate::types::most(&mut self.places, self.consumers.capacity());
        }
        let c = self.consumers.entry(name.to_vec()).or_insert_with(|| Consumer {
            seen: now,
            active: -1,
            pel: BTreeSet::new(),
        });
        c.seen = now;
        (c, created)
    }
    pub fn remove_consumer(&mut self, name: &[u8]) {
        if self.consumers.swap_remove(name).is_some() {
            self.names -= name.len();
            fit(&mut self.consumers, &mut self.places);
        }
    }
    /// What it takes beside its name.
    fn mem(&self) -> usize {
        // (the names of the consumers are there twice)
        200 + self.pel.len() * 128 + 2 * self.names + self.consumers.len() * 128 + unused(&self.consumers, self.places)
    }
    /// Gives pending entry `id` to `consumer`.
    pub fn assign(&mut self, id: Sid, consumer: &[u8], time: i64, count: u64) {
        if let Some(old) = self.pel.get(&id) {
            if *old.consumer != *consumer {
                let prev = old.consumer.clone();
                if let Some(c) = self.consumers.get_mut(&*prev) {
                    c.pel.remove(&id);
                }
            }
        }
        if !self.consumers.contains_key(consumer) {
            self.consumer(consumer, time);
        }
        let Some(c) = self.consumers.get_mut(consumer) else {
            return;
        };
        // (the name as another entry of the consumer has it)
        let name = c
            .pel
            .first()
            .and_then(|other| self.pel.get(other))
            .map(|p| p.consumer.clone());
        c.pel.insert(id);
        let consumer = name.unwrap_or_else(|| consumer.into());
        self.pel.insert(id, Pend { consumer, time, count });
    }
    pub fn ack(&mut self, id: Sid) -> bool {
        match self.pel.remove(&id) {
            Some(p) => {
                if let Some(c) = self.consumers.get_mut(&*p.consumer) {
                    c.pel.remove(&id);
                }
                true
            }
            None => false,
        }
    }
}

/// After one left: gives back the places that most have left, so that there are never many that nothing is in.
fn fit<V>(m: &mut IndexMap<Bytes, V>, places: &mut usize) {
    if crate::types::roomy(m.len(), *places) {
        m.shrink_to(crate::types::kept(m.len()));
        *places = m.capacity();
    }
}

/// The bytes of the places that are left in it.
fn unused<V>(m: &IndexMap<Bytes, V>, places: usize) -> usize {
    crate::types::spare(m.len(), places) * (std::mem::size_of::<(Bytes, V)>() + 16)
}

/// The groups of a stream by name, in no order, and what they take, which is counted as they change: a stream may have very
/// many, and each write asks.
#[derive(Clone, Debug, Default)]
pub struct Groups {
    m: IndexMap<Bytes, Group>,
    /// See [`crate::types::most`].
    pub(crate) places: usize,
    mem: usize,
}

impl std::ops::Deref for Groups {
    type Target = IndexMap<Bytes, Group>;
    fn deref(&self) -> &Self::Target {
        &self.m
    }
}

impl Groups {
    fn mem(&self) -> usize {
        self.mem + unused(&self.m, self.places)
    }
    pub fn insert(&mut self, name: Bytes, g: Group) {
        self.remove(&name);
        self.mem += name.len() + g.mem();
        self.m.insert(name, g);
        crate::types::most(&mut self.places, self.m.capacity());
    }
    pub fn remove(&mut self, name: &[u8]) {
        if let Some(g) = self.m.swap_remove(name) {
            self.mem -= name.len() + g.mem();
            fit(&mut self.m, &mut self.places);
        }
    }
    pub fn get_mut(&mut self, name: &[u8]) -> Option<GroupMut<'_>> {
        let g = self.m.get_mut(name)?;
        Some(GroupMut {
            was: g.mem(),
            g,
            all: &mut self.mem,
        })
    }
}

/// A group that may change; what it takes then is counted when this goes.
pub struct GroupMut<'a> {
    g: &'a mut Group,
    was: usize,
    all: &'a mut usize,
}

impl std::ops::Deref for GroupMut<'_> {
    type Target = Group;
    fn deref(&self) -> &Group {
        self.g
    }
}

impl std::ops::DerefMut for GroupMut<'_> {
    fn deref_mut(&mut self) -> &mut Group {
        self.g
    }
}

impl Drop for GroupMut<'_> {
    fn drop(&mut self) {
        *self.all = *self.all - self.was + self.g.mem();
    }
}

/// Adds the record of a pending entry (`RYNTAR.XPEL key group consumer id time count`) to `recs`. With long names many
/// entries share one: `id time count` again and again.
pub fn pending_record(recs: &mut Vec<Vec<Bytes>>, names: [&[u8]; 3], id: Sid, time: i64, count: u64) {
    const NAME: &[u8] = b"RYNTAR.XPEL";
    let what = [id.fmt(), time.to_string().into_bytes(), count.to_string().into_bytes()];
    if names.iter().map(|n| n.len()).sum::<usize>() > 256 {
        if let Some(last) = recs.last_mut() {
            let same = last.len() < 3000 && last[0] == NAME && last[1..4].iter().zip(names).all(|(a, b)| *a == b);
            if same {
                last.extend(what);
                return;
            }
        }
    }
    let mut r = vec![NAME.to_vec()];
    r.extend(names.iter().map(|n| n.to_vec()));
    r.extend(what);
    recs.push(r);
}

/// The fields and values of an entry, packed in one allocation: each as a varint length and its bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fields(Box<[u8]>);

impl Fields {
    /// From the field and value arguments of `XADD` (pairs).
    pub fn of(args: &[Bytes]) -> Fields {
        let mut b = Vec::with_capacity(args.iter().map(|a| a.len() + 2).sum());
        for a in args {
            let mut n = a.len();
            loop {
                let byte = (n & 0x7f) as u8;
                n >>= 7;
                if n == 0 {
                    b.push(byte);
                    break;
                }
                b.push(byte | 0x80);
            }
            b.extend_from_slice(a);
        }
        Fields(b.into_boxed_slice())
    }

    /// Fields and values, one after the other.
    pub fn items(&self) -> impl Iterator<Item = &[u8]> {
        items(&self.0)
    }

    /// (field, value) pairs.
    pub fn pairs(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        pairs(&self.0)
    }

    pub(crate) fn from_raw(b: Box<[u8]>) -> Fields {
        Fields(b)
    }

    pub(crate) fn raw(&self) -> &[u8] {
        &self.0
    }

    pub(crate) fn into_raw(self) -> Vec<u8> {
        self.0.into_vec()
    }

    /// Bytes of the packed form.
    pub fn size(&self) -> usize {
        self.0.len()
    }
}

/// The fields and values in a packed form, one after the other.
pub fn items(b: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut at = 0;
    std::iter::from_fn(move || {
        if at >= b.len() {
            return None;
        }
        let (mut n, mut shift) = (0usize, 0);
        loop {
            let byte = b[at];
            at += 1;
            n |= ((byte & 0x7f) as usize) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                break;
            }
        }
        let s = &b[at..at + n];
        at += n;
        Some(s)
    })
}

/// (field, value) pairs of the packed form.
pub fn pairs(b: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> {
    let mut it = items(b);
    std::iter::from_fn(move || Some((it.next()?, it.next()?)))
}

/// `stream-node-max-entries` and `stream-node-max-bytes`: when a node of the radix tree of Redis is full.
pub static NODE_MAX_ENTRIES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(100);
pub static NODE_MAX_BYTES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(4096);

/// A node of the radix tree of Redis, as far as trimming sees it: its last id, the entries in it (live, and
/// with the deleted ones), an estimate of its listpack bytes.
#[derive(Clone, Debug, Default)]
pub struct Node {
    pub last: Sid,
    pub live: usize,
    pub total: usize,
    pub bytes: usize,
}

#[derive(Clone, Debug, Default)]
pub struct Stream {
    pub entries: crate::log::Log,
    /// The nodes in id order (an approximate trim removes whole nodes).
    pub nodes: std::collections::VecDeque<Node>,
    pub last: Sid,
    pub max_deleted: Sid,
    pub added: u64,
    pub groups: Groups,
}

impl Stream {
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn first(&self) -> Sid {
        self.entries.first_id().unwrap_or_default()
    }
    pub fn mem(&self) -> usize {
        self.entries.mem() + self.groups.mem() + 128
    }

    /// The next automatic id at time `now` (`*`), or with a given millisecond part (`ms-*`).
    pub fn next_id(&self, now: u64, ms: Option<u64>) -> Option<Sid> {
        match ms {
            None => {
                if now > self.last.ms {
                    Some(Sid::new(now, 0))
                } else {
                    self.last.next()
                }
            }
            Some(ms) => {
                if ms > self.last.ms {
                    Some(Sid::new(ms, 0))
                } else if ms == self.last.ms {
                    if self.last.seq == u64::MAX {
                        None
                    } else {
                        Some(Sid::new(ms, self.last.seq + 1))
                    }
                } else {
                    None
                }
            }
        }
    }

    pub fn add(&mut self, id: Sid, fields: Fields) {
        use std::sync::atomic::Ordering::Relaxed;
        let data: usize = fields.items().map(|x| x.len()).sum();
        let n = fields.items().count() / 2;
        // (a listpack entry: the fields with a byte or two of header each, the id deltas and the flags)
        let size = data + n * 4 + 8;
        let max_bytes = match NODE_MAX_BYTES.load(Relaxed) {
            0 => 1 << 30,
            b => b,
        };
        let max_entries = NODE_MAX_ENTRIES.load(Relaxed);
        let new_node = match self.nodes.back() {
            None => true,
            Some(n) => n.bytes + data >= max_bytes || (max_entries > 0 && n.total >= max_entries),
        };
        if new_node {
            // (the master entry: the field names of the first entry)
            let master: usize = fields.pairs().map(|(f, _)| f.len() + 2).sum::<usize>() + 16;
            self.nodes.push_back(Node {
                last: id,
                live: 0,
                total: 0,
                bytes: 7 + master,
            });
        }
        if let Some(n) = self.nodes.back_mut() {
            n.last = id;
            n.live += 1;
            n.total += 1;
            n.bytes += size;
        }
        self.entries.insert(id, fields);
        self.last = id;
        // (all counters stay what an `i64` holds, as the commands that set them, and the records of them, take no more)
        self.added = self.added.saturating_add(1).min(i64::MAX as u64);
    }

    /// The index of the node `id` is in.
    fn node_of(&self, id: Sid) -> Option<usize> {
        let k = self.nodes.partition_point(|n| n.last < id);
        (k < self.nodes.len()).then_some(k)
    }

    pub fn delete(&mut self, id: Sid) -> bool {
        if self.entries.remove(&id) {
            // (a node whose entries are all deleted goes away, as in Redis)
            if let Some(k) = self.node_of(id) {
                self.nodes[k].live -= 1;
                if self.nodes[k].live == 0 {
                    self.nodes.remove(k);
                }
            }
            if id > self.max_deleted {
                self.max_deleted = id;
            }
            true
        } else {
            false
        }
    }

    /// Deletes these entries; how many there were.
    pub fn delete_all(&mut self, mut ids: Vec<Sid>) -> usize {
        ids.sort_unstable();
        ids.dedup();
        let (nodes, mut n, mut last) = (&mut self.nodes, 0, Sid::default());
        let mut k = 0;
        self.entries.remove_all(&ids, |id| {
            (n, last) = (n + 1, id);
            // (both are in order)
            if nodes.get(k).is_some_and(|x| x.last < id) {
                k = nodes.partition_point(|x| x.last < id);
            }
            if let Some(x) = nodes.get_mut(k) {
                x.live -= 1;
            }
        });
        if n > 0 {
            // (a node whose entries are all deleted goes away, as in Redis)
            nodes.retain(|x| x.live > 0);
            self.max_deleted = self.max_deleted.max(last);
        }
        n
    }

    /// Whether ids from `start` on may have been deleted (`streamRangeHasTombstones`).
    pub fn tombstones_after(&self, start: Sid) -> bool {
        if self.entries.is_empty() || self.max_deleted.is_zero() {
            return false;
        }
        start <= self.max_deleted
    }

    /// The number of entries ever added up to `id`, when it can be known (`streamEstimateDistanceFromFirstEverEntry`).
    pub fn distance(&self, id: Sid) -> i64 {
        if self.added == 0 {
            return 0;
        }
        if self.entries.is_empty() && id <= self.last {
            return self.added as i64;
        }
        if id == self.last {
            return self.added as i64;
        }
        // (fragmented between `id` and the last id)
        if !id.is_zero() && id < self.max_deleted && !self.entries.is_empty() {
            return INVALID;
        }
        if id > self.last {
            return INVALID;
        }
        let first = self.first();
        if self.max_deleted.is_zero() || self.max_deleted < first {
            if id < first {
                return self.added as i64 - self.entries.len() as i64;
            } else if id == first {
                return self.added as i64 - self.entries.len() as i64 + 1;
            }
        }
        INVALID
    }

    /// Lag of a group (`streamReplyWithCGLag`); None when unknown.
    pub fn lag(&self, g: &Group) -> Option<i64> {
        if self.added == 0 || self.entries.is_empty() {
            return Some(0);
        }
        let first = self.first();
        if g.last < first && self.max_deleted < first {
            return Some(self.entries.len() as i64);
        }
        if g.read != INVALID && !self.tombstones_after(g.last) {
            return Some(self.added as i64 - g.read);
        }
        let r = self.distance(g.last);
        (r != INVALID).then(|| self.added as i64 - r)
    }

    /// Delivery of entry `id` to group `g` moves its counters (`streamReplyWithRange` with a group).
    pub fn advance(&self, g: &mut Group, id: Sid) {
        if id > g.last {
            if g.read != INVALID && !self.tombstones_after(g.last) {
                g.read = g.read.saturating_add(1);
            } else if self.added > 0 {
                g.read = self.distance(id);
            }
            g.last = id;
        }
    }

    /// Removes the oldest entries: by count (`MAXLEN`) or below an id (`MINID`), as `streamTrim` does: whole
    /// nodes while they fit; with `approx` it stops at the first node that does not, else it deletes entries
    /// of that node one by one. `limit`: the most entries an approximate trim removes (`usize::MAX`: the
    /// default of Redis, 100 nodes; 0: none).
    pub fn trim(&mut self, maxlen: Option<usize>, minid: Option<Sid>, approx: bool, limit: usize) -> usize {
        use std::sync::atomic::Ordering::Relaxed;
        let limit = if !approx {
            0
        } else if limit == usize::MAX {
            match NODE_MAX_ENTRIES.load(Relaxed) {
                0 => 10_000,
                // (at most a million, as in Redis)
                n => n.saturating_mul(100).min(1_000_000),
            }
        } else {
            limit
        };
        // (what goes is counted first, and goes at once: up to this id)
        let mut deleted = 0usize;
        let mut last: Option<Sid> = None;
        while let Some(n) = self.nodes.front() {
            if limit > 0 && deleted + n.live > limit {
                break;
            }
            let whole = match (maxlen, minid) {
                (Some(m), _) => self.entries.len() - deleted - n.live >= m,
                (None, Some(min)) => n.last < min,
                _ => false,
            };
            if whole {
                deleted += n.live;
                last = Some(n.last);
                self.nodes.pop_front();
                continue;
            }
            if approx {
                break;
            }
            // entries of this node one by one
            let after = last.map_or(Bound::Unbounded, Bound::Excluded);
            let mut cut = 0;
            for id in self.entries.ids((after, Bound::Included(n.last))) {
                let stop = match (maxlen, minid) {
                    (Some(m), _) => self.entries.len() - deleted - cut <= m,
                    (None, Some(min)) => id >= min,
                    _ => true,
                };
                if stop {
                    break;
                }
                last = Some(id);
                cut += 1;
            }
            if let Some(n) = self.nodes.front_mut() {
                n.live -= cut;
                if n.live == 0 {
                    self.nodes.pop_front();
                }
            }
            deleted += cut;
            break;
        }
        if let Some(last) = last {
            self.entries.cut(last);
        }
        // (trimming from the head leaves the counters valid: Redis does not move max-deleted-entry-id)
        deleted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the groups take is counted as they change, and is what they have.
    #[test]
    fn the_memory_of_groups_follows_them() {
        let mut g = Groups::default();
        let name = |i: usize| format!("name-{i}").into_bytes();
        for i in 0..20_000usize {
            g.insert(name(i % 3000), Group::default());
            if let Some(mut x) = g.get_mut(&name(i % 700)) {
                x.assign(Sid::new(i as u64, 0), &name(i % 11), 1, 1);
                match i % 5 {
                    0 => drop(x.ack(Sid::new(i as u64 / 2, 0))),
                    1 => x.remove_consumer(&name(i % 13)),
                    _ => {}
                }
            }
            if i % 4 == 0 {
                g.remove(&name(i % 900));
            }
        }
        let sum = |g: &Groups| g.iter().map(|(n, g)| n.len() + g.mem()).sum::<usize>();
        assert!(g.len() > 1000);
        assert_eq!(g.mem, sum(&g));
        for i in 3..3000 {
            g.remove(&name(i));
        }
        assert_eq!(g.mem, sum(&g));
        assert!(g.capacity() <= 64, "{}", g.capacity());
    }
}
