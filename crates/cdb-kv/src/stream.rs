//! Streams: an ordered log of entries with ids `ms-seq`, and consumer groups that deliver each entry until it is
//! acknowledged.
use crate::types::Bytes;
use indexmap::IndexMap;
use std::collections::{BTreeMap, BTreeSet};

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
    pub consumer: Bytes,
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
}

impl Group {
    pub fn consumer(&mut self, name: &[u8], now: i64) -> (&mut Consumer, bool) {
        let created = !self.consumers.contains_key(name);
        let c = self.consumers.entry(name.to_vec()).or_insert_with(|| Consumer {
            seen: now,
            active: -1,
            pel: BTreeSet::new(),
        });
        c.seen = now;
        (c, created)
    }
    /// Gives pending entry `id` to `consumer`.
    pub fn assign(&mut self, id: Sid, consumer: &[u8], time: i64, count: u64) {
        if let Some(old) = self.pel.get(&id) {
            if old.consumer != consumer {
                let prev = old.consumer.clone();
                if let Some(c) = self.consumers.get_mut(&prev) {
                    c.pel.remove(&id);
                }
            }
        }
        self.pel.insert(
            id,
            Pend {
                consumer: consumer.to_vec(),
                time,
                count,
            },
        );
        let c = self.consumers.entry(consumer.to_vec()).or_insert_with(|| Consumer {
            seen: time,
            active: -1,
            pel: BTreeSet::new(),
        });
        c.pel.insert(id);
    }
    pub fn ack(&mut self, id: Sid) -> bool {
        match self.pel.remove(&id) {
            Some(p) => {
                if let Some(c) = self.consumers.get_mut(&p.consumer) {
                    c.pel.remove(&id);
                }
                true
            }
            None => false,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Stream {
    pub entries: BTreeMap<Sid, Vec<(Bytes, Bytes)>>,
    pub last: Sid,
    pub max_deleted: Sid,
    pub added: u64,
    pub groups: IndexMap<Bytes, Group>,
}

impl Stream {
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn first(&self) -> Sid {
        self.entries.keys().next().copied().unwrap_or_default()
    }
    pub fn mem(&self) -> usize {
        let n = self.entries.len();
        let sample: Vec<usize> = self
            .entries
            .values()
            .take(8)
            .map(|f| f.iter().map(|(a, b)| a.len() + b.len() + 16).sum::<usize>() + 48)
            .collect();
        let avg = if sample.is_empty() {
            0
        } else {
            sample.iter().sum::<usize>() / sample.len()
        };
        let pel: usize = self.groups.values().map(|g| g.pel.len() * 64).sum();
        avg * n + pel + 128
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

    pub fn add(&mut self, id: Sid, fields: Vec<(Bytes, Bytes)>) {
        self.entries.insert(id, fields);
        self.last = id;
        self.added += 1;
    }

    pub fn delete(&mut self, id: Sid) -> bool {
        if self.entries.remove(&id).is_some() {
            if id > self.max_deleted {
                self.max_deleted = id;
            }
            true
        } else {
            false
        }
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
        if self.added == 0 {
            return Some(0);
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
            if g.read != INVALID && !self.tombstones_after(id) {
                g.read += 1;
            } else if self.added > 0 {
                g.read = self.distance(id);
            }
            g.last = id;
        }
    }

    /// Removes the oldest entries: by count (`MAXLEN`) or below an id (`MINID`). `approx` trims whole nodes of
    /// 100 entries only, as Redis's radix tree does when entries come in order; `limit` 0: no limit.
    pub fn trim(&mut self, maxlen: Option<usize>, minid: Option<Sid>, approx: bool, limit: usize) -> usize {
        let mut drop = 0usize;
        if let Some(m) = maxlen {
            drop = self.entries.len().saturating_sub(m);
        } else if let Some(min) = minid {
            drop = self.entries.range(..min).count();
        }
        if approx {
            drop = drop / 100 * 100;
            let lim = if limit == 0 { 100 * 10 } else { limit };
            drop = drop.min(lim / 100 * 100);
        } else if limit > 0 {
            drop = drop.min(limit);
        }
        let ids: Vec<Sid> = self.entries.keys().take(drop).copied().collect();
        // (trimming from the head leaves the counters valid: Redis does not move max-deleted-entry-id)
        for id in &ids {
            self.entries.remove(id);
        }
        ids.len()
    }
}
