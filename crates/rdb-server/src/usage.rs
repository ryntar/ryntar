//! What searches read of the fields of an index, for `GET /{index}/_field_usage_stats`.
//!
//! A search notes what it reads of a segment in a [`Session`] of its own, which goes with it to the threads that work for it
//! (`exec::Mode`). At its end each field counts once per shard for everything that was read of it, as in Elasticsearch: a
//! counter is the number of searches, not that of reads. Merges, writes and recoveries have no session and count nothing.
use rdb_common::sync::{Arc, Mutex};
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, Ordering};

/// What can be read of a field, one bit each, in the order of [`NAMES`].
pub type Kinds = u16;
pub const TERMS: Kinds = 1;
pub const POSTINGS: Kinds = 1 << 1;
pub const FREQS: Kinds = 1 << 2;
pub const POSITIONS: Kinds = 1 << 3;
pub const PROXIMITY: Kinds = 1 << 6;
pub const STORED: Kinds = 1 << 7;
pub const DOC_VALUES: Kinds = 1 << 8;
pub const POINTS: Kinds = 1 << 9;
pub const NORMS: Kinds = 1 << 10;
pub const VECTORS: Kinds = 1 << 12;
const KINDS: usize = 13;
/// The first seven are parts of the inverted index.
const INVERTED: usize = 7;
const NAMES: [&str; KINDS] = [
    "terms",
    "postings",
    "term_frequencies",
    "positions",
    "offsets",
    "payloads",
    "proximity",
    "stored_fields",
    "doc_values",
    "points",
    "norms",
    "term_vectors",
    "knn_vectors",
];

/// The place of `_id`, `_source` and `_routing` among the columns: no column has such a number.
pub const ID: u32 = u32::MAX;
pub const SOURCE: u32 = u32::MAX - 1;
pub const ROUTING: u32 = u32::MAX - 2;

/// How many searches read each kind, and how many read any of them.
#[derive(Clone, Copy, Default, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Counts {
    any: u64,
    of: [u64; KINDS],
}

impl Counts {
    /// Both, of different searches.
    pub(crate) fn add(&mut self, o: &Counts) {
        self.any += o.any;
        self.of.iter_mut().zip(o.of).for_each(|(a, b)| *a += b);
    }

    /// Both, of columns the same searches read.
    pub(crate) fn or(&mut self, o: &Counts) {
        self.any = self.any.max(o.any);
        self.of.iter_mut().zip(o.of).for_each(|(a, b)| *a = (*a).max(b));
    }

    pub(crate) fn json(&self) -> serde_json::Value {
        let mut out = serde_json::Map::new();
        out.insert("any".into(), self.any.into());
        let named = |r: std::ops::Range<usize>| r.map(|k| (NAMES[k].to_string(), self.of[k].into()));
        out.insert(
            "inverted_index".into(),
            named(0..INVERTED).collect::<serde_json::Map<_, _>>().into(),
        );
        out.extend(named(INVERTED..KINDS));
        out.into()
    }
}

/// The counters of one shard copy, by column, since the copy is here.
pub struct Tracker {
    /// its number, never 0: what a [`Session`] knows it by
    id: u32,
    /// milliseconds since the epoch; 0: nobody has asked and nothing was counted yet
    since: AtomicU64,
    reads: Mutex<HashMap<u32, Counts>>,
}

impl Default for Tracker {
    fn default() -> Tracker {
        Tracker::new()
    }
}

impl Tracker {
    pub fn new() -> Tracker {
        static MADE: AtomicU32 = AtomicU32::new(0);
        Tracker {
            id: MADE.fetch_add(1, Ordering::Relaxed).wrapping_add(1).max(1),
            since: AtomicU64::new(crate::util::now_ms() as u64),
            reads: Mutex::default(),
        }
    }

    /// Begins anew: another copy is in the place of the one before.
    pub fn reset(&self) {
        self.reads.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.since.store(crate::util::now_ms() as u64, Ordering::Relaxed);
    }

    /// Notes that the search of this thread, if there is one, reads `kinds` of the column `col`.
    #[inline]
    pub fn read(self: &Arc<Self>, col: u32, kinds: Kinds) {
        if let Some(s) = NOW.get() {
            s.note(self, col, kinds);
        }
    }

    /// Since when, and the counters by column.
    pub fn counts(&self) -> (u64, Vec<(u32, Counts)>) {
        let reads = self.reads.lock().unwrap_or_else(|p| p.into_inner());
        let all = reads.iter().map(|(c, n)| (*c, *n)).collect();
        (self.since.load(Ordering::Relaxed), all)
    }
}

/// What was read of one column of a shard, in a [`Session`].
#[derive(Default)]
struct Slot {
    /// the tracker and the column; 0: free
    key: AtomicU64,
    kinds: AtomicU16,
}

const SLOTS: usize = 256;
/// A column has one of so many slots, the first that was free.
const TRIES: usize = 8;

/// A search that runs: by tracker and column, which kinds it has read so far. They are used again: there are as many as
/// searches have run side by side.
///
/// All threads of a search note here for every segment, mostly what was noted before: that takes no lock.
pub struct Session {
    slots: [Slot; SLOTS],
    /// which slots are taken, and of whom they are
    taken: Mutex<Vec<(usize, Arc<Tracker>)>>,
    /// what found no slot
    more: Mutex<HashMap<u64, (Arc<Tracker>, Kinds)>>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Session")
    }
}

/// The session of a thread, as it goes to those that do a part of its work.
pub type Carried = Option<&'static Session>;

thread_local! {
    static NOW: Cell<Carried> = const { Cell::new(None) };
    /// whether that is the session of a search, which the searches it is made of join
    static SEARCH: Cell<bool> = const { Cell::new(false) };
}

static FREE: Mutex<Vec<&'static Session>> = Mutex::new(Vec::new());

impl Session {
    fn new() -> Session {
        Session {
            slots: std::array::from_fn(|_| Slot::default()),
            taken: Mutex::default(),
            more: Mutex::default(),
        }
    }

    fn note(&self, t: &Arc<Tracker>, col: u32, kinds: Kinds) {
        let key = u64::from(t.id) << 32 | u64::from(col);
        let first = (key.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 56) as usize;
        for at in (first..first + TRIES).map(|i| i % SLOTS) {
            let slot = &self.slots[at];
            let mut of = slot.key.load(Ordering::Relaxed);
            if of == 0 {
                match slot.key.compare_exchange(0, key, Ordering::Relaxed, Ordering::Relaxed) {
                    Ok(_) => {
                        self.taken
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .push((at, t.clone()));
                        of = key;
                    }
                    Err(other) => of = other,
                }
            }
            if of == key {
                if slot.kinds.load(Ordering::Relaxed) & kinds != kinds {
                    slot.kinds.fetch_or(kinds, Ordering::Relaxed);
                }
                return;
            }
        }
        let mut more = self.more.lock().unwrap_or_else(|p| p.into_inner());
        more.entry(key).or_insert_with(|| (t.clone(), 0)).1 |= kinds;
    }

    /// (The threads of the search have ended their parts of it: what they noted is seen here.)
    fn end(&'static self) {
        let mut all: Vec<(u64, Kinds, Arc<Tracker>)> = Vec::new();
        for (at, tracker) in self.taken.lock().unwrap_or_else(|p| p.into_inner()).drain(..) {
            let slot = &self.slots[at];
            let kinds = slot.kinds.swap(0, Ordering::Relaxed);
            all.push((slot.key.swap(0, Ordering::Relaxed), kinds, tracker));
        }
        let more = std::mem::take(&mut *self.more.lock().unwrap_or_else(|p| p.into_inner()));
        all.extend(more.into_iter().map(|(key, (tracker, kinds))| (key, kinds, tracker)));
        // (one lock for all columns of a shard)
        all.sort_unstable_by_key(|n| n.0);
        for of in all.chunk_by(|a, b| a.0 >> 32 == b.0 >> 32) {
            let mut reads = of[0].2.reads.lock().unwrap_or_else(|p| p.into_inner());
            for (key, kinds, _) in of {
                let n = reads.entry(*key as u32).or_default();
                n.any += 1;
                (0..KINDS).filter(|k| kinds >> k & 1 == 1).for_each(|k| n.of[k] += 1);
            }
        }
        FREE.lock().unwrap_or_else(|p| p.into_inner()).push(self);
    }
}

/// The session that was there before, back when it is dropped; the one that began counts then.
pub struct Within {
    before: (Carried, bool),
    mine: Carried,
}

impl Drop for Within {
    fn drop(&mut self) {
        NOW.set(self.before.0);
        SEARCH.set(self.before.1);
        if let Some(s) = self.mine {
            s.end();
        }
    }
}

fn put(now: Carried, search: bool, mine: Carried) -> Within {
    Within {
        before: (NOW.replace(now), SEARCH.replace(search)),
        mine,
    }
}

fn begin(search: bool) -> Within {
    let free = FREE.lock().unwrap_or_else(|p| p.into_inner()).pop();
    let s = free.unwrap_or_else(|| Box::leak(Box::new(Session::new())));
    put(Some(s), search, Some(s))
}

/// From here on what is read is that of a request: of the one this is a part of, if there is one.
pub fn request() -> Within {
    match NOW.get().is_some() || SEARCH.get() {
        true => put(NOW.get(), SEARCH.get(), None),
        false => begin(false),
    }
}

/// From here on what is read is that of a search: of the one this is a part of, if there is one.
pub fn search() -> Within {
    match SEARCH.get() {
        true => put(NOW.get(), true, None),
        false => begin(true),
    }
}

/// From here on nothing counts, not what a search made here reads either: what is made once for all searches is none of
/// this one's reads.
pub fn apart() -> Within {
    put(None, true, None)
}

/// The session of this thread.
pub fn current() -> Carried {
    NOW.get()
}

/// From here on this thread works for `s`.
pub fn carry(s: Carried) -> Within {
    put(s, s.is_some(), None)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever number of threads and columns: each column counts once for a search, with all that was read of it.
    #[test]
    fn a_search_counts_once_for_each_column() {
        let trackers: Vec<Arc<Tracker>> = (0..4).map(|_| Arc::new(Tracker::new())).collect();
        for cols in [3u32, 200] {
            trackers.iter().for_each(|t| t.reset());
            for _ in 0..3 {
                let _search = search();
                let now = current();
                rdb_common::thread::scope(|s| {
                    for kinds in [TERMS, POSTINGS, TERMS | NORMS, DOC_VALUES] {
                        let trackers = &trackers;
                        s.spawn(move || {
                            let _part = carry(now);
                            for col in (0..cols).chain([ID, SOURCE]).cycle().take(3 * cols as usize + 6) {
                                trackers.iter().for_each(|t| t.read(col, kinds));
                            }
                        });
                    }
                });
            }
            for t in &trackers {
                let (_, of) = t.counts();
                assert_eq!(of.len(), cols as usize + 2);
                for (col, n) in of {
                    let kinds = TERMS | POSTINGS | NORMS | DOC_VALUES;
                    let want: [u64; KINDS] = std::array::from_fn(|k| 3 * u64::from(kinds >> k & 1));
                    assert_eq!((n.any, n.of), (3, want), "{col}");
                }
            }
        }
    }
}
