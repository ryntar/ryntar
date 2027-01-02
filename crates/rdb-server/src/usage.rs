//! What searches read of the fields of an index, for `GET /{index}/_field_usage_stats`.
//!
//! A search notes what it reads of a segment in a [`Session`] of its own, which goes with it to the threads that work for it
//! (`exec::Mode`). At its end each field counts once per shard for everything that was read of it, as in Elasticsearch: a
//! counter is the number of searches, not that of reads. Merges, writes and recoveries have no session and count nothing.
use rdb_common::sync::{Arc, Mutex};
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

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
#[derive(Default)]
pub struct Tracker {
    /// milliseconds since the epoch; 0: nobody has asked and nothing was counted yet
    since: AtomicU64,
    reads: Mutex<HashMap<u32, Counts>>,
}

impl Tracker {
    pub fn new() -> Tracker {
        let t = Tracker::default();
        t.reset();
        t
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

/// What one search has read so far: by tracker and column, which kinds.
type Notes = HashMap<(usize, u32), (Arc<Tracker>, Kinds)>;

/// A search that runs. They are used again: there are as many as searches have run side by side.
#[derive(Default)]
pub struct Session {
    notes: Mutex<Notes>,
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
    fn note(&self, t: &Arc<Tracker>, col: u32, kinds: Kinds) {
        let mut notes = self.notes.lock().unwrap_or_else(|p| p.into_inner());
        let key = (Arc::as_ptr(t) as usize, col);
        notes.entry(key).or_insert_with(|| (t.clone(), 0)).1 |= kinds;
    }

    fn end(&'static self) {
        let mut notes = std::mem::take(&mut *self.notes.lock().unwrap_or_else(|p| p.into_inner()));
        // (one lock for all columns of a shard)
        let mut by: HashMap<usize, (Arc<Tracker>, Vec<(u32, Kinds)>)> = HashMap::new();
        for ((t, col), (tracker, kinds)) in notes.drain() {
            by.entry(t)
                .or_insert_with(|| (tracker, Vec::new()))
                .1
                .push((col, kinds));
        }
        for (tracker, cols) in by.into_values() {
            let mut reads = tracker.reads.lock().unwrap_or_else(|p| p.into_inner());
            for (col, kinds) in cols {
                let n = reads.entry(col).or_default();
                n.any += 1;
                (0..KINDS).filter(|k| kinds >> k & 1 == 1).for_each(|k| n.of[k] += 1);
            }
        }
        // (the room of a usual search is kept for the next one)
        if notes.capacity() <= 256 {
            *self.notes.lock().unwrap_or_else(|p| p.into_inner()) = notes;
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
    let s = free.unwrap_or_else(|| Box::leak(Box::default()));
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
