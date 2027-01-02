//! The keyspace: 1024 shards, each a map ordered by the hash of the key, each under its own lock. The hash order
//! gives `SCAN` a cursor that survives inserts and deletes, as Redis's reverse-binary cursor does.
use crate::types::{Bytes, Value};
use rdb_common::btree::BTreeMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

pub const SHARD_BITS: u32 = 10;
pub const SHARDS: usize = 1 << SHARD_BITS;

#[derive(Clone, Debug)]
pub struct Entry {
    pub key: Bytes,
    /// Shared with a snapshot being written: a write copies the value first (`Arc::make_mut`).
    pub val: Arc<Value>,
    /// Expiry, ms since the epoch; 0: none.
    pub exp: i64,
    /// Changes with every modification (`WATCH`).
    pub ver: u64,
    /// Seconds of the last access (LRU), or minutes of the last decay (LFU).
    pub lru: u32,
    /// Logarithmic access counter (LFU).
    pub freq: u8,
    /// Estimated memory of the entry.
    pub mem: usize,
}

impl Entry {
    /// The minute of the last use of a key under a policy that counts uses. (A new key, or one of the time of another
    /// policy, has the second.)
    fn used_at(&self, minute: u32) -> u32 {
        if self.lru > minute {
            self.lru / 60
        } else {
            self.lru
        }
    }

    /// The count of uses as it is now: it goes down by one with each minute without a use.
    pub fn freq_at(&self, minute: u32) -> u8 {
        let idle = minute.saturating_sub(self.used_at(minute));
        self.freq.saturating_sub(idle.min(255) as u8)
    }

    pub fn new(key: Bytes, val: Value, exp: i64, ver: u64, lru: u32) -> Entry {
        let mem = key.len() + 96 + val.mem();
        Entry {
            key,
            val: Arc::new(val),
            exp,
            ver,
            lru,
            freq: 5,
            mem,
        }
    }
    pub fn expired(&self, now: i64) -> bool {
        self.exp != 0 && self.exp <= now
    }
}

#[derive(Clone, Debug)]
enum Bucket {
    One(Entry),
    Many(Vec<Entry>),
}

impl Bucket {
    fn all(&self) -> &[Entry] {
        match self {
            Bucket::One(e) => std::slice::from_ref(e),
            Bucket::Many(v) => v,
        }
    }
}

/// What a shard held before it was emptied, see [`free`].
pub struct Old(BTreeMap<u64, Bucket>);

impl Old {
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Frees what was taken out of the store: on a thread of its own when that is `much`, as those who wait for the locks would
/// wait for it otherwise.
pub fn free<T: Send + 'static>(old: T, much: bool) {
    if much {
        // (without a thread it is freed here)
        let _ = rdb_common::thread::Builder::new()
            .name("kv-free".into())
            .spawn(move || drop(old));
    }
}

/// The entries of a shard at the moment of a [`Capture`].
type Part = Arc<Vec<Entry>>;

/// What the shards leave for a [`Capture`] that has not come to them yet.
struct Left {
    parts: Vec<Mutex<Option<Part>>>,
    /// There was no memory for the entries of a shard that had to change.
    short: AtomicBool,
}

/// All entries as they are at one moment, for a snapshot. Taking it costs next to nothing: each shard is copied when it
/// is read ([`Capture::part`]) or before it changes first, whichever comes first. The names are copied, the values are
/// shared. Where there is no memory for a copy the capture fails, as a `fork` of Redis does, and the commands go on.
pub(crate) struct Capture {
    shards: Arc<[Mutex<Shard>]>,
    left: Arc<Left>,
}

impl Capture {
    pub const PARTS: usize = SHARDS;

    /// The entries of shard `i`. Each can be had once.
    pub fn part(&self, i: usize) -> Result<Part, String> {
        const NO_ROOM: &str = "there is no memory for a snapshot now";
        {
            let mut g = self.shards[i].lock().unwrap_or_else(|p| p.into_inner());
            let mine = |w: &Weak<Left>| std::ptr::eq(w.as_ptr(), Arc::as_ptr(&self.left));
            if g.captures.iter().any(mine) {
                crate::refuse::fits(g.copy_size()).map_err(|e| format!("{NO_ROOM}: {e}"))?;
                let all = g.copy();
                g.captures.retain(|w| !mine(w));
                return Ok(all);
            }
        }
        if self.left.short.load(Ordering::Acquire) {
            return Err(NO_ROOM.into());
        }
        let part = self.left.parts[i].lock().unwrap_or_else(|p| p.into_inner()).take();
        part.ok_or_else(|| "a part of the keys was taken already".into())
    }
}

#[derive(Default)]
pub struct Shard {
    /// Its number.
    at: usize,
    map: BTreeMap<u64, Bucket>,
    /// The captures that have to get the entries before they change.
    captures: Vec<Weak<Left>>,
    /// Keys with an expiry.
    pub volatile: usize,
    pub count: usize,
    pub mem: usize,
    /// The keys of the databases other than 0, and those of them with an expiry; from the first such key on.
    others: Option<Box<[(usize, usize); crate::dbs::COUNT as usize]>>,
    /// Where the expiry sweep goes on.
    pub sweep: u64,
    /// The versions of the keys removed last, by their hash; from the first `WATCH` of a key of this shard on.
    gone: Option<Box<[u64; GONE]>>,
    /// Where its keys are counted by hash slot, once that was asked for.
    slots: Option<Arc<SlotCounts>>,
}

/// How many keys of database 0 are in each hash slot, over all shards.
struct SlotCounts {
    keys: Vec<AtomicU32>,
    /// A shard was emptied at once and counts no more: the next question counts again.
    stale: AtomicBool,
}

impl SlotCounts {
    fn of(&self, key: &[u8]) -> Option<&AtomicU32> {
        match crate::dbs::of(key) {
            0 => self.keys.get(crate::cluster::slot(key) as usize),
            _ => None,
        }
    }
}

/// (two keys that share a place only make a transaction run again)
const GONE: usize = 64;

impl Shard {
    fn copy(&self) -> Part {
        let mut all = Vec::with_capacity(self.count);
        all.extend(self.all().cloned());
        Arc::new(all)
    }
    /// The memory of [`Shard::copy`].
    fn copy_size(&self) -> usize {
        self.count * std::mem::size_of::<Entry>() + self.all().map(|e| e.key.len() + 16).sum::<usize>()
    }
    /// Called before anything changes in here: the captures get what there is.
    #[inline]
    fn changes(&mut self) {
        if !self.captures.is_empty() {
            self.leave();
        }
    }
    #[cold]
    fn leave(&mut self) {
        // (one whose reader is gone needs nothing)
        let waiting: Vec<Arc<Left>> = self.captures.iter().filter_map(Weak::upgrade).collect();
        if !waiting.is_empty() {
            let bytes = self.copy_size();
            // (it is no part of what the command asked for, which is not refused for it)
            if crate::refuse::left() < bytes {
                waiting.iter().for_each(|w| w.short.store(true, Ordering::Release));
            } else {
                crate::refuse::found(bytes);
                self.give(&waiting, crate::refuse::accepted(|| self.copy()));
            }
        }
        self.captures.clear();
    }
    fn give(&self, to: &[Arc<Left>], all: Part) {
        for w in to {
            *w.parts[self.at].lock().unwrap_or_else(|p| p.into_inner()) = Some(all.clone());
        }
    }
    pub fn get(&self, h: u64, key: &[u8]) -> Option<&Entry> {
        match self.map.get(&h)? {
            Bucket::One(e) => (e.key == key).then_some(e),
            Bucket::Many(v) => v.iter().find(|e| e.key == key),
        }
    }
    pub fn get_mut(&mut self, h: u64, key: &[u8]) -> Option<&mut Entry> {
        self.changes();
        self.accessed(h, key)
    }
    /// The entry, of which only the time and the number of accesses may be changed: no capture needs those.
    pub fn accessed(&mut self, h: u64, key: &[u8]) -> Option<&mut Entry> {
        match self.map.get_mut(&h)? {
            Bucket::One(e) => (e.key == key).then_some(e),
            Bucket::Many(v) => v.iter_mut().find(|e| e.key == key),
        }
    }
    /// Puts `e` in place of the entry of its key; returns the old one.
    pub fn insert(&mut self, h: u64, e: Entry) -> Option<Entry> {
        self.changes();
        // (every key comes in here, those of the journal, a snapshot or a primary too)
        let db = crate::dbs::of(&e.key);
        if db != 0 {
            crate::dbs::mark_used();
            let n = &mut self.others.get_or_insert_with(Default::default)[db as usize];
            n.0 += 1;
            n.1 += usize::from(e.exp != 0);
        }
        self.count += 1;
        self.mem += e.mem;
        if let Some(n) = self.slots.as_ref().and_then(|s| s.of(&e.key)) {
            n.fetch_add(1, Ordering::Relaxed);
        }
        if e.exp != 0 {
            self.volatile += 1;
        }
        // (one walk of the tree: an overwrite replaces the entry in its bucket)
        let old = match self.map.entry(h) {
            rdb_common::btree::Entry::Vacant(v) => {
                v.insert(Bucket::One(e));
                None
            }
            rdb_common::btree::Entry::Occupied(mut o) => match o.get_mut() {
                Bucket::One(x) if x.key == e.key => Some(std::mem::replace(x, e)),
                Bucket::One(_) => {
                    let Bucket::One(x) = o.insert(Bucket::Many(Vec::new())) else {
                        unreachable!()
                    };
                    if let Bucket::Many(v) = o.get_mut() {
                        v.push(x);
                        v.push(e);
                    }
                    None
                }
                Bucket::Many(v) => {
                    let old = v.iter().position(|x| x.key == e.key).map(|i| v.swap_remove(i));
                    v.push(e);
                    old
                }
            },
        };
        if let Some(o) = &old {
            self.forget(o);
        }
        old
    }
    /// Remembers removed keys from now on.
    pub fn watch(&mut self) {
        self.gone.get_or_insert_with(|| Box::new([0; GONE]));
    }
    /// What changes whenever `key` does, a missing key that was made and removed again included. The end of an expired
    /// one does not count: it was missing before.
    pub fn watched(&self, h: u64, key: &[u8], now: i64) -> u64 {
        match self.get(h, key) {
            Some(e) => e.ver << 1 | u64::from(!e.expired(now)),
            None => self.gone.as_ref().map_or(0, |g| g[h as usize % GONE] << 1),
        }
    }
    fn forget(&mut self, o: &Entry) {
        self.count -= 1;
        self.mem = self.mem.saturating_sub(o.mem);
        if o.exp != 0 {
            self.volatile -= 1;
        }
        if let Some(n) = self.slots.as_ref().and_then(|s| s.of(&o.key)) {
            n.fetch_sub(1, Ordering::Relaxed);
        }
        if let Some(n) = self.other(&o.key) {
            n.0 -= 1;
            n.1 -= usize::from(o.exp != 0);
        }
    }
    /// The counters of the database of `key`, if it is not 0.
    fn other(&mut self, key: &[u8]) -> Option<&mut (usize, usize)> {
        let all = self.others.as_mut()?;
        match crate::dbs::of(key) {
            0 => None,
            db => Some(&mut all[db as usize]),
        }
    }
    /// The keys of database `db`, and those of them with an expiry.
    pub fn keys_of(&self, db: u32) -> (usize, usize) {
        let Some(all) = &self.others else {
            return if db == 0 { (self.count, self.volatile) } else { (0, 0) };
        };
        match db {
            0 => all
                .iter()
                .fold((self.count, self.volatile), |n, x| (n.0 - x.0, n.1 - x.1)),
            db => all[db as usize],
        }
    }
    /// Removes an entry of the hash `h` whose key is one of `which`.
    pub fn remove_any(&mut self, h: u64, which: impl Fn(&[u8]) -> bool) -> Option<Entry> {
        self.changes();
        let key = match self.map.get(&h)? {
            Bucket::One(e) => which(&e.key).then(|| e.key.clone()),
            Bucket::Many(v) => v.iter().find(|e| which(&e.key)).map(|e| e.key.clone()),
        }?;
        self.remove(h, &key)
    }
    pub fn remove(&mut self, h: u64, key: &[u8]) -> Option<Entry> {
        self.changes();
        let out = match self.map.get_mut(&h)? {
            Bucket::One(e) => {
                if e.key != key {
                    return None;
                }
                match self.map.remove(&h) {
                    Some(Bucket::One(e)) => Some(e),
                    _ => None,
                }
            }
            Bucket::Many(v) => {
                let i = v.iter().position(|e| e.key == key)?;
                let e = v.swap_remove(i);
                if v.len() == 1 {
                    let last = v.pop();
                    if let Some(l) = last {
                        self.map.insert(h, Bucket::One(l));
                    }
                }
                Some(e)
            }
        };
        if let Some(o) = &out {
            self.forget(o);
            if let Some(g) = &mut self.gone {
                g[h as usize % GONE] = o.ver;
            }
        }
        out
    }
    /// Updates the counters after an entry changed in place (expiry set or cleared, size changed).
    pub fn account(&mut self, key: &[u8], old_mem: usize, new_mem: usize, old_exp: i64, new_exp: i64) {
        self.mem = self.mem.saturating_sub(old_mem) + new_mem;
        if old_exp != 0 && new_exp == 0 {
            self.volatile -= 1;
        } else if old_exp == 0 && new_exp != 0 {
            self.volatile += 1;
        }
        if (old_exp != 0) != (new_exp != 0) {
            if let Some(n) = self.other(key) {
                n.1 = if new_exp != 0 { n.1 + 1 } else { n.1 - 1 };
            }
        }
    }
    /// Entries from hash `h` on, in hash order; each bucket whole.
    pub fn from(&self, h: u64) -> impl Iterator<Item = (u64, &Entry)> {
        self.map
            .range(h..)
            .flat_map(|(&h, b)| b.all().iter().map(move |e| (h, e)))
    }
    pub fn all(&self) -> impl Iterator<Item = &Entry> {
        self.from(0).map(|(_, e)| e)
    }
    /// Takes every entry out. What is given back is for [`free`].
    #[must_use]
    pub fn clear(&mut self) -> Old {
        self.count = 0;
        self.mem = 0;
        self.volatile = 0;
        self.others = None;
        if let Some(s) = self.slots.take() {
            s.stale.store(true, Ordering::Release);
        }
        let old = std::mem::take(&mut self.map);
        let waiting: Vec<Arc<Left>> = self.captures.drain(..).filter_map(|w| w.upgrade()).collect();
        if let Some(g) = &mut self.gone {
            for (h, b) in &old {
                g[*h as usize % GONE] = match b {
                    Bucket::One(e) => e.ver,
                    Bucket::Many(v) => v.iter().map(|e| e.ver).max().unwrap_or(0),
                };
            }
        }
        // (nobody else needs them: no copy)
        if !waiting.is_empty() && crate::refuse::left() < old.len() * std::mem::size_of::<Entry>() {
            waiting.iter().for_each(|w| w.short.store(true, Ordering::Release));
        } else if !waiting.is_empty() {
            let all = old.into_values().flat_map(|b| match b {
                Bucket::One(e) => vec![e],
                Bucket::Many(v) => v,
            });
            self.give(&waiting, Arc::new(all.collect()));
            return Old(BTreeMap::new());
        }
        Old(old)
    }
    /// [`Shard::clear`], with each entry given to `each`: it may keep the key without a copy of it.
    pub fn clear_into(&mut self, mut each: impl FnMut(Entry)) {
        self.changes();
        self.count = 0;
        self.mem = 0;
        self.volatile = 0;
        self.others = None;
        if let Some(s) = self.slots.take() {
            s.stale.store(true, Ordering::Release);
        }
        for (h, b) in std::mem::take(&mut self.map) {
            let v = match b {
                Bucket::One(e) => vec![e],
                Bucket::Many(v) => v,
            };
            if let Some(g) = &mut self.gone {
                g[h as usize % GONE] = v.iter().map(|e| e.ver).max().unwrap_or(0);
            }
            v.into_iter().for_each(&mut each);
        }
    }
    /// Every entry once, from a random place on.
    pub fn from_random(&self, r: u64) -> impl Iterator<Item = &Entry> {
        // (hashes of one shard have the same first bits)
        let h = self
            .map
            .keys()
            .next()
            .map_or(0, |h| h >> (64 - SHARD_BITS) << (64 - SHARD_BITS))
            | r >> SHARD_BITS;
        self.from(h)
            .chain(self.from(0).take_while(move |(x, _)| *x < h))
            .map(|(_, e)| e)
    }
    /// The first entry at or after `h`, wrapping around: a random pick when `h` is random.
    pub fn at_or_after(&self, h: u64) -> Option<&Entry> {
        self.from(h).next().or_else(|| self.from(0).next()).map(|(_, e)| e)
    }
}

pub struct Db {
    shards: Arc<[Mutex<Shard>]>,
    hasher: RandomState,
    ver: AtomicU64,
    /// Sum of the memory of the shards (also kept per shard under its lock).
    pub used: AtomicUsize,
    slots: Mutex<Option<Arc<SlotCounts>>>,
}

fn now_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| d.as_micros() as u64)
}

impl Default for Db {
    fn default() -> Self {
        Db::new()
    }
}

impl Db {
    pub fn new() -> Db {
        Db {
            shards: (0..SHARDS)
                .map(|at| {
                    Mutex::new(Shard {
                        at,
                        ..Default::default()
                    })
                })
                .collect(),
            hasher: RandomState::new(),
            ver: AtomicU64::new(now_us()),
            used: AtomicUsize::new(0),
            slots: Mutex::new(None),
        }
    }
    /// How many keys of database 0 are in hash slot `slot`, those included that expired and were not looked at since (as
    /// Redis counts them). The first question counts the keys of every shard, one shard after another; from then on the
    /// counts follow the writes.
    pub fn count_in_slot(&self, slot: u16) -> usize {
        let mut all = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        let counts = match all.as_ref().filter(|c| !c.stale.load(Ordering::Acquire)) {
            Some(c) => c.clone(),
            None => {
                let c = Arc::new(SlotCounts {
                    keys: (0..crate::cluster::SLOTS).map(|_| AtomicU32::new(0)).collect(),
                    stale: AtomicBool::new(false),
                });
                for i in 0..SHARDS {
                    let mut g = self.shard(i);
                    for n in g.all().filter_map(|e| c.of(&e.key)) {
                        n.fetch_add(1, Ordering::Relaxed);
                    }
                    g.slots = Some(c.clone());
                }
                *all = Some(c.clone());
                c
            }
        };
        drop(all);
        counts
            .keys
            .get(slot as usize)
            .map_or(0, |n| n.load(Ordering::Relaxed) as usize)
    }
    /// Every shard, one after another; `held`: they are locked already.
    pub fn each(&self, held: Option<&mut Locked>, mut f: impl FnMut(&Shard)) {
        match held {
            Some(lk) => lk.shards().for_each(|g| f(g)),
            None => (0..SHARDS).for_each(|i| f(&self.shard(i))),
        }
    }
    /// [`Db::count_in_slot`] by one that has every lock: whoever counts anew waits for them with the counts locked, so
    /// these are not. Those that are kept will do, else the keys are counted.
    pub fn count_in_slot_held(&self, slot: u16, lk: &mut Locked) -> usize {
        let kept = lk.shards().next().and_then(|g| g.slots.clone());
        let kept = kept.filter(|c| {
            let same = |g: &Shard| g.slots.as_ref().is_some_and(|x| Arc::ptr_eq(x, c));
            !c.stale.load(Ordering::Acquire) && lk.shards().all(|g| same(g))
        });
        match kept {
            Some(c) => c
                .keys
                .get(slot as usize)
                .map_or(0, |n| n.load(Ordering::Relaxed) as usize),
            None => {
                let there = |e: &&Entry| crate::dbs::of(&e.key) == 0 && crate::cluster::slot(&e.key) == slot;
                lk.shards().map(|g| g.all().filter(there).count()).sum()
            }
        }
    }
    /// The hash of a key, never 0 (0 is the cursor that starts and ends a `SCAN`).
    pub fn hash(&self, key: &[u8]) -> u64 {
        self.hasher.hash_one(key) | 1
    }
    pub fn shard_of(h: u64) -> usize {
        (h >> (64 - SHARD_BITS)) as usize
    }
    /// Versions go on from the clock: above all that were given before a restart, or by another primary.
    pub fn renew_versions(&self) {
        self.ver.fetch_max(now_us(), Ordering::Relaxed);
    }
    /// Versions follow the clock: those of a new primary are above those the former one gave.
    pub fn follow_clock(&self) {
        self.ver.fetch_max(now_us(), Ordering::Relaxed);
    }
    pub fn next_ver(&self) -> u64 {
        self.ver.fetch_add(1, Ordering::Relaxed)
    }
    pub fn shard(&self, i: usize) -> MutexGuard<'_, Shard> {
        self.shards[i].lock().unwrap_or_else(|p| p.into_inner())
    }
    /// Locks the shards of `keys` in index order (so two commands never wait on each other in a circle).
    pub fn lock<'k>(&self, keys: impl Iterator<Item = &'k [u8]>) -> Locked<'_> {
        let mut with = [0u64; WORDS];
        for k in keys {
            let i = Db::shard_of(self.hash(k));
            with[i / 64] |= 1 << (i % 64);
        }
        let mut idx = Vec::with_capacity(with.iter().map(|w| w.count_ones() as usize).sum());
        for (n, mut w) in with.into_iter().enumerate() {
            while w != 0 {
                idx.push(n * 64 + w.trailing_zeros() as usize);
                w &= w - 1;
            }
        }
        let guards: Vec<_> = idx.iter().map(|&i| self.shard(i)).collect();
        Locked {
            idx,
            guards,
            given: [0; WORDS],
            before: Vec::new(),
        }
    }
    pub fn lock_all(&self) -> Locked<'_> {
        let idx: Vec<usize> = (0..SHARDS).collect();
        let guards: Vec<_> = idx.iter().map(|&i| self.shard(i)).collect();
        Locked {
            idx,
            guards,
            given: [0; WORDS],
            before: Vec::new(),
        }
    }
    /// All entries as they are now; `lk` has every shard.
    pub(crate) fn capture(&self, lk: &mut Locked) -> Capture {
        debug_assert!(lk.all());
        let left = Arc::new(Left {
            parts: (0..SHARDS).map(|_| Mutex::new(None)).collect(),
            short: AtomicBool::new(false),
        });
        for g in lk.shards() {
            // (those of readers that gave up)
            g.captures.retain(|w| w.strong_count() > 0);
            g.captures.push(Arc::downgrade(&left));
        }
        Capture {
            shards: self.shards.clone(),
            left,
        }
    }
    pub fn len(&self) -> usize {
        (0..SHARDS).map(|i| self.shard(i).count).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Recomputes `used` from the shards.
    pub fn recount(&self) {
        let m: usize = (0..SHARDS).map(|i| self.shard(i).mem).sum();
        self.used.store(m, Ordering::Relaxed);
    }
}

/// Words of a bit for each shard.
const WORDS: usize = SHARDS.div_ceil(64);

/// The shards a command holds.
pub struct Locked<'a> {
    idx: Vec<usize>,
    guards: Vec<MutexGuard<'a, Shard>>,
    /// A bit for each of them that is in `before`.
    given: [u64; WORDS],
    /// Those given to the command since the last [`Locked::settle`], with the memory they had: the others did not change. (A
    /// transaction or a script holds all of them, and each of its commands is settled.)
    before: Vec<(usize, usize)>,
}

impl<'a> Locked<'a> {
    /// Applies the change of memory of the locked shards to `used`.
    pub fn settle(&mut self, used: &AtomicUsize) {
        let (mut start, mut now) = (0, 0);
        for (i, mem) in self.before.drain(..) {
            start += mem;
            now += self.guards[i].mem;
            self.given[i / 64] &= !(1 << (i % 64));
        }
        if now > start {
            used.fetch_add(now - start, Ordering::Relaxed);
        } else if now < start {
            let d = start - now;
            let mut cur = used.load(Ordering::Relaxed);
            while let Err(x) =
                used.compare_exchange_weak(cur, cur.saturating_sub(d), Ordering::Relaxed, Ordering::Relaxed)
            {
                cur = x;
            }
        }
    }
    /// Notes the memory of a shard before the command gets it.
    fn give(&mut self, i: usize) {
        let (word, bit) = (i / 64, 1 << (i % 64));
        if self.given[word] & bit == 0 {
            self.given[word] |= bit;
            self.before.push((i, self.guards[i].mem));
        }
    }
    /// The shard of hash `h`; it must be among the locked ones.
    pub fn shard(&mut self, h: u64) -> &mut Shard {
        let s = Db::shard_of(h);
        let i = if self.idx.len() == SHARDS {
            s
        } else {
            match self.idx.binary_search(&s) {
                Ok(i) => i,
                // (a command touched a key it did not name: a bug of the command table)
                Err(_) => panic!("kv: shard {s} is not locked"),
            }
        };
        self.give(i);
        &mut self.guards[i]
    }
    pub fn shards(&mut self) -> impl Iterator<Item = &mut MutexGuard<'a, Shard>> {
        (0..self.guards.len()).for_each(|i| self.give(i));
        self.guards.iter_mut()
    }
    pub fn all(&self) -> bool {
        self.idx.len() == SHARDS
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(db: &Db, k: &str, v: &str) {
        let (key, h) = (k.as_bytes().to_vec(), db.hash(k.as_bytes()));
        let e = Entry::new(key, Value::Str(v.as_bytes().to_vec()), 0, 1, 0);
        db.lock(std::iter::once(k.as_bytes())).shard(h).insert(h, e);
    }

    fn read(c: &Capture) -> Vec<(String, String)> {
        let text = |b: &[u8]| String::from_utf8(b.to_vec()).unwrap();
        let mut out = Vec::new();
        for i in 0..Capture::PARTS {
            for e in c.part(i).unwrap().iter() {
                if let Value::Str(s) = &*e.val {
                    out.push((text(&e.key), text(s)));
                }
            }
        }
        out.sort();
        out
    }

    /// The memory of the changed shards is counted, and nothing else is looked at.
    #[test]
    fn only_what_was_given_is_settled() {
        let db = Db::new();
        put(&db, "a", "1");
        db.recount();
        let (h, used) = (db.hash(b"b"), &db.used);
        let mut lk = db.lock_all();
        let start = used.load(Ordering::Relaxed);
        lk.settle(used);
        assert_eq!(used.load(Ordering::Relaxed), start);
        let e = Entry::new(b"b".to_vec(), Value::Str(vec![b'x'; 1000]), 0, 1, 0);
        let mem = e.mem;
        lk.shard(h).insert(h, e);
        lk.shard(h);
        assert_eq!(lk.before.len(), 1);
        lk.settle(used);
        assert_eq!(used.load(Ordering::Relaxed), start + mem);
        assert!(lk.before.is_empty());
        lk.shard(h).remove(h, b"b");
        lk.settle(used);
        lk.settle(used);
        assert_eq!(used.load(Ordering::Relaxed), start);
    }

    /// A capture has the keys of its moment, whatever happens to them before they are read.
    #[test]
    fn a_capture_has_the_keys_of_its_moment() {
        let db = Db::new();
        let name = |i: usize| format!("k{i:04}");
        (0..3000).for_each(|i| put(&db, &name(i), "1"));
        let first = db.capture(&mut db.lock_all());
        for i in 0..1000 {
            let k = name(i);
            let h = db.hash(k.as_bytes());
            let mut lk = db.lock(std::iter::once(k.as_bytes()));
            match i % 3 {
                0 => drop(lk.shard(h).remove(h, k.as_bytes())),
                1 => {
                    let e = lk.shard(h).get_mut(h, k.as_bytes()).unwrap();
                    if let Value::Str(s) = Arc::make_mut(&mut e.val) {
                        s.push(b'2');
                    }
                }
                _ => {
                    drop(lk);
                    put(&db, &format!("new{i}"), "3");
                }
            }
        }
        // (one that nobody reads is no burden)
        drop(db.capture(&mut db.lock_all()));
        let second = db.capture(&mut db.lock_all());
        db.lock_all().shards().for_each(|g| free(g.clear(), false));
        put(&db, "last", "4");
        let old: Vec<_> = (0..3000).map(|i| (name(i), "1".to_string())).collect();
        assert_eq!(read(&first), old);
        let now = read(&second);
        assert_eq!(now.len(), 3000 - 334 + 333);
        assert_eq!(now.iter().filter(|e| e.1 == "12").count(), 333);
        assert!(!now.iter().any(|e| e.0 == "last"));
        assert!(first.part(0).is_err());
        assert!((0..SHARDS).all(|i| db.shard(i).captures.is_empty()));
        // (what is only read, and when, needs no copy)
        let third = db.capture(&mut db.lock_all());
        let h = db.hash(b"last");
        db.shard(Db::shard_of(h)).accessed(h, b"last").unwrap().lru = 7;
        assert_eq!(db.shard(Db::shard_of(h)).captures.len(), 1);
        assert_eq!(read(&third), [("last".to_string(), "4".to_string())]);
    }
}
