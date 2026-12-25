//! The keyspace: 64 shards, each a map ordered by the hash of the key, each under its own lock. The hash order
//! gives `SCAN` a cursor that survives inserts and deletes, as Redis's reverse-binary cursor does.
use crate::types::{Bytes, Value};
use rdb_common::btree::BTreeMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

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

#[derive(Default)]
pub struct Shard {
    map: BTreeMap<u64, Bucket>,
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
    pub fn get(&self, h: u64, key: &[u8]) -> Option<&Entry> {
        match self.map.get(&h)? {
            Bucket::One(e) => (e.key == key).then_some(e),
            Bucket::Many(v) => v.iter().find(|e| e.key == key),
        }
    }
    pub fn get_mut(&mut self, h: u64, key: &[u8]) -> Option<&mut Entry> {
        match self.map.get_mut(&h)? {
            Bucket::One(e) => (e.key == key).then_some(e),
            Bucket::Many(v) => v.iter_mut().find(|e| e.key == key),
        }
    }
    /// Puts `e` in place of the entry of its key; returns the old one.
    pub fn insert(&mut self, h: u64, e: Entry) -> Option<Entry> {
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
        let key = match self.map.get(&h)? {
            Bucket::One(e) => which(&e.key).then(|| e.key.clone()),
            Bucket::Many(v) => v.iter().find(|e| which(&e.key)).map(|e| e.key.clone()),
        }?;
        self.remove(h, &key)
    }
    pub fn remove(&mut self, h: u64, key: &[u8]) -> Option<Entry> {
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
        self.map.range(h..).flat_map(|(&h, b)| {
            let v: Vec<&Entry> = match b {
                Bucket::One(e) => vec![e],
                Bucket::Many(v) => v.iter().collect(),
            };
            v.into_iter().map(move |e| (h, e))
        })
    }
    pub fn all(&self) -> impl Iterator<Item = &Entry> {
        self.from(0).map(|(_, e)| e)
    }
    pub fn clear(&mut self) {
        self.count = 0;
        self.mem = 0;
        self.volatile = 0;
        self.others = None;
        if let Some(s) = self.slots.take() {
            s.stale.store(true, Ordering::Release);
        }
        // (a large keyspace is freed on another thread, as FLUSHALL ASYNC does)
        let old = std::mem::take(&mut self.map);
        if let Some(g) = &mut self.gone {
            for (h, b) in &old {
                g[*h as usize % GONE] = match b {
                    Bucket::One(e) => e.ver,
                    Bucket::Many(v) => v.iter().map(|e| e.ver).max().unwrap_or(0),
                };
            }
        }
        if old.len() > 10_000 {
            let _ = rdb_common::thread::Builder::new()
                .name("kv-free".into())
                .spawn(move || drop(old));
        }
    }
    /// [`Shard::clear`], with each entry given to `each`: it may keep the key without a copy of it.
    pub fn clear_into(&mut self, mut each: impl FnMut(Entry)) {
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
    shards: Vec<Mutex<Shard>>,
    hasher: RandomState,
    ver: AtomicU64,
    /// Bumped by `FLUSHDB` and `FLUSHALL`: every watched key counts as modified.
    pub epoch: AtomicU64,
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
            shards: (0..SHARDS).map(|_| Mutex::new(Shard::default())).collect(),
            hasher: RandomState::new(),
            ver: AtomicU64::new(now_us()),
            epoch: AtomicU64::new(0),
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
        let mut with = [0u64; SHARDS.div_ceil(64)];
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
        let start = guards.iter().map(|g| g.mem).sum();
        Locked { idx, guards, start }
    }
    pub fn lock_all(&self) -> Locked<'_> {
        let idx: Vec<usize> = (0..SHARDS).collect();
        let guards: Vec<_> = idx.iter().map(|&i| self.shard(i)).collect();
        let start = guards.iter().map(|g| g.mem).sum();
        Locked { idx, guards, start }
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

/// The shards a command holds.
pub struct Locked<'a> {
    idx: Vec<usize>,
    guards: Vec<MutexGuard<'a, Shard>>,
    /// Memory of the locked shards when they were locked.
    start: usize,
}

impl<'a> Locked<'a> {
    /// Applies the change of memory of the locked shards to `used`.
    pub fn settle(&mut self, used: &AtomicUsize) {
        let now: usize = self.guards.iter().map(|g| g.mem).sum();
        if now >= self.start {
            used.fetch_add(now - self.start, Ordering::Relaxed);
        } else {
            let d = self.start - now;
            let mut cur = used.load(Ordering::Relaxed);
            while let Err(x) =
                used.compare_exchange_weak(cur, cur.saturating_sub(d), Ordering::Relaxed, Ordering::Relaxed)
            {
                cur = x;
            }
        }
        self.start = now;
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
        &mut self.guards[i]
    }
    pub fn shards(&mut self) -> impl Iterator<Item = &mut MutexGuard<'a, Shard>> {
        self.guards.iter_mut()
    }
    pub fn all(&self) -> bool {
        self.idx.len() == SHARDS
    }
}
