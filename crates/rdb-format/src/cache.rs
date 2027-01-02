//! Block cache with CLOCK eviction, split into shards, accounted in bytes against the common memory budget.
//! The cache holds encoded blocks, dictionary chunks and column metadata.
use rdb_common::mem::{MemoryBudget, Pool};
use rdb_common::metrics::METRICS;
use rdb_common::sync::{Arc, Mutex};
use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Hasher for cache keys: the key is already well mixed (`hash_u64`), std's SipHash is superfluous here —
/// it took a noticeable share of the time of random reads.
#[derive(Default)]
pub struct KeyHasher(u64);
impl std::hash::Hasher for KeyHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = (self.0 ^ *b as u64).wrapping_mul(0x100_0000_01b3);
        }
    }
    fn write_u64(&mut self, v: u64) {
        self.0 = v;
    }
}
type KeyMap = HashMap<CacheKey, usize, std::hash::BuildHasherDefault<KeyHasher>>;

impl CacheKey {
    #[inline]
    fn mixed(&self) -> u64 {
        rdb_common::hash::hash_u64(self.file ^ ((self.kind as u64) << 56) ^ ((self.a as u64) << 24) ^ self.b as u64)
    }
}
impl std::hash::Hash for CacheKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        state.write_u64(self.mixed());
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheKey {
    pub file: u64,
    pub kind: u8,
    pub a: u32,
    pub b: u32,
}

pub type CacheValue = Arc<dyn Any + Send + Sync>;

struct Entry {
    key: CacheKey,
    value: CacheValue,
    weight: usize,
    referenced: bool,
    /// The slots of the entries of the same file before and after this one (`NONE`: there is none).
    before: u32,
    after: u32,
}

const NONE: u32 = u32::MAX;

/// What an entry takes beside its value: its slot, its place in the map of keys (which is half empty on average) and the
/// counts of its `Arc`, with what an allocator adds. Lists of a few rows would fill several times their weight without it.
const ENTRY: usize = 160;

#[derive(Default)]
struct Shard {
    map: KeyMap,
    /// The slot of the first entry of each file: a segment that goes must not cost a walk over all there is.
    files: HashMap<u64, u32, std::hash::BuildHasherDefault<KeyHasher>>,
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    hand: usize,
    bytes: usize,
}

impl Shard {
    /// Puts an entry into a free slot, in front of the others of its file.
    fn put(&mut self, mut e: Entry) {
        let at = self.free.pop().unwrap_or_else(|| {
            self.slots.push(None);
            self.slots.len() - 1
        });
        let first = self.files.insert(e.key.file, at as u32).unwrap_or(NONE);
        (e.before, e.after) = (NONE, first);
        if let Some(Some(f)) = self.slots.get_mut(first as usize) {
            f.before = at as u32;
        }
        self.map.insert(e.key, at);
        self.bytes += e.weight;
        self.slots[at] = Some(e);
    }

    /// Takes the entry of a slot out.
    fn take(&mut self, at: usize) -> Option<Entry> {
        let e = self.slots.get_mut(at)?.take()?;
        if let Some(Some(b)) = self.slots.get_mut(e.before as usize) {
            b.after = e.after;
        } else if e.after == NONE {
            self.files.remove(&e.key.file);
        } else {
            self.files.insert(e.key.file, e.after);
        }
        if let Some(Some(a)) = self.slots.get_mut(e.after as usize) {
            a.before = e.before;
        }
        self.map.remove(&e.key);
        self.free.push(at);
        self.bytes -= e.weight;
        Some(e)
    }

    /// Moves the entries together once most slots are empty: whoever looks for one to evict goes over all slots.
    fn close_up(&mut self) {
        if self.map.len() > self.slots.len() / 4 {
            return;
        }
        self.free.clear();
        self.files.clear();
        self.hand = 0;
        self.bytes = 0;
        let all = std::mem::take(&mut self.slots);
        all.into_iter().flatten().for_each(|e| self.put(e));
    }
}

const SHARDS: usize = 16;

pub struct BlockCache {
    shards: Vec<Mutex<Shard>>,
    capacity_per_shard: usize,
    budget: Arc<MemoryBudget>,
    bytes: AtomicUsize,
    /// Pinned bytes the budget had no room for yet.
    owed: Mutex<usize>,
}

impl BlockCache {
    pub fn new(capacity: usize, budget: Arc<MemoryBudget>) -> Arc<Self> {
        Arc::new(BlockCache {
            shards: (0..SHARDS).map(|_| Mutex::new(Shard::default())).collect(),
            capacity_per_shard: capacity / SHARDS,
            budget,
            bytes: AtomicUsize::new(0),
            owed: Mutex::new(0),
        })
    }
    /// Cache with no budget limit (tests/benchmarks).
    pub fn unbounded(capacity: usize) -> Arc<Self> {
        Self::new(capacity, MemoryBudget::unlimited())
    }
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
    /// The memory budget the cache is accounted in.
    pub fn budget(&self) -> &Arc<MemoryBudget> {
        &self.budget
    }

    fn shard(&self, k: &CacheKey) -> &Mutex<Shard> {
        // the shard is chosen by the high bits of the hash, the table within the shard by the low bits
        &self.shards[(k.mixed() >> 40) as usize % SHARDS]
    }

    pub fn get(&self, k: &CacheKey) -> Option<CacheValue> {
        let mut s = self.shard(k).lock().ok()?;
        let idx = *s.map.get(k)?;
        let e = s.slots[idx].as_mut()?;
        e.referenced = true;
        METRICS.cache_hits_total.inc();
        Some(e.value.clone())
    }

    /// Typed access.
    pub fn get_as<T: Any + Send + Sync>(&self, k: &CacheKey) -> Option<Arc<T>> {
        self.get(k).and_then(|v| v.downcast::<T>().ok())
    }

    fn evict_one(&self, s: &mut Shard) -> bool {
        if s.map.is_empty() {
            return false;
        }
        let n = s.slots.len();
        for _ in 0..2 * n + 1 {
            if n == 0 {
                return false;
            }
            s.hand = (s.hand + 1) % n;
            let hand = s.hand;
            let Some(e) = s.slots[hand].as_mut() else { continue };
            if e.referenced {
                e.referenced = false;
                continue;
            }
            if let Some(e) = s.take(hand) {
                self.bytes.fetch_sub(e.weight, Ordering::Relaxed);
                self.budget.release(Pool::Cache, e.weight);
                METRICS.cache_evictions_total.inc();
                METRICS.cache_bytes.add(-(e.weight as i64));
                return true;
            }
        }
        false
    }

    /// Insert a value. If it does not fit (larger than a shard or the budget is exhausted even after eviction),
    /// the value is simply not cached — the caller still gets its own `Arc`. `weight`: what the value takes, without
    /// what the cache adds to it.
    pub fn insert(&self, k: CacheKey, value: CacheValue, weight: usize) {
        METRICS.cache_misses_total.inc();
        let weight = weight.saturating_add(ENTRY);
        if weight > self.capacity_per_shard {
            return;
        }
        // (what is pinned comes first: room that blocks take again would never do for it)
        if !self.settle() {
            return;
        }
        let Ok(mut s) = self.shard(&k).lock() else { return };
        if s.map.contains_key(&k) {
            return;
        }
        while s.bytes + weight > self.capacity_per_shard {
            if !self.evict_one(&mut s) {
                return;
            }
        }
        while self.budget.try_reserve(Pool::Cache, weight).is_err() {
            // (taken by other shards and pools: to empty this one would not make room enough)
            if s.bytes + self.budget.room(Pool::Cache) < weight || !self.evict_one(&mut s) {
                return;
            }
        }
        s.put(Entry {
            key: k,
            value,
            weight,
            referenced: false,
            before: NONE,
            after: NONE,
        });
        self.bytes.fetch_add(weight, Ordering::Relaxed);
        METRICS.cache_bytes.add(weight as i64);
    }

    /// Accounts in the budget for pinned (non-evictable) memory: metadata of open segments. Blocks are evicted
    /// to make room. The metadata is needed also when nothing is left to evict: what does not fit is owed, and
    /// charged as soon as there is room.
    pub fn pin(&self, bytes: usize) {
        *self.owed.lock().unwrap_or_else(|p| p.into_inner()) += bytes;
        METRICS.cache_owed_bytes.add(bytes as i64);
        let mut at = 0;
        while !self.settle() && at < SHARDS {
            // (one shard after the other is emptied: which block goes first matters less than the metadata)
            if !self.shards[at].lock().is_ok_and(|mut s| self.evict_one(&mut s)) {
                at += 1;
            }
        }
    }
    /// Pinned bytes that are not in the budget.
    pub fn owed(&self) -> usize {
        *self.owed.lock().unwrap_or_else(|p| p.into_inner())
    }
    /// Charges what is owed as far as the budget has room for it; whether nothing is owed any more.
    fn settle(&self) -> bool {
        let mut owed = self.owed.lock().unwrap_or_else(|p| p.into_inner());
        while *owed > 0 {
            let part = self.budget.room(Pool::Cache).min(*owed);
            if part == 0 {
                break;
            }
            // (another may have taken the room meanwhile)
            if self.budget.try_reserve(Pool::Cache, part).is_ok() {
                METRICS.cache_owed_bytes.add(-(part as i64));
                *owed -= part;
            }
        }
        *owed == 0
    }
    pub fn unpin(&self, bytes: usize) {
        let mut owed = self.owed.lock().unwrap_or_else(|p| p.into_inner());
        let never_charged = bytes.min(*owed);
        *owed -= never_charged;
        METRICS.cache_owed_bytes.add(-(never_charged as i64));
        self.budget.release(Pool::Cache, bytes - never_charged);
    }

    /// Remove all entries of one file from the cache (segment deleted after a merge).
    pub fn purge_file(&self, file: u64) {
        for sh in &self.shards {
            let Ok(mut s) = sh.lock() else { continue };
            let mut freed = 0usize;
            while let Some(e) = s.files.get(&file).copied().and_then(|at| s.take(at as usize)) {
                freed += e.weight;
            }
            if freed > 0 {
                self.bytes.fetch_sub(freed, Ordering::Relaxed);
                self.budget.release(Pool::Cache, freed);
                METRICS.cache_bytes.add(-(freed as i64));
            }
        }
    }

    /// Evicts blocks until about `bytes` are free or nothing is left; returns the bytes evicted.
    pub fn shrink(&self, bytes: usize) -> usize {
        let before = self.bytes();
        let per_shard = bytes.div_ceil(SHARDS);
        for sh in &self.shards {
            let Ok(mut s) = sh.lock() else { continue };
            let keep = s.bytes.saturating_sub(per_shard);
            while s.bytes > keep && self.evict_one(&mut s) {}
            s.close_up();
        }
        before.saturating_sub(self.bytes())
    }

    pub fn clear(&self) {
        for sh in &self.shards {
            if let Ok(mut s) = sh.lock() {
                let freed = s.bytes;
                *s = Shard::default();
                self.bytes.fetch_sub(freed, Ordering::Relaxed);
                self.budget.release(Pool::Cache, freed);
                METRICS.cache_bytes.add(-(freed as i64));
            }
        }
    }
}

impl Drop for BlockCache {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(i: u32) -> CacheKey {
        CacheKey {
            file: 1,
            kind: 0,
            a: i,
            b: 0,
        }
    }

    #[test]
    fn evicts_and_respects_budget() {
        let budget = MemoryBudget::new(1 << 20, 64 * 1024, 1 << 20, 1 << 20);
        let cache = BlockCache::new(16 * 100_000, budget.clone());
        for i in 0..1000u32 {
            cache.insert(key(i), Arc::new(i), 1000);
            assert!(budget.pool_used(Pool::Cache) <= 64 * 1024);
            assert_eq!(budget.pool_used(Pool::Cache), cache.bytes());
        }
        let hits = (0..1000u32)
            .filter(|i| cache.get_as::<u32>(&key(*i)).is_some_and(|v| *v == *i))
            .count();
        assert!(hits > 20 && hits <= 65, "{hits} entries in the cache");
        assert!(cache.get_as::<String>(&key(999)).is_none(), "wrong type → None");
        cache.insert(key(5000), Arc::new(1u32), usize::MAX / 2); // too large — not cached
        assert!(cache.get(&key(5000)).is_none());
        drop(cache);
        assert_eq!(budget.pool_used(Pool::Cache), 0);
    }

    #[test]
    fn pinned_bytes_push_out_blocks_and_are_never_forgotten() {
        let budget = MemoryBudget::new(1 << 20, 100_000, 1 << 20, 1 << 20);
        let cache = BlockCache::new(16 * 100_000, budget.clone());
        for i in 0..200u32 {
            cache.insert(key(i), Arc::new(i), 500 - ENTRY);
        }
        assert_eq!(budget.pool_used(Pool::Cache), 100_000);
        // (more than 64 blocks have to go for it)
        cache.pin(90_000);
        assert_eq!((cache.owed(), cache.bytes()), (0, 10_000));
        // more than there is: the rest is owed until something goes, and no block takes the room before
        cache.pin(20_000);
        assert_eq!((cache.owed(), cache.bytes()), (10_000, 0));
        assert_eq!(budget.pool_used(Pool::Cache), 100_000);
        budget.release(Pool::Cache, 4_000);
        cache.insert(key(900), Arc::new(1u32), 500 - ENTRY);
        assert_eq!((cache.owed(), cache.bytes()), (6_000, 0));
        assert!(budget.try_reserve(Pool::Cache, 4_000).is_err());
        cache.unpin(30_000);
        assert_eq!((cache.owed(), budget.pool_used(Pool::Cache)), (0, 76_000));
        assert!(budget.try_reserve(Pool::Cache, 4_000).is_ok());
        assert!(budget.try_reserve(Pool::Cache, 20_000).is_ok());
        cache.pin(5_000);
        budget.release(Pool::Cache, 20_000);
        cache.insert(key(1000), Arc::new(1u32), 500 - ENTRY);
        assert_eq!((cache.owed(), budget.pool_used(Pool::Cache)), (0, 85_500));
        cache.unpin(85_000);
        drop(cache);
        assert_eq!(budget.pool_used(Pool::Cache), 0);
    }

    /// Keys of one shard.
    fn of_shard(cache: &BlockCache, n: usize) -> Vec<CacheKey> {
        let same = |k: &CacheKey| std::ptr::eq(cache.shard(k), cache.shard(&key(0)));
        (0..).map(key).filter(same).take(n).collect()
    }

    #[test]
    fn blocks_stay_where_their_room_would_not_do() {
        let budget = MemoryBudget::new(1 << 20, 100_000, 1 << 20, 1 << 20);
        let cache = BlockCache::new(16 * 50_000, budget.clone());
        let keys = of_shard(&cache, 4);
        for k in &keys[..3] {
            cache.insert(*k, Arc::new(1u32), 500 - ENTRY);
        }
        budget.try_reserve(Pool::Cache, 98_500).unwrap();
        cache.insert(keys[3], Arc::new(1u32), 2_000);
        assert_eq!(cache.bytes(), 1_500);
        assert!(cache.get(&keys[3]).is_none());
        // (two of them make room enough for this one)
        cache.insert(keys[3], Arc::new(1u32), 1_000 - ENTRY);
        assert_eq!(cache.bytes(), 1_500);
        assert!(cache.get(&keys[3]).is_some());
        budget.release(Pool::Cache, 98_500);
    }

    #[test]
    fn a_file_goes_with_its_entries_alone() {
        let cache = BlockCache::unbounded(16 * 4_000);
        let of = |file: u64, a: u32| CacheKey { file, kind: 0, a, b: 0 };
        let count = |f: u64| (0..1000).filter(|a| cache.get(&of(f, *a)).is_some()).count();
        // (some go by eviction, some with their file, and the slots are used again)
        for round in 0..3 {
            for a in 0..1000 {
                cache.insert(of(a as u64 % 7, a), Arc::new(a), 100);
            }
            let (one, all) = (count(3), (0..7).map(count).sum::<usize>());
            assert!(one > 0 && all < 1000, "{one} {all}");
            cache.purge_file(3);
            assert_eq!((count(3), (0..7).map(count).sum::<usize>()), (0, all - one));
            cache.purge_file(77);
            if round == 1 {
                cache.shrink(cache.bytes() * 9 / 10);
            }
            for s in &cache.shards {
                let s = s.lock().unwrap();
                let there: Vec<&Entry> = s.slots.iter().flatten().collect();
                assert_eq!((there.len(), s.free.len()), (s.map.len(), s.slots.len() - there.len()));
                assert_eq!(s.bytes, there.iter().map(|e| e.weight).sum::<usize>());
                let mut linked = 0;
                for (file, first) in &s.files {
                    let mut at = *first;
                    while let Some(Some(e)) = s.slots.get(at as usize) {
                        assert_eq!((e.key.file, s.map[&e.key]), (*file, at as usize));
                        linked += 1;
                        at = e.after;
                    }
                }
                assert_eq!(linked, there.len());
            }
        }
        (0..7).for_each(|f| cache.purge_file(f));
        assert_eq!(cache.bytes(), 0);
    }

    #[test]
    fn clock_keeps_hot_entries() {
        let cache = BlockCache::unbounded(16 * 10_000);
        // not all keys are guaranteed to land in one shard, so we check statistically
        for round in 0..if cfg!(miri) { 5 } else { 50u32 } {
            for i in 0..200u32 {
                cache.insert(key(round * 1000 + i), Arc::new(0u8), 500);
                cache.get(&key(7)); // hot key
                if round == 0 && i == 7 {
                    assert!(cache.get(&key(7)).is_some());
                }
            }
        }
        assert!(cache.get(&key(7)).is_some(), "frequently used entry survived eviction");
        assert!(cache.bytes() <= 16 * 10_000);
    }

    #[test]
    fn concurrent() {
        let cache = BlockCache::unbounded(1 << 20);
        rdb_common::thread::scope(|s| {
            for t in 0..8u32 {
                let c = &cache;
                s.spawn(move || {
                    for i in 0..20_000u32 {
                        let k = key((i * 7 + t) % 5000);
                        if c.get(&k).is_none() {
                            c.insert(k, Arc::new(i), 300);
                        }
                    }
                });
            }
        });
        assert!(cache.bytes() <= 1 << 20);
    }
}
