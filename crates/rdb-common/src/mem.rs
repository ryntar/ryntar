//! Single memory budget: total limit + pool quotas (block cache, queries, ingest).
use crate::{Error, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pool {
    Cache = 0,
    Query = 1,
    Ingest = 2,
}

impl Pool {
    pub fn name(self) -> &'static str {
        ["cache", "query", "ingest"][self as usize]
    }
}

pub struct MemoryBudget {
    limit: usize,
    used: AtomicUsize,
    quota: [usize; 3],
    pool_used: [AtomicUsize; 3],
}

impl MemoryBudget {
    /// `quota` — the limit of each pool; the sum may exceed the total limit (then the total limit is what constrains).
    pub fn new(limit: usize, cache: usize, query: usize, ingest: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
            quota: [cache, query, ingest],
            pool_used: [AtomicUsize::new(0), AtomicUsize::new(0), AtomicUsize::new(0)],
        })
    }

    pub fn unlimited() -> Arc<Self> {
        Self::new(usize::MAX / 2, usize::MAX / 2, usize::MAX / 2, usize::MAX / 2)
    }

    pub fn limit(&self) -> usize {
        self.limit
    }
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
    pub fn pool_used(&self, p: Pool) -> usize {
        self.pool_used[p as usize].load(Ordering::Relaxed)
    }
    /// What could be reserved of the pool now.
    pub fn room(&self, p: Pool) -> usize {
        let of_pool = self.pool_quota(p).saturating_sub(self.pool_used(p));
        of_pool.min(self.limit.saturating_sub(self.used()))
    }
    pub fn pool_quota(&self, p: Pool) -> usize {
        self.quota[p as usize]
    }

    fn try_add(counter: &AtomicUsize, bytes: usize, limit: usize) -> std::result::Result<(), usize> {
        let mut cur = counter.load(Ordering::Relaxed);
        loop {
            let next = cur.checked_add(bytes).filter(|n| *n <= limit).ok_or(cur)?;
            match counter.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => return Ok(()),
                Err(c) => cur = c,
            }
        }
    }

    /// Reserve memory; on shortage — an error, not a crash.
    pub fn try_reserve(&self, pool: Pool, bytes: usize) -> Result<()> {
        let i = pool as usize;
        Self::try_add(&self.pool_used[i], bytes, self.quota[i]).map_err(|used| Error::MemoryExceeded {
            pool: pool.name(),
            requested: bytes,
            used,
            limit: self.quota[i],
        })?;
        if let Err(used) = Self::try_add(&self.used, bytes, self.limit) {
            self.pool_used[i].fetch_sub(bytes, Ordering::AcqRel);
            return Err(Error::MemoryExceeded {
                pool: "total",
                requested: bytes,
                used,
                limit: self.limit,
            });
        }
        Ok(())
    }

    pub fn release(&self, pool: Pool, bytes: usize) {
        self.pool_used[pool as usize].fetch_sub(bytes, Ordering::AcqRel);
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }

    pub fn reserve(self: &Arc<Self>, pool: Pool, bytes: usize) -> Result<Reservation> {
        self.try_reserve(pool, bytes)?;
        Ok(Reservation {
            budget: self.clone(),
            pool,
            bytes,
        })
    }
}

/// RAII reservation: released on drop.
pub struct Reservation {
    budget: Arc<MemoryBudget>,
    pool: Pool,
    bytes: usize,
}

impl Reservation {
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn grow(&mut self, more: usize) -> Result<()> {
        self.budget.try_reserve(self.pool, more)?;
        self.bytes += more;
        Ok(())
    }
    /// An empty reservation in the same pool: for what ends before this one does.
    pub fn sibling(&self) -> Reservation {
        Reservation {
            budget: self.budget.clone(),
            pool: self.pool,
            bytes: 0,
        }
    }
    /// What `from`, of the same pool, holds passes to this one, up to `bytes`. Nothing is asked for.
    pub fn take_from(&mut self, from: &mut Reservation, bytes: usize) {
        debug_assert!(self.pool == from.pool && Arc::ptr_eq(&self.budget, &from.budget));
        let n = bytes.min(from.bytes);
        from.bytes -= n;
        self.bytes += n;
    }
    pub fn shrink_to(&mut self, bytes: usize) {
        if bytes < self.bytes {
            self.budget.release(self.pool, self.bytes - bytes);
            self.bytes = bytes;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.release(self.pool, self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reservation_passes_to_another() {
        let b = MemoryBudget::new(1000, 1000, 1000, 1000);
        let mut kept = b.reserve(Pool::Query, 100).unwrap();
        let mut part = kept.sibling();
        part.grow(300).unwrap();
        kept.take_from(&mut part, 200);
        assert_eq!((kept.bytes(), part.bytes(), b.used()), (300, 100, 400));
        kept.take_from(&mut part, 500);
        drop(part);
        assert_eq!((kept.bytes(), b.used()), (400, 400));
        drop(kept);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn quotas_and_total() {
        let b = MemoryBudget::new(1000, 600, 600, 100);
        let r1 = b.reserve(Pool::Cache, 600).unwrap();
        assert!(matches!(
            b.reserve(Pool::Cache, 1),
            Err(Error::MemoryExceeded { pool: "cache", .. })
        ));
        // total limit: 600 + 500 > 1000
        assert!(matches!(
            b.reserve(Pool::Query, 500),
            Err(Error::MemoryExceeded { pool: "total", .. })
        ));
        assert_eq!(b.pool_used(Pool::Query), 0, "a failed reservation leaves no trace");
        let mut r2 = b.reserve(Pool::Query, 300).unwrap();
        r2.grow(100).unwrap();
        assert!(r2.grow(1).is_err());
        assert_eq!(b.used(), 1000);
        drop(r1);
        r2.shrink_to(50);
        assert_eq!(b.used(), 50);
        drop(r2);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn concurrent_never_exceeds() {
        let b = MemoryBudget::new(10_000, 10_000, 10_000, 10_000);
        crate::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    for _ in 0..20_000 {
                        if let Ok(r) = b.reserve(Pool::Query, 700) {
                            assert!(b.used() <= 10_000);
                            drop(r);
                        }
                    }
                });
            }
        });
        assert_eq!(b.used(), 0);
    }
}
