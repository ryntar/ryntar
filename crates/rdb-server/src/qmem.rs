//! Memory accounting of a request (plan task 13.3).
//!
//! What a search materializes per shard — the match bitmaps of its segments, dense score arrays of the legacy
//! evaluation, the candidates of its top-k — is reserved against the `query_memory` quota of the node
//! (`MemoryBudget`, pool `Query`) for as long as the shard's part of the request runs: a [`QueryMem`] lives in
//! the `ShardCtx` and gives everything back when it is dropped. A reservation that does not fit fails the
//! request with HTTP 429 `circuit_breaking_exception`, shaped as Elasticsearch's request breaker reports it
//! (`bytes_wanted`, `bytes_limit`, `durability: TRANSIENT`); a search wraps it as a failed shard, as
//! Elasticsearch does.
use crate::error::{EsError, EsResult};
use rdb_common::mem::{MemoryBudget, Pool};
use rdb_common::sync::{Arc, Mutex};
use serde_json::json;

/// Reservations smaller than this are added up without touching the shared counters.
const STEP: usize = 64 << 10;

/// The memory one shard's part of a request holds in the query pool.
pub struct QueryMem {
    budget: Arc<MemoryBudget>,
    /// (bytes taken from the pool, bytes asked for: what is taken plus the small amounts not yet taken)
    state: Mutex<(usize, usize)>,
}

impl QueryMem {
    pub fn new(budget: Arc<MemoryBudget>) -> QueryMem {
        QueryMem {
            budget,
            state: Mutex::new((0, 0)),
        }
    }

    /// Reserves `bytes` more for `what` (a label of the error) until the request ends. Small amounts are
    /// collected and taken from the pool in steps of 64 KiB.
    pub fn reserve(&self, bytes: usize, what: &str) -> EsResult<()> {
        let mut g = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let (held, asked) = (g.0, g.1.saturating_add(bytes));
        if asked < held + STEP {
            g.1 = asked;
            return Ok(());
        }
        let more = asked - held;
        if self.budget.try_reserve(Pool::Query, more).is_err() {
            let used = self.budget.pool_used(Pool::Query);
            if used.saturating_add(more) > self.limit() {
                return Err(breaker_error(what, used.saturating_add(more), self.limit()));
            }
            // (there is room among the requests, and none at all: what is kept for later ones goes first)
            crate::index::STRUCTS.shrink(more);
            if self.budget.try_reserve(Pool::Query, more).is_err() {
                let all = self.budget.used().saturating_add(more);
                return Err(breaker_error(what, all, self.budget.limit()));
            }
        }
        *g = (asked, asked);
        Ok(())
    }

    /// The limit a reservation is checked against: the quota of the pool, or the whole memory limit when it is
    /// lower.
    fn limit(&self) -> usize {
        self.budget.pool_quota(Pool::Query).min(self.budget.limit())
    }

    /// Bytes this request holds in the pool.
    #[cfg(test)]
    pub fn held(&self) -> usize {
        self.state.lock().map(|g| g.0).unwrap_or(0)
    }
}

impl Drop for QueryMem {
    fn drop(&mut self) {
        let held = self.state.get_mut().map(|g| g.0).unwrap_or_else(|p| p.into_inner().0);
        if held > 0 {
            self.budget.release(Pool::Query, held);
        }
    }
}

/// The memory of a bitmap as the accounting counts it.
pub fn bitmap_bytes(b: &roaring::RoaringBitmap) -> usize {
    b.serialized_size()
}

/// A size as Elasticsearch prints one (`ByteSizeValue`): `512b`, `1.5kb`, `2gb`.
fn size_text(bytes: usize) -> String {
    const UNITS: [&str; 6] = ["b", "kb", "mb", "gb", "tb", "pb"];
    let mut v = bytes as f64;
    let mut u = 0;
    while v >= 1024.0 && u + 1 < UNITS.len() {
        v /= 1024.0;
        u += 1;
    }
    // (one decimal, cut, not rounded, and no `.0`: `Strings.format1Decimals`)
    let s = format!("{:.1}", (v * 10.0).floor() / 10.0);
    format!("{}{}", s.strip_suffix(".0").unwrap_or(&s), UNITS[u])
}

/// Elasticsearch's error of the request circuit breaker: `wanted` bytes would be in use, over `limit`.
pub fn breaker_error(what: &str, wanted: usize, limit: usize) -> EsError {
    tripped("request", what, wanted, limit)
}

/// The same of its parent circuit breaker, which looks at the memory really in use (see `memgov`).
pub fn parent_error(what: &str, wanted: usize, limit: usize) -> EsError {
    tripped("parent", what, wanted, limit)
}

fn tripped(breaker: &str, what: &str, wanted: usize, limit: usize) -> EsError {
    let mut e = EsError::new(
        429,
        "circuit_breaking_exception",
        format!(
            "[{breaker}] Data too large, data for [{what}] would be [{wanted}/{}], which is larger than the limit of [{limit}/{}]",
            size_text(wanted),
            size_text(limit)
        ),
    );
    e.extra = vec![
        ("bytes_wanted".into(), json!(wanted)),
        ("bytes_limit".into(), json!(limit)),
        ("durability".into(), json!("TRANSIENT")),
    ];
    e
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_print_as_elasticsearch_prints_them() {
        assert_eq!(size_text(0), "0b");
        assert_eq!(size_text(1023), "1023b");
        assert_eq!(size_text(1024), "1kb");
        assert_eq!(size_text(1536), "1.5kb");
        assert_eq!(size_text(1717986918), "1.5gb");
        assert_eq!(size_text(4 << 30), "4gb");
    }

    #[test]
    fn reservations_are_held_until_the_request_ends() {
        let b = MemoryBudget::new(10 << 20, 1 << 20, 1 << 20, 1 << 20);
        let m = QueryMem::new(b.clone());
        // small amounts are collected
        m.reserve(1000, "x").unwrap();
        assert_eq!(b.pool_used(Pool::Query), 0);
        m.reserve(100_000, "x").unwrap();
        assert_eq!(b.pool_used(Pool::Query), 101_000);
        assert_eq!(m.held(), 101_000);
        let other = QueryMem::new(b.clone());
        other.reserve(500_000, "y").unwrap();
        assert_eq!(b.pool_used(Pool::Query), 601_000);
        // over the quota: an error, and nothing more is held
        let e = m.reserve(600_000, "<match_bitmap>").unwrap_err();
        assert_eq!(b.pool_used(Pool::Query), 601_000);
        assert_eq!((e.status, e.typ.as_str()), (429, "circuit_breaking_exception"));
        // the request goes on with less
        m.reserve(200_000, "x").unwrap();
        assert_eq!(b.pool_used(Pool::Query), 801_000);
        drop(m);
        assert_eq!(b.pool_used(Pool::Query), 500_000);
        drop(other);
        assert_eq!((b.pool_used(Pool::Query), b.used()), (0, 0));
    }

    /// The requests have room among themselves, and the whole server has none: the error has the numbers of that.
    #[test]
    fn an_error_for_want_of_any_memory_names_that_limit() {
        let b = MemoryBudget::new(2 << 20, 1 << 20, 1 << 20, 1 << 20);
        b.try_reserve(Pool::Cache, 1 << 20).unwrap();
        b.try_reserve(Pool::Ingest, 1 << 20).unwrap();
        let e = QueryMem::new(b).reserve(1 << 19, "x").unwrap_err();
        let (wanted, limit) = (
            e.to_json()["error"]["bytes_wanted"].clone(),
            e.to_json()["error"]["bytes_limit"].clone(),
        );
        assert!(wanted.as_u64() > limit.as_u64(), "{wanted} {limit}");
    }

    #[test]
    fn the_error_is_shaped_as_the_request_breaker_of_elasticsearch() {
        let b = MemoryBudget::new(10 << 20, 1 << 20, 1 << 20, 1 << 20);
        let m = QueryMem::new(b);
        m.reserve(524_288, "x").unwrap();
        let e = m.reserve(1 << 20, "<match_bitmap>").unwrap_err();
        assert_eq!(
            e.to_json(),
            json!({
                "error": {
                    "root_cause": [{
                        "type": "circuit_breaking_exception",
                        "reason": "[request] Data too large, data for [<match_bitmap>] would be [1572864/1.5mb], which is larger than the limit of [1048576/1mb]",
                        "bytes_wanted": 1572864,
                        "bytes_limit": 1048576,
                        "durability": "TRANSIENT"
                    }],
                    "type": "circuit_breaking_exception",
                    "reason": "[request] Data too large, data for [<match_bitmap>] would be [1572864/1.5mb], which is larger than the limit of [1048576/1mb]",
                    "bytes_wanted": 1572864,
                    "bytes_limit": 1048576,
                    "durability": "TRANSIENT"
                },
                "status": 429
            })
        );
    }

    #[test]
    fn the_whole_memory_limit_bounds_the_pool() {
        let b = MemoryBudget::new(1 << 20, 1 << 20, 8 << 20, 1 << 20);
        let m = QueryMem::new(b);
        let e = m.reserve(2 << 20, "x").unwrap_err();
        assert!(e.reason.ends_with("the limit of [1048576/1mb]"), "{}", e.reason);
    }
}
