//! Query executor (plan stage 3).
//!
//! The legacy path (`ShardCtx::eval` and `Res`) stays reachable behind `RYNTAR_LEGACY_EXEC=1` until it is
//! removed, and the oracle tests (`oracle.rs`) run every request both ways.
//!
//! # Clauses (tasks 3.1–3.3)
//!
//! [`compile`] turns a parsed query (`Q`) into a [`Clause`] for one segment (`SegState`). Every query compiles:
//! `match_all`, `match_none`, `term`/`terms`/`range` over keyword, ip, version, numeric, date and boolean
//! fields, `exists`, `ids` (and `_id` term/terms/match/exists), `constant_score`, `bool` and `_name` wrappers
//! are native; everything else is a `LegacyClause` that runs `ctx.eval` once and serves its result. The contract
//! of a clause (one row set `M` behind `bitmap`, `verifier`, `est`, `as_key_range`; deleted rows unspecified in
//! `M`) is in `clause.rs`.
//!
//! How a caller (window execution, totals, segments in parallel, switch-over: tasks 3.4–3.7) gets:
//! - **the full match bitmap of a segment, deletes subtracted**: `live_matches(&*clause, st, None)`;
//! - **a windowed bitmap**: `live_matches(&*clause, st, Some(&Within::Rows(a..b)))` (the clause reads only the
//!   column blocks of the window; rare terms are materialized once inside the clause and sliced);
//! - **the matches among candidates**: `clause.bitmap(Some(&Within::Set(&cands)))`, then subtract deletes;
//! - **a count**: `clause.est()` is an upper bound of `|M|` and exact when `est().exact`; with deletes the exact
//!   live count is `est.rows − |{d ∈ deletes : verifier(d)}|` (`exact_live_count`), otherwise count a bitmap;
//! - **a per-row test**: `clause.verifier()` (`None` only for a `bool` over a clause without one; every current
//!   leaf has one); it does not look at deletes;
//! - **scores**: `const_score()` is the legacy score of every match when constant (bit-exact), `Some(0.0)`
//!   when compiled without scores needed; `None` means per-row scores, which until stage 6 come from
//!   `ctx.eval`;
//! - **a key range** for index-order sorts and histograms: `as_key_range()`.
//!
//! Compile the query once per segment and request; the clause owns what it reads (segment, columns, value
//! index), borrows nothing from the context, and is `Send + Sync`.

// Nothing calls the executor in production code yet (stage 3.7 does).
#![allow(dead_code)]

mod clause;
mod conj;
mod leaf_basic;
mod leaf_col;
mod leaf_exists;
#[cfg(test)]
mod bench;
#[cfg(test)]
mod difftest;

#[allow(unused_imports)]
pub use clause::{compile, Clause, Est, KeyRange, Scorer, Verifier, Within};

use crate::error::EsResult;
use crate::index::SegState;
use roaring::RoaringBitmap;

/// The live matches of a clause (inside `within`): its rows with the segment's deletes subtracted last
/// (by lookup for a small result, by bitmap difference otherwise).
pub fn live_matches(c: &dyn Clause, st: &SegState, within: Option<&Within>) -> EsResult<RoaringBitmap> {
    let mut b = c.bitmap(within)?;
    if let Some(d) = &st.deletes {
        if b.len().saturating_mul(16) < d.len() {
            b = RoaringBitmap::from_sorted_iter(b.iter().filter(|r| !d.contains(*r))).unwrap_or_default();
        } else {
            b -= &**d;
        }
    }
    Ok(b)
}

/// The exact number of live matches when the clause's estimate is exact: the estimate minus the deleted rows
/// the clause matches (`None`: the estimate is not exact, count a bitmap instead).
pub fn exact_live_count(c: &dyn Clause, st: &SegState) -> EsResult<Option<u64>> {
    let e = c.est();
    if !e.exact {
        return Ok(None);
    }
    let Some(d) = st.deletes.as_ref().filter(|d| !d.is_empty()) else {
        return Ok(Some(e.rows));
    };
    let dead = match c.verifier() {
        Some(mut v) if d.len() < e.rows => {
            let mut n = 0;
            for r in d.iter() {
                if v.matches(r)? {
                    n += 1;
                }
            }
            n
        }
        _ => c.bitmap(Some(&Within::Set(d)))?.len(),
    };
    Ok(Some(e.rows - dead))
}

use std::sync::OnceLock;

/// Whether the legacy executor is selected: env `RYNTAR_LEGACY_EXEC` set to `1` or `true`, read once.
/// Tests may override it for the current thread with [`with_legacy`].
pub fn legacy_enabled() -> bool {
    #[cfg(test)]
    if let Some(v) = OVERRIDE.with(|o| o.get()) {
        return v;
    }
    static ENV: OnceLock<bool> = OnceLock::new();
    *ENV.get_or_init(|| {
        std::env::var("RYNTAR_LEGACY_EXEC")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true"))
            .unwrap_or(false)
    })
}

#[cfg(test)]
thread_local! {
    static OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Runs `f` with [`legacy_enabled`] forced to `legacy` on this thread (the previous override is restored after,
/// also on panic). Lets one test process run the same request through both executors without touching the env.
#[cfg(test)]
pub fn with_legacy<R>(legacy: bool, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<bool>);
    impl Drop for Restore {
        fn drop(&mut self) {
            OVERRIDE.with(|o| o.set(self.0));
        }
    }
    let _restore = Restore(OVERRIDE.with(|o| o.replace(Some(legacy))));
    f()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn override_wins_and_is_restored() {
        let base = legacy_enabled();
        assert!(with_legacy(true, legacy_enabled));
        assert!(!with_legacy(false, legacy_enabled));
        assert!(with_legacy(true, || with_legacy(false, || !legacy_enabled()) && legacy_enabled()));
        assert_eq!(legacy_enabled(), base);
    }
}
