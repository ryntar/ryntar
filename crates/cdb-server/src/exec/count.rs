//! Totals (plan task 3.5).
//!
//! `track_total_hits` is a limit: `true` counts exactly, a number `n` needs the count only up to `n + 1` (the
//! response says `value: n, relation: gte` above it), `false` needs none. A segment's count is free when one
//! clause has an exact estimate (`match_all`, a single term, a single-valued range): the estimate minus the
//! deleted rows the clause matches. Otherwise the matches are counted window by window ([`super::window`]),
//! stopping as soon as the limit is passed. Shard totals are summed with the same cap by the caller
//! (`search_with`: a sum above the limit reports the limit with `gte`).

use super::clause::Clause;
use super::window::{Count, Matches};
use crate::error::EsResult;
use crate::index::SegState;

/// Whether a count is exact or a lower bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Relation {
    Eq,
    Gte,
}

/// The live matches of the conjunction `cs` in the segment: `(n, Eq)` with `n` exact when `n <= limit` (or
/// without a limit), else `(limit, Gte)`.
pub fn total(cs: Vec<&dyn Clause>, st: &SegState, limit: Option<u64>) -> EsResult<(u64, Relation)> {
    let m = Matches::new(cs, st)?;
    let s = m.scan(
        0,
        0,
        match limit {
            None => Count::Exact,
            Some(l) => Count::Upto(l),
        },
    )?;
    Ok(match limit {
        Some(l) if s.counted > l => (l, Relation::Gte),
        _ => (s.counted, Relation::Eq),
    })
}

/// The ES shape of a total under `track_total_hits` = `limit`: `min(total, limit)`, `gte` above it.
pub fn capped(total: u64, limit: u64) -> (u64, Relation) {
    if total > limit {
        (limit, Relation::Gte)
    } else {
        (total, Relation::Eq)
    }
}
