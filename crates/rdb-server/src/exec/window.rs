//! Row-window execution (plan task 3.4).
//!
//! A request whose hits come in row order (`_doc` order, or one score shared by every match) and that has no
//! aggregation needs, per segment, only the first rows at or after a start row and a count that may stop at a
//! limit. [`Matches`] gives the live matches of a conjunction of clauses (the query and the `post_filter`)
//! window by window, in row order: each window of [`WINDOW`] rows (one Roaring container) asks every clause for
//! its matches inside the window only (the lead inside the window, the others inside the lead's rows), so a scan
//! that stops early has read only the columns of the windows it visited. A lead clause with fewer than
//! `rows / 64` matches is materialized once and sliced instead, from the second window asked on (a scan that
//! needs one window, or a count the estimate gives, does not read the whole segment).

use super::clause::{Clause, Within};
use super::{exact_live_count, live_matches};
use crate::error::EsResult;
use crate::index::SegState;
use roaring::RoaringBitmap;

/// Rows per window: one Roaring container.
pub const WINDOW: u32 = 1 << 16;

/// Rows of the first part of a window that a scan for a few rows reads first ([`Matches::first_part`]) (tests:
/// a few, so that the small segments of the differential tests take the path).
const PART: u32 = if cfg!(test) { 8 } else { 4096 };

/// What a scan counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Count {
    /// nothing (`track_total_hits: false`, or the limit is already passed)
    Skip,
    /// until the count exceeds this many (then the scan stops counting)
    Upto(u64),
    /// all live matches
    Exact,
}

/// The matches the shards of one request (those run by this process) have counted so far, shared while they run.
/// A shard stops counting once this count, which includes its own, passes `track_total_hits`: the response
/// then reads "at least `track_total_hits`" whatever the shards still uncounted hold, as when each shard counts
/// up to the limit on its own. Every count a shard adds here it also reports in its own total, so the sum of
/// the shards' totals is above the limit whenever a shard stopped for it. Not used where a shard's total
/// outlives the request (the shard request cache): there a shard counts on its own.
pub type SharedTotal = rdb_common::sync::Arc<std::sync::atomic::AtomicU64>;

thread_local! {
    static TOTAL: std::cell::RefCell<Option<SharedTotal>> = const { std::cell::RefCell::new(None) };
}

/// Runs `f` (a shard's query phase) with the request's shared count visible to it.
pub fn with_total<R>(t: Option<SharedTotal>, f: impl FnOnce() -> R) -> R {
    /// (puts the thread's previous count back also when `f` panics: the count of a dead request must not stop
    /// a later one that runs on this thread)
    struct Back(Option<SharedTotal>);
    impl Drop for Back {
        fn drop(&mut self) {
            TOTAL.with(|x| *x.borrow_mut() = self.0.take());
        }
    }
    let _back = Back(TOTAL.with(|x| x.replace(t)));
    f()
}

/// The shared count of the request whose shard runs on this thread.
pub fn current_total() -> Option<SharedTotal> {
    TOTAL.with(|x| x.borrow().clone())
}

/// The count that decides whether a shard still counts: the request's shared count (it includes the shard's
/// own `own`), else the shard's own.
#[inline]
pub fn seen(shared: Option<&SharedTotal>, own: u64) -> u64 {
    shared.map_or(own, |s| s.load(std::sync::atomic::Ordering::Relaxed).max(own))
}

/// Adds `n` matches a shard counted to the shared count.
#[inline]
pub fn add_seen(shared: Option<&SharedTotal>, n: u64) {
    if let Some(s) = shared {
        if n > 0 {
            s.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// What a segment's count needs once `seen` matches are counted ([`seen`]), under `track_total_hits` `track`.
#[inline]
pub fn count_for(track: Option<u64>, seen: u64) -> Count {
    match track {
        None => Count::Skip,
        Some(u64::MAX) => Count::Exact,
        Some(l) if seen <= l => Count::Upto(l - seen),
        Some(_) => Count::Skip,
    }
}

/// Result of [`Matches::scan`].
#[derive(Debug, Default)]
pub struct Scan {
    /// the first live matches at or after the start row, in row order
    pub rows: Vec<u32>,
    /// live matches counted (all of them, or more than the `Upto` limit when `over`)
    pub counted: u64,
    /// the count stopped above its limit
    pub over: bool,
    /// a live match was seen (anywhere in the segment)
    pub any: bool,
}

/// The live matches of a conjunction of clauses over one segment (see the module documentation).
pub struct Matches<'a> {
    /// ascending by estimate: the first one leads
    cs: Vec<&'a dyn Clause>,
    st: &'a SegState,
    /// the lead is small enough to be materialized
    small: bool,
    /// all live matches, once materialized
    all: std::cell::OnceCell<RoaringBitmap>,
    /// windows computed on their own before the materialization
    windows: std::cell::Cell<u32>,
}

impl<'a> Matches<'a> {
    /// `cs`: at least one clause.
    pub fn new(mut cs: Vec<&'a dyn Clause>, st: &'a SegState) -> EsResult<Matches<'a>> {
        cs.sort_by_key(|c| c.est().rows);
        let rows = st.seg.rows as u64;
        let small = cs.first().is_none_or(|c| c.est().rows < rows / 64);
        Ok(Matches {
            cs,
            st,
            small,
            all: std::cell::OnceCell::new(),
            windows: std::cell::Cell::new(0),
        })
    }

    /// All live matches, materialized on first use (of a small lead, or for a count that needs them all).
    fn materialized(&self) -> EsResult<&RoaringBitmap> {
        if let Some(a) = self.all.get() {
            return Ok(a);
        }
        let a = self.compute(None)?;
        Ok(self.all.get_or_init(|| a))
    }

    fn compute(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        let Some((lead, rest)) = self.cs.split_first() else {
            return Ok(RoaringBitmap::new());
        };
        let mut b = live_matches(*lead, self.st, within)?;
        for c in rest {
            if b.is_empty() {
                break;
            }
            crate::util::in_time();
            b = c.bitmap(Some(&Within::Set(&b)))?;
        }
        Ok(b)
    }

    /// Live matches in the rows `w`.
    pub fn window(&self, w: std::ops::Range<u32>) -> EsResult<RoaringBitmap> {
        if self.small && (self.all.get().is_some() || self.windows.get() >= 1) {
            let a = self.materialized()?;
            let mut b = RoaringBitmap::new();
            b.insert_range(w);
            b &= a;
            return Ok(b);
        }
        self.windows.set(self.windows.get() + 1);
        self.compute(Some(&Within::Rows(w)))
    }

    /// All live matches.
    pub fn all(&self) -> EsResult<RoaringBitmap> {
        if self.small || self.all.get().is_some() {
            return Ok(self.materialized()?.clone());
        }
        self.compute(None)
    }

    /// The exact number of live matches when it costs no bitmap: one clause with an exact estimate (minus the
    /// deleted rows it matches), or the materialized matches.
    pub fn free_count(&self) -> EsResult<Option<u64>> {
        if let Some(a) = self.all.get() {
            return Ok(Some(a.len()));
        }
        let exact = match self.cs[..] {
            [c] => exact_live_count(c, self.st)?,
            _ => None,
        };
        match exact {
            None if self.small => Ok(Some(self.materialized()?.len())),
            n => Ok(n),
        }
    }

    /// Whether the segment has a live match.
    pub fn any(&self) -> EsResult<bool> {
        if let Some(n) = self.free_count()? {
            return Ok(n > 0);
        }
        let rows = self.st.seg.rows;
        let mut a = 0;
        while a < rows {
            let b = a.saturating_add(WINDOW).min(rows);
            if !self.window(a..b)?.is_empty() {
                return Ok(true);
            }
            a = b;
        }
        Ok(false)
    }

    /// Rows of a first part of a window expected to hold `need` matches four times over, by the lead's estimate
    /// (a multiple of [`PART`]); `None`: about the whole window.
    fn first_part(&self, need: usize) -> Option<u32> {
        let rows = self.st.seg.rows as u64;
        let est = self.cs.first()?.est().rows.min(rows);
        if need == 0 || est == 0 {
            return None;
        }
        let want = (need as u64 * 4).saturating_mul(rows) / est;
        let part = want.div_ceil(PART as u64).max(1) * PART as u64;
        (part <= WINDOW as u64 / 4).then_some(part as u32)
    }

    /// The first `need` live matches at or after `from_row` and the count `count` asks for, visiting windows
    /// in row order and stopping as soon as both are known.
    pub fn scan(&self, from_row: u32, need: usize, count: Count) -> EsResult<Scan> {
        let rows = self.st.seg.rows;
        let mut out = Scan::default();
        // materialized matches: rows and count straight from them, no window is visited (a segment with few
        // or no matches would otherwise walk all its windows for rows it does not have)
        if let Some(a) = self.all.get() {
            let n = a.len();
            out.any = n > 0;
            if count != Count::Skip {
                out.counted = n;
                if let Count::Upto(l) = count {
                    out.over = n > l;
                }
            }
            if need > 0 {
                out.rows.extend(a.range(from_row..).take(need));
            }
            return Ok(out);
        }
        let mut counting = count;
        if need == 0 && (count == Count::Exact || count != Count::Skip && self.small) {
            if let [c] = self.cs[..] {
                // (nobody asked for the rows: they are not gathered, be they ever so few)
                let n = match exact_live_count(c, self.st)? {
                    None => c.count(self.st.deletes.as_deref())?,
                    n => n,
                };
                if let Some(n) = n {
                    out.counted = n;
                    out.any = n > 0;
                    out.over = matches!(count, Count::Upto(l) if n > l);
                    return Ok(out);
                }
            }
        }
        if counting != Count::Skip {
            if let Some(n) = self.free_count()? {
                out.counted = n;
                out.any = n > 0;
                if let Count::Upto(l) = counting {
                    out.over = n > l;
                }
                counting = Count::Skip;
            }
        }
        // a limit the estimate does not reach: every match will be counted, so they are found at once (a scan by
        // windows would read whole column blocks of every window for the few rows of the lead in it)
        if let (Count::Upto(l), Some(lead)) = (counting, self.cs.first()) {
            if lead.est().rows <= l {
                self.materialized()?;
                return self.scan(from_row, need, count);
            }
        }
        // a count that stops at its limit: a lower bound above the limit settles it without a window (a dense
        // geo region, whose uncertain border points leave its estimate inexact)
        if let (Count::Upto(l), [c]) = (counting, &self.cs[..]) {
            let dead = self.st.deletes.as_ref().map_or(0, |d| d.len());
            let lb = c.min_rows().saturating_sub(dead);
            if lb > l {
                out.counted = lb;
                out.over = true;
                out.any = true;
                counting = Count::Skip;
            }
        }
        if counting == Count::Exact && need == 0 {
            let n = self.all()?.len();
            out.counted = n;
            out.any = n > 0;
            return Ok(out);
        }
        // without a count to take, the windows before the start row are not read
        let mut a = if counting == Count::Skip {
            from_row - from_row % WINDOW
        } else {
            0
        };
        while a < rows {
            let b = a.saturating_add(WINDOW).min(rows);
            let want = out.rows.len() < need && b > from_row;
            if counting == Count::Skip && !want {
                break;
            }
            // the first rows wanted, nothing to count, a dense lead: a part of the window that likely holds them
            // is read first (the rest only when it falls short)
            if counting == Count::Skip && want && !self.small && out.rows.is_empty() {
                let start = from_row.max(a);
                if let Some(part) = self.first_part(need) {
                    let e = start.saturating_add(part);
                    if e < b {
                        let w = self.window(start..e)?;
                        out.any |= !w.is_empty();
                        out.rows.extend(w.iter().take(need));
                        if out.rows.len() >= need {
                            break;
                        }
                        let w = self.window(e..b)?;
                        out.any |= !w.is_empty();
                        let left = need - out.rows.len();
                        out.rows.extend(w.iter().take(left));
                        a = b;
                        continue;
                    }
                }
            }
            let w = self.window(a..b)?;
            out.any |= !w.is_empty();
            if counting != Count::Skip {
                out.counted += w.len();
                if let Count::Upto(l) = counting {
                    if out.counted > l {
                        out.over = true;
                        counting = Count::Skip;
                    }
                }
            }
            if want {
                let left = need - out.rows.len();
                out.rows.extend(w.range(from_row.max(a)..).take(left));
            }
            a = b;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod shared_total_tests {
    use super::*;

    #[test]
    fn a_panic_leaves_no_count_on_the_thread() {
        let t: SharedTotal = rdb_common::sync::Arc::new(std::sync::atomic::AtomicU64::new(7));
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_total(Some(t), || -> () { panic!("a shard that fails") })
        }));
        assert!(r.is_err());
        assert!(current_total().is_none());
    }
}
