//! Top-k collectors (plan tasks 4.2, 4.3, 4.5).
//!
//! Hits sorted by keys come from one of two strategies per segment, both exact (the same hits, in the same order,
//! as the legacy ranking: keys by `search::cmp_keys`, then shard, then doc):
//!
//! - **Index-order walk** ([`SegRank::walk`]): the first sort key is a column with a value index; its groups
//!   are walked in sort order from the best key (or from `search_after` / a scroll cursor: `VxCursor::seek`), the
//!   rows of a group in row order (the tie order), each kept when it is live and passes the filter (the clauses'
//!   verifiers, or their bitmap when one has no verifier). A single-key sort stops after `k` rows of the
//!   segment; with further keys, the group in which the `k`-th row falls is read whole and ordered by the further
//!   keys. The walk also stops at the first group whose key is strictly worse than the bound (below). Rows
//!   without a value form one more group at the rank of the `missing` key, merged with the group of equal rank;
//!   a row of a multi-valued column is taken only in the group of its own key. A `range` query on the sort column (`Clause::as_key_range`) becomes the walk's
//!   bounds, and what other clauses say of its keys alone ([`Clause::key_tests`]) passes over whole groups: the
//!   rows of a value that a `must_not` names are not looked at one by one. A walk that visits more than
//!   `2m + 4096` entries (`m` the filter's estimate: the filter and the sort order are correlated badly) is
//!   abandoned for the other strategy.
//! - **Filter-first** ([`SegRank::select_filtered`]): the matches are materialized; the column's blocks are
//!   read best first by their statistics (block min/max, NaN and null flags: no per-column structure is
//!   built) and skipped once they cannot hold a row better than the `k`-th held one; a heap-like selection
//!   of `k` by (rank, row), further keys read only for ties of the first key.
//!
//! The walk is chosen when the first key has a value index and `k * n / m < m` (`n` rows, `m` the estimated
//! matches): the rows walked until `k` matches, `k * n / m` for a filter independent of the key, cost less than
//! materializing the `m` matches.
//!
//! **Shared bound and segment order** ([`sorted_shard`]): the segments of a shard are ranked by the best key
//! they can hold (`ColKey::best`: the value index's min/max, or the blocks' statistics, and the missing key);
//! the best runs first and sets the bound (the first key of the `k`-th best candidate so far), every later
//! segment whose best key is strictly worse than the bound is skipped without compiling its query (unless the
//! total still needs its count), and walks stop at the bound. The shards of a request share their bounds
//! ([`SharedBound`]). Pruning is strict: a key equal to the bound can still win on (shard, doc).
//!
//! **Scores** (4.5): a constant-score query is ranked in row order by the window executor (`window.rs`). A
//! sort by `_score` first over per-row scores stays with the legacy ranking until stage 6: the scores come
//! dense from the legacy evaluator, and its single pass over them was faster than a selection over the match
//! bitmap (about +20 ms per request over 11.4M geonames matches). A field sort that also tracks scores is
//! ranked here, reading the scores of matched rows only.

use super::super::search::{cmp_keys, trim, Cand, Cursor, SearchReq, SortSpec, SK};
use super::clause::{Clause, KeyTest, Verifier};
use super::leaf_col::in_ivs;
use super::sortkey::{after_for, ColKey, KeyIx, RowKeys, StartAt};
use super::window::{Count, Matches};
use crate::col::ColCursor;
use crate::error::EsResult;
use crate::index::SegState;
use crate::query::ShardCtx;
use crate::search::ColKind;
use rdb_common::sync::{Arc, Mutex};
use roaring::RoaringBitmap;
use std::cmp::Ordering;

/// How often each path ran (tests: the oracle prints them to show what it covered).
#[cfg(test)]
pub(crate) mod cov {
    use std::sync::atomic::{AtomicU64, Ordering};
    pub static SORTED_SHARDS: AtomicU64 = AtomicU64::new(0);
    pub static SORTED_FALLBACK: AtomicU64 = AtomicU64::new(0);
    pub static WALKS: AtomicU64 = AtomicU64::new(0);
    pub static WALKS_ABANDONED: AtomicU64 = AtomicU64::new(0);
    pub static RANGE_WALKS: AtomicU64 = AtomicU64::new(0);
    pub static GROUPS_PASSED: AtomicU64 = AtomicU64::new(0);
    pub static FILTER_FIRST: AtomicU64 = AtomicU64::new(0);
    pub static MATCHED_FIRST: AtomicU64 = AtomicU64::new(0);
    pub static SKIPPED_SEGS: AtomicU64 = AtomicU64::new(0);
    pub static LOOP_NATIVE: AtomicU64 = AtomicU64::new(0);
    pub static LOOP_LEGACY: AtomicU64 = AtomicU64::new(0);
    pub static NESTED_CLAUSES: AtomicU64 = AtomicU64::new(0);
    pub static NESTED_SORTED: AtomicU64 = AtomicU64::new(0);
    pub static INNER_CLAUSES: AtomicU64 = AtomicU64::new(0);
    std::thread_local! {
        /// the groups of a value index a walk of this thread came to
        pub static GROUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        /// the most rows of several keys held after they were sorted out
        pub static HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    pub fn bump(c: &AtomicU64) {
        c.fetch_add(1, Ordering::Relaxed);
    }
    pub fn report() -> String {
        let g = |c: &AtomicU64| c.load(Ordering::Relaxed);
        format!(
            "top-k: {} sorted shards ({} left to the shard loop), {} walks ({} with range bounds, {} abandoned), \
             {} filter-first segments ({} segments matched for their count first), {} segments skipped by the bound; shard loop: {} segments native, {} legacy; \
             nested: {} native clauses, {} shards sorted by a nested key, {} inner_hits on clauses",
            g(&SORTED_SHARDS),
            g(&SORTED_FALLBACK),
            g(&WALKS),
            g(&RANGE_WALKS),
            g(&WALKS_ABANDONED),
            g(&FILTER_FIRST),
            g(&MATCHED_FIRST),
            g(&SKIPPED_SEGS),
            g(&LOOP_NATIVE),
            g(&LOOP_LEGACY),
            g(&NESTED_CLAUSES),
            g(&NESTED_SORTED),
            g(&INNER_CLAUSES)
        )
    }
}

macro_rules! bump {
    ($c:ident) => {
        #[cfg(test)]
        cov::bump(&cov::$c);
    };
}

/// The best `k`-th first key any shard of a request has found so far (see the module documentation).
#[derive(Default)]
pub struct SharedBound {
    /// the key, and the shard it is from
    first: Mutex<Option<(SK, usize)>>,
}

impl SharedBound {
    fn get(&self) -> Option<SK> {
        self.first.lock().ok().and_then(|g| g.as_ref().map(|b| b.0.clone()))
    }

    /// The shard whose candidates the bound counts on.
    pub fn shard(&self) -> Option<usize> {
        self.first.lock().ok().and_then(|g| g.as_ref().map(|b| b.1))
    }

    /// Offers the first key of a shard's `k`-th candidate.
    fn offer(&self, spec: &SortSpec, k: &SK, shard: usize) {
        if let Ok(mut g) = self.first.lock() {
            let better = g.as_ref().is_none_or(|b| {
                cmp_keys(
                    std::slice::from_ref(spec),
                    std::slice::from_ref(k),
                    std::slice::from_ref(&b.0),
                ) == Ordering::Less
            });
            if better {
                *g = Some((k.clone(), shard));
            }
        }
    }
}

thread_local! {
    static BOUND: std::cell::RefCell<Option<Arc<SharedBound>>> = const { std::cell::RefCell::new(None) };
}

/// Runs `f` (a shard's query phase) with the request's shared bound visible to it.
pub fn with_bound<R>(b: Option<Arc<SharedBound>>, f: impl FnOnce() -> R) -> R {
    let _back = crate::util::lend(&BOUND, b);
    f()
}

fn current_bound() -> Option<Arc<SharedBound>> {
    BOUND.with(|x| x.borrow().clone())
}

/// The better (smaller by the first sort) of two optional first keys.
fn better(spec: &SortSpec, a: Option<SK>, b: Option<SK>) -> Option<SK> {
    match (a, b) {
        (Some(a), Some(b)) => {
            let o = cmp_keys(
                std::slice::from_ref(spec),
                std::slice::from_ref(&a),
                std::slice::from_ref(&b),
            );
            Some(if o == Ordering::Greater { b } else { a })
        }
        (a, b) => a.or(b),
    }
}

/// The filter rows of a walk must pass.
pub(crate) enum Test<'c> {
    All,
    Bits(RoaringBitmap),
    Verify(Vec<Box<dyn Verifier + 'c>>),
}

impl Test<'_> {
    #[inline]
    fn ok(&mut self, row: u32) -> EsResult<bool> {
        Ok(match self {
            Test::All => true,
            Test::Bits(b) => b.contains(row),
            Test::Verify(vs) => {
                for v in vs.iter_mut() {
                    if !v.matches(row)? {
                        return Ok(false);
                    }
                }
                true
            }
        })
    }
}

/// The per-row test of a conjunction: nothing for clauses that match every row, the verifiers, or (some clause
/// has no verifier) the live matches.
fn test_of<'c>(cs: &[&'c dyn Clause], st: &SegState) -> EsResult<Test<'c>> {
    let rows = st.seg.rows as u64;
    let mut vs = Vec::new();
    for c in cs {
        let e = c.est();
        if e.exact && e.rows >= rows {
            continue;
        }
        match c.verifier() {
            Some(v) => vs.push(v),
            None => return Ok(Test::Bits(Matches::new(cs.to_vec(), st)?.all()?)),
        }
    }
    Ok(if vs.is_empty() { Test::All } else { Test::Verify(vs) })
}

/// What the current class of a walk says.
enum Flow {
    More,
    Done,
    Abandon,
}

/// State of a walk.
struct Walk {
    out: Vec<u32>,
    /// rows of the current group, kept for the order by the further keys (several sort keys)
    tied: Vec<u32>,
    need: usize,
    single: bool,
    visited: u64,
    budget: u64,
    /// the current group's rank is a start's rank (rows need the full comparison)
    eq: bool,
    /// a multi-valued column: rows are taken only in the group of their own key
    check_multi: bool,
}

/// Ranking of one segment's rows by the request's sort.
pub(crate) struct SegRank<'a> {
    specs: &'a [SortSpec],
    keys: RowKeys<'a>,
    st: &'a SegState,
    shard_idx: usize,
    /// (first-key rank, start): rows must come after every start
    starts: Vec<(u64, StartAt<'a>)>,
    /// rows whose first-key rank is above it cannot be hits
    bound: Option<u64>,
}

/// Rows whose further sort keys are held at once ([`Walk`] ties and those of a selection).
const TIED_AT_ONCE: usize = if cfg!(test) { 32 } else { 1 << 16 };

impl<'a> SegRank<'a> {
    /// `None`: a start whose first key the ranks cannot express (the caller ranks the legacy way).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        specs: &'a [SortSpec],
        ixs: &'a [KeyIx],
        st: &'a SegState,
        shard_idx: usize,
        doc_base: i64,
        scores: Option<&'a [f32]>,
        after: Option<&[SK]>,
        cursor: Option<&'a Cursor>,
        bound: Option<&SK>,
    ) -> EsResult<Option<SegRank<'a>>> {
        let keys = RowKeys::new(ixs, specs, shard_idx, doc_base, scores);
        let mut starts = Vec::new();
        let rank_of = |k: &SK| -> EsResult<Option<u64>> {
            Ok(match &ixs[0] {
                KeyIx::Col(c) => c.rank_sk(k)?,
                _ => None,
            })
        };
        if let Some(a) = after {
            let a = after_for(specs, a, ixs)?;
            let Some(r) = rank_of(&a[0])? else { return Ok(None) };
            starts.push((r, StartAt::After(a)));
        }
        if let Some(c) = cursor {
            let Some(r) = rank_of(&c.keys[0])? else { return Ok(None) };
            starts.push((r, StartAt::Cursor(c)));
        }
        let bound = match bound {
            Some(b) => rank_of(b)?,
            None => None,
        };
        Ok(Some(SegRank {
            specs,
            keys,
            st,
            shard_idx,
            starts,
            bound,
        }))
    }

    fn floor(&self) -> Option<u64> {
        self.starts.iter().map(|s| s.0).max()
    }

    /// The last row before the place where the scroll goes on, among those whose only key ranks `r` (`u32::MAX`: all of
    /// them are before it; `None`: none is, or it is no matter of rows). Equal keys go by shard and document.
    fn behind(&self, r: u64) -> Option<u32> {
        if self.specs.len() > 1 {
            return None;
        }
        let of = |(s, at): &(u64, StartAt<'_>)| match at {
            StartAt::Cursor(c) if *s == r => match self.shard_idx.cmp(&c.shard_idx) {
                Ordering::Less => Some(u32::MAX),
                Ordering::Greater => None,
                Ordering::Equal => {
                    let row = c.doc - self.keys.doc(0);
                    (row >= 0).then(|| u32::try_from(row).unwrap_or(u32::MAX))
                }
            },
            _ => None,
        };
        self.starts.iter().filter_map(of).max()
    }

    /// Whether a row of first-key rank `r` comes after every start.
    fn passes(&mut self, r: u64, row: u32) -> EsResult<bool> {
        let SegRank {
            specs,
            keys,
            starts,
            shard_idx,
            ..
        } = self;
        for (s, at) in starts.iter() {
            if r < *s {
                return Ok(false);
            }
            if r > *s {
                continue;
            }
            let ok = match at {
                // one key: a row equal to the `search_after` value is not after it
                StartAt::After(_) if specs.len() == 1 => false,
                StartAt::After(a) => {
                    let k = keys.keys_from(0, row)?;
                    cmp_keys(specs, &k, a) == Ordering::Greater
                }
                StartAt::Cursor(c) => {
                    let k = keys.keys_from(0, row)?;
                    c.admits(specs, &k, *shard_idx, keys.doc(row))
                }
            };
            if !ok {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The candidates of `rows` (keys, score, doc).
    pub(crate) fn cands(&mut self, rows: &[u32], si: usize, out: &mut Vec<Cand>) -> EsResult<()> {
        for &row in rows {
            crate::util::paced(self.specs.len());
            out.push(Cand {
                keys: self.keys.keys_from(0, row)?,
                shard_idx: self.shard_idx,
                seg: si,
                row,
                score: self.keys.score(row),
                doc: self.keys.doc(row),
            });
        }
        self.keys.errors()
    }

    /// Moves those of `rows` (equal by the first key) to the front that may be among the first `keep` by the second, the
    /// column `c`, and gives their number: it is told from the ranks, without a key of any row.
    fn best_by(c: &ColKey, rows: &mut [(u64, u32)], keep: usize) -> EsResult<usize> {
        if keep == 0 {
            return Ok(0);
        }
        crate::memgov::check_room(rows.len() * 8, "<sort>")?;
        let mut cur = c.cursor();
        let mut ranks = Vec::with_capacity(rows.len());
        for x in rows.iter() {
            crate::util::paced(1);
            ranks.push(c.rank(&mut cur, x.1)?);
        }
        let most = *ranks.clone().select_nth_unstable(keep - 1).1;
        let mut n = 0;
        for (i, r) in ranks.into_iter().enumerate() {
            if r <= most {
                rows.swap(n, i);
                n += 1;
            }
        }
        Ok(n)
    }

    /// `rows` (ranked `rank` by the first key, all equal there) ordered by the further keys, then row.
    /// Only the first `keep` of them are wanted: the order of the others is left open.
    fn order_ties(&mut self, rows: &mut [(u64, u32)], keep: usize) -> EsResult<()> {
        if self.specs.len() == 1 || rows.len() < 2 {
            return Ok(());
        }
        let rows = match &self.keys.ixs[1] {
            KeyIx::Col(c) if keep < rows.len() => {
                let n = Self::best_by(c, rows, keep)?;
                &mut rows[..n]
            }
            _ => rows,
        };
        // (the rows of one first key may be the whole segment: the keys of a part of them are held at a time)
        let most = keep.saturating_mul(2).max(TIED_AT_ONCE);
        let mut keyed: Vec<((u64, u32), Vec<SK>)> = Vec::with_capacity(rows.len().min(most));
        let mut out: Vec<(u64, u32)> = Vec::new();
        let rest = &self.specs[1..];
        type Keyed = ((u64, u32), Vec<SK>);
        let order = |a: &Keyed, b: &Keyed| {
            a.0 .0
                .cmp(&b.0 .0)
                .then_with(|| cmp_keys(rest, &a.1, &b.1))
                .then(a.0 .1.cmp(&b.0 .1))
        };
        for &x in rows.iter() {
            if keyed.len() >= most {
                keyed.sort_by(order);
                out.extend(keyed.drain(keep..).map(|k| k.0));
                crate::memgov::check_search("<sort>")?;
            }
            crate::util::paced(rest.len());
            keyed.push((x, self.keys.keys_from(1, x.1)?));
        }
        keyed.sort_by(order);
        keyed.extend(out.into_iter().map(|x| (x, Vec::new())));
        for (slot, (x, _)) in rows.iter_mut().zip(keyed) {
            *slot = x;
        }
        Ok(())
    }

    /// Filter-first: the best `need` rows of `docs` (live matches) in sort order.
    pub(crate) fn select_filtered(&mut self, docs: &RoaringBitmap, need: usize) -> EsResult<Vec<u32>> {
        if need == 0 || docs.is_empty() {
            return Ok(Vec::new());
        }
        let single = self.specs.len() == 1;
        let floor = self.floor();
        let rows = self.st.seg.rows;
        let ixs = self.keys.ixs;
        let col: Option<&ColKey> = match &ixs[0] {
            KeyIx::Col(c) => Some(c),
            _ => None,
        };
        // (best rank, worst rank, first row, end row) per block; one block without bounds when they are not known
        let mut blocks: Vec<(u64, u64, u32, u32)> = Vec::new();
        if let Some((c, cc)) = col.and_then(|c| c.col.as_ref().map(|cc| (c, cc))) {
            let br = cc.block_rows() as u32;
            for b in 0..cc.blocks() {
                let a = b as u32 * br;
                let z = (a + br).min(rows);
                match c.block_ranks(b) {
                    Some((best, worst)) => blocks.push((best, worst, a, z)),
                    None => {
                        blocks.clear();
                        break;
                    }
                }
            }
        }
        let decode = !blocks.is_empty();
        if !decode {
            match col {
                // no row of the segment has the column: every row ranks as missing
                Some(c) if c.col.is_none() => blocks.push((c.miss_rank, c.miss_rank, 0, rows)),
                _ => blocks.push((0, u64::MAX, 0, rows)),
            }
        }
        // (best rank, first row) order: blocks after one past the cut are past the cut too
        blocks.sort_unstable_by_key(|x| (x.0, x.2));
        let mut sel: Vec<(u64, u32)> = Vec::new();
        // single key: the `need`-th held (rank, row); several keys: (the `need`-th rank, u32::MAX), ties kept
        let mut cut: Option<(u64, u32)> = None;
        let mut next_compact = 2 * need + 64;
        let (mut ivals, mut fvals, mut codes, mut valid) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let behind = floor.and_then(|f| self.behind(f));
        for (best, worst, a, z) in blocks {
            // (a block of the cursor's key and before its document)
            if best == worst && floor == Some(best) && behind.is_some_and(|b| z - 1 <= b) {
                continue;
            }
            if self.bound.is_some_and(|b| best > b) || cut.is_some_and(|c| (best, a) > c) {
                break;
            }
            if floor.is_some_and(|f| worst < f) {
                continue;
            }
            let n_in = docs.range_cardinality(a..z);
            if n_in == 0 {
                continue;
            }
            crate::util::paced(n_in as usize);
            // the block's values decoded at once, or read row by row when few of its rows match
            let dense = decode && n_in * 16 >= (z - a) as u64;
            if dense {
                let (c, cc) = match col.and_then(|c| c.col.as_ref().map(|cc| (c, cc))) {
                    Some(x) => x,
                    None => unreachable!("blocks are decoded only for a column"),
                };
                let b = a as usize / cc.block_rows();
                match c.kind {
                    ColKind::I => cc.decode_i64(b, &mut ivals, &mut valid)?,
                    ColKind::F => cc.decode_f64(b, &mut fvals, &mut valid)?,
                    ColKind::S => cc.decode_codes(b, &mut codes, &mut valid)?,
                }
            }
            // a block of one rank, single key: its rows come in (rank, row) order, the first `need` kept are
            // better than the rest
            let constant = single && best == worst;
            let mut kept = 0usize;
            for row in docs.range(a..z) {
                if constant && kept >= need {
                    break;
                }
                let r = if constant {
                    best
                } else if dense {
                    let i = (row - a) as usize;
                    let c = col.unwrap_or_else(|| unreachable!());
                    if valid[i / 64] >> (i % 64) & 1 == 0 {
                        c.miss_rank
                    } else {
                        match c.kind {
                            ColKind::I => c.rank_i(ivals[i]),
                            ColKind::F => c.rank_f(fvals[i]),
                            ColKind::S => c.rank_code(codes[i]),
                        }
                    }
                } else {
                    self.keys.rank0(row)?
                };
                if self.bound.is_some_and(|b| r > b) || cut.is_some_and(|c| (r, row) > c) {
                    continue;
                }
                if floor.is_some_and(|f| r == f) && behind.is_some_and(|b| row <= b) {
                    continue;
                }
                if floor.is_some_and(|f| r <= f) && !self.passes(r, row)? {
                    continue;
                }
                sel.push((r, row));
                kept += 1;
            }
            if sel.len() >= need && (cut.is_none() || sel.len() >= next_compact) {
                sel.select_nth_unstable(need - 1);
                if single {
                    sel.truncate(need);
                    cut = sel.iter().max().copied();
                } else {
                    let rk = sel[need - 1].0;
                    sel.retain(|x| x.0 <= rk);
                    cut = Some((rk, u32::MAX));
                    // (the rows of one first key may be the whole segment: no more than the best of them are held)
                    if sel.len() >= need.saturating_add(TIED_AT_ONCE) {
                        sel.sort_unstable();
                        let first = sel.partition_point(|x| x.0 < rk);
                        self.order_ties(&mut sel[first..], need - first)?;
                        sel.truncate(need);
                    }
                    #[cfg(test)]
                    cov::HELD.set(cov::HELD.get().max(sel.len()));
                }
                next_compact = (2 * need + 64).max(2 * sel.len());
            }
        }
        sel.sort_unstable();
        if single {
            sel.truncate(need);
            return Ok(sel.into_iter().map(|x| x.1).collect());
        }
        if sel.len() > need {
            let rk = sel[need - 1].0;
            sel.retain(|x| x.0 <= rk);
        }
        // equal first keys go by the further keys
        let mut i = 0;
        while i < sel.len() {
            let mut j = i + 1;
            while j < sel.len() && sel[j].0 == sel[i].0 {
                j += 1;
            }
            if j - i > 1 {
                self.order_ties(&mut sel[i..j], need.saturating_sub(i))?;
            }
            i = j;
        }
        sel.truncate(need);
        Ok(sel.into_iter().map(|x| x.1).collect())
    }

    /// One row of a walk's current group of rank `r`.
    #[inline]
    fn feed(
        &mut self,
        w: &mut Walk,
        ck: &ColKey,
        kc: &mut Option<ColCursor<'_>>,
        test: &mut Test<'_>,
        r: u64,
        row: u32,
    ) -> EsResult<Flow> {
        w.visited += 1;
        if w.visited > w.budget {
            return Ok(Flow::Abandon);
        }
        if w.visited.is_multiple_of(1024) {
            crate::util::paced(1024);
        }
        if !self.st.live(row) {
            return Ok(Flow::More);
        }
        if w.check_multi && ck.rank(kc, row)? != r {
            return Ok(Flow::More);
        }
        if !test.ok(row)? {
            return Ok(Flow::More);
        }
        if w.eq && !self.passes(r, row)? {
            return Ok(Flow::More);
        }
        if w.single {
            w.out.push(row);
            if w.out.len() >= w.need {
                return Ok(Flow::Done);
            }
        } else {
            w.tied.push(row);
            let left = w.need - w.out.len();
            if w.tied.len() >= left.saturating_mul(2).saturating_add(2 * TIED_AT_ONCE) {
                let mut t: Vec<(u64, u32)> = w.tied.iter().map(|row| (r, *row)).collect();
                self.order_ties(&mut t, left)?;
                w.tied.clear();
                w.tied.extend(t[..left].iter().map(|x| x.1));
            }
        }
        Ok(Flow::More)
    }

    /// The end of a walk's group: with several keys, its rows join the result (ordered by the further keys
    /// when only some of them fit).
    fn end_group(&mut self, w: &mut Walk, r: u64) -> EsResult<bool> {
        if w.single {
            return Ok(w.out.len() >= w.need);
        }
        let mut tied = std::mem::take(&mut w.tied);
        if w.out.len() + tied.len() <= w.need {
            w.out.append(&mut tied);
        } else {
            let mut t: Vec<(u64, u32)> = tied.into_iter().map(|row| (r, row)).collect();
            self.order_ties(&mut t, w.need - w.out.len())?;
            let left = w.need - w.out.len();
            w.out.extend(t.into_iter().take(left).map(|x| x.1));
        }
        Ok(w.out.len() >= w.need)
    }

    /// The rows without a value from `from` on, in row order, given to `f` until it says to stop.
    fn missing_rows(ck: &ColKey, from: u32, mut f: impl FnMut(u32) -> EsResult<bool>) -> EsResult<()> {
        let Some(c) = &ck.col else {
            for row in from..ck.rows() {
                if !f(row)? {
                    return Ok(());
                }
            }
            return Ok(());
        };
        let br = c.block_rows();
        let mut valid = Vec::new();
        for b in from as usize / br..c.blocks() {
            let m = c.block_meta(b);
            if m.null_count == 0 {
                continue;
            }
            let n = c.rows_in_block(b);
            let a = (b * br) as u32;
            if m.null_count as usize >= n {
                for row in a.max(from)..a + n as u32 {
                    if !f(row)? {
                        return Ok(());
                    }
                }
                continue;
            }
            c.validity(b, &mut valid)?;
            for i in from.saturating_sub(a) as usize..n {
                if valid[i / 64] >> (i % 64) & 1 == 0 && !f(a + i as u32)? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Index-order walk (see the module documentation): the best `need` rows of the segment that pass `test`,
    /// in sort order; `range`: the walk's key bounds (a range query on the sort column, whose rows need no
    /// other test); `keys`: what a row has to meet by its key alone (given only for a column with one value a
    /// row): the groups of other keys are passed over without their rows. `None`: abandoned after `budget`
    /// entries, or the first key has no value index.
    pub(crate) fn walk(
        &mut self,
        test: &mut Test<'_>,
        need: usize,
        range: Option<(i64, i64)>,
        keys: &[KeyTest<'_>],
        budget: u64,
    ) -> EsResult<Option<Vec<u32>>> {
        let ixs = self.keys.ixs;
        let KeyIx::Col(ck) = &ixs[0] else { return Ok(None) };
        let Some(vx) = ck.vix.as_deref() else { return Ok(None) };
        let mut w = Walk {
            out: Vec::new(),
            tied: Vec::new(),
            need,
            single: self.specs.len() == 1,
            visited: 0,
            budget,
            eq: false,
            check_multi: vx.multi(),
        };
        if need == 0 {
            return Ok(Some(w.out));
        }
        let mut kc = ck.cursor();
        let mut cur = vx.cursor(ck.desc);
        // the start: the best start's key, within the range's bounds
        let mut seek: Option<i64> = None;
        if let Some(i) = (0..self.starts.len()).max_by_key(|&i| self.starts[i].0) {
            let sk = match &self.starts[i].1 {
                StartAt::After(a) => a[0].clone(),
                StartAt::Cursor(c) => c.keys[0].clone(),
            };
            seek = ck.seek_key(&sk)?;
        }
        if let Some((lo, hi)) = range {
            let b = if ck.desc { hi } else { lo };
            seek = Some(match seek {
                None => b,
                Some(s) if ck.desc => s.min(b),
                Some(s) => s.max(b),
            });
        }
        if let Some(s) = seek {
            cur.seek(s, None);
        }
        let floor = self.floor();
        let bound = self.bound;
        // the group of the cursor's key, once it is entered after the cursor's document
        let mut entered: Option<i64> = None;
        let mut miss_pending = ck.has_missing && range.is_none() && floor.is_none_or(|f| ck.miss_rank >= f);
        // (a start among the rows without a value, behind all others: no group has any more)
        let last = if ck.desc { vx.min() } else { vx.max() };
        let over = floor.is_some_and(|f| last.is_some_and(|l| ck.rank_of_vix_key(l) < f));
        while let Some((key, rows)) = if over { None } else { cur.next_group() } {
            #[cfg(test)]
            cov::GROUPS.set(cov::GROUPS.get() + 1);
            let r = ck.rank_of_vix_key(key);
            if let Some((lo, hi)) = range {
                let (before, beyond) = if ck.desc {
                    (key > hi, key < lo)
                } else {
                    (key < lo, key > hi)
                };
                if beyond {
                    break;
                }
                if before {
                    continue;
                }
            }
            // the rows without a value come before this group
            if miss_pending && ck.miss_rank < r {
                miss_pending = false;
                if bound.is_some_and(|b| ck.miss_rank > b) {
                    return Ok(Some(self.finish(w)));
                }
                match self.missing_group(&mut w, ck, &mut kc, test, ck.miss_rank)? {
                    Flow::Done => return Ok(Some(w.out)),
                    Flow::Abandon => return Ok(None),
                    Flow::More => {}
                }
            }
            if bound.is_some_and(|b| r > b) {
                break;
            }
            if floor.is_some_and(|f| r < f) {
                continue;
            }
            w.eq = self.starts.iter().any(|s| s.0 == r);
            let with_missing = miss_pending && ck.miss_rank == r;
            if !with_missing && keys.iter().any(|t| in_ivs(t.ranges, key) != t.within) {
                bump!(GROUPS_PASSED);
                w.visited += 1;
                if w.visited > w.budget {
                    return Ok(None);
                }
                continue;
            }
            if let (Some(b), false) = (self.behind(r), with_missing || entered == Some(key)) {
                entered = Some(key);
                cur.seek(key, Some(b));
                continue;
            }
            if !with_missing {
                // the common case: the group's rows as they come
                let mut flow = Flow::More;
                for row in rows {
                    flow = self.feed(&mut w, ck, &mut kc, test, r, row)?;
                    if !matches!(flow, Flow::More) {
                        break;
                    }
                }
                match flow {
                    Flow::Done => return Ok(Some(w.out)),
                    Flow::Abandon => return Ok(None),
                    Flow::More => {}
                }
                if self.end_group(&mut w, r)? {
                    return Ok(Some(w.out));
                }
                continue;
            }
            // the rows without a value belong to this group: collected, merged in row order
            let mut all: Vec<u32> = rows.collect();
            miss_pending = false;
            Self::missing_rows(ck, 0, |row| {
                all.push(row);
                Ok(true)
            })?;
            if let Some(b) = self.behind(r) {
                all.retain(|row| *row > b);
            }
            all.sort_unstable();
            all.dedup();
            for row in all {
                match self.feed(&mut w, ck, &mut kc, test, r, row)? {
                    Flow::Done => return Ok(Some(w.out)),
                    Flow::Abandon => return Ok(None),
                    Flow::More => {}
                }
            }
            if self.end_group(&mut w, r)? {
                return Ok(Some(w.out));
            }
        }
        if miss_pending && bound.is_none_or(|b| ck.miss_rank <= b) {
            match self.missing_group(&mut w, ck, &mut kc, test, ck.miss_rank)? {
                Flow::Done => return Ok(Some(w.out)),
                Flow::Abandon => return Ok(None),
                Flow::More => {}
            }
        }
        Ok(Some(self.finish(w)))
    }

    fn finish(&self, w: Walk) -> Vec<u32> {
        w.out
    }

    /// The rows without a value as one group of rank `r`.
    fn missing_group(
        &mut self,
        w: &mut Walk,
        ck: &ColKey,
        kc: &mut Option<ColCursor<'_>>,
        test: &mut Test<'_>,
        r: u64,
    ) -> EsResult<Flow> {
        w.eq = self.starts.iter().any(|s| s.0 == r);
        let check_multi = std::mem::replace(&mut w.check_multi, false);
        let mut flow = Flow::More;
        let from = self.behind(r).map_or(0, |b| b.saturating_add(1));
        Self::missing_rows(ck, from, |row| {
            flow = self.feed(w, ck, kc, test, r, row)?;
            Ok(matches!(flow, Flow::More))
        })?;
        w.check_multi = check_multi;
        if let Flow::More = flow {
            if self.end_group(w, r)? {
                flow = Flow::Done;
            }
        }
        Ok(flow)
    }
}

/// The result of a shard ranked by [`sorted_shard`].
pub(crate) struct Sorted {
    pub total: u64,
    pub cands: Vec<Cand>,
}

/// Whether a sort goes by a runtime field.
fn by_script(ctx: &ShardCtx<'_>, s: &SortSpec) -> bool {
    matches!(&s.field, crate::search::SortField::Field(f) if ctx.runtime_field(f).is_some())
}

/// What a segment's total needs, given the total so far (as the window executor counts).
fn count_mode(track: Option<u64>, total: u64) -> Count {
    match track {
        None => Count::Skip,
        Some(u64::MAX) => Count::Exact,
        Some(l) if total <= l => Count::Upto(l - total),
        Some(_) => Count::Skip,
    }
}

/// A shard of a request sorted by a column first (no scores, aggregations, collapse, rescore, or anything
/// `SearchReq::plain` excludes): segments best first, each by the walk or filter-first, with the shared bound
/// (see the module documentation). `None`: some segment's first key is not a column key the ranks express (or
/// gives an error): the caller ranks the shard as before, which reports errors in their usual order.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sorted_shard(
    ctx: &ShardCtx<'_>,
    segs: &[SegState],
    shard_idx: usize,
    req: &SearchReq,
    specs: &[SortSpec],
    k: usize,
    after: Option<&Vec<SK>>,
) -> EsResult<Option<Sorted>> {
    let spec0 = &specs[0];
    // (the script of a runtime field runs on the documents that were found: they come first)
    if specs.iter().any(|s| by_script(ctx, s)) {
        return Ok(None);
    }
    // spans of level 2 (obs): the plan of the shard, then each segment's walk or selection
    let trace = crate::obs::current();
    let t_plan = crate::obs::clock(&trace);
    let mut doc_bases = Vec::with_capacity(segs.len());
    let mut acc = 0i64;
    for st in segs {
        doc_bases.push(acc);
        acc += st.seg.rows as i64;
    }
    // the first key of every segment, and the best key it can hold
    let mut plan: Vec<(usize, Option<ColKey>, Option<SK>)> = Vec::with_capacity(segs.len());
    for (si, st) in segs.iter().enumerate() {
        ctx.next_segment();
        let Ok(KeyIx::Col(ck)) = KeyIx::of(spec0, ctx, st) else {
            bump!(SORTED_FALLBACK);
            return Ok(None);
        };
        // a start the ranks cannot express
        if let Some(a) = after {
            let Ok(a0) = super::super::search::after_with(&specs[..1], &a[..1], &[ck.like()]) else {
                return Ok(None);
            };
            if ck.rank_sk(&a0[0])?.is_none() {
                return Ok(None);
            }
        }
        if let Some(c) = &req.cursor {
            if ck.rank_sk(&c.keys[0])?.is_none() {
                return Ok(None);
            }
        }
        let best = ck.best()?;
        plan.push((si, Some(ck), best));
    }
    // best first (a segment of unknown best key first of all), then segment order
    plan.sort_by(|a, b| match (&a.2, &b.2) {
        (None, None) => a.0.cmp(&b.0),
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(x), Some(y)) => cmp_keys(
            std::slice::from_ref(spec0),
            std::slice::from_ref(x),
            std::slice::from_ref(y),
        )
        .then(a.0.cmp(&b.0)),
    });
    crate::obs::stage(
        &trace,
        2,
        "shard.sorted.plan",
        t_plan,
        || serde_json::json!({"segs": segs.len()}),
    );
    let shared = current_bound();
    let mut total = 0u64;
    let mut cands: Vec<Cand> = Vec::new();
    let mut local: Option<SK> = None;
    // the doc of the candidate that set `local` (the k-th then)
    let mut local_doc = i64::MAX;
    for (si, ck, best) in plan.iter_mut() {
        ctx.next_segment();
        let si = *si;
        let st = &segs[si];
        let _t = crate::obs::timer(
            &trace,
            2,
            "seg.sorted",
            || serde_json::json!({"shard": shard_idx, "seg": st.seg.id, "rows": st.seg.rows}),
        );
        let bound = better(spec0, local.clone(), shared.as_ref().and_then(|s| s.get()));
        let skip = match (&bound, &*best) {
            (Some(b), Some(x)) => {
                cmp_keys(
                    std::slice::from_ref(spec0),
                    std::slice::from_ref(x),
                    std::slice::from_ref(b),
                ) == Ordering::Greater
            }
            _ => false,
        } || (specs.len() == 1
            && local_doc < doc_bases[si]
            && match (&local, &*best) {
                // (a key equal to this shard's k-th loses on doc: every row of the segment comes after it)
                (Some(l), Some(x)) => {
                    cmp_keys(
                        std::slice::from_ref(spec0),
                        std::slice::from_ref(x),
                        std::slice::from_ref(l),
                    ) != Ordering::Less
                }
                _ => false,
            });
        let count = count_mode(req.track_total, total);
        if skip {
            bump!(SKIPPED_SEGS);
        }
        if skip && count == Count::Skip {
            continue;
        }
        let c = super::compile(ctx, &req.query, st, true)?;
        let pf = match &req.post_filter {
            Some(q) => Some(super::compile_after(ctx, q, st, &*c)?),
            None => None,
        };
        let mut cs: Vec<&dyn Clause> = vec![&*c];
        if let Some(p) = &pf {
            cs.push(&**p);
        }
        if skip {
            total += Matches::new(cs, st)?.scan(0, 0, count)?.counted;
            continue;
        }
        let Some(ck) = ck.take() else { continue };
        let col_id = ck.col.as_ref().map(|c| c.id());
        let single_valued = ck.vix.as_ref().is_some_and(|v| !v.multi());
        let has_vix = ck.vix.is_some();
        let mut ixs = vec![KeyIx::Col(ck)];
        for s in &specs[1..] {
            ixs.push(KeyIx::of(s, ctx, st)?);
        }
        let Some(mut sr) = SegRank::new(
            specs,
            &ixs,
            st,
            shard_idx,
            doc_bases[si],
            None,
            after.map(|a| a.as_slice()),
            req.cursor.as_ref(),
            bound.as_ref(),
        )?
        else {
            return Err(crate::error::EsError::new(500, "exception", "sort start not ranked"));
        };
        let n = st.seg.rows as u64;
        let mut m = cs.iter().map(|c| c.est().rows).min().unwrap_or(n);
        let mut rows: Option<Vec<u32>> = None;
        let mut counted = false;
        // a count that needs every match (the estimate does not reach its limit) and is not known for free: the
        // matches are found first, and their number, not the estimate of the smallest clause, chooses the plan
        let mut found: Option<RoaringBitmap> = None;
        if m > 0 && matches!(count, Count::Upto(l) if m <= l) && (cs.len() > 1 || !c.est().exact) {
            bump!(MATCHED_FIRST);
            let docs = Matches::new(cs.clone(), st)?.all()?;
            ctx.mem.reserve(crate::qmem::bitmap_bytes(&docs), "<match_bitmap>")?;
            total += docs.len();
            counted = true;
            m = docs.len();
            found = Some(docs);
        }
        if m > 0 && has_vix {
            // a range query on the sort column: the walk's bounds
            let range = match c.as_key_range() {
                Some(kr) if Some(kr.col) == col_id && single_valued => Some((kr.lo, kr.hi)),
                _ => None,
            };
            if range.is_some() || (k as u128) * (n as u128) < (m as u128) * (m as u128) {
                let mut test = match range {
                    Some(_) => test_of(&cs[1..], st)?,
                    None => test_of(&cs, st)?,
                };
                bump!(WALKS);
                if range.is_some() {
                    bump!(RANGE_WALKS);
                }
                #[allow(unused_mut)]
                let mut budget = 2 * m + 4096;
                // (tests: a budget small enough to abandon walks of every other segment)
                #[cfg(test)]
                if si % 2 == 1 {
                    budget = m / 4 + 4;
                }
                let mut keys = Vec::new();
                if let (Some(col), true) = (col_id, single_valued) {
                    cs.iter().for_each(|c| c.key_tests(col, &mut keys));
                }
                rows = sr.walk(&mut test, k, range, &keys, budget)?;
                if rows.is_none() {
                    bump!(WALKS_ABANDONED);
                }
            }
        }
        let rows = match rows {
            Some(r) => r,
            None => {
                bump!(FILTER_FIRST);
                let docs = match found {
                    Some(docs) => docs,
                    None => {
                        let docs = Matches::new(cs.clone(), st)?.all()?;
                        ctx.mem.reserve(crate::qmem::bitmap_bytes(&docs), "<match_bitmap>")?;
                        total += docs.len();
                        counted = true;
                        docs
                    }
                };
                sr.select_filtered(&docs, k)?
            }
        };
        if !counted && count != Count::Skip && m > 0 {
            total += Matches::new(cs, st)?.scan(0, 0, count)?.counted;
        }
        sr.cands(&rows, si, &mut cands)?;
        drop(sr);
        if cands.len() >= k && (local.is_none() || cands.len() >= 2 * k) {
            trim(&mut cands, specs, k);
            if let Some(c) = cands.last() {
                local = Some(c.keys[0].clone());
                local_doc = c.doc;
                if let Some(s) = &shared {
                    s.offer(spec0, &c.keys[0], shard_idx);
                }
            }
        }
    }
    trim(&mut cands, specs, k);
    bump!(SORTED_SHARDS);
    Ok(Some(Sorted { total, cands }))
}

/// The clause executor's ranking of one segment's matches in the shard loop (aggregations, scores, the
/// requests [`sorted_shard`] does not take): filter-first by the first key when it is a column, or `_score` with
/// the scores (and none NaN). `false`: not ranked here (nothing was changed), the caller ranks the legacy way.
#[allow(clippy::too_many_arguments)]
pub(crate) fn rank_segment(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    si: usize,
    doc_base: i64,
    shard_idx: usize,
    req: &SearchReq,
    specs: &[SortSpec],
    k: usize,
    after: Option<&Vec<SK>>,
    docs: &RoaringBitmap,
    scores: Option<&[f32]>,
    cands: &mut Vec<Cand>,
    max_score: &mut f32,
) -> EsResult<bool> {
    if !matches!(specs[0].field, crate::search::SortField::Field(_)) {
        return Ok(false);
    }
    let Ok(first) = KeyIx::of(&specs[0], ctx, st) else {
        return Ok(false);
    };
    // `_score` first stays with the legacy ranking until stage 6: the scores come dense from the legacy
    // evaluator, and its one pass over them beats a selection over the match bitmap (geonames scored ops)
    if !matches!(first, KeyIx::Col(_)) {
        return Ok(false);
    }
    let mut ixs = vec![first];
    for s in &specs[1..] {
        match KeyIx::of(s, ctx, st) {
            Ok(x) => ixs.push(x),
            Err(_) => return Ok(false),
        }
    }
    if let Some(a) = after {
        if after_for(specs, a, &ixs).is_err() {
            return Ok(false);
        }
    }
    let Some(mut sr) = SegRank::new(
        specs,
        &ixs,
        st,
        shard_idx,
        doc_base,
        scores,
        after.map(|a| a.as_slice()),
        req.cursor.as_ref(),
        None,
    )?
    else {
        return Ok(false);
    };
    if let Some(s) = scores {
        for row in docs {
            let v = s[row as usize];
            if v > *max_score {
                *max_score = v;
            }
        }
    }
    bump!(LOOP_NATIVE);
    let rows = sr.select_filtered(docs, k)?;
    sr.cands(&rows, si, cands)?;
    if cands.len() > 4 * k + 1024 {
        trim(cands, specs, k);
    }
    Ok(true)
}
