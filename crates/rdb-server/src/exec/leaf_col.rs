//! `term`, `terms` and `range` over one column (keyword, ip, version, numeric, date, boolean): plan tasks 3.1
//! and 3.2.
//!
//! The query value is converted by the legacy functions (`query::term_pred`, `terms_pred`, `range_pred`: date
//! math, formats, time zones, rounding, normalizers, ip CIDR, boolean strings, integer bound rounding), which
//! give the core predicate the legacy evaluator runs. That predicate is translated here, per column type of
//! this segment, into a sorted list of disjoint inclusive intervals of value-index keys (`vix.rs`): a row
//! matches when any of its values (the column holds the smallest, `.mv` the others) has its key in one of them.
//! The translation follows the comparisons of the core scan and of `MultiCol::matching` exactly; a predicate
//! for which it is not provably the same (values of another type than the column, `Or` outside keyword
//! columns, other predicates) is not translated, and the query becomes a `LegacyClause`.
//!
//! Doubles: `==` and the range comparisons treat `-0.0` and `+0.0` as equal while their keys differ, so a zero
//! bound or value covers both keys; NaN satisfies no comparison and has the greatest key, so every interval
//! ends at the key of `+inf`.
//!
//! Physical plans per segment:
//! - with a value index: a run or the leaves of each interval (`ValueIndex::rows`); `est` from
//!   `ValueIndex::count` (exact unless several intervals over a multi-valued column);
//! - a `range` whose column is single-valued here chooses between that (plan B) and the core block scan
//!   `SegmentView::filter` (plan A, blocks inside the range cost nothing) by the rows of the blocks that only
//!   partly overlap the range against the entries in it;
//! - without a value index (segments written before them): the core block scan plus a scan of the `.mv` rows;
//! - row windows always read only the column blocks of the window (block min/max skip or accept whole blocks),
//!   plus the `.mv` rows of the window;
//! - verifier: point read of the column (`ColCursor`) and, for a multi-valued column, the row's further values.

use super::clause::{BitSink, Clause, Est, KeyRange, Verifier, Within};
use crate::col::{Col, ColCursor};
use crate::error::{EsError, EsResult};
use crate::index::{Seg, SegState};
use crate::mapping::FieldDef;
use crate::multival::{MultiCol, MvVals};
use crate::query::ShardCtx;
use crate::vix::{f64_key, RunView, ValueIndex, VxKind};
use cdb_common::sync::{Arc, OnceLock};
use cdb_engine::scan::{Bound, Pred};
use cdb_engine::schema::Value;
use cdb_format::segment::BlockMeta;
use cdb_format::ColType;
use cdb_format::SortedKeys;
use roaring::RoaringBitmap;
use serde_json::Value as J;

/// Key of a double value (`-0.0` and `+0.0` are both stored; comparisons treat them as one value).
#[inline]
fn fkey(v: f64) -> i64 {
    f64_key(v)
}

/// Sorted, disjoint, non-adjacent inclusive key intervals.
type Ivs = Vec<(i64, i64)>;

fn normalize(mut v: Ivs) -> Ivs {
    v.retain(|(a, b)| a <= b);
    v.sort_unstable();
    let mut out: Ivs = Vec::with_capacity(v.len());
    for (a, b) in v {
        match out.last_mut() {
            Some(last) if last.1 == i64::MAX || a <= last.1 + 1 => last.1 = last.1.max(b),
            _ => out.push((a, b)),
        }
    }
    out
}

/// Whether `k` is in one of the intervals.
#[inline]
fn in_ivs(ivs: &[(i64, i64)], k: i64) -> bool {
    if ivs.len() <= 4 {
        return ivs.iter().any(|&(a, b)| a <= k && k <= b);
    }
    let i = ivs.partition_point(|iv| iv.1 < k);
    i < ivs.len() && ivs[i].0 <= k
}

/// Whether some interval meets `lo..=hi`.
fn overlaps(ivs: &[(i64, i64)], lo: i64, hi: i64) -> bool {
    let i = ivs.partition_point(|iv| iv.1 < lo);
    i < ivs.len() && ivs[i].0 <= hi
}

/// Whether one interval holds all of `lo..=hi`.
fn contains(ivs: &[(i64, i64)], lo: i64, hi: i64) -> bool {
    let i = ivs.partition_point(|iv| iv.1 < lo);
    i < ivs.len() && ivs[i].0 <= lo && hi <= ivs[i].1
}

/// Key range of the values of a block (`None`: no value that can match: all null or all NaN). A zero bound of
/// a double block covers both zero keys (`f64::min`/`max` may keep either sign).
fn block_keys(ty: ColType, m: &BlockMeta) -> Option<(i64, i64)> {
    if !m.has_minmax {
        return None;
    }
    Some(match ty {
        ColType::I64 | ColType::Keyword => (m.min as i64, m.max as i64),
        ColType::F64 => {
            let (mn, mx) = (f64::from_bits(m.min), f64::from_bits(m.max));
            (
                if mn == 0.0 { fkey(-0.0) } else { fkey(mn) },
                if mx == 0.0 { fkey(0.0) } else { fkey(mx) },
            )
        }
    })
}

/// The key intervals of a core predicate over `col` (`None`: not provably the legacy semantics).
/// `keys`: the keyword values of a `Pred::In`, packed once for all segments (`exec::clause::terms_pred_cached`).
fn intervals(pred: &Pred, col: &Col, keys: Option<&SortedKeys>) -> EsResult<Option<Ivs>> {
    let same = |c: u32| c == col.id();
    Ok(match pred {
        Pred::Eq(c, v) if same(*c) => points(col, std::slice::from_ref(v), None)?,
        Pred::In(c, vs) if same(*c) => points(col, vs, keys)?,
        Pred::Range { col: c, lo, hi } if same(*c) => range(col, lo.as_ref(), hi.as_ref())?,
        // terms that are ranges, such as CIDR blocks and days: a union
        Pred::Or(ps) => {
            let mut all = Vec::new();
            for p in ps {
                match intervals(p, col, None)? {
                    Some(v) => all.extend(v),
                    None => return Ok(None),
                }
            }
            Some(all)
        }
        _ => None,
    }
    .map(normalize))
}

fn points(col: &Col, vs: &[Value], keys: Option<&SortedKeys>) -> EsResult<Option<Ivs>> {
    let mut out = Vec::new();
    match col.ty() {
        // the packed keys are the string values of `vs`, sorted and distinct (as the cache made them)
        ColType::Keyword if keys.is_some_and(|k| k.len() == vs.len()) => {
            let keys = keys.unwrap_or_else(|| unreachable!());
            debug_assert!((0..keys.len()).all(|i| vs[i].as_bytes() == Some(keys.get(i))));
            out.extend(col.dict().lookup_keys(keys)?.into_iter().map(|c| (c as i64, c as i64)));
        }
        ColType::Keyword => {
            // values that are not strings match nothing (core scan and `.mv` alike)
            let mut keys: Vec<&[u8]> = vs.iter().filter_map(|v| v.as_bytes()).collect();
            let dict = col.dict();
            if keys.len() > 64 {
                // (a long list comes sorted from the request's cache: `exec::clause::terms_pred_cached`)
                if !keys.windows(2).all(|w| w[0] < w[1]) {
                    keys.sort_unstable();
                    keys.dedup();
                }
                out.extend(dict.lookup_sorted(&keys)?.into_iter().map(|c| (c as i64, c as i64)));
            } else {
                for k in keys {
                    if let Some(c) = dict.lookup(k)? {
                        out.push((c as i64, c as i64));
                    }
                }
            }
        }
        ColType::I64 => {
            for v in vs {
                match v {
                    Value::I64(x) => out.push((*x, *x)),
                    // the core scan and `.mv` convert doubles differently at the extremes
                    _ => return Ok(None),
                }
            }
        }
        ColType::F64 => {
            for v in vs {
                let x = match v {
                    Value::F64(x) => *x,
                    Value::I64(x) => *x as f64,
                    _ => continue,
                };
                if x.is_nan() {
                    continue;
                }
                if x == 0.0 {
                    out.push((fkey(-0.0), fkey(-0.0)));
                    out.push((fkey(0.0), fkey(0.0)));
                } else {
                    out.push((fkey(x), fkey(x)));
                }
            }
        }
    }
    Ok(Some(out))
}

fn range(col: &Col, lo: Option<&Bound>, hi: Option<&Bound>) -> EsResult<Option<Ivs>> {
    Ok(Some(match col.ty() {
        ColType::Keyword => {
            let dict = col.dict();
            let a = match lo {
                Some(b) => match b.value.as_bytes() {
                    Some(s) => dict.rank(s, !b.inclusive)?,
                    None => return Ok(None),
                },
                None => 0,
            } as i64;
            let z = match hi {
                Some(b) => match b.value.as_bytes() {
                    Some(s) => dict.rank(s, b.inclusive)?,
                    None => return Ok(None),
                },
                None => dict.len(),
            } as i64;
            if a >= z {
                vec![]
            } else {
                vec![(a, z - 1)]
            }
        }
        ColType::I64 => {
            let int = |b: &Bound| match b.value {
                Value::I64(x) => Some(x),
                _ => None,
            };
            let a = match lo {
                None => Some(i64::MIN),
                Some(b) => match int(b) {
                    None => return Ok(None),
                    Some(x) if b.inclusive => Some(x),
                    Some(x) => x.checked_add(1),
                },
            };
            let z = match hi {
                None => Some(i64::MAX),
                Some(b) => match int(b) {
                    None => return Ok(None),
                    Some(x) if b.inclusive => Some(x),
                    Some(x) => x.checked_sub(1),
                },
            };
            match (a, z) {
                (Some(a), Some(z)) if a <= z => vec![(a, z)],
                _ => vec![],
            }
        }
        ColType::F64 => {
            let num = |b: &Bound| b.value.as_f64();
            let (min, max) = (fkey(f64::NEG_INFINITY), fkey(f64::INFINITY));
            let a = match lo {
                None => min,
                Some(b) => match num(b) {
                    None => return Ok(None),
                    Some(x) if x.is_nan() => return Ok(Some(vec![])),
                    Some(x) => match (x == 0.0, b.inclusive) {
                        (true, true) => fkey(-0.0),
                        (true, false) => fkey(0.0) + 1,
                        (false, true) => fkey(x),
                        (false, false) => fkey(x).saturating_add(1),
                    },
                },
            };
            let z = match hi {
                None => max,
                Some(b) => match num(b) {
                    None => return Ok(None),
                    Some(x) if x.is_nan() => return Ok(Some(vec![])),
                    Some(x) => match (x == 0.0, b.inclusive) {
                        (true, true) => fkey(0.0),
                        (true, false) => fkey(-0.0) - 1,
                        (false, true) => fkey(x),
                        (false, false) => fkey(x).saturating_sub(1),
                    },
                },
            };
            let (a, z) = (a.max(min), z.min(max));
            if a <= z {
                vec![(a, z)]
            } else {
                vec![]
            }
        }
    }))
}

fn kind_of(ty: ColType) -> VxKind {
    match ty {
        ColType::I64 => VxKind::I64,
        ColType::F64 => VxKind::F64,
        ColType::Keyword => VxKind::Code,
    }
}

/// Key of the further value `i` of a multi-value structure.
#[inline]
fn mv_key(vals: &MvVals, i: usize) -> i64 {
    match vals {
        MvVals::I(p) => p.get(i),
        MvVals::F(p) => fkey(p.get(i)),
        MvVals::K(p) => p.get(i) as i64,
    }
}

/// Index of the first multi-valued row `>= row`.
fn mv_first(mv: &MultiCol, row: u32) -> usize {
    let (mut lo, mut hi) = (0usize, mv.multi_rows());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if mv.entry(mid).0 < row {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// A `term`, `terms` or `range` over one column of one segment.
pub(crate) struct ColLeaf {
    rows: u32,
    seg: Arc<Seg>,
    /// `None`: the segment has no such column (no row has a value)
    col: Option<Col>,
    vix: Option<Arc<ValueIndex>>,
    mv: Option<Arc<MultiCol>>,
    ivs: Ivs,
    /// the core predicate (plan A and the scan without a value index); shared by the segments of a request
    pred: Arc<Pred>,
    plan_a: bool,
    est: Est,
    score: Option<f32>,
    #[cfg_attr(not(test), allow(dead_code))] // (read by `Clause::name`, which tests use)
    name: &'static str,
    /// all matches, computed once when windows or candidate sets ask for them repeatedly
    full: OnceLock<RoaringBitmap>,
}

impl ColLeaf {
    /// The clause of a core predicate built by the legacy conversion (`None` predicate: nothing matches).
    /// `Ok(None)`: the predicate is not translated (the caller falls back to the legacy evaluator).
    pub(crate) fn new(
        st: &SegState,
        pred: Option<Arc<Pred>>,
        score: Option<f32>,
        name: &'static str,
    ) -> EsResult<Option<ColLeaf>> {
        ColLeaf::with_keys(st, pred, None, score, name)
    }

    /// [`ColLeaf::new`] for a `Pred::In` whose keyword values come packed in `keys` (sorted and distinct,
    /// made once per request: `exec::clause::terms_pred_cached`), so that the segment only walks its
    /// dictionary with them.
    pub(crate) fn with_keys(
        st: &SegState,
        pred: Option<Arc<Pred>>,
        keys: Option<&SortedKeys>,
        score: Option<f32>,
        name: &'static str,
    ) -> EsResult<Option<ColLeaf>> {
        let seg = st.seg.clone();
        let rows = seg.rows;
        let Some(pred) = pred else {
            return Ok(Some(ColLeaf::empty(seg, score, name)));
        };
        let c = match &*pred {
            Pred::Eq(c, _) | Pred::In(c, _) | Pred::Range { col: c, .. } => *c,
            Pred::Or(ps) => match ps.first() {
                Some(Pred::Eq(c, _) | Pred::In(c, _) | Pred::Range { col: c, .. }) => *c,
                _ => return Ok(None),
            },
            _ => return Ok(None),
        };
        let Some(col) = Col::open(&seg, c)? else {
            return Ok(Some(ColLeaf::empty(seg, score, name)));
        };
        let Some(ivs) = intervals(&pred, &col, keys)? else {
            return Ok(None);
        };
        let vix = seg.vix(c)?;
        let mv = seg.multi.get(&c).cloned();
        if let Some(m) = &mv {
            let ok = matches!(
                (m.vals(), col.ty()),
                (MvVals::I(_), ColType::I64) | (MvVals::F(_), ColType::F64) | (MvVals::K(_), ColType::Keyword)
            );
            if !ok {
                return Ok(None);
            }
        }
        let (est, plan_a) = match &vix {
            Some(vx) => {
                let n: u64 = ivs.iter().map(|&(a, b)| vx.count(Some(a), Some(b))).sum();
                let point = ivs.len() == 1 && ivs[0].0 == ivs[0].1;
                let est = Est {
                    rows: n.min(rows as u64),
                    exact: !vx.multi() || point || ivs.is_empty(),
                };
                // plan A: a range over a column that is single-valued here, when the blocks that only partly
                // overlap it (the ones the scan decodes) hold fewer rows than the index has entries in it
                let plan_a = matches!(*pred, Pred::Range { .. })
                    && mv.is_none()
                    && ivs.len() == 1
                    && n > 0
                    && partial_rows_below(&col, ivs[0], n);
                (est, plan_a)
            }
            None => {
                // an upper bound from the blocks that may hold a match, and the multi-valued rows
                let mut n = 0u64;
                for b in 0..col.blocks() {
                    let m = col.block_meta(b);
                    if let Some((lo, hi)) = block_keys(col.ty(), m) {
                        if overlaps(&ivs, lo, hi) {
                            n += (col.rows_in_block(b) as u64).saturating_sub(m.null_count as u64);
                        }
                    }
                }
                n += mv.as_ref().map_or(0, |m| m.multi_rows() as u64);
                (
                    Est {
                        rows: if ivs.is_empty() { 0 } else { n.min(rows as u64) },
                        exact: ivs.is_empty(),
                    },
                    false,
                )
            }
        };
        Ok(Some(ColLeaf {
            rows,
            seg,
            col: Some(col),
            vix,
            mv,
            ivs,
            pred,
            plan_a,
            est,
            score,
            name,
            full: OnceLock::new(),
        }))
    }

    fn empty(seg: Arc<Seg>, score: Option<f32>, name: &'static str) -> ColLeaf {
        ColLeaf {
            rows: seg.rows,
            seg,
            col: None,
            vix: None,
            mv: None,
            ivs: vec![],
            pred: Arc::new(Pred::All),
            plan_a: false,
            est: Est::exact(0),
            score,
            name,
            full: OnceLock::new(),
        }
    }

    /// All matches.
    fn all(&self) -> EsResult<RoaringBitmap> {
        if let Some(f) = self.full.get() {
            return Ok(f.clone());
        }
        // (an exact estimate of none: nothing to read)
        if self.col.is_none() || self.ivs.is_empty() || (self.est.exact && self.est.rows == 0) {
            return Ok(RoaringBitmap::new());
        }
        if let (Some(vx), false) = (&self.vix, self.plan_a) {
            let mut out = RoaringBitmap::new();
            vx.rows_many(&self.ivs, &mut out)?;
            return Ok(out);
        }
        // (many ranges: each value is looked up among them, not the column scanned for each)
        if matches!(*self.pred, Pred::Or(_)) {
            return self.window(0..self.rows);
        }
        // the core block scan of the column (the legacy evaluator's own scan), then the further values
        let mut out = self.seg.view(&None).filter(&self.pred).map_err(EsError::from)?;
        if let Some(mv) = &self.mv {
            let vals = mv.vals();
            let mut extra = RoaringBitmap::new();
            for (row, r) in mv.iter() {
                if r.into_iter().any(|i| in_ivs(&self.ivs, mv_key(&vals, i))) {
                    extra.push(row);
                }
            }
            out |= extra;
        }
        Ok(out)
    }

    /// All matches, kept for later calls.
    fn cached(&self) -> EsResult<&RoaringBitmap> {
        if self.full.get().is_none() {
            // (every clause of a query keeps its own)
            crate::memgov::check_room(self.rows as usize / 8, "<bitmap>")?;
            let b = self.all()?;
            let _ = self.full.set(b);
        }
        Ok(self.full.get().expect("set above"))
    }

    /// Matches in the rows `w`, from the column blocks of the window and the `.mv` rows in it.
    pub(crate) fn window(&self, w: std::ops::Range<u32>) -> EsResult<RoaringBitmap> {
        let Some(col) = &self.col else {
            return Ok(RoaringBitmap::new());
        };
        let (s, e) = (w.start, w.end.min(self.rows));
        if s >= e || self.ivs.is_empty() {
            return Ok(RoaringBitmap::new());
        }
        let mut sink = BitSink::new();
        let br = col.block_rows() as u32;
        let ty = col.ty();
        let (mut vi, mut vf, mut vc, mut valid) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for b in (s / br) as usize..=((e - 1) / br) as usize {
            let base = b as u32 * br;
            let n = col.rows_in_block(b) as u32;
            let (ws, we) = (s.max(base), e.min(base + n));
            if ws >= we {
                continue;
            }
            let m = col.block_meta(b);
            if m.null_count >= n {
                continue;
            }
            let Some((lo, hi)) = block_keys(ty, m) else { continue };
            if !overlaps(&self.ivs, lo, hi) {
                continue;
            }
            if m.null_count == 0 && !m.has_nan && contains(&self.ivs, lo, hi) {
                sink.put_range(ws..we);
                continue;
            }
            let (i0, i1) = ((ws - base) as usize, (we - base) as usize);
            let ivs = &self.ivs;
            match ty {
                ColType::I64 => {
                    col.decode_i64(b, &mut vi, &mut valid)?;
                    scan(&mut sink, base, &valid, i0, i1, |i| in_ivs(ivs, vi[i]));
                }
                ColType::F64 => {
                    col.decode_f64(b, &mut vf, &mut valid)?;
                    scan(&mut sink, base, &valid, i0, i1, |i| in_ivs(ivs, fkey(vf[i])));
                }
                ColType::Keyword => {
                    col.decode_codes(b, &mut vc, &mut valid)?;
                    scan(&mut sink, base, &valid, i0, i1, |i| in_ivs(ivs, vc[i] as i64));
                }
            }
        }
        let mut out = sink.finish();
        if let Some(mv) = &self.mv {
            let vals = mv.vals();
            let mut extra = RoaringBitmap::new();
            for j in mv_first(mv, s)..mv.multi_rows() {
                let (row, r) = mv.entry(j);
                if row >= e {
                    break;
                }
                if r.into_iter().any(|i| in_ivs(&self.ivs, mv_key(&vals, i))) {
                    extra.push(row);
                }
            }
            out |= extra;
        }
        Ok(out)
    }

    /// The run of the one key the clause matches, when it is heavy (`vix.rs`).
    fn run(&self) -> Option<RunView<'_>> {
        match (&self.vix, self.ivs.as_slice()) {
            (Some(vx), [(a, b)]) if a == b => vx.run(*a),
            _ => None,
        }
    }

    fn verify_set(&self, s: &RoaringBitmap) -> EsResult<RoaringBitmap> {
        let mut v = self.verifier().expect("column leaves verify");
        if let Some(m) = v.matches_of(s)? {
            return Ok(m);
        }
        let mut out = RoaringBitmap::new();
        for r in s.iter().take_while(|&r| r < self.rows) {
            if v.matches(r)? {
                out.push(r);
            }
        }
        Ok(out)
    }
}

/// Rows `base + i` of a decoded block for `i` in `i0..i1` that are valid and pass `test`, a word at a time.
#[inline]
fn scan(sink: &mut BitSink, base: u32, valid: &[u64], i0: usize, i1: usize, test: impl Fn(usize) -> bool) {
    let mut k = i0 / 64;
    let mut w = 0u64;
    for i in i0..i1 {
        if i / 64 != k {
            sink.put_word(base + 64 * k as u32, w & valid[k]);
            w = 0;
            k = i / 64;
        }
        w |= (test(i) as u64) << (i % 64);
    }
    sink.put_word(base + 64 * k as u32, w & valid[k]);
}

/// Whether the blocks a scan of `lo..=hi` has to decode (blocks that overlap the range without lying inside
/// it) hold fewer than `limit` rows; stops at the block where the sum reaches `limit`.
fn partial_rows_below(col: &Col, (lo, hi): (i64, i64), limit: u64) -> bool {
    let mut n = 0u64;
    for b in 0..col.blocks() {
        let m = col.block_meta(b);
        let Some((a, z)) = block_keys(col.ty(), m) else {
            continue;
        };
        if z < lo || a > hi {
            continue;
        }
        if m.null_count == 0 && !m.has_nan && lo <= a && z <= hi {
            continue;
        }
        n += col.rows_in_block(b) as u64;
        if n >= limit {
            return false;
        }
    }
    n < limit
}

struct RunVerifier<'a>(RunView<'a>);

impl Verifier for RunVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        Ok(self.0.contains(row))
    }

    /// The run intersected with `acc` (lookups for a small `acc`, else container-wise): far cheaper than a
    /// lookup per row of a large `acc`.
    fn matches_of(&mut self, acc: &RoaringBitmap) -> EsResult<Option<RoaringBitmap>> {
        let mut out = acc.clone();
        self.0
            .and_into(&mut out)
            .map_err(|e| EsError::new(500, "exception", e))?;
        Ok(Some(out))
    }
}

struct ColVerifier<'a> {
    cur: ColCursor<'a>,
    ty: ColType,
    ivs: &'a [(i64, i64)],
    mv: Option<(&'a MultiCol, MvVals<'a>)>,
}

impl Verifier for ColVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        let key = match self.ty {
            ColType::I64 => self.cur.i64(row)?,
            ColType::F64 => self.cur.f64(row)?.map(fkey),
            ColType::Keyword => self.cur.code(row)?.map(|c| c as i64),
        };
        // a row without a value in the column has no further values either
        let Some(k) = key else { return Ok(false) };
        if in_ivs(self.ivs, k) {
            return Ok(true);
        }
        Ok(match &self.mv {
            Some((m, vals)) => m.range(row).any(|i| in_ivs(self.ivs, mv_key(vals, i))),
            None => false,
        })
    }

    /// Block by block: a block whose values all lie inside or all outside the intervals is answered from its
    /// metadata, of the others the values of the rows are gathered.
    fn matches_of(&mut self, acc: &RoaringBitmap) -> EsResult<Option<RoaringBitmap>> {
        if self.mv.is_some() {
            return Ok(None);
        }
        let (col, ivs, ty) = (self.cur.col(), self.ivs, self.ty);
        let (mut vi, mut vf, mut vc, mut valid) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let out = by_block(acc, col, |b, base, rows, out| {
            let m = col.block_meta(b);
            if m.null_count as usize >= col.rows_in_block(b) {
                return Ok(());
            }
            let Some((lo, hi)) = block_keys(ty, m) else {
                return Ok(());
            };
            if !overlaps(ivs, lo, hi) {
                return Ok(());
            }
            if m.null_count == 0 && !m.has_nan && contains(ivs, lo, hi) {
                out.extend(rows.iter().map(|i| base + i));
                return Ok(());
            }
            match ty {
                ColType::I64 => {
                    col.gather_i64(b, rows, &mut vi, &mut valid)?;
                    pick(rows, base, &valid, out, |i| in_ivs(ivs, vi[i]));
                }
                ColType::F64 => {
                    col.gather_f64(b, rows, &mut vf, &mut valid)?;
                    pick(rows, base, &valid, out, |i| in_ivs(ivs, fkey(vf[i])));
                }
                ColType::Keyword => {
                    col.gather_codes(b, rows, &mut vc, &mut valid)?;
                    pick(rows, base, &valid, out, |i| in_ivs(ivs, vc[i] as i64));
                }
            }
            Ok(())
        })?;
        Ok(Some(out))
    }
}

/// `f(block, its first row, the rows of `acc` in it as offsets, the rows found)` for every block of `col` with rows
/// of `acc` (rows past the column's are left out): the rows `f` adds, which must ascend.
pub(super) fn by_block(
    acc: &RoaringBitmap,
    col: &Col,
    mut f: impl FnMut(usize, u32, &[u32], &mut Vec<u32>) -> EsResult<()>,
) -> EsResult<RoaringBitmap> {
    let (br, end) = (col.block_rows() as u32, col.rows());
    let (mut rows, mut out): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
    let mut it = acc.iter().take_while(|r| *r < end).peekable();
    while let Some(&first) = it.peek() {
        let b = first / br;
        let base = b * br;
        rows.clear();
        while let Some(r) = it.next_if(|r| r - base < br) {
            rows.push(r - base);
        }
        f(b as usize, base, &rows, &mut out)?;
    }
    RoaringBitmap::from_sorted_iter(out).map_err(|e| EsError::new(500, "exception", e.to_string()))
}

/// The rows among `rows` that are valid and pass `test`.
#[inline]
fn pick(rows: &[u32], base: u32, valid: &[u64], out: &mut Vec<u32>, test: impl Fn(usize) -> bool) {
    out.extend(
        rows.iter()
            .filter(|&&i| valid[i as usize >> 6] >> (i & 63) & 1 == 1 && test(i as usize))
            .map(|i| base + i),
    );
}

impl Clause for ColLeaf {
    fn est(&self) -> Est {
        self.est
    }

    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        if self.col.is_none() || self.ivs.is_empty() || (self.est.exact && self.est.rows == 0) {
            return Ok(RoaringBitmap::new());
        }
        match within {
            None => self.all(),
            Some(Within::Rows(w)) => {
                // one key with a run of its own: the run inside the window, container-wise (a scan that
                // stops after a window does not read the whole run)
                if self.full.get().is_none() {
                    if let Some(run) = self.run() {
                        let mut b = RoaringBitmap::new();
                        b.insert_range(w.start.min(self.rows)..w.end.min(self.rows));
                        run.and_into(&mut b).map_err(|e| EsError::new(500, "exception", e))?;
                        return Ok(b);
                    }
                }
                // a rare value: its rows once, sliced per window
                // (also a long set of keys: a column scan would search the set for every row)
                let index_plan = self.vix.is_some() && !self.plan_a;
                if self.full.get().is_some()
                    || (index_plan && (self.est.rows * 64 < self.rows as u64 || self.ivs.len() > 16))
                {
                    let mut b = RoaringBitmap::new();
                    b.insert_range(w.clone());
                    b &= self.cached()?;
                    return Ok(b);
                }
                // one heavy key: its run inside the window, container-wise
                if let Some(run) = self.run() {
                    let mut b = RoaringBitmap::new();
                    b.insert_range(w.start.min(self.rows)..w.end.min(self.rows));
                    run.and_into(&mut b).map_err(|e| EsError::new(500, "exception", e))?;
                    return Ok(b);
                }
                self.window(w.clone())
            }
            Some(Within::Set(s)) => {
                if s.is_empty() {
                    return Ok(RoaringBitmap::new());
                }
                if let Some(f) = self.full.get() {
                    return Ok(f & *s);
                }
                // one heavy key: intersect with its run in place (lookups or container-wise)
                if let Some(run) = self.run() {
                    let mut out = (*s).clone();
                    run.and_into(&mut out).map_err(|e| EsError::new(500, "exception", e))?;
                    return Ok(out);
                }
                let index_plan = self.vix.is_some() && !self.plan_a;
                let cost = if index_plan { self.est.rows } else { self.rows as u64 };
                if s.len().saturating_mul(8) < cost {
                    return self.verify_set(s);
                }
                if index_plan {
                    return Ok(self.cached()? & *s);
                }
                // column scan over the span of the candidates
                let (Some(lo), Some(hi)) = (s.min(), s.max()) else {
                    return Ok(RoaringBitmap::new());
                };
                let mut b = self.window(lo..hi.saturating_add(1))?;
                b &= *s;
                Ok(b)
            }
        }
    }

    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        // one heavy key: its run answers without reading the column (all values of a row are in it)
        if let Some(run) = self.run() {
            return Some(Box::new(RunVerifier(run)));
        }
        match &self.col {
            None => Some(Box::new(super::leaf_basic::Never)),
            Some(col) => Some(Box::new(ColVerifier {
                cur: col.cursor(),
                ty: col.ty(),
                ivs: &self.ivs,
                mv: self.mv.as_deref().map(|m| (m, m.vals())),
            })),
        }
    }

    fn const_score(&self) -> Option<f32> {
        self.score
    }

    fn as_key_range(&self) -> Option<KeyRange> {
        match (&self.col, self.ivs.as_slice()) {
            (Some(col), [(lo, hi)]) => Some(KeyRange {
                col: col.id(),
                kind: kind_of(col.ty()),
                lo: *lo,
                hi: *hi,
            }),
            _ => None,
        }
    }

    fn name(&self) -> &'static str {
        self.name
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Keyword term statistics

/// The score of a `term` over a keyword (or version) field in query context, as `ShardCtx::keyword_term_score`
/// gives it, with the shard-local statistics read from value indexes where they provably equal what
/// `ShardCtx::local_keyword_term_stats` computes from decoded columns (see [`kw_stats`]).
pub(crate) fn kw_term_score(ctx: &ShardCtx, field: &str, value: &J, boost: f32) -> EsResult<f32> {
    ctx.keyword_term_score_with(field, value, boost, &|f, v| kw_stats(ctx, f, v))
}

/// (doc frequency, documents with the field, values of the field) of a keyword term over the statistics
/// segments. Legacy: per segment, rows whose column value is the term + rows whose further values contain it
/// (a row holding the term twice counts twice), rows with a value, and rows with a value + further values.
/// From the value index: entries of the key, rows, entries — the same numbers exactly when the segment has no
/// repeated (value, row) pair, which holds iff `entries == rows + further values` (the index stores each pair
/// once). A segment without an index, or with repeated pairs, makes the whole computation legacy.
fn kw_stats(ctx: &ShardCtx, f: &FieldDef, v: &str) -> EsResult<(u64, u64, u64)> {
    if matches!(f.ty, crate::mapping::FType::Boolean) {
        return ctx.local_keyword_term_stats(f, v);
    }
    let segs = ctx.stat_segments_of(f);
    let (mut df, mut dc, mut values) = (0u64, 0u64, 0u64);
    for st in segs.iter() {
        let Some(col) = Col::open(&st.seg, f.col)? else {
            continue;
        };
        if col.ty() != ColType::Keyword {
            continue;
        }
        let Some(vx) = st.seg.vix(f.col)? else {
            return ctx.local_keyword_term_stats(f, v);
        };
        let further = match st.seg.multi.get(&f.col).map(|m| m.vals()) {
            Some(MvVals::K(p)) => p.len() as u64,
            _ => 0,
        };
        if vx.entries() != vx.row_count() + further {
            return ctx.local_keyword_term_stats(f, v);
        }
        if let Some(c) = col.dict().lookup(v.as_bytes())? {
            df += vx.count(Some(c as i64), Some(c as i64));
        }
        dc += vx.row_count();
        values += vx.entries();
    }
    Ok((df, dc, values))
}
