//! Sort keys of the top-k collectors (plan task 4.1).
//!
//! A sort spec becomes, per segment, a [`KeyIx`]: a doc-valued column read natively ([`ColKey`]: numeric, date,
//! boolean, keyword, ip and version columns, the value modes `min`/`max` and the defaults), `_score`, `_doc`,
//! `_shard_doc`, or the legacy key source (`search::KeySrc`: distances, scripts, nested sorts, runtime fields,
//! `sum`/`avg`/`median` over arrays, unmapped fields), which computes the key of a row as the legacy ranking does.
//! The key of a row ([`KeyIx::key`]) is the `SK` the legacy ranking builds, exactly; the hits print it.
//!
//! **Ranks.** The first key of a sort is also ranked: a `u64` per row whose ascending order is the order of
//! `search::cmp_keys` on that key (direction and missing values included), equal exactly when `cmp_keys` finds
//! the keys equal. Integers rank by their value with the sign bit flipped, doubles by their ordered bits with
//! `-0.0` taken as `0.0` and every NaN as the one greatest value (the order `cmp_f64` gives), a descending sort by
//! the complement. Keywords rank by dictionary code: `2 + 2c` ascending, `2 + 2(u32::MAX - c)` descending, so that
//! a string between two codes of this segment (a `search_after` value, a bound from another segment, a custom
//! `missing` string) has the odd rank between them ([`ColKey::rank_str`]); a row without a value ranks `0`
//! (`missing: _first`) or `u64::MAX`. Keyword ranks hold within one segment only; across segments keys are
//! compared as `SK`.
//!
//! **Value-index keys.** The groups of the value index (`vix.rs`) come in rank order when the cursor walks in
//! the sort direction ([`ColKey::rank_of_vix_key`]); the two zero keys of a double column share one rank.
//!
//! **Missing values.** A row without a value has the key `missing` (`_last`/`_first` or a custom value), whose
//! rank may equal that of real values: the walk merges those rows into that rank's group (`topk.rs`).
//!
//! **Multi-valued rows.** The column holds the smallest value of a row; `largest` (a descending sort without a
//! mode, or `mode: max`) reads the last of the further values. Sums, averages and medians stay legacy.

use super::super::search::{
    after_with, key_errors, key_plan, make_key, src_like, ColKind, ColPlan, Cursor, KeyPlan, KeySrc, SortField,
    SortSpec, SK,
};
use crate::col::{Col, ColCursor};
use crate::error::EsResult;
use crate::index::{MultiCol, MvVals, SegState};
use crate::query::ShardCtx;
use crate::vix::{f64_key, key_f64, ValueIndex, VxKind};
use cdb_format::ColType;
use std::sync::Arc;

const SIGN: u64 = 1 << 63;

/// Rank of an integer, ascending.
#[inline]
pub(crate) fn enc_i(v: i64) -> u64 {
    v as u64 ^ SIGN
}

/// Rank of a double, ascending, in the order of `cmp_f64` (`-0.0` equals `0.0`, NaN after everything).
#[inline]
pub(crate) fn enc_f(v: f64) -> u64 {
    let f = if v == 0.0 {
        0.0
    } else if v.is_nan() {
        f64::NAN
    } else {
        v
    };
    let b = f.to_bits();
    if b >> 63 == 1 {
        !b
    } else {
        b | SIGN
    }
}

/// Rank of a score, ascending (`-0.0` equals `0.0`; NaN scores are not ranked, see `topk.rs`).
#[inline]
pub(crate) fn enc_score(v: f32) -> u64 {
    let f = if v == 0.0 { 0.0 } else { v };
    let b = f.to_bits() as u64;
    if b >> 31 == 1 {
        !b & 0xffff_ffff
    } else {
        b | 1 << 31
    }
}

/// A value of a column row.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Val {
    I(i64),
    F(f64),
    /// dictionary code
    C(u32),
}

/// A sort by a doc-valued column of one segment (see the module documentation).
pub(crate) struct ColKey {
    /// `None`: the segment has no such column (every row is missing)
    pub col: Option<Col>,
    /// the value index of the column, when the segment has one of the column's kind
    pub vix: Option<Arc<ValueIndex>>,
    /// the further values of the multi-valued rows when the key is the largest value
    pub largest: Option<Arc<MultiCol>>,
    pub kind: ColKind,
    pub desc: bool,
    pub missing_first: bool,
    /// the key of a row without a value
    pub missing: SK,
    /// the rank of such a row
    pub miss_rank: u64,
    /// some row of the segment has no value
    pub has_missing: bool,
    rows: u32,
}

impl ColKey {
    /// The key of `plan` on the segment; `None` when the column's type is not the kind the legacy key reads
    /// natively (the caller keeps the legacy source).
    pub(crate) fn new(plan: ColPlan, spec: &SortSpec, st: &SegState) -> EsResult<Option<ColKey>> {
        let col = Col::open(&st.seg, plan.col)?;
        let want = match plan.kind {
            ColKind::I => ColType::I64,
            ColKind::F => ColType::F64,
            ColKind::S => ColType::Keyword,
        };
        if col.as_ref().is_some_and(|c| c.ty() != want) {
            return Ok(None);
        }
        let ok_missing = matches!(
            (plan.kind, &plan.missing),
            (ColKind::I, SK::I(_)) | (ColKind::F, SK::F(_)) | (ColKind::S, SK::S(_))
        );
        if !ok_missing {
            return Ok(None);
        }
        let vix = match &col {
            Some(_) => st.seg.vix(plan.col)?.filter(|v| {
                v.kind()
                    == match plan.kind {
                        ColKind::I => VxKind::I64,
                        ColKind::F => VxKind::F64,
                        ColKind::S => VxKind::Code,
                    }
            }),
            None => None,
        };
        // the further values are read with the column's kind (`make_key` falls back to the column otherwise)
        if let Some(mv) = &plan.largest {
            let ok = matches!(
                (plan.kind, mv.vals()),
                (ColKind::I, MvVals::I(_)) | (ColKind::F, MvVals::F(_) | MvVals::I(_)) | (ColKind::S, MvVals::K(_))
            );
            if !ok {
                return Ok(None);
            }
        }
        let rows = st.seg.rows;
        let has_missing = match &col {
            None => rows > 0,
            Some(c) => (0..c.blocks()).any(|b| c.block_meta(b).null_count > 0),
        };
        let mut k = ColKey {
            col,
            vix,
            largest: plan.largest,
            kind: plan.kind,
            desc: spec.desc,
            missing_first: spec.missing_first,
            missing: plan.missing,
            miss_rank: 0,
            has_missing,
            rows,
        };
        let m = k.missing.clone();
        match k.rank_sk(&m)? {
            Some(r) => k.miss_rank = r,
            None => return Ok(None),
        }
        Ok(Some(k))
    }

    #[inline]
    fn flip(&self, x: u64) -> u64 {
        if self.desc {
            !x
        } else {
            x
        }
    }

    #[inline]
    pub(crate) fn rank_i(&self, v: i64) -> u64 {
        self.flip(enc_i(v))
    }

    #[inline]
    pub(crate) fn rank_f(&self, v: f64) -> u64 {
        self.flip(enc_f(v))
    }

    #[inline]
    pub(crate) fn rank_code(&self, c: u32) -> u64 {
        2 + 2 * if self.desc { (u32::MAX - c) as u64 } else { c as u64 }
    }

    /// Rank of a string against this segment's dictionary: a code's rank when the dictionary holds it, else the
    /// odd rank between the codes around it.
    pub(crate) fn rank_str(&self, s: &[u8]) -> EsResult<u64> {
        let (p, exact) = match &self.col {
            Some(c) => {
                let d = c.dict();
                let p = d.rank(s, false)?;
                let exact = p < d.len() && d.with(p, |b| b == s)?;
                (p as u64, exact)
            }
            None => (0, false),
        };
        let max = u32::MAX as u64;
        Ok(match (self.desc, exact) {
            (false, true) => 2 + 2 * p,
            (false, false) => 1 + 2 * p,
            (true, true) => 2 + 2 * (max - p),
            (true, false) => 3 + 2 * (max - p),
        })
    }

    /// The rank of a key (`None`: a key of another kind, which ranks cannot express).
    pub(crate) fn rank_sk(&self, k: &SK) -> EsResult<Option<u64>> {
        Ok(match (self.kind, k) {
            (ColKind::I, SK::I(v)) => Some(self.rank_i(*v)),
            (ColKind::F, SK::F(v)) => Some(self.rank_f(*v)),
            (ColKind::F, SK::I(v)) => Some(self.rank_f(*v as f64)),
            (ColKind::S, SK::S(None)) => Some(if self.missing_first { 0 } else { u64::MAX }),
            (ColKind::S, SK::S(Some(s))) => Some(self.rank_str(s.as_bytes())?),
            _ => None,
        })
    }

    /// The rank of the rows of a value-index group of key `key` (rows whose key is that value).
    #[inline]
    pub(crate) fn rank_of_vix_key(&self, key: i64) -> u64 {
        match self.kind {
            ColKind::I => self.rank_i(key),
            ColKind::F => self.rank_f(key_f64(key)),
            ColKind::S => self.rank_code(key as u32),
        }
    }

    #[inline]
    pub(crate) fn rank_val(&self, v: Option<Val>) -> u64 {
        match v {
            None => self.miss_rank,
            Some(Val::I(x)) => self.rank_i(x),
            Some(Val::F(x)) => self.rank_f(x),
            Some(Val::C(c)) => self.rank_code(c),
        }
    }

    pub(crate) fn cursor(&self) -> Option<ColCursor<'_>> {
        self.col.as_ref().map(|c| c.cursor())
    }

    /// The value the key of `row` is (`None`: no value). `cur`: a cursor of this key's column.
    #[inline]
    pub(crate) fn value(&self, cur: &mut Option<ColCursor<'_>>, row: u32) -> EsResult<Option<Val>> {
        if let Some(mv) = &self.largest {
            // further values ascend: the last one is the largest
            if let Some(i) = mv.range(row).last() {
                match (self.kind, mv.vals()) {
                    (ColKind::F, MvVals::F(v)) => return Ok(Some(Val::F(v.get(i)))),
                    (ColKind::F, MvVals::I(v)) => return Ok(Some(Val::F(v.get(i) as f64))),
                    (ColKind::I, MvVals::I(v)) => return Ok(Some(Val::I(v.get(i)))),
                    (ColKind::S, MvVals::K(c)) => return Ok(Some(Val::C(c.get(i)))),
                    _ => {}
                }
            }
        }
        let Some(cur) = cur.as_mut() else { return Ok(None) };
        Ok(match self.kind {
            ColKind::I => cur.i64(row)?.map(Val::I),
            ColKind::F => cur.f64(row)?.map(Val::F),
            ColKind::S => cur.code(row)?.map(Val::C),
        })
    }

    #[inline]
    pub(crate) fn rank(&self, cur: &mut Option<ColCursor<'_>>, row: u32) -> EsResult<u64> {
        Ok(self.rank_val(self.value(cur, row)?))
    }

    /// The string of a dictionary code, as the legacy column (`Dv::K`) holds it.
    pub(crate) fn string(&self, code: u32) -> EsResult<Option<Arc<str>>> {
        let Some(c) = &self.col else { return Ok(None) };
        if code >= c.dict().len() {
            return Ok(None);
        }
        let b = c.dict().get(code)?;
        Ok(Some(Arc::from(String::from_utf8_lossy(&b).as_ref())))
    }

    /// The key of a value (`None`: the row has none).
    pub(crate) fn key_of(&self, v: Option<Val>) -> EsResult<SK> {
        Ok(match v {
            None => self.missing.clone(),
            Some(Val::I(x)) => SK::I(x),
            Some(Val::F(x)) => SK::F(x),
            Some(Val::C(c)) => match self.string(c)? {
                Some(s) => SK::S(Some(s)),
                // (a code outside the dictionary: the legacy key of the largest value is then no value)
                None if self.largest.is_some() => SK::S(None),
                None => self.missing.clone(),
            },
        })
    }

    pub(crate) fn key(&self, cur: &mut Option<ColCursor<'_>>, row: u32) -> EsResult<SK> {
        self.key_of(self.value(cur, row)?)
    }

    /// The key of a value-index key.
    pub(crate) fn key_of_vix(&self, key: i64) -> EsResult<SK> {
        self.key_of(Some(match self.kind {
            ColKind::I => Val::I(key),
            ColKind::F => Val::F(key_f64(key)),
            ColKind::S => Val::C(key as u32),
        }))
    }

    /// The best key a row of this segment can have (`None`: not known), from the value index or else the
    /// column's block statistics, and the missing key when some row has no value. No row of the segment has
    /// a key better than it.
    pub(crate) fn best(&self) -> EsResult<Option<SK>> {
        let mut best: Option<(u64, SK)> = None;
        let mut offer = |r: u64, k: &dyn Fn() -> EsResult<SK>| -> EsResult<()> {
            if best.as_ref().is_none_or(|b| r < b.0) {
                best = Some((r, k()?));
            }
            Ok(())
        };
        if self.has_missing {
            offer(self.miss_rank, &|| Ok(self.missing.clone()))?;
        }
        match (&self.col, &self.vix) {
            (None, _) => {}
            (Some(_), Some(vx)) => {
                for key in [vx.min(), vx.max()].into_iter().flatten() {
                    offer(self.rank_of_vix_key(key), &|| self.key_of_vix(key))?;
                }
            }
            (Some(c), None) => {
                if self.largest.is_some() {
                    // the further values are outside the block statistics
                    return Ok(None);
                }
                for b in 0..c.blocks() {
                    let m = c.block_meta(b);
                    if m.has_minmax {
                        for x in [m.min, m.max] {
                            let v = match self.kind {
                                ColKind::I => Val::I(x as i64),
                                ColKind::F => Val::F(f64::from_bits(x)),
                                ColKind::S => Val::C(x as u32),
                            };
                            offer(self.rank_val(Some(v)), &|| self.key_of(Some(v)))?;
                        }
                    }
                    if m.has_nan {
                        offer(self.rank_f(f64::NAN), &|| Ok(SK::F(f64::NAN)))?;
                    }
                    if !m.has_minmax && !m.has_nan && (m.null_count as usize) < c.rows_in_block(b) {
                        return Ok(None);
                    }
                }
            }
        }
        Ok(best.map(|b| b.1))
    }

    /// Best and worst rank of the rows of block `b` of the column (`None`: not known), from its statistics.
    pub(crate) fn block_ranks(&self, b: usize) -> Option<(u64, u64)> {
        let c = self.col.as_ref()?;
        if self.largest.is_some() {
            return None;
        }
        let m = c.block_meta(b);
        let (mut best, mut worst) = (u64::MAX, 0u64);
        let mut take = |r: u64| {
            best = best.min(r);
            worst = worst.max(r);
        };
        if m.has_minmax {
            for x in [m.min, m.max] {
                take(self.rank_val(Some(match self.kind {
                    ColKind::I => Val::I(x as i64),
                    ColKind::F => Val::F(f64::from_bits(x)),
                    ColKind::S => Val::C(x as u32),
                })));
            }
        }
        if m.has_nan {
            take(self.rank_f(f64::NAN));
        }
        if m.null_count > 0 {
            take(self.miss_rank);
        }
        if !m.has_minmax && !m.has_nan && (m.null_count as usize) < c.rows_in_block(b) {
            return None;
        }
        Some((best, worst))
    }

    /// The value-index key to seek to so that the walk starts at or before the group of rank of `k`
    /// (`None`: from the start).
    pub(crate) fn seek_key(&self, k: &SK) -> EsResult<Option<i64>> {
        Ok(match (self.kind, k) {
            (ColKind::I, SK::I(v)) => Some(*v),
            (ColKind::F, SK::F(_) | SK::I(_)) => {
                let v = match k {
                    SK::F(v) => *v,
                    SK::I(v) => *v as f64,
                    _ => return Ok(None),
                };
                // the two zero keys share a rank: start at the first of them in the walk's direction
                Some(if v == 0.0 {
                    f64_key(if self.desc { 0.0 } else { -0.0 })
                } else {
                    f64_key(v)
                })
            }
            (ColKind::S, SK::S(Some(s))) => match &self.col {
                Some(c) => Some(c.dict().rank(s.as_bytes(), false)? as i64),
                None => None,
            },
            _ => None,
        })
    }

    pub(crate) fn rows(&self) -> u32 {
        self.rows
    }

    /// The kind of key and the missing key (see `KeyIx::like`).
    pub(crate) fn like(&self) -> (SK, Option<SK>) {
        (
            match self.kind {
                ColKind::I => SK::I(0),
                ColKind::F => SK::F(0.0),
                ColKind::S => SK::S(None),
            },
            Some(self.missing.clone()),
        )
    }
}

/// The key of one sort spec on one segment.
pub(crate) enum KeyIx {
    Col(ColKey),
    Score,
    Doc,
    ShardDoc,
    Legacy(KeySrc),
}

impl KeyIx {
    /// The key of `spec` on the segment (errors: those the legacy key sources give).
    pub(crate) fn of(spec: &SortSpec, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<KeyIx> {
        match &spec.field {
            SortField::Score => return Ok(KeyIx::Score),
            SortField::Doc => return Ok(KeyIx::Doc),
            SortField::ShardDoc => return Ok(KeyIx::ShardDoc),
            _ => {}
        }
        Ok(match key_plan(spec, ctx, st)? {
            KeyPlan::Src(k) => KeyIx::Legacy(k),
            KeyPlan::Col(p) => {
                let col = p.col;
                let kind = p.kind;
                let largest = p.largest.clone();
                let missing = p.missing.clone();
                match ColKey::new(p, spec, st)? {
                    Some(c) => KeyIx::Col(c),
                    None => KeyIx::Legacy(super::super::search::col_plan_src(
                        ColPlan {
                            col,
                            kind,
                            largest,
                            missing,
                        },
                        st,
                    )?),
                }
            }
        })
    }

    /// The keys of every spec on the segment.
    pub(crate) fn all(specs: &[SortSpec], ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Vec<KeyIx>> {
        specs.iter().map(|s| KeyIx::of(s, ctx, st)).collect()
    }

    /// The kind of key and the missing key (what a `null` in `search_after` stands for).
    pub(crate) fn like(&self) -> (SK, Option<SK>) {
        match self {
            KeyIx::Col(c) => c.like(),
            KeyIx::Score => (SK::Score(0.0), None),
            KeyIx::Doc | KeyIx::ShardDoc => (SK::I(0), None),
            KeyIx::Legacy(s) => src_like(s),
        }
    }
}

/// Reads the keys of rows of one segment (one column cursor per column key).
pub(crate) struct RowKeys<'a> {
    pub ixs: &'a [KeyIx],
    curs: Vec<Option<ColCursor<'a>>>,
    shard_idx: usize,
    doc_base: i64,
    scores: Option<&'a [f32]>,
    /// the first sort is descending
    desc0: bool,
}

impl<'a> RowKeys<'a> {
    pub(crate) fn new(
        ixs: &'a [KeyIx],
        specs: &[SortSpec],
        shard_idx: usize,
        doc_base: i64,
        scores: Option<&'a [f32]>,
    ) -> RowKeys<'a> {
        let curs = ixs
            .iter()
            .map(|k| match k {
                KeyIx::Col(c) => c.cursor(),
                _ => None,
            })
            .collect();
        RowKeys {
            ixs,
            curs,
            shard_idx,
            doc_base,
            scores,
            desc0: specs.first().is_some_and(|s| s.desc),
        }
    }

    #[inline]
    pub(crate) fn score(&self, row: u32) -> f32 {
        self.scores.map_or(f32::NAN, |s| s[row as usize])
    }

    #[inline]
    pub(crate) fn doc(&self, row: u32) -> i64 {
        self.doc_base + row as i64
    }

    #[inline]
    fn shard_doc(&self, row: u32) -> i64 {
        ((self.shard_idx as i64) << 32) | self.doc(row)
    }

    /// The key of spec `i` of `row`.
    pub(crate) fn key(&mut self, i: usize, row: u32) -> EsResult<SK> {
        let score = self.score(row);
        let (doc, sd) = (self.doc(row), self.shard_doc(row));
        Ok(match &self.ixs[i] {
            KeyIx::Col(c) => c.key(&mut self.curs[i], row)?,
            KeyIx::Score => SK::Score(score),
            KeyIx::Doc => SK::I(doc),
            KeyIx::ShardDoc => SK::I(sd),
            KeyIx::Legacy(s) => make_key(s, row, score, doc, sd),
        })
    }

    /// The keys of specs `from..` of `row`.
    pub(crate) fn keys_from(&mut self, from: usize, row: u32) -> EsResult<Vec<SK>> {
        (from..self.ixs.len()).map(|i| self.key(i, row)).collect()
    }

    /// The rank of the first key of `row` (a column key; `_doc`/`_shard_doc`; `_score` with the scores, all
    /// equal without them; a legacy key ranks every row alike).
    #[inline]
    pub(crate) fn rank0(&mut self, row: u32) -> EsResult<u64> {
        let flip = |x: u64, d: bool| if d { !x } else { x };
        Ok(match &self.ixs[0] {
            KeyIx::Col(c) => c.rank(&mut self.curs[0], row)?,
            KeyIx::Doc | KeyIx::ShardDoc => flip(row as u64, self.desc0),
            KeyIx::Score => match self.scores {
                Some(s) => flip(enc_score(s[row as usize]), self.desc0),
                None => 0,
            },
            KeyIx::Legacy(_) => 0,
        })
    }

    /// The runtime error a legacy key source (a script) met, if any.
    pub(crate) fn errors(&self) -> EsResult<()> {
        for k in self.ixs {
            if let KeyIx::Legacy(s) = k {
                key_errors(std::slice::from_ref(s))?;
            }
        }
        Ok(())
    }
}

/// `search_after` keys converted for a segment's keys (as `search::after_for_segment` does for the legacy
/// sources).
pub(crate) fn after_for(specs: &[SortSpec], after: &[SK], ixs: &[KeyIx]) -> EsResult<Vec<SK>> {
    let likes: Vec<(SK, Option<SK>)> = ixs.iter().map(KeyIx::like).collect();
    after_with(specs, after, &likes)
}

/// Where hits start: rows after a `search_after` key, or after a scroll's last hit.
pub(crate) enum StartAt<'a> {
    After(Vec<SK>),
    Cursor(&'a Cursor),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::{cmp_keys, SortField};

    fn spec(desc: bool) -> SortSpec {
        SortSpec {
            field: SortField::Field("x".into()),
            desc,
            missing_first: false,
            missing_value: None,
            mode: None,
        }
    }

    /// The ranks order and tie exactly as `cmp_keys` does.
    #[test]
    fn ranks_follow_cmp_keys() {
        let fs = [
            f64::NEG_INFINITY,
            -1e300,
            -2.5,
            -0.0,
            0.0,
            1e-300,
            2.5,
            f64::INFINITY,
            f64::NAN,
            -f64::NAN,
        ];
        let is = [i64::MIN, -7, -1, 0, 1, 7, i64::MAX];
        for desc in [false, true] {
            let s = [spec(desc)];
            let flip = |x: u64| if desc { !x } else { x };
            for a in fs {
                for b in fs {
                    let o = cmp_keys(&s, &[SK::F(a)], &[SK::F(b)]);
                    assert_eq!(flip(enc_f(a)).cmp(&flip(enc_f(b))), o, "{a} {b} desc {desc}");
                }
            }
            for a in is {
                for b in is {
                    let o = cmp_keys(&s, &[SK::I(a)], &[SK::I(b)]);
                    assert_eq!(flip(enc_i(a)).cmp(&flip(enc_i(b))), o, "{a} {b} desc {desc}");
                }
            }
            let ss = [f32::NEG_INFINITY, -1.5, -0.0, 0.0, 0.25, 3.0, f32::INFINITY];
            for a in ss {
                for b in ss {
                    let o = cmp_keys(&s, &[SK::Score(a)], &[SK::Score(b)]);
                    assert_eq!(flip(enc_score(a)).cmp(&flip(enc_score(b))), o, "{a} {b} desc {desc}");
                }
            }
        }
    }
}
