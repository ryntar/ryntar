//! The clause model (plan task 3.1): a query compiled for one segment into a tree of clauses that can estimate
//! their matches, produce them as a bitmap (all of them, those of a row window, or those of a candidate set),
//! test single rows, give the constant score of their matches, and say when they are a plain key range of one
//! column.
//!
//! **Row set of a clause.** Every clause stands for one set `M` of rows of the segment, deleted rows included or
//! not as is cheapest for it; only `M − deletes` is defined by the query. `bitmap`, `verifier`, `est` and
//! `as_key_range` all describe that same `M`:
//! - `bitmap(None) == M`, `bitmap(Some(Rows(w))) == M ∩ w`, `bitmap(Some(Set(s))) == M ∩ s`;
//! - `verifier().matches(r) == (r ∈ M)` for every row `r < rows`;
//! - `est().rows >= |M|`, and `== |M|` when `est().exact`;
//! - `as_key_range() == Some(k)` ⇒ `M` = rows with at least one value of column `k.col` whose key (`vix.rs`) is in
//!   `k.lo..=k.hi`.
//!
//! So the live matches are `bitmap(..) − deletes` ([`super::live_matches`]), and an exact total of a segment
//! with deletes is `est.rows − |{d ∈ deletes : verifier(d)}|`.
//!
//! **Scores.** `const_score` is `Some(s)` when every match scores `s` exactly as the legacy evaluator scores it
//! (bit for bit). A clause compiled without scores needed (`scored && ctx.scores` false) reports `Some(0.0)`:
//! nothing is to be scored. `None`: the scores differ per row; until stage 6 (`scorer`) the caller takes them
//! from the legacy evaluator.

use super::conj;
use super::leaf_basic::{ConstScore, IdsLeaf, LegacyClause, MatchAll, MatchNone};
use super::leaf_col::{kw_term_score, ColLeaf};
use super::leaf_exists::ExistsLeaf;
use crate::error::EsResult;
use crate::index::SegState;
use crate::mapping::FType;
use crate::query::{range_pred, term_pred, terms_pred, value_text, ShardCtx, Q};
use crate::vix::VxKind;
use roaring::RoaringBitmap;
use serde_json::Value as J;

/// Estimated matches of a clause: an upper bound of `|M|`, exact when `exact` (see the module documentation).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Est {
    pub rows: u64,
    pub exact: bool,
}

impl Est {
    pub fn exact(rows: u64) -> Est {
        Est { rows, exact: true }
    }
    pub fn bound(rows: u64) -> Est {
        Est { rows, exact: false }
    }
}

/// Where matches are wanted: a window of rows, or a set of candidate rows.
#[derive(Clone, Debug)]
pub enum Within<'a> {
    Rows(std::ops::Range<u32>),
    Set(&'a RoaringBitmap),
}

/// Per-row test of a clause (point reads of columns).
pub trait Verifier {
    fn matches(&mut self, row: u32) -> EsResult<bool>;
}

/// Per-row scores of a clause that has no constant score (stage 6).
pub trait Scorer {
    fn score(&mut self, row: u32) -> EsResult<f32>;
}

/// `M` is exactly: rows with at least one value of column `col` whose value-index key (`vix.rs`: integers as is,
/// doubles through `f64_key`, keywords/ip/version as the segment's dictionary code) is in `lo..=hi`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyRange {
    pub col: u32,
    pub kind: VxKind,
    pub lo: i64,
    pub hi: i64,
}

/// A query compiled for one segment (see the module documentation for the contract).
pub trait Clause: Send + Sync {
    /// Matches, deleted rows not subtracted.
    fn est(&self) -> Est;
    /// All matches, or the matches inside `within` (a row window or a candidate set).
    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap>;
    /// Per-row test by column point access, when the clause has one.
    fn verifier(&self) -> Option<Box<dyn Verifier + '_>>;
    /// Constant score of every match (filters, match_all, constant-score leaves); `None`: needs a scorer.
    fn const_score(&self) -> Option<f32>;
    /// Stage 6; `Ok(None)` for now.
    fn scorer(&self) -> EsResult<Option<Box<dyn Scorer + '_>>> {
        Ok(None)
    }
    /// The clause is exactly "key of column c in [lo, hi]" (lets a sort or a histogram be answered by the index).
    fn as_key_range(&self) -> Option<KeyRange> {
        None
    }
    /// Short name of the physical clause (profiles, tests).
    fn name(&self) -> &'static str;
}

/// `b ∩ within`.
pub(crate) fn restrict(b: &mut RoaringBitmap, within: Option<&Within>) {
    match within {
        None => {}
        Some(Within::Rows(w)) => {
            if w.start > 0 {
                b.remove_range(..w.start);
            }
            b.remove_range(w.end..);
        }
        Some(Within::Set(s)) => *b &= *s,
    }
}

/// All rows of a segment of `rows` rows inside `within`.
pub(crate) fn universe(rows: u32, within: Option<&Within>) -> RoaringBitmap {
    match within {
        None => {
            let mut b = RoaringBitmap::new();
            b.insert_range(0..rows);
            b
        }
        Some(Within::Rows(w)) => {
            let mut b = RoaringBitmap::new();
            b.insert_range(w.start.min(rows)..w.end.min(rows));
            b
        }
        Some(Within::Set(s)) => {
            let mut b = (*s).clone();
            b.remove_range(rows..);
            b
        }
    }
}

/// The score of a constant clause: `boost` when scores are needed, else 0 (nothing is scored).
pub(crate) fn score_of(need: bool, v: f32) -> Option<f32> {
    Some(if need { v } else { 0.0 })
}

/// Compiles `q` for the segment `st`. `scored`: the clause is in query context (scores wanted where the
/// context computes them, `ctx.scores`). Every query compiles: what has no native clause (yet) becomes a
/// [`LegacyClause`] that evaluates it once with `ctx.eval`. Errors are those `ctx.eval` reports.
pub fn compile(ctx: &ShardCtx, q: &Q, st: &SegState, scored: bool) -> EsResult<Box<dyn Clause>> {
    let need = scored && ctx.scores;
    let rows = st.seg.rows;
    let legacy = || -> EsResult<Box<dyn Clause>> { Ok(Box::new(LegacyClause::new(ctx, q, st, scored)?)) };
    // inside a nested query the segments are tables of nested objects with their own rules
    if ctx.scope.is_some() {
        return legacy();
    }
    if let Some(f) = q.searched_field().and_then(|f| ctx.mapping.get(f)) {
        if f.declared.as_deref() == Some("histogram") {
            return legacy();
        }
    }
    // `_id` (the id table) and `_ignored` (a per-segment map), as `ShardCtx::id_query` / `ignored_query`
    const ID: &str = "_id";
    match q {
        Q::Term { field, value, boost } if field == ID => {
            return Ok(Box::new(IdsLeaf::new(st, std::iter::once(value_text(value)), score_of(need, *boost))));
        }
        Q::Terms { field, values, boost } if field == ID => {
            return Ok(Box::new(IdsLeaf::new(st, values.iter().map(value_text), score_of(need, *boost))));
        }
        Q::Match {
            field, query, boost, ..
        }
        | Q::MatchPhrase {
            field, query, boost, ..
        } if field == ID => {
            return Ok(Box::new(IdsLeaf::new(st, std::iter::once(query.clone()), score_of(need, *boost))));
        }
        Q::Exists { field, boost } if field == ID => return Ok(Box::new(MatchAll::new(rows, score_of(need, *boost)))),
        Q::Prefix { field, .. } | Q::Range { field, .. } if field == ID => return legacy(),
        Q::Term { field, .. }
        | Q::Match { field, .. }
        | Q::Terms { field, .. }
        | Q::Exists { field, .. }
        | Q::Prefix { field, .. }
            if field == "_ignored" =>
        {
            return legacy()
        }
        _ => {}
    }
    Ok(match q {
        Q::Named { query, .. } => return compile(ctx, query, st, scored),
        Q::MatchAll(b) => Box::new(MatchAll::new(rows, score_of(need, *b))),
        Q::IndexName { names, pattern, boost } if Q::index_name_matches(names, pattern, &ctx.index.name) => {
            Box::new(MatchAll::new(rows, score_of(need, *boost)))
        }
        Q::IndexName { .. } | Q::MatchNone => Box::new(MatchNone::new(Some(0.0))),
        Q::Term { field, value, boost } => {
            let Some(f) = ctx.mapping.get(field) else {
                return Ok(Box::new(MatchNone::new(score_of(need, *boost))));
            };
            if f.ty.is_text() || matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
                return legacy();
            }
            let pred = term_pred(f, value)?;
            let score = if need && matches!(f.ty, FType::Keyword { .. } | FType::Version) {
                // term over keyword in query context: BM25 without norms (a version by its key)
                let key;
                let value = if matches!(f.ty, FType::Version) {
                    key = J::String(crate::version::key(&value_text(value)));
                    &key
                } else {
                    value
                };
                kw_term_score(ctx, field, value, *boost)?
            } else {
                *boost
            };
            match ColLeaf::new(st, pred, score_of(need, score), "term")? {
                Some(c) => Box::new(c),
                None => return legacy(),
            }
        }
        Q::Terms { field, values, boost } => {
            let Some(f) = ctx.mapping.get(field) else {
                return Ok(Box::new(MatchNone::new(score_of(need, *boost))));
            };
            if matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
                return legacy();
            }
            match ColLeaf::new(st, terms_pred(f, values)?, score_of(need, *boost), "terms")? {
                Some(c) => Box::new(c),
                None => return legacy(),
            }
        }
        Q::Range {
            field,
            gt,
            gte,
            lt,
            lte,
            boost,
            date,
            ..
        } => {
            let Some(f) = ctx.mapping.get(field) else {
                return Ok(Box::new(MatchNone::new(score_of(need, *boost))));
            };
            if matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
                return legacy();
            }
            match ColLeaf::new(st, range_pred(f, gt, gte, lt, lte, date)?, score_of(need, *boost), "range")? {
                Some(c) => Box::new(c),
                None => return legacy(),
            }
        }
        Q::Exists { field, boost } => {
            let fields: Vec<_> = ctx
                .mapping
                .matching(field)
                .into_iter()
                .chain(ctx.mapping.matching(&format!("{field}.*")))
                .collect();
            // text fields: presence comes from the text index
            if fields.iter().any(|f| f.ty.is_text()) {
                return legacy();
            }
            let cols: Vec<u32> = fields.iter().map(|f| f.col).collect();
            Box::new(ExistsLeaf::new(st, &cols, score_of(need, *boost))?)
        }
        Q::Ids(ids) => Box::new(IdsLeaf::new(st, ids.iter().cloned(), score_of(need, 1.0))),
        Q::ConstantScore { filter, boost } => {
            let inner = compile(ctx, filter, st, false)?;
            Box::new(ConstScore::new(inner, score_of(need, *boost)))
        }
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            msm,
            boost,
        } => match conj::compile_bool(ctx, st, must, filter, should, must_not, msm.as_ref(), *boost, need)? {
            Some(c) => c,
            None => return legacy(),
        },
        _ => return legacy(),
    })
}

/// Builds a bitmap from 64-row words given in ascending row order, one 8 KB container image at a time (the way
/// the core scan builds its results, without a per-row insert and without a buffer sized by the segment).
pub(crate) struct BitSink {
    out: RoaringBitmap,
    /// high 16 bits of the rows of `words`
    key: u32,
    words: Vec<u64>,
    dirty: bool,
}

impl BitSink {
    pub(crate) fn new() -> BitSink {
        BitSink {
            out: RoaringBitmap::new(),
            key: 0,
            words: vec![0u64; 1024],
            dirty: false,
        }
    }

    /// Rows `row0 + i` for the set bits `i` of `w`.
    #[inline]
    pub(crate) fn put_word(&mut self, row0: u32, w: u64) {
        if w == 0 {
            return;
        }
        let off = (row0 & 0xFFFF) as usize;
        let room = 65536 - off;
        if room >= 64 {
            self.or_at(row0 >> 16, off, w);
        } else {
            self.or_at(row0 >> 16, off, w & ((1u64 << room) - 1));
            self.or_at((row0 >> 16) + 1, 0, w >> room);
        }
    }

    /// The rows `r` (all at or after the rows given so far).
    pub(crate) fn put_range(&mut self, r: std::ops::Range<u32>) {
        self.out.insert_range(r);
    }

    #[inline]
    fn or_at(&mut self, key: u32, off: usize, w: u64) {
        if w == 0 {
            return;
        }
        if key != self.key {
            self.flush();
            self.key = key;
        }
        let (i, sh) = (off / 64, off % 64);
        self.words[i] |= w << sh;
        if sh != 0 {
            let spill = w >> (64 - sh);
            if spill != 0 {
                self.words[i + 1] |= spill;
            }
        }
        self.dirty = true;
    }

    fn flush(&mut self) {
        if !self.dirty {
            return;
        }
        self.dirty = false;
        let n: u32 = self.words.iter().map(|w| w.count_ones()).sum();
        let base = self.key << 16;
        // exactly 4096 rows go in as values: `from_lsb0_bytes` would give a bitset container, which the Roaring
        // invariant (arrays up to 4096 values) and the bitmap's equality do not expect
        let b = if n == 4096 {
            let words = &self.words;
            RoaringBitmap::from_sorted_iter(words.iter().enumerate().flat_map(|(i, &w)| {
                (0..64u32).filter(move |b| w >> b & 1 == 1).map(move |b| base | (i as u32 * 64 + b))
            }))
            .unwrap_or_default()
        } else {
            let mut bytes = Vec::with_capacity(8192);
            for w in &self.words {
                bytes.extend_from_slice(&w.to_le_bytes());
            }
            RoaringBitmap::from_lsb0_bytes(base, &bytes)
        };
        self.out |= b;
        self.words.iter_mut().for_each(|w| *w = 0);
    }

    pub(crate) fn finish(mut self) -> RoaringBitmap {
        self.flush();
        self.out
    }
}
