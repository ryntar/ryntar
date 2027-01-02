//! Leaves without column access: `match_all`, `match_none`, `ids`, the `constant_score` wrapper, and the
//! [`LegacyClause`] that serves any other query from one evaluation by the legacy evaluator.

use super::clause::{universe, Clause, Est, KeyRange, Verifier, Within};
use crate::error::EsResult;
use crate::index::SegState;
use crate::query::{ShardCtx, Q};
use roaring::RoaringBitmap;

/// Every row of the segment.
pub(crate) struct MatchAll {
    rows: u32,
    score: Option<f32>,
}

impl MatchAll {
    pub(crate) fn new(rows: u32, score: Option<f32>) -> MatchAll {
        MatchAll { rows, score }
    }
}

struct Always;
impl Verifier for Always {
    fn matches(&mut self, _row: u32) -> EsResult<bool> {
        Ok(true)
    }
}

impl Clause for MatchAll {
    fn est(&self) -> Est {
        Est::exact(self.rows as u64)
    }
    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        Ok(universe(self.rows, within))
    }
    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        Some(Box::new(Always))
    }
    fn const_score(&self) -> Option<f32> {
        self.score
    }
    fn name(&self) -> &'static str {
        "match_all"
    }
}

/// No row.
pub(crate) struct MatchNone {
    score: Option<f32>,
}

impl MatchNone {
    pub(crate) fn new(score: Option<f32>) -> MatchNone {
        MatchNone { score }
    }
}

pub(crate) struct Never;
impl Verifier for Never {
    fn matches(&mut self, _row: u32) -> EsResult<bool> {
        Ok(false)
    }
}

impl Clause for MatchNone {
    fn est(&self) -> Est {
        Est::exact(0)
    }
    fn bitmap(&self, _within: Option<&Within>) -> EsResult<RoaringBitmap> {
        Ok(RoaringBitmap::new())
    }
    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        Some(Box::new(Never))
    }
    fn const_score(&self) -> Option<f32> {
        self.score
    }
    fn name(&self) -> &'static str {
        "match_none"
    }
}

/// A fixed set of rows (computed at compile time: `ids` through the id table, and the legacy clause).
struct SetVerifier<'a>(&'a RoaringBitmap);
impl Verifier for SetVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        Ok(self.0.contains(row))
    }
}

fn set_bitmap(set: &RoaringBitmap, within: Option<&Within>) -> RoaringBitmap {
    match within {
        Some(Within::Set(s)) => set & *s,
        // a window costs its own containers, not a copy of the whole set
        Some(Within::Rows(w)) => {
            let mut b = RoaringBitmap::new();
            b.insert_range(w.clone());
            b &= set;
            b
        }
        None => set.clone(),
    }
}

/// `ids` and `term`/`terms`/`match` on `_id`: the rows of the ids in the segment's id table. A deleted row whose
/// id is looked up is in the set (deletes are the caller's), exactly as the legacy lookup finds it.
pub(crate) struct IdsLeaf {
    rows: RoaringBitmap,
    score: Option<f32>,
}

impl IdsLeaf {
    pub(crate) fn new(st: &SegState, ids: impl Iterator<Item = String>, score: Option<f32>) -> IdsLeaf {
        let mut rows = RoaringBitmap::new();
        for id in ids {
            crate::util::paced(16);
            if let Some(r) = st.seg.idt.row_of(id.as_str()) {
                rows.insert(r);
            }
        }
        st.seg
            .usage
            .read(crate::usage::ID, crate::usage::TERMS | crate::usage::POSTINGS);
        IdsLeaf { rows, score }
    }
}

impl Clause for IdsLeaf {
    fn est(&self) -> Est {
        Est::exact(self.rows.len())
    }
    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        Ok(set_bitmap(&self.rows, within))
    }
    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        Some(Box::new(SetVerifier(&self.rows)))
    }
    fn const_score(&self) -> Option<f32> {
        self.score
    }
    fn name(&self) -> &'static str {
        "ids"
    }
}

/// `constant_score`: the filter's rows, the boost as the score.
pub(crate) struct ConstScore {
    inner: Box<dyn Clause>,
    score: Option<f32>,
}

impl ConstScore {
    pub(crate) fn new(inner: Box<dyn Clause>, score: Option<f32>) -> ConstScore {
        ConstScore { inner, score }
    }
}

impl Clause for ConstScore {
    fn est(&self) -> Est {
        self.inner.est()
    }
    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        self.inner.bitmap(within)
    }
    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        self.inner.verifier()
    }
    fn const_score(&self) -> Option<f32> {
        self.score
    }
    fn as_key_range(&self) -> Option<KeyRange> {
        self.inner.as_key_range()
    }
    fn keys(&self, col: u32) -> Option<&[(i64, i64)]> {
        self.inner.keys(col)
    }
    fn key_tests<'a>(&'a self, col: u32, out: &mut Vec<super::clause::KeyTest<'a>>) {
        self.inner.key_tests(col, out)
    }
    fn geo_total(&self, st: &SegState, col: u32) -> EsResult<Option<crate::geototals::Total>> {
        self.inner.geo_total(st, col)
    }
    fn min_rows(&self) -> u64 {
        self.inner.min_rows()
    }
    fn count(&self, deletes: Option<&RoaringBitmap>) -> EsResult<Option<u64>> {
        self.inner.count(deletes)
    }
    fn as_term(&self) -> Option<Option<&super::leaf_text::TermDocs>> {
        self.inner.as_term()
    }
    fn name(&self) -> &'static str {
        "constant_score"
    }
}

/// Any query without a native clause: evaluated once by the legacy evaluator (`ShardCtx::eval`), its matches
/// served from the materialized bitmap. Its constant score is known from the query alone (a native leaf that fell
/// back passes it; otherwise `ShardCtx::uniform_score`), never observed from the scores of one segment: a constant
/// score holds for every segment of the shard. Without one, the per-row scores of the evaluation are kept for
/// [`Clause::take_scores`].
pub(crate) struct LegacyClause {
    docs: RoaringBitmap,
    score: Option<f32>,
    scores: Option<Vec<f32>>,
}

impl LegacyClause {
    /// The clause of rows the legacy evaluation would give, found another way, with the score of every match
    /// (as [`LegacyClause::new`] with a known score; `score_of(need, boost)` is `Some(0.0)` when nothing is
    /// scored, as `new` gives then).
    pub(crate) fn with_docs(ctx: &ShardCtx, docs: RoaringBitmap, score: Option<f32>) -> EsResult<LegacyClause> {
        ctx.mem.reserve(crate::qmem::bitmap_bytes(&docs), "<legacy_clause>")?;
        Ok(LegacyClause {
            docs,
            score,
            scores: None,
        })
    }

    /// `known`: the score of every match when the caller knows it (`None`: from `uniform_score`, else per row).
    pub(crate) fn new(
        ctx: &ShardCtx,
        q: &Q,
        st: &SegState,
        scored: bool,
        known: Option<f32>,
    ) -> EsResult<LegacyClause> {
        // (a known score needs no scores from the evaluation)
        let r = ctx.eval(q, st, scored && known.is_none())?;
        ctx.mem.reserve(
            crate::qmem::bitmap_bytes(&r.docs) + r.scores.as_ref().map_or(0, |s| s.len() * 4),
            "<legacy_clause>",
        )?;
        if !(scored && ctx.scores) {
            return Ok(LegacyClause {
                docs: r.docs,
                score: Some(0.0),
                scores: None,
            });
        }
        let score = match known {
            Some(v) => Some(v),
            None if matches!(q, Q::MatchAll(_) | Q::ConstantScore { .. } | Q::Term { .. }) => {
                ctx.uniform_score(q).ok().flatten()
            }
            None => None,
        };
        let scores = if score.is_none() { r.scores } else { None };
        Ok(LegacyClause {
            docs: r.docs,
            score,
            scores,
        })
    }
}

impl Clause for LegacyClause {
    fn est(&self) -> Est {
        Est::exact(self.docs.len())
    }
    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        Ok(set_bitmap(&self.docs, within))
    }
    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        Some(Box::new(SetVerifier(&self.docs)))
    }
    fn const_score(&self) -> Option<f32> {
        self.score
    }
    fn take_scores(self: Box<Self>) -> Option<Vec<f32>> {
        self.scores
    }
    fn name(&self) -> &'static str {
        "legacy"
    }
}
