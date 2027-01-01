//! The `nested` query on the clause executor (plan stage 8).
//!
//! The inner query compiles against the table of the nested path (a segment whose rows are the objects,
//! `ShardCtx::table`) with the context of that path; its matches become rows of this level through the join
//! array of the table (the enclosing row of every object, never decreasing: the objects of one row are
//! consecutive). `M` of the clause is the set of rows that have at least one matching object, which is what
//! `ShardCtx::eval_nested` gives. The tables have no deletes of their own: an object of a deleted row may
//! match, and its row is deleted at this level, where the caller subtracts it.
//!
//! - all matches, or those of a row window: the inner matches among the objects of those rows, mapped up;
//! - the matches among candidate rows: per candidate, its objects through the inner verifier (stopping at
//!   the first match) when the candidates are few, else the inner matches among the candidates' objects;
//! - scores: constant when the inner query's score is (score modes `avg`, `min`, `max`: the inner constant,
//!   exactly as the legacy accumulation in double precision gives it; `none`: 0). A scored `nested` whose
//!   inner query has per-row scores, or a `sum`, stays on the legacy evaluation.

use super::clause::{compile, Clause, Est, Verifier, Within};
use super::leaf_basic::{LegacyClause, MatchNone};
use crate::error::EsResult;
use crate::index::{Seg, SegState};
use crate::mapping::FType;
use crate::nested::{inside, join_rows, not_inside, not_nested, NestedQ, ScoreMode};
use crate::query::{ShardCtx, Q};
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use std::borrow::Cow;

/// The join array of a table seen from a level: owned by the segment of the documents when it is one of its
/// arrays, else computed.
pub(crate) enum Join {
    /// `nested[ti].dir.root` of the segment
    Root(Arc<Seg>, usize),
    /// `nested[ti].dir.parent` of the segment
    Parent(Arc<Seg>, usize),
    Owned(Vec<u32>),
}

impl Join {
    /// The join of table `ti` of the documents' segment `root` to the level `scope`.
    pub(crate) fn of(root: &Arc<Seg>, ti: usize, scope: Option<&str>) -> EsResult<Join> {
        Ok(match join_rows(root, ti, scope)? {
            Cow::Owned(v) => Join::Owned(v),
            Cow::Borrowed(_) if scope.is_none() => Join::Root(root.clone(), ti),
            Cow::Borrowed(_) => Join::Parent(root.clone(), ti),
        })
    }

    pub(crate) fn rows(&self) -> &[u32] {
        match self {
            Join::Root(s, ti) => &s.nested[*ti].dir.root,
            Join::Parent(s, ti) => s.nested[*ti].dir.parent.as_ref().map_or(&[][..], |p| &p.1[..]),
            Join::Owned(v) => v,
        }
    }
}

/// The objects (rows of the table) of the rows `w` of this level.
fn object_range(join: &[u32], w: &std::ops::Range<u32>) -> std::ops::Range<u32> {
    let a = join.partition_point(|p| *p < w.start);
    let b = a + join[a..].partition_point(|p| *p < w.end);
    a as u32..b as u32
}

/// The first object at or after `from` whose row is `row` or later (`join[from..]` starts before or at it):
/// a galloping search, cheap when the rows asked for ascend in small steps.
#[inline]
pub(crate) fn seek_objects(join: &[u32], from: usize, row: u32) -> usize {
    let (mut lo, mut step) = (from, 1usize);
    let mut hi = from;
    while hi < join.len() && join[hi] < row {
        lo = hi + 1;
        hi = from + step;
        step *= 2;
    }
    let hi = hi.min(join.len());
    lo + join[lo..hi].partition_point(|p| *p < row)
}

/// The rows of this level of the objects `objs`.
fn up(join: &[u32], objs: &RoaringBitmap) -> RoaringBitmap {
    let mut out = RoaringBitmap::new();
    let mut last = u32::MAX;
    let mut pace = crate::util::Pace::default();
    for c in objs {
        pace.step(1);
        let Some(&p) = join.get(c as usize) else { break };
        if p != last {
            out.push(p);
            last = p;
        }
    }
    out
}

/// Whether `q`, compiled at a nested level in query context, has a constant score (`compile` gives a clause
/// with `const_score`). Conservative, as `const_shape`.
pub(crate) fn scope_const(ctx: &ShardCtx, q: &Q) -> bool {
    let native = |field: &str| {
        !field.starts_with('_')
            && ctx.mapping.get(field).is_none_or(|f| {
                !f.is_opaque() && !(f.ty.is_text() || matches!(f.ty, FType::Range(_) | FType::DenseVector(_)))
            })
    };
    match q {
        Q::Named { query, .. } => scope_const(ctx, query),
        Q::MatchAll(_) | Q::MatchNone | Q::ConstantScore { .. } => true,
        Q::Range { field, .. } | Q::Terms { field, .. } => native(field),
        Q::Bool { must, should, .. } => should.is_empty() && must.iter().all(|q| scope_const(ctx, q)),
        Q::Nested(n) => nested_const(ctx, n),
        _ => false,
    }
}

/// Whether a `nested` query has a constant score on every segment (see [`scope_const`]).
pub(crate) fn nested_const(ctx: &ShardCtx, n: &NestedQ) -> bool {
    match n.mode {
        ScoreMode::None => true,
        ScoreMode::Sum => false,
        _ => scope_const(ctx, &n.query),
    }
}

/// Whether a query may compile to native clauses at a nested level (the segments are tables of objects):
/// leaves whose evaluation does not depend on the level. `_id` and `_`-fields (the document's), scored
/// keyword terms (statistics of the level) and text fields stay legacy.
pub(crate) fn scope_native(ctx: &ShardCtx, q: &Q, need: bool) -> bool {
    match q {
        Q::Named { .. } | Q::MatchAll(_) | Q::MatchNone | Q::ConstantScore { .. } | Q::Bool { .. } | Q::Nested(_) => {
            true
        }
        Q::Range { field, .. } | Q::Terms { field, .. } => !field.starts_with('_'),
        Q::Term { field, .. } | Q::Match { field, .. } => {
            !need && !field.starts_with('_') && ctx.mapping.get(field).is_some_and(|f| !f.ty.is_text())
        }
        _ => false,
    }
}

/// Compiles a `nested` query (`q` is `Q::Nested(n)`) for the segment `st` of the level of `ctx`.
pub(crate) fn compile_nested(
    ctx: &ShardCtx,
    q: &Q,
    n: &NestedQ,
    st: &SegState,
    need: bool,
) -> EsResult<Box<dyn Clause>> {
    // (a segment without such objects does not know the score they have in the others)
    let unknown = if need && n.mode != ScoreMode::None {
        f32::NAN
    } else {
        0.0
    };
    let none = || -> EsResult<Box<dyn Clause>> { Ok(Box::new(MatchNone::new(Some(unknown)))) };
    if !ctx.mapping.nested.contains_key(&n.path) {
        if n.ignore_unmapped {
            return none();
        }
        return Err(not_nested(&n.path));
    }
    if let Some(scope) = ctx.scope_path() {
        if !inside(&n.path, Some(scope)) {
            return Err(not_inside("nested", &n.path, scope));
        }
    }
    let scored = need && n.mode != ScoreMode::None;
    // (scripts: `eval_nested` tells them which objects count)
    if n.query.has_script() {
        return Ok(Box::new(LegacyClause::new(ctx, q, st, need, None)?));
    }
    if scored && !nested_const(ctx, n) {
        return Ok(Box::new(LegacyClause::new(ctx, q, st, true, None)?));
    }
    let Some(root) = ctx.root_seg(st) else { return none() };
    let Some(ti) = root.seg.nested.iter().position(|t| t.dir.path == n.path) else {
        return none();
    };
    let Some(cctx) = ctx.child_ctx(&n.path) else {
        return none();
    };
    let table = SegState {
        seg: root.seg.nested[ti].seg.clone(),
        deletes: None,
    };
    let inner = compile(&cctx, &n.query, &table, scored)?;
    let score = if !need || n.mode == ScoreMode::None {
        Some(0.0)
    } else {
        // avg of equal scores (a sum of fewer than 2^29 copies of an f32 in f64 is exact), min, max: the
        // inner constant itself
        match inner.const_score() {
            Some(c) => Some(((c as f64) as f32) * n.boost),
            None => return Ok(Box::new(LegacyClause::new(ctx, q, st, true, None)?)),
        }
    };
    let join = Join::of(&root.seg, ti, ctx.scope_path())?;
    let est = Est::bound(inner.est().rows.min(st.seg.rows as u64));
    #[cfg(test)]
    super::topk::cov::bump(&super::topk::cov::NESTED_CLAUSES);
    Ok(Box::new(NestedClause {
        rows: st.seg.rows,
        inner,
        join,
        est,
        score,
    }))
}

pub(crate) struct NestedClause {
    rows: u32,
    /// the inner query on the table
    inner: Box<dyn Clause>,
    join: Join,
    est: Est,
    score: Option<f32>,
}

struct NestedVerifier<'a> {
    join: &'a [u32],
    inner: Box<dyn Verifier + 'a>,
    /// the first object of the row asked for last, and that row (rows mostly come ascending)
    pos: usize,
    last: u32,
}

impl Verifier for NestedVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        let from = if row >= self.last { self.pos } else { 0 };
        let mut c = seek_objects(self.join, from, row);
        (self.pos, self.last) = (c, row);
        while c < self.join.len() && self.join[c] == row {
            if self.inner.matches(c as u32)? {
                return Ok(true);
            }
            c += 1;
        }
        Ok(false)
    }
}

impl Clause for NestedClause {
    fn est(&self) -> Est {
        self.est
    }

    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        let join = self.join.rows();
        match within {
            None => Ok(up(join, &self.inner.bitmap(None)?)),
            Some(Within::Rows(w)) => {
                let objs = object_range(join, w);
                if objs.is_empty() {
                    return Ok(RoaringBitmap::new());
                }
                Ok(up(join, &self.inner.bitmap(Some(&Within::Rows(objs)))?))
            }
            Some(Within::Set(s)) => {
                // few candidates: their objects one by one, up to the first that matches
                if s.len().saturating_mul(8) < self.rows as u64 {
                    if let Some(v) = self.inner.verifier() {
                        let mut v = NestedVerifier {
                            join,
                            inner: v,
                            pos: 0,
                            last: 0,
                        };
                        let mut out = RoaringBitmap::new();
                        let mut pace = crate::util::Pace::default();
                        for r in s.iter().take_while(|&r| r < self.rows) {
                            pace.step(1);
                            if v.matches(r)? {
                                out.push(r);
                            }
                        }
                        return Ok(out);
                    }
                }
                let mut objs = RoaringBitmap::new();
                let mut c = 0usize;
                let mut pace = crate::util::Pace::default();
                for r in s.iter() {
                    pace.step(1);
                    // (candidates ascend: the search goes on from the objects of the previous one)
                    let a = seek_objects(join, c, r);
                    let b = seek_objects(join, a, r.saturating_add(1));
                    if b > a {
                        objs.insert_range(a as u32..b as u32);
                    }
                    c = b;
                    if c >= join.len() {
                        break;
                    }
                }
                if objs.is_empty() {
                    return Ok(objs);
                }
                Ok(up(join, &self.inner.bitmap(Some(&Within::Set(&objs)))?))
            }
        }
    }

    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        Some(Box::new(NestedVerifier {
            join: self.join.rows(),
            inner: self.inner.verifier()?,
            pos: 0,
            last: 0,
        }))
    }

    fn const_score(&self) -> Option<f32> {
        self.score
    }

    fn name(&self) -> &'static str {
        "nested"
    }
}
