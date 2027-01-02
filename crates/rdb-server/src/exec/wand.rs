//! Scored full-text queries without dense score arrays (plan tasks 6.4, 6.5).
//!
//! A scored request sorted by `_score` alone whose query is made of text terms, `match` (operator `or`/`and`,
//! `minimum_should_match`), `match_phrase` and `match_phrase_prefix` (any slop) and `bool` over those (with constant-score clauses and
//! any filters) is ranked here instead of through the legacy evaluator's per-segment score vectors:
//!
//! 1. **Shard plan** ([`plan`]): the query is analyzed once per shard and request, and the BM25 statistics
//!    (`ShardCtx::field_stats`, `ShardCtx::doc_freq`: one dictionary lookup per segment and term, through
//!    the same functions, DFS statistics included) become one [`Bm25`] per term or phrase (6.5). A shape the
//!    plan does not cover (synonyms, fuzziness, other query types inside) returns `None`: the request keeps
//!    the legacy path.
//! 2. **Segment binding** ([`bind`]): terms looked up in the segment's text index, filters compiled by the
//!    clause executor (`compile`, unscored), constant-score clauses compiled scored (their `const_score` is the
//!    legacy score).
//! 3. **Scorers** ([`DocScorer`]): iterators over the matches in row order with their scores: [`TermScorer`]
//!    (`leaf_text.rs`), [`PhraseScorer`] (`leaf_phrase.rs`), [`SumScorer`] (a `match` of several terms: MaxScore
//!    over the terms' maximum scores for `or`, a leapfrog conjunction for `and`, counting for
//!    `minimum_should_match`), [`BoolScorer`].
//! 4. **Top-k** ([`scored_topk`]): a heap of the `k` best (score descending, then row), the segments in
//!    order; once the total is counted up to `track_total_hits` (a single term is counted from its document
//!    frequency at once), the scorers are told the `k`-th score and skip what cannot beat it (block maxima for
//!    a term, MaxScore for a disjunction). Pruning is strict-safe: a later row with a score equal to the
//!    `k`-th loses the tie, so a bound at or below it is skipped.
//!
//! **Exact scores.** Each scorer computes the legacy evaluator's arithmetic: a term `sim.score(freq, norm)`; a
//! phrase `sim.score(phrase_freq, norm)` with the summed idf; a `match` of several parts the `f64` sum of the
//! parts' `f32` scores in clause order (`Combiner`), back to `f32`; a `bool` the `f64` sums over `must` and
//! over `should`, each to `f32`, then added (`both`), in the form Lucene scores a query in (`scoreform`). The oracle compares the scores exactly.

use super::clause::{compile, const_shape, Clause, Verifier};
use super::leaf_phrase::PhraseScorer;
use super::leaf_text::{CursorVerifier, TermDocs, TermScorer};
use crate::error::{EsError, EsResult};
use crate::index::{Dv, SegState};
use crate::mapping::{FType, FieldDef};
use crate::phrasematch::Repeats;
use crate::query::{fuzz_edits, value_text, Fuzz, ShardCtx, Q};
use crate::scoreform::both;
use crate::search::{Cand, SearchReq, SK};
use crate::text::{idf, Bm25, TextField};
use crate::textfmt::{TermInfo, NO_MORE};
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;

/// A segment's matches of a query in row order, with their scores. `next`/`advance` cannot fail: a read
/// error ends the iteration and is reported by `status`.
pub(crate) trait DocScorer {
    /// The current row ([`NO_MORE`] at the end).
    fn doc(&self) -> u32;
    fn next(&mut self) -> u32;
    /// The first match `>= target` (the current row when it is one).
    fn advance(&mut self, target: u32) -> u32;
    /// The score of the current row.
    fn score(&mut self) -> f32;
    /// An upper bound of every score.
    fn max_score(&self) -> f32;
    /// Rows the scorer may visit (an estimate).
    fn cost(&self) -> u64;
    /// Rows scoring `<= thr` are no longer wanted: the scorer may skip them (and every later call raises it).
    fn set_min_competitive(&mut self, _thr: f32) {}
    fn status(&self) -> EsResult<()>;

    // What lets a scorer of several parts pass over rows without reading them. `target` never falls from one call of
    // `block_end` or `bound_upto` to the next, and nothing is decoded for them.

    /// The last row that has one bound with `target`.
    fn block_end(&mut self, _target: u32) -> u32 {
        LAST_ROW
    }
    /// The last row of a wider range that has one bound with `target`.
    fn group_end(&mut self, _target: u32) -> u32 {
        LAST_ROW
    }
    /// An upper bound of the scores of the matches in `target..=end`.
    fn bound_upto(&mut self, _target: u32, _end: u32) -> f32 {
        self.max_score()
    }

    // A match may be found in two steps: `approach` moves to the first row `>= target` that may be one, `confirm` tells
    // whether it is. Who approaches a part does not call `next` and `advance` of it.

    fn approach(&mut self, target: u32) -> u32 {
        self.advance(target)
    }
    /// An upper bound of the score of the row that was approached.
    fn bound_here(&mut self) -> f32 {
        self.score()
    }
    /// False also for an error, which `status` then tells; no row is approached after it.
    fn confirm(&mut self) -> bool {
        true
    }

    /// Whether [`DocScorer::best`] of this part is worth it: it is read a block at a time.
    fn by_blocks(&self) -> bool {
        false
    }
    /// The matches from the current one to `end` whose score together with `rest` may be above `thr`, into `out`, and
    /// moves on past `end`.
    fn best(&mut self, end: u32, rest: f64, thr: f32, out: &mut Vec<(u32, f32)>) {
        let mut d = self.doc();
        while d <= end && d != NO_MORE {
            let s = self.score();
            if loose(s as f64 + rest) > thr {
                out.push((d, s));
            }
            d = self.next();
        }
    }

    /// Gives `out` the matches before `end` from the current one on, with their scores, and moves on to the first `>= end`.
    fn fill(&mut self, end: u32, out: &mut Filled) {
        let mut d = self.doc();
        while d < end {
            out.put(d, self.score());
            d = self.next();
        }
    }
}

/// Rows a [`Filled`] is about.
const SPAN: u32 = 2048;
const SPAN_WORDS: usize = (SPAN / 64) as usize;

/// The matches of one part in the rows of a [`Window`].
pub(crate) struct Filled<'a> {
    lo: u32,
    on: &'a mut [u64],
    scores: &'a mut [f32],
    any: &'a mut [u64],
    sums: &'a mut [f64],
}

impl Filled<'_> {
    #[inline]
    pub(crate) fn put(&mut self, row: u32, score: f32) {
        let i = (row - self.lo) as usize % SPAN as usize;
        let (w, bit) = (i / 64, 1u64 << (i % 64));
        self.on[w] |= bit;
        self.scores[i] = score;
        // (a sum that belongs to an earlier window is not cleared but replaced)
        let sum = if self.any[w] & bit == 0 { 0.0 } else { self.sums[i] };
        self.sums[i] = sum + score as f64;
        self.any[w] |= bit;
    }
}

/// The scores of the leading parts of a [`SumScorer`] in the rows `lo..hi`: each part is read at a stretch, instead of
/// comparing the rows all of them are on once per row.
struct Window {
    lo: u32,
    hi: u32,
    /// `order[..ess]` were not leading when it was filled
    ess: usize,
    /// per part
    on: Vec<u64>,
    scores: Vec<f32>,
    /// of all of them: the rows, and the sums of the scores in no particular order
    any: Vec<u64>,
    sums: Vec<f64>,
}

impl Window {
    /// The first row `>= from` with a match.
    #[inline]
    fn next(&self, from: u32) -> Option<u32> {
        let i = (from - self.lo) as usize;
        let mut w = i / 64;
        let mut bits = self.any.get(w)? & (!0 << (i % 64));
        while bits == 0 {
            w += 1;
            bits = *self.any.get(w)?;
        }
        Some(self.lo + w as u32 * 64 + bits.trailing_zeros())
    }

    /// The greatest sum in the rows `from..=to`, 0 if there is none.
    fn most(&self, from: u32, to: u32) -> f64 {
        let (mut most, mut at) = (0f64, from.max(self.lo));
        while let Some(row) = self.next(at).filter(|r| *r <= to) {
            most = most.max(self.sums[(row - self.lo) as usize]);
            at = row + 1;
        }
        most
    }
}

pub(crate) const LAST_ROW: u32 = NO_MORE - 1;

// ------------------------------------------------------------------------------------------ shard plan

/// A query analyzed for a shard, statistics resolved.
#[allow(clippy::large_enum_variant)] // built once per shard and query; kept unboxed (no behaviour or layout change)
pub(crate) enum Node {
    Nothing,
    Term {
        f: FieldDef,
        term: String,
        sim: Arc<Bm25>,
        /// the term's dictionary entries the statistics were counted from, by segment file id
        pre: Pre,
    },
    Phrase {
        f: FieldDef,
        terms: Vec<String>,
        offs: Vec<u32>,
        slop: u32,
        sim: Arc<Bm25>,
        /// per term: as `Term::pre`
        pre: Vec<Pre>,
    },
    /// `match_phrase_prefix` of several words: `lead`, then any of the terms the last word expands to
    PhrasePrefix {
        f: FieldDef,
        lead: Vec<String>,
        last: Arc<crate::query::Expansion>,
        offs: Vec<u32>,
        slop: u32,
        sim: Arc<Bm25>,
    },
    /// `match` of several terms: at least `min` of the parts
    Sum {
        parts: Vec<Node>,
        min: usize,
    },
    /// a fuzzy term of a text field (`fuzzy`, a fuzzy `match`): the expanded terms in their order, each with its
    /// BM25 (`ShardCtx::blended_res`)
    Blended {
        f: FieldDef,
        sims: Arc<Vec<Bm25>>,
        exp: Arc<crate::query::Expansion>,
    },
    /// `dis_max` (`multi_match` of the field-centric types): the best part, plus `tie` times the others
    DisMax {
        parts: Vec<Node>,
        tie: f32,
        boost: f32,
    },
    /// a constant-score query among scored parts (the prefix of a `match_bool_prefix`, a `dis_max` part)
    Const(Q),
    /// `fuzzy` over a keyword field (`ShardCtx::keyword_fuzzy`): one score per expanded term
    KwFuzzy {
        q: Q,
        f: FieldDef,
        scored: bool,
    },
    Bool {
        must: Vec<Part>,
        should: Vec<Part>,
        filter: Vec<Q>,
        must_not: Vec<Q>,
        min_should: usize,
        boost: f32,
    },
    /// the nearest documents of a `knn` section (its first pass), with their scores
    KnnDocs(Arc<crate::vectors::KnnDocs>),
    /// a `knn` query: the nearest documents of the shard, with their scores
    Knn(Arc<crate::vectors::KnnQ>),
}

/// Dictionary entries of a term looked up for the shard statistics, sorted by segment file id (empty when the
/// statistics came from elsewhere: DFS, or an unscored plan).
pub(crate) type Pre = Vec<(u64, Option<TermInfo>)>;

/// The entry of `term` in a segment's text index: the one the plan looked up when it has it, else from the
/// dictionary.
fn term_docs(tf: Arc<TextField>, term: &str, pre: &Pre, file: u64) -> EsResult<Option<TermDocs>> {
    match pre.binary_search_by_key(&file, |p| p.0) {
        Ok(i) => Ok(pre[i].1.map(|ti| TermDocs { tf, ti })),
        Err(_) => TermDocs::open(tf, term),
    }
}

/// A scoring clause of a `bool`: scored by a scorer, or a constant-score query (its score from the clause
/// executor).
#[allow(clippy::large_enum_variant)] // built once per shard and query; kept unboxed
pub(crate) enum Part {
    Scored(Node),
    Const(Q),
}

/// A text field the scorers read: mapped as text, not shadowed by a runtime field.
fn text_field<'c>(ctx: &'c ShardCtx, field: &str) -> Option<&'c FieldDef> {
    if field.starts_with('_') || ctx.runtime_field(field).is_some() {
        return None;
    }
    ctx.mapping.get(field).filter(|f| f.ty.is_text() && !f.is_opaque())
}

/// A keyword field the scorers read: mapped as keyword, not shadowed by a runtime field.
fn keyword_field<'c>(ctx: &'c ShardCtx, field: &str) -> Option<&'c FieldDef> {
    if field.starts_with('_') || ctx.runtime_field(field).is_some() {
        return None;
    }
    ctx.mapping
        .get(field)
        .filter(|f| matches!(f.ty, FType::Keyword { .. }) && !f.is_opaque())
}

fn term_node(ctx: &ShardCtx, f: &FieldDef, term: String, boost: f32, scored: bool) -> EsResult<Node> {
    // (each word is looked up in every segment)
    crate::util::paced(16);
    let mut pre = Vec::new();
    let sim = if scored {
        let (dc, ttf) = ctx.field_stats(f)?;
        let sim = ctx.bm25(f, boost, idf(ctx.doc_freq_keep(f, &term, Some(&mut pre))?, dc), dc, ttf);
        pre.sort_unstable_by_key(|p| p.0);
        sim
    } else {
        Bm25::new(0.0, 0.0, 0, 0)
    };
    Ok(Node::Term {
        f: f.clone(),
        term,
        sim: Arc::new(sim),
        pre,
    })
}

/// Clauses of one `match` the plan takes (more go to the legacy path, which checks the clause limit).
const MAX_PARTS: usize = 256;

/// The shard plan of a scored query, `None` when a part of it is not covered.
pub(crate) fn plan(ctx: &ShardCtx, q: &Q) -> EsResult<Option<Node>> {
    plan_with(ctx, q, true)
}

/// [`plan`]; without `scored` no statistics are looked up (the scores are not read).
fn plan_with(ctx: &ShardCtx, q: &Q, scored: bool) -> EsResult<Option<Node>> {
    if ctx.scope.is_some() {
        return Ok(None);
    }
    if let Some(g) = ctx.graph_query(q)? {
        return plan_with(ctx, &g, scored);
    }
    if scored && ctx.scores {
        if let Some(form) = ctx.score_form(q)? {
            return plan_with(ctx, &form, scored);
        }
    }
    Ok(Some(match q {
        Q::Named { query, .. } => return plan_with(ctx, query, scored),
        Q::Term { field, value, boost } => {
            let Some(f) = text_field(ctx, field) else {
                return Ok(None);
            };
            term_node(ctx, f, value_text(value), *boost, scored)?
        }
        // a fuzzy `match` over a text field (`eval_match`): one blended expansion per term, combined as the terms
        // of a `match`
        Q::Match {
            field,
            query,
            and,
            fuzz,
            prefix_length,
            max_expansions,
            transpositions,
            msm,
            boost,
            analyzer,
            ..
        } if !matches!(fuzz, Fuzz::None | Fuzz::Fixed(0)) => {
            let Some(f) = text_field(ctx, field) else {
                return Ok(None);
            };
            let an = ctx.search_analyzer(f, analyzer.as_deref())?;
            let graph = ctx.query_graph(f.shingle, &an, query);
            if graph.is_empty() {
                return Ok(Some(Node::Nothing));
            }
            if graph.len() > MAX_PARTS || graph.iter().any(|alts| alts.len() != 1 || alts[0].len() != 1) {
                // (synonyms: the legacy path)
                return Ok(None);
            }
            let n = graph.len();
            let min = crate::query::words_least(msm.as_ref(), *and, n)? as usize;
            if min > n {
                return Ok(Some(Node::Nothing));
            }
            let need = scored && ctx.scores;
            let mut parts = Vec::with_capacity(n);
            for alts in &graph {
                let t = &alts[0][0];
                let (sims, exp) = ctx.blended_sims(
                    f,
                    t,
                    fuzz_edits(fuzz, t),
                    *prefix_length,
                    *max_expansions,
                    *transpositions,
                    *boost,
                    need,
                )?;
                parts.push(Node::Blended {
                    f: f.clone(),
                    sims: Arc::new(sims),
                    exp,
                });
            }
            if n == 1 {
                return Ok(parts.pop());
            }
            Node::Sum { parts, min: min.min(n) }
        }
        Q::Match {
            field,
            query,
            and,
            fuzz,
            msm,
            boost,
            analyzer,
            ..
        } => {
            if !matches!(fuzz, Fuzz::None | Fuzz::Fixed(0)) {
                return Ok(None);
            }
            let Some(f) = text_field(ctx, field) else {
                return Ok(None);
            };
            let an = ctx.search_analyzer(f, analyzer.as_deref())?;
            let graph = ctx.query_graph(f.shingle, &an, query);
            if graph.is_empty() {
                return Ok(Some(Node::Nothing));
            }
            if graph.len() > MAX_PARTS || graph.iter().any(|alts| alts.len() != 1 || alts[0].len() != 1) {
                // (synonyms: the legacy path)
                return Ok(None);
            }
            let n = graph.len();
            let min = crate::query::words_least(msm.as_ref(), *and, n)? as usize;
            if min > n {
                return Ok(Some(Node::Nothing));
            }
            let mut parts = Vec::with_capacity(n);
            for mut alts in graph {
                parts.push(term_node(ctx, f, alts.remove(0).remove(0), *boost, scored)?);
            }
            if n == 1 {
                // (a single part is the result as it is)
                return Ok(parts.pop());
            }
            Node::Sum { parts, min: min.min(n) }
        }
        Q::MatchPhrase {
            field,
            query,
            slop,
            boost,
            analyzer,
        } => {
            let Some(f) = text_field(ctx, field) else {
                return Ok(None);
            };
            let an = ctx.phrase_analyzer(f, analyzer.as_deref())?;
            let (f, toks) = ctx.phrase_words(f, &an, query, *slop);
            if toks.is_empty() {
                return Ok(Some(Node::Nothing));
            }
            if toks.len() == 1 {
                return Ok(Some(term_node(ctx, f, toks[0].term.clone(), *boost, scored)?));
            }
            if toks.len() > MAX_PARTS {
                return Ok(None);
            }
            let base = toks[0].pos;
            let terms: Vec<String> = toks.iter().map(|t| t.term.clone()).collect();
            let offs: Vec<u32> = toks.iter().map(|t| t.pos - base).collect();
            let mut pre: Vec<Pre> = Vec::new();
            let sim = if scored {
                let (dc, ttf) = ctx.field_stats(f)?;
                let mut sum_idf = 0f64;
                for t in &terms {
                    let mut p = Vec::new();
                    sum_idf += idf(ctx.doc_freq_keep(f, t, Some(&mut p))?, dc) as f64;
                    p.sort_unstable_by_key(|p| p.0);
                    pre.push(p);
                }
                ctx.bm25(f, *boost, sum_idf as f32, dc, ttf)
            } else {
                Bm25::new(0.0, 0.0, 0, 0)
            };
            Node::Phrase {
                f: f.clone(),
                terms,
                offs,
                slop: *slop,
                sim: Arc::new(sim),
                pre,
            }
        }
        Q::MatchPhrasePrefix {
            field,
            query,
            slop,
            max_expansions,
            boost,
            analyzer,
        } => {
            let Some(f) = text_field(ctx, field) else {
                return Ok(None);
            };
            let mut toks = ctx.phrase_analyzer(f, analyzer.as_deref())?.analyze(query);
            if crate::ip::disabled(f, "index") {
                return Ok(Some(Node::Nothing));
            }
            if let Some((f, start)) = ctx.phrase_start(f, &toks, *slop) {
                return Ok(Some(term_node(ctx, f, start, *boost, scored)?));
            }
            let Some(end) = toks.pop() else {
                return Ok(Some(Node::Nothing));
            };
            if toks.len() >= MAX_PARTS {
                return Ok(None);
            }
            let (dc, ttf) = if scored { ctx.field_stats(f)? } else { (0, 0) };
            let last = ctx.prefix_expansion(f, &end.term, *max_expansions, scored, dc)?;
            if last.terms.is_empty() {
                return Ok(Some(Node::Nothing));
            }
            if toks.is_empty() {
                // a single position: a disjunction of the terms, each scored on its own
                if last.terms.len() > MAX_PARTS {
                    return Ok(None);
                }
                let mut parts = Vec::with_capacity(last.terms.len());
                for (t, _) in &last.terms {
                    parts.push(term_node(ctx, f, t.clone(), *boost, scored)?);
                }
                if parts.len() == 1 {
                    return Ok(parts.pop());
                }
                return Ok(Some(Node::Sum { parts, min: 1 }));
            }
            let sim = if scored {
                let mut sum_idf = last.sum_idf;
                for t in &toks {
                    sum_idf += idf(ctx.doc_freq(f, &t.term)?, dc) as f64;
                }
                ctx.bm25(f, *boost, sum_idf as f32, dc, ttf)
            } else {
                Bm25::new(0.0, 0.0, 0, 0)
            };
            let base = toks[0].pos;
            Node::PhrasePrefix {
                f: f.clone(),
                offs: toks.iter().map(|t| t.pos - base).chain([end.pos - base]).collect(),
                lead: toks.into_iter().map(|t| t.term).collect(),
                last,
                slop: *slop,
                sim: Arc::new(sim),
            }
        }
        Q::Fuzzy {
            field,
            value,
            fuzz,
            prefix_length,
            max_expansions,
            transpositions,
            boost,
        } => {
            if let Some(f) = text_field(ctx, field) {
                // (as `eval_fuzzy`: the value is not analyzed)
                let need = scored && ctx.scores;
                let (sims, exp) = ctx.blended_sims(
                    f,
                    value,
                    fuzz_edits(fuzz, value),
                    *prefix_length,
                    *max_expansions,
                    *transpositions,
                    *boost,
                    need,
                )?;
                return Ok(Some(Node::Blended {
                    f: f.clone(),
                    sims: Arc::new(sims),
                    exp,
                }));
            }
            let Some(f) = keyword_field(ctx, field) else {
                return Ok(None);
            };
            Node::KwFuzzy {
                q: q.clone(),
                f: f.clone(),
                scored,
            }
        }
        // `match_bool_prefix` over a text field (`eval_bool_prefix`): its terms, the last one a prefix with the
        // constant score `boost`, at least one of them
        Q::BoolPrefix {
            field,
            query,
            boost,
            more,
        } => {
            let Some(f) = text_field(ctx, field) else {
                return Ok(None);
            };
            if !matches!(f.ty, FType::Text { .. }) {
                // (a search_as_you_type field takes its prefixes from a subfield)
                return Ok(None);
            }
            let an = ctx.search_analyzer(f, more.analyzer.as_deref())?;
            let mut terms = crate::text::shingle_for(if f.shingle == 255 { 0 } else { f.shingle }, an.analyze(query));
            let Some(last) = terms.pop() else {
                return Ok(Some(Node::Nothing));
            };
            if terms.len() >= MAX_PARTS {
                return Ok(None);
            }
            let mut parts = Vec::with_capacity(terms.len() + 1);
            for t in terms {
                parts.push(term_node(ctx, f, t.term, *boost, scored)?);
            }
            parts.push(Node::Const(Q::Prefix {
                field: field.clone(),
                value: last.term,
                boost: *boost,
            }));
            if parts.len() == 1 {
                return Ok(parts.pop());
            }
            let min = more.min(parts.len())?.max(1) as usize;
            if min > parts.len() {
                return Ok(Some(Node::Nothing));
            }
            Node::Sum { parts, min }
        }
        Q::MultiMatch { .. } => match ctx.multi_match_expand(q) {
            Some(x) => return plan_with(ctx, &x, scored),
            None => return Ok(None),
        },
        // (a script runs only where the other clauses match, which the usual way sees to)
        Q::Bool { .. } | Q::DisMax { .. } if q.has_script() => return Ok(None),
        Q::DisMax { queries, tie, boost } => {
            if queries.is_empty() || queries.len() > MAX_PARTS {
                return Ok(None);
            }
            let mut parts = Vec::with_capacity(queries.len());
            for q in queries {
                if const_shape(ctx, q) {
                    parts.push(Node::Const(q.clone()));
                    continue;
                }
                let Some(p) = plan_with(ctx, q, scored)? else {
                    return Ok(None);
                };
                parts.push(p);
            }
            Node::DisMax {
                parts,
                tie: *tie,
                boost: *boost,
            }
        }
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            msm,
            boost,
        } => {
            if must.len() + should.len() > MAX_PARTS {
                return Ok(None);
            }
            let part = |q: &Q| -> EsResult<Option<Part>> {
                if const_shape(ctx, q) {
                    return Ok(Some(Part::Const(q.clone())));
                }
                Ok(plan_with(ctx, q, scored)?.map(Part::Scored))
            };
            let mut m = Vec::with_capacity(must.len());
            for q in must {
                let Some(p) = part(q)? else { return Ok(None) };
                m.push(p);
            }
            let mut s = Vec::with_capacity(should.len());
            for q in should {
                let Some(p) = part(q)? else { return Ok(None) };
                s.push(p);
            }
            let required = !must.is_empty() || !filter.is_empty();
            let min_should = crate::scoreform::least(msm.as_ref(), should.len(), required)?;
            if min_should > should.len() as i64 {
                return Ok(Some(Node::Nothing));
            }
            Node::Bool {
                must: m,
                should: s,
                filter: filter.clone(),
                must_not: must_not.clone(),
                min_should: min_should.max(0) as usize,
                boost: *boost,
            }
        }
        Q::KnnDocs(d) => Node::KnnDocs(d.clone()),
        Q::Knn(k) => Node::Knn(k.clone()),
        // `query_string` / `simple_query_string`: the query they expand to (once per shard and request)
        Q::QueryString { ast, opts } => {
            let q = ctx.query_string(ast, opts)?;
            return plan_with(ctx, &q, scored);
        }
        _ => return Ok(None),
    }))
}

// ------------------------------------------------------------------------------------------ segment binding

/// A shard plan bound to one segment: what the scorers read, owned.
pub(crate) enum Bound {
    Nothing,
    Term {
        t: Option<TermDocs>,
        sim: Arc<Bm25>,
    },
    Phrase {
        /// see [`PhraseScorer::with_words`]
        twice: bool,
        terms: Option<Vec<TermDocs>>,
        offs: Vec<u32>,
        slop: u32,
        sim: Arc<Bm25>,
    },
    /// `None`: a word of the phrase is not in the segment
    PhrasePrefix {
        terms: Option<(Vec<TermDocs>, Vec<TermDocs>)>,
        offs: Vec<u32>,
        slop: u32,
        repeats: Repeats,
        sim: Arc<Bm25>,
    },
    Sum {
        parts: Vec<Bound>,
        min: usize,
    },
    /// rows with their scores, ascending rows
    Sparse {
        docs: Vec<u32>,
        scores: Vec<f32>,
    },
    DisMax {
        parts: Vec<Bound>,
        tie: f32,
        boost: f32,
    },
    /// the rows of a clause with its constant score
    Const(Box<dyn Clause>, f32),
    /// rows of a keyword column whose code has a score in `table` (ascending codes)
    Codes {
        docs: RoaringBitmap,
        table: Vec<(u32, f32)>,
        dv: Arc<Dv>,
    },
    Bool {
        must: Vec<BPart>,
        should: Vec<BPart>,
        filter: Vec<Box<dyn Clause>>,
        must_not: Vec<Box<dyn Clause>>,
        min_should: usize,
        boost: f32,
        rows: u32,
    },
}

pub(crate) enum BPart {
    Scored(Bound),
    Const(Box<dyn Clause>, f32),
}

/// Binds the plan to a segment; `None` when a constant-score clause does not compile to one.
pub(crate) fn bind(ctx: &ShardCtx, st: &SegState, n: &Node) -> EsResult<Option<Bound>> {
    Ok(Some(match n {
        Node::Nothing => Bound::Nothing,
        Node::Term { f, term, sim, pre } => {
            let tf = ctx.seg_text_field(st, f)?;
            Bound::Term {
                t: term_docs(tf, term, pre, st.seg.reader.file_id())?,
                sim: sim.clone(),
            }
        }
        Node::Phrase {
            f,
            terms,
            offs,
            slop,
            sim,
            pre,
        } => {
            let tf = ctx.seg_text_field(st, f)?;
            let file = st.seg.reader.file_id();
            let mut ts = Vec::with_capacity(terms.len());
            for (i, t) in terms.iter().enumerate() {
                let none = Vec::new();
                match term_docs(tf.clone(), t, pre.get(i).unwrap_or(&none), file)? {
                    Some(t) => ts.push(t),
                    None => break,
                }
            }
            let twice =
                crate::text::analyzer_of(f, &ctx.index.analyzers).map_or(true, |a| crate::analysis::multiplies(&a));
            Bound::Phrase {
                twice,
                terms: (ts.len() == terms.len()).then_some(ts),
                offs: offs.clone(),
                slop: *slop,
                sim: sim.clone(),
            }
        }
        Node::PhrasePrefix {
            f,
            lead,
            last,
            offs,
            slop,
            sim,
        } => {
            let tf = ctx.seg_text_field(st, f)?;
            let mut ls = Vec::with_capacity(lead.len());
            for t in lead {
                match TermDocs::open(tf.clone(), t)? {
                    Some(t) => ls.push(t),
                    None => break,
                }
            }
            let mut any = Vec::new();
            if ls.len() == lead.len() {
                for (t, _) in &last.terms {
                    any.extend(TermDocs::open(tf.clone(), t)?);
                }
            }
            // (which positions share words is told by the terms of the shard, not of the segment)
            let repeats = if *slop > 0 {
                let ends: Vec<&str> = last.terms.iter().map(|(t, _)| t.as_str()).collect();
                let words: Vec<[&str; 1]> = lead.iter().map(|t| [t.as_str()]).collect();
                Repeats::of(&words.iter().map(|w| &w[..]).chain([&ends[..]]).collect::<Vec<_>>())
            } else {
                Repeats::default()
            };
            Bound::PhrasePrefix {
                terms: (!any.is_empty()).then_some((ls, any)),
                offs: offs.clone(),
                slop: *slop,
                repeats,
                sim: sim.clone(),
            }
        }
        Node::KwFuzzy { q, f, scored } => {
            let Q::Fuzzy {
                value,
                fuzz,
                prefix_length,
                max_expansions,
                transpositions,
                boost,
                ..
            } = q
            else {
                return Ok(None);
            };
            // (several values of a row: their scores are summed in the legacy order, left to it)
            if st.seg.multi.contains_key(&f.col) {
                return Ok(None);
            }
            match ctx.keyword_fuzzy(
                st,
                f,
                value,
                fuzz,
                *prefix_length,
                *max_expansions,
                *transpositions,
                *boost,
                *scored,
            )? {
                Some((docs, table)) => Bound::Codes {
                    docs,
                    table,
                    dv: st.seg.dv(f.col)?,
                },
                None => Bound::Nothing,
            }
        }
        Node::Sum { parts, min } => {
            let mut b = Vec::with_capacity(parts.len());
            for p in parts {
                let Some(x) = bind(ctx, st, p)? else { return Ok(None) };
                b.push(x);
            }
            Bound::Sum { parts: b, min: *min }
        }
        Node::Blended { f, sims, exp } => {
            let tf = ctx.seg_text_field(st, f)?;
            let file = st.seg.reader.file_id();
            let n: usize = exp
                .entries
                .get(&file)
                .into_iter()
                .flatten()
                .map(|(_, ti)| ti.df as usize)
                .sum();
            // (a row and a score, twice)
            ctx.mem.reserve(n.saturating_mul(16), "<blended_terms>")?;
            let (docs, scores) = blend(&tf, sims, exp, st)?;
            Bound::Sparse { docs, scores }
        }
        Node::KnnDocs(d) => {
            let (docs, scores) = crate::vectors::seg_docs(d, st);
            Bound::Sparse { docs, scores }
        }
        Node::Knn(k) => {
            let (docs, scores) = crate::vectors::seg_knn(ctx, k, st)?;
            Bound::Sparse { docs, scores }
        }
        Node::DisMax { parts, tie, boost } => {
            let mut b = Vec::with_capacity(parts.len());
            for p in parts {
                let Some(x) = bind(ctx, st, p)? else { return Ok(None) };
                b.push(x);
            }
            Bound::DisMax {
                parts: b,
                tie: *tie,
                boost: *boost,
            }
        }
        Node::Const(q) => {
            let c = compile(ctx, q, st, true)?;
            match c.const_score().filter(|v| !v.is_nan()) {
                Some(v) => Bound::Const(c, v),
                None => return Ok(None),
            }
        }
        Node::Bool {
            must,
            should,
            filter,
            must_not,
            min_should,
            boost,
        } => {
            let part = |p: &Part| -> EsResult<Option<BPart>> {
                Ok(match p {
                    Part::Scored(n) => bind(ctx, st, n)?.map(BPart::Scored),
                    Part::Const(q) => {
                        let c = compile(ctx, q, st, true)?;
                        c.const_score().filter(|v| !v.is_nan()).map(|v| BPart::Const(c, v))
                    }
                })
            };
            let mut m = Vec::with_capacity(must.len());
            for p in must {
                let Some(x) = part(p)? else { return Ok(None) };
                m.push(x);
            }
            let mut s = Vec::with_capacity(should.len());
            for p in should {
                let Some(x) = part(p)? else { return Ok(None) };
                s.push(x);
            }
            Bound::Bool {
                must: m,
                should: s,
                filter: filter
                    .iter()
                    .map(|q| compile(ctx, q, st, false))
                    .collect::<EsResult<_>>()?,
                must_not: must_not
                    .iter()
                    .map(|q| compile(ctx, q, st, false))
                    .collect::<EsResult<_>>()?,
                min_should: *min_should,
                boost: *boost,
                rows: st.seg.rows,
            }
        }
    }))
}

/// The scorer of a bound plan.
pub(crate) fn scorer(b: &Bound) -> EsResult<Box<dyn DocScorer + '_>> {
    scorer_from(b, 0)
}

/// The scorer of the rows from `from` on: its first match is not looked for before (it may stand on a row before that
/// one all the same).
fn scorer_from(b: &Bound, from: u32) -> EsResult<Box<dyn DocScorer + '_>> {
    if matches!(b, Bound::Const(..)) {
        crate::memgov::check_search("<bitmap>")?;
    }
    Ok(match b {
        Bound::Nothing
        | Bound::Term { t: None, .. }
        | Bound::Phrase { terms: None, .. }
        | Bound::PhrasePrefix { terms: None, .. } => Box::new(Empty),
        Bound::Term { t: Some(t), sim } => Box::new(TermScorer::new(t, sim)?),
        Bound::Codes { docs, table, dv } => Box::new(CodeScorer::new(docs, table, dv)),
        Bound::Sparse { docs, scores } => Box::new(SparseScorer::new(docs, scores)),
        Bound::Const(c, v) => Box::new(ConstScorer::new(c.bitmap(None)?, *v)),
        Bound::DisMax { parts, tie, boost } => {
            let ps: Vec<Box<dyn DocScorer + '_>> =
                parts.iter().map(|p| scorer_from(p, from)).collect::<EsResult<_>>()?;
            Box::new(DisMaxScorer::new(ps, *tie, *boost, from))
        }
        Bound::Phrase {
            twice,
            terms: Some(ts),
            offs,
            slop,
            sim,
        } => Box::new(PhraseScorer::new(ts, offs, *slop, sim)?.with_words(*twice).start(from)),
        Bound::PhrasePrefix {
            terms: Some((lead, last)),
            offs,
            slop,
            repeats,
            sim,
        } => Box::new(PhraseScorer::with_prefix(lead, last, offs, *slop, repeats.clone(), sim)?.start(from)),
        Bound::Sum { parts, min } => {
            let ps: Vec<Box<dyn DocScorer + '_>> =
                parts.iter().map(|p| scorer_from(p, from)).collect::<EsResult<_>>()?;
            if *min >= ps.len() {
                Box::new(ConjScorer::new(ps, 0, Vec::new(), from))
            } else {
                Box::new(SumScorer::new(ps, *min, from))
            }
        }
        Bound::Bool {
            must,
            should,
            filter,
            must_not,
            min_should,
            boost,
            ..
        } if !plain_bool(must, should, filter, must_not, *min_should, *boost)
            && by_ranges(must, should, *min_should, *boost) =>
        {
            Box::new(BoundedBool::new(
                (must, should),
                (filter, must_not),
                *min_should,
                *boost,
                from,
            )?)
        }
        Bound::Bool {
            must,
            should,
            filter,
            must_not,
            min_should,
            boost,
            rows,
        } if !plain_bool(must, should, filter, must_not, *min_should, *boost) => Box::new(BoolScorer::new(
            must,
            should,
            filter,
            must_not,
            *min_should,
            *boost,
            *rows,
        )?),
        // (its score is the sum of the parts, as that of a `match`)
        Bound::Bool { must, should, .. } => {
            let (mut of, opt) = match must.is_empty() {
                true => (scored_parts(should, from)?, Vec::new()),
                false => (scored_parts(must, from)?, scored_parts(should, from)?),
            };
            match (of.len(), must.is_empty()) {
                (1, _) if opt.is_empty() => of.remove(0),
                (_, false) => Box::new(ConjScorer::new(of, 0, opt, from)),
                (_, true) => Box::new(SumScorer::new(of, 1, from)),
            }
        }
    })
}

fn scored_parts(parts: &[BPart], from: u32) -> EsResult<Vec<Box<dyn DocScorer + '_>>> {
    parts
        .iter()
        .map(|p| match p {
            BPart::Scored(b) => scorer_from(b, from),
            BPart::Const(..) => part_scorer(p),
        })
        .collect()
}

/// Whether a `bool` is nothing but clauses with scores: some that must match and perhaps optional ones, or some of which
/// one must.
fn plain_bool(
    must: &[BPart],
    should: &[BPart],
    filter: &[Box<dyn Clause>],
    must_not: &[Box<dyn Clause>],
    min_should: usize,
    boost: f32,
) -> bool {
    let bare = filter.is_empty() && must_not.is_empty() && boost == 1.0;
    // (a scorer of one part takes the bounds of that part)
    let scored = |l: &[BPart]| l.iter().all(|p| matches!(p, BPart::Scored(_)));
    bare && match must.is_empty() {
        false => min_should == 0 && scored(must) && scored(should),
        true => min_should == 1 && !should.is_empty() && scored(should),
    }
}

/// Whether a `bool` with filters, excluded clauses, a boost or several optional parts that have to match is scored by
/// ranges of rows ([`BoundedBool`]).
fn by_ranges(must: &[BPart], should: &[BPart], min_should: usize, boost: f32) -> bool {
    let scored = |l: &[BPart]| l.iter().all(|p| matches!(p, BPart::Scored(_)));
    boost > 0.0
        && boost.is_finite()
        && match must.is_empty() {
            false => min_should == 0 && scored(must) && scored(should),
            true => min_should >= 1 && min_should <= should.len() && scored(should),
        }
}

// ------------------------------------------------------------------------------------------ scorers

struct Empty;
impl DocScorer for Empty {
    fn doc(&self) -> u32 {
        NO_MORE
    }
    fn next(&mut self) -> u32 {
        NO_MORE
    }
    fn advance(&mut self, _t: u32) -> u32 {
        NO_MORE
    }
    fn score(&mut self) -> f32 {
        0.0
    }
    fn max_score(&self) -> f32 {
        0.0
    }
    fn cost(&self) -> u64 {
        0
    }
    fn status(&self) -> EsResult<()> {
        Ok(())
    }
}

/// The rows of a bitmap with one score.
struct ConstScorer {
    len: u64,
    /// the iterator, positioned after `doc`
    it: roaring::bitmap::IntoIter,
    doc: u32,
    score: f32,
}

impl ConstScorer {
    fn new(rows: RoaringBitmap, score: f32) -> ConstScorer {
        let len = rows.len();
        let mut it = rows.into_iter();
        let doc = it.next().unwrap_or(NO_MORE);
        ConstScorer { len, it, doc, score }
    }
}

impl DocScorer for ConstScorer {
    fn doc(&self) -> u32 {
        self.doc
    }
    fn next(&mut self) -> u32 {
        if self.doc != NO_MORE {
            self.doc = self.it.next().unwrap_or(NO_MORE);
        }
        self.doc
    }
    fn advance(&mut self, target: u32) -> u32 {
        if self.doc < target {
            self.it.advance_to(target);
            self.doc = self.it.next().unwrap_or(NO_MORE);
        }
        self.doc
    }
    fn score(&mut self) -> f32 {
        self.score
    }
    fn max_score(&self) -> f32 {
        self.score
    }
    fn cost(&self) -> u64 {
        self.len
    }
    fn status(&self) -> EsResult<()> {
        Ok(())
    }
}

/// The rows of a bitmap scored by their keyword code (`Bound::Codes`).
struct CodeScorer<'a> {
    it: roaring::bitmap::Iter<'a>,
    doc: u32,
    table: &'a [(u32, f32)],
    dv: &'a Dv,
    cost: u64,
    max: f32,
    /// no later row is competitive
    done: bool,
}

impl<'a> CodeScorer<'a> {
    fn new(docs: &'a RoaringBitmap, table: &'a [(u32, f32)], dv: &'a Dv) -> CodeScorer<'a> {
        let mut it = docs.iter();
        let doc = it.next().unwrap_or(NO_MORE);
        let max = table.iter().map(|w| w.1).fold(0f32, f32::max);
        CodeScorer {
            it,
            doc,
            table,
            dv,
            cost: docs.len(),
            max,
            done: false,
        }
    }
}

impl DocScorer for CodeScorer<'_> {
    fn doc(&self) -> u32 {
        self.doc
    }
    fn next(&mut self) -> u32 {
        if self.done {
            self.doc = NO_MORE;
        } else if self.doc != NO_MORE {
            self.doc = self.it.next().unwrap_or(NO_MORE);
        }
        self.doc
    }
    fn advance(&mut self, target: u32) -> u32 {
        if self.done && self.doc < target {
            self.doc = NO_MORE;
        } else if self.doc < target {
            self.it.advance_to(target);
            self.doc = self.it.next().unwrap_or(NO_MORE);
        }
        self.doc
    }
    fn score(&mut self) -> f32 {
        // (as `eval_fuzzy`: the score of the row's code, 0 when it has none)
        self.dv.code(self.doc as usize).map_or(0.0, |c| {
            self.table
                .binary_search_by_key(&c, |w| w.0)
                .ok()
                .map_or(0.0, |i| self.table[i].1)
        })
    }
    fn max_score(&self) -> f32 {
        self.max
    }
    /// (the current row stays: the caller may still read its score)
    fn set_min_competitive(&mut self, thr: f32) {
        if thr >= self.max {
            self.done = true;
        }
    }
    fn cost(&self) -> u64 {
        self.cost
    }
    fn status(&self) -> EsResult<()> {
        Ok(())
    }
}

/// The live rows of a segment holding any of the expanded terms of a fuzzy term, with the score
/// `ShardCtx::blended_res` gives them: per row the `f64` sum of the terms' BM25 scores in the order of the terms,
/// as `f32`. The postings of every term are read once; the (row, score) pairs, pushed term after term, are
/// sorted by row (stably: the terms of a row stay in their order) and summed per row.
fn blend(
    tf: &TextField,
    sims: &[Bm25],
    exp: &crate::query::Expansion,
    st: &SegState,
) -> EsResult<(Vec<u32>, Vec<f32>)> {
    let norms: &[u8] = &tf.norms;
    tf.reads(crate::usage::NORMS);
    let mut hits: Vec<(u32, f32)> = Vec::new();
    let file = st.seg.reader.file_id();
    for (n, ti) in exp.entries.get(&file).into_iter().flatten() {
        let sim = &sims[*n as usize];
        crate::util::paced(1 + ti.df as usize);
        let mut c = tf.postings(ti)?;
        hits.reserve(ti.df as usize);
        while c.doc() != NO_MORE {
            let d = c.doc();
            if st.live(d) {
                hits.push((d, sim.score(c.freq() as f32, norms[d as usize])));
            }
            c.next();
        }
        c.status()?;
    }
    hits.sort_by_key(|h| h.0);
    let mut docs = Vec::with_capacity(hits.len());
    let mut scores = Vec::with_capacity(hits.len());
    let mut i = 0;
    while i < hits.len() {
        let d = hits[i].0;
        let mut acc = 0f64;
        while i < hits.len() && hits[i].0 == d {
            acc += hits[i].1 as f64;
            i += 1;
        }
        docs.push(d);
        scores.push(acc as f32);
    }
    Ok((docs, scores))
}

/// Rows with their scores given in advance (`Bound::Sparse`).
struct SparseScorer<'a> {
    docs: &'a [u32],
    scores: &'a [f32],
    i: usize,
    max: f32,
    /// rows scoring at or below this are skipped
    thr: Option<f32>,
}

impl<'a> SparseScorer<'a> {
    fn new(docs: &'a [u32], scores: &'a [f32]) -> SparseScorer<'a> {
        let max = scores.iter().copied().fold(0f32, f32::max);
        SparseScorer {
            docs,
            scores,
            i: 0,
            max,
            thr: None,
        }
    }

    /// The first row from `i` on that is still competitive.
    fn settle(&mut self) -> u32 {
        if let Some(t) = self.thr {
            while self.i < self.docs.len() && self.scores[self.i] <= t {
                self.i += 1;
            }
        }
        self.docs.get(self.i).copied().unwrap_or(NO_MORE)
    }
}

impl DocScorer for SparseScorer<'_> {
    fn doc(&self) -> u32 {
        self.docs.get(self.i).copied().unwrap_or(NO_MORE)
    }
    fn next(&mut self) -> u32 {
        if self.i < self.docs.len() {
            self.i += 1;
        }
        self.settle()
    }
    fn advance(&mut self, target: u32) -> u32 {
        if self.doc() < target {
            self.i += self.docs[self.i..].partition_point(|&d| d < target);
        }
        self.settle()
    }
    fn score(&mut self) -> f32 {
        self.scores.get(self.i).copied().unwrap_or(0.0)
    }
    fn max_score(&self) -> f32 {
        self.max
    }
    fn cost(&self) -> u64 {
        self.docs.len() as u64
    }
    /// (the current row stays: the caller may still read its score)
    fn set_min_competitive(&mut self, thr: f32) {
        self.thr = Some(thr);
    }
    fn status(&self) -> EsResult<()> {
        Ok(())
    }
}

/// The bound of a `dis_max` with `tie` 0 whose parts score at most `m` (finite, `>= 0`) and `boost >= 0`: a row
/// scores `(m' + (s - m') * 0) * boost = m' * boost` with `m' <= m`, so `m * boost` in `f32` bounds it exactly
/// (the product rounds monotonically). Infinite when that product is not a number.
fn dis_max_bound0(m: f32, boost: f32) -> f32 {
    let b = m * boost;
    if b.is_nan() {
        f32::INFINITY
    } else {
        b
    }
}

/// `dis_max` (`eval` of `Q::DisMax`): per row the maximum `m` of the parts' scores (from 0) and the sum of the
/// others, over the parts on the row in clause order; score `scoreform::best * boost`.
struct DisMaxScorer<'a> {
    pace: crate::util::Pace,
    ps: Vec<Box<dyn DocScorer + 'a>>,
    tie: f32,
    boost: f32,
    doc: u32,
    score: f32,
    bound: f32,
    done: bool,
}

impl<'a> DisMaxScorer<'a> {
    fn new(ps: Vec<Box<dyn DocScorer + 'a>>, tie: f32, boost: f32, from: u32) -> DisMaxScorer<'a> {
        let (mut m, mut sum) = (0f64, 0f64);
        let mut safe = (0.0..=1.0).contains(&tie) && boost >= 0.0;
        for p in &ps {
            let x = p.max_score();
            safe &= x.is_finite() && x >= 0.0;
            m = m.max(x as f64);
            sum += x as f64;
        }
        let bound = if safe && tie == 0.0 {
            dis_max_bound0(m as f32, boost)
        } else if safe {
            // m·(1 − tie) + s·tie grows with m and s; the factor covers the rounding of the f32 sum of the parts
            ((m * (1.0 - tie as f64) + sum * tie as f64) * boost as f64 * (1.0 + 1e-5 * (ps.len() as f64 + 2.0))
                + 1e-30) as f32
        } else {
            f32::INFINITY
        };
        let mut s = DisMaxScorer {
            pace: Default::default(),
            ps,
            tie,
            boost,
            doc: 0,
            score: 0.0,
            bound,
            done: false,
        };
        s.doc = s.find(from);
        s
    }

    fn find(&mut self, target: u32) -> u32 {
        if target == NO_MORE || self.done {
            return NO_MORE;
        }
        let mut cand = NO_MORE;
        self.pace.step(self.ps.len());
        for p in self.ps.iter_mut() {
            cand = cand.min(p.advance(target));
        }
        if cand == NO_MORE {
            return NO_MORE;
        }
        let on = self.ps.iter_mut().filter(|p| p.doc() == cand).map(|p| p.score());
        self.score = crate::scoreform::best(on, self.tie) * self.boost;
        cand
    }
}

impl DocScorer for DisMaxScorer<'_> {
    fn doc(&self) -> u32 {
        self.doc
    }
    fn next(&mut self) -> u32 {
        if self.doc != NO_MORE {
            self.doc = self.find(self.doc + 1);
        }
        self.doc
    }
    fn advance(&mut self, target: u32) -> u32 {
        if self.doc < target {
            self.doc = self.find(target);
        }
        self.doc
    }
    fn score(&mut self) -> f32 {
        self.score
    }
    fn max_score(&self) -> f32 {
        self.bound
    }
    fn cost(&self) -> u64 {
        self.ps.iter().map(|p| p.cost()).sum()
    }
    /// Nothing above the bound: the iteration ends after the current row. With `tie` 0 the score of a row is its
    /// best part's times `boost`, so the parts may skip the rows whose own score `x` gives `x · boost <= thr`.
    fn set_min_competitive(&mut self, thr: f32) {
        if thr >= self.bound {
            self.done = true;
            return;
        }
        if self.tie == 0.0 && self.boost > 0.0 && self.boost.is_finite() && thr.is_finite() && thr > 0.0 {
            // the largest part score whose product with the boost stays at or below the threshold
            let mut x = thr / self.boost;
            while x > 0.0 && x * self.boost > thr {
                x = f32::from_bits(x.to_bits() - 1);
            }
            if x > 0.0 {
                for p in self.ps.iter_mut() {
                    p.set_min_competitive(x);
                }
            }
        }
    }
    fn status(&self) -> EsResult<()> {
        self.ps.iter().try_for_each(|p| p.status())
    }
}

/// The `f64` sum of the scores of the parts on the row, in clause order, as `f32` (`Combiner`).
#[inline]
fn sum_in_order(on: &[bool], scores: &[f32]) -> f32 {
    sum(on, scores) as f32
}

#[inline]
fn sum(on: &[bool], scores: &[f32]) -> f64 {
    let mut acc = 0f64;
    for (o, s) in on.iter().zip(scores) {
        if *o {
            acc += *s as f64;
        }
    }
    acc
}

/// A bound in `f64` made safe against the rounding of a sum in another order.
#[inline]
pub(crate) fn loose(b: f64) -> f32 {
    (b * (1.0 + 1e-6) + 1e-30) as f32
}

/// Every part on the row (a `match` with operator `and`, the `must` of a `bool`): leapfrog led by the cheapest part. With
/// a threshold the ranges of rows are passed over in which the bounds of the parts together do not beat it, and so are the
/// rows where what is known of the parts read so far and the bounds of the others do not. Optional parts (the `should`
/// of a `bool`) only add to the score; where the others alone cannot beat the threshold, one of them has to be there.
struct ConjScorer<'a> {
    pace: crate::util::Pace,
    /// in the order of the query
    ps: Vec<Box<dyn DocScorer + 'a>>,
    /// parts, the cheapest first
    order: Vec<usize>,
    doc: u32,
    on: Vec<bool>,
    scores: Vec<f32>,
    thr: Option<f32>,
    /// the last row the bounds hold for (none hold yet: `None`), of each part and of `order[k..]` together
    end: Option<u32>,
    bounds: Vec<f32>,
    rest: Vec<f64>,
    opt: Vec<Box<dyn DocScorer + 'a>>,
    opt_on: Vec<bool>,
    opt_scores: Vec<f32>,
    /// the bound of the optional parts together in the range, and whether it takes one of them to beat the threshold
    extra: f64,
    needs_opt: bool,
    score: f32,
    /// with a threshold: the rows of the leading part in the range that may beat it, with its scores, read at once
    led: Vec<(u32, f32)>,
    led_at: usize,
    by_blocks: bool,
    /// the score of the leading part on the row, when it has moved on
    lead_score: Option<f32>,
}

impl<'a> ConjScorer<'a> {
    /// The last `tests` of `ps` are [`Fence`]s.
    fn new(
        ps: Vec<Box<dyn DocScorer + 'a>>,
        tests: usize,
        opt: Vec<Box<dyn DocScorer + 'a>>,
        from: u32,
    ) -> ConjScorer<'a> {
        let scored = ps.len() - tests;
        let mut order: Vec<usize> = (0..scored).collect();
        order.sort_by_key(|&i| (ps[i].cost(), i));
        // (a test of a row costs less than the other parts)
        order.splice(scored.min(1)..scored.min(1), scored..ps.len());
        let n = ps.len();
        let mut s = ConjScorer {
            pace: Default::default(),
            ps,
            order,
            doc: 0,
            on: vec![true; n],
            scores: vec![0.0; n],
            thr: None,
            end: None,
            bounds: vec![0.0; n],
            rest: vec![0.0; n + 1],
            opt_on: vec![false; opt.len()],
            opt_scores: vec![0.0; opt.len()],
            opt,
            extra: 0.0,
            needs_opt: false,
            score: 0.0,
            led: Vec::new(),
            led_at: 0,
            by_blocks: false,
            lead_score: None,
        };
        s.by_blocks = s.order.first().is_some_and(|&i| s.ps[i].by_blocks());
        s.doc = s.find(from);
        s
    }

    /// The first row `>= target` whose range may have a competitive row; its bounds are set.
    fn in_range(&mut self, mut target: u32, thr: f32) -> u32 {
        loop {
            if let Some(end) = self.end.filter(|e| target <= *e) {
                if loose(self.rest[0] + self.extra) > thr {
                    return target;
                }
                if end >= LAST_ROW {
                    return NO_MORE;
                }
                target = end + 1;
            }
            if target == NO_MORE {
                return NO_MORE;
            }
            crate::util::paced(1);
            let lead = self.order[0];
            // (a wide range first: many at once are passed over by it)
            let end = self.ps[lead].group_end(target);
            self.set_bounds(target, end);
            if loose(self.rest[0] + self.extra) > thr {
                let end = self.ps[lead].block_end(target);
                self.set_bounds(target, end);
            }
        }
    }

    fn set_bounds(&mut self, target: u32, end: u32) {
        for k in (0..self.order.len()).rev() {
            let i = self.order[k];
            self.bounds[i] = self.ps[i].bound_upto(target, end);
            self.rest[k] = self.rest[k + 1] + self.bounds[i] as f64;
        }
        self.extra = self.opt.iter_mut().map(|p| p.bound_upto(target, end) as f64).sum();
        self.needs_opt = !self.opt.is_empty() && self.thr.is_some_and(|thr| loose(self.rest[0]) <= thr);
        self.end = Some(end);
    }

    /// The next row `>= target` of the leading part; in the range set, or [`NO_MORE`] when that has none.
    fn led(&mut self, target: u32, end: u32, thr: f32) -> u32 {
        while let Some(&(row, score)) = self.led.get(self.led_at) {
            self.led_at += 1;
            if row >= target && loose(score as f64 + self.rest[1] + self.extra) > thr {
                self.lead_score = Some(score);
                return row;
            }
        }
        self.lead_score = None;
        let lead = &mut self.ps[self.order[0]];
        if lead.advance(target) > end {
            return NO_MORE;
        }
        self.led.clear();
        self.led_at = 0;
        lead.best(end, self.rest[1] + self.extra, thr, &mut self.led);
        match self.led.is_empty() {
            true => NO_MORE,
            false => self.led(target, end, thr),
        }
    }

    fn find(&mut self, mut target: u32) -> u32 {
        if self.ps.is_empty() {
            return NO_MORE;
        }
        'outer: loop {
            self.pace.step(self.ps.len());
            if let Some(thr) = self.thr {
                target = self.in_range(target, thr);
            }
            if target == NO_MORE {
                return NO_MORE;
            }
            let lead = self.order[0];
            let row = match (self.thr, self.end) {
                (Some(thr), Some(end)) if self.by_blocks => {
                    let row = self.led(target, end, thr);
                    if row == NO_MORE {
                        // (none is left in the range)
                        if end >= LAST_ROW {
                            return NO_MORE;
                        }
                        target = end + 1;
                        continue;
                    }
                    row
                }
                _ => self.ps[lead].approach(target),
            };
            if row == NO_MORE {
                return NO_MORE;
            }
            // (what follows is known of the range only)
            if self.thr.is_some() && self.end.is_some_and(|e| row > e) {
                target = row;
                continue;
            }
            if self.needs_opt {
                let at = self.opt.iter_mut().map(|p| p.advance(row)).min().unwrap_or(NO_MORE);
                if at != row {
                    // (in the next range it may do without)
                    target = at.min(self.end.map_or(at, |e| e.saturating_add(1))).max(row + 1);
                    continue;
                }
            }
            let mut known = 0f64;
            if let Some(thr) = self.thr {
                known = self.lead_score.unwrap_or_else(|| self.ps[lead].bound_here()) as f64;
                if loose(known + self.rest[1] + self.extra) <= thr {
                    target = row + 1;
                    continue;
                }
            }
            for k in 1..self.order.len() {
                let i = self.order[k];
                if let Some(thr) = self.thr {
                    // (the bound of the block the row would be in, before that block is read)
                    let b = self.ps[i].bound_upto(row, row) as f64;
                    if loose(known + b + self.rest[k + 1] + self.extra) <= thr {
                        target = row + 1;
                        continue 'outer;
                    }
                }
                let d = self.ps[i].approach(row);
                if d != row {
                    target = d;
                    continue 'outer;
                }
                if let Some(thr) = self.thr {
                    known += self.ps[i].bound_here() as f64;
                    if loose(known + self.rest[k + 1] + self.extra) <= thr {
                        target = row + 1;
                        continue 'outer;
                    }
                }
            }
            if self.ps.iter_mut().all(|p| p.confirm()) {
                if self.opt.is_empty() {
                    return row;
                }
                for (i, p) in self.opt.iter_mut().enumerate() {
                    self.opt_on[i] = p.advance(row) == row;
                    self.opt_scores[i] = if self.opt_on[i] { p.score() } else { 0.0 };
                }
                self.score = self.total();
                if self.thr.is_none_or(|thr| self.score > thr) {
                    return row;
                }
            }
            target = row + 1;
        }
    }
}

impl ConjScorer<'_> {
    /// The score of the row every part is on.
    fn total(&mut self) -> f32 {
        let lead = self.order.first().copied().filter(|_| self.lead_score.is_some());
        for (i, (s, p)) in self.scores.iter_mut().zip(&mut self.ps).enumerate() {
            *s = match self.lead_score {
                Some(of) if lead == Some(i) => of,
                _ => p.score(),
            };
        }
        // (without optional parts this is the sum of the others)
        both(sum(&self.on, &self.scores), sum(&self.opt_on, &self.opt_scores))
    }
}

impl DocScorer for ConjScorer<'_> {
    fn doc(&self) -> u32 {
        self.doc
    }
    fn next(&mut self) -> u32 {
        if self.doc != NO_MORE {
            self.doc = self.find(self.doc + 1);
        }
        self.doc
    }
    fn advance(&mut self, target: u32) -> u32 {
        if self.doc < target {
            self.doc = self.find(target);
        }
        self.doc
    }
    fn score(&mut self) -> f32 {
        match self.opt.is_empty() {
            true => self.total(),
            false => self.score,
        }
    }
    fn max_score(&self) -> f32 {
        loose(self.ps.iter().chain(&self.opt).map(|p| p.max_score() as f64).sum())
    }
    fn cost(&self) -> u64 {
        self.ps.iter().map(|p| p.cost()).min().unwrap_or(0)
    }
    fn set_min_competitive(&mut self, thr: f32) {
        self.thr = Some(thr);
    }
    fn block_end(&mut self, target: u32) -> u32 {
        self.order.first().map_or(LAST_ROW, |&i| self.ps[i].block_end(target))
    }
    fn group_end(&mut self, target: u32) -> u32 {
        self.order.first().map_or(LAST_ROW, |&i| self.ps[i].group_end(target))
    }
    fn bound_upto(&mut self, target: u32, end: u32) -> f32 {
        loose(
            self.ps
                .iter_mut()
                .chain(&mut self.opt)
                .map(|p| p.bound_upto(target, end) as f64)
                .sum(),
        )
    }
    fn status(&self) -> EsResult<()> {
        self.ps.iter().chain(&self.opt).try_for_each(|p| p.status())
    }
}

/// At least `min` of the parts on the row. With a threshold the ranges of rows are passed over in which the bounds of the
/// parts together do not beat it. With `min == 1`: MaxScore over these ranges —
/// the parts whose bounds in the range together cannot beat the threshold do not lead (they are only advanced to the
/// rows the others lead to, and not even then when the row cannot become competitive), and a range where all of them
/// cannot is passed over.
struct SumScorer<'a> {
    ps: Vec<Box<dyn DocScorer + 'a>>,
    min: usize,
    doc: u32,
    on: Vec<bool>,
    scores: Vec<f32>,
    score: f32,
    /// parts by their bounds in the range, ascending, and the sums of the bounds of `order[..i]`
    order: Vec<usize>,
    prefix: Vec<f64>,
    bounds: Vec<f32>,
    /// the last row of the range, and of the wider one that was found to have competitive rows
    end: u32,
    wide: Option<u32>,
    /// `order[..ess]` do not lead
    ess: usize,
    /// the sum of the greatest scores of all rows
    max: f64,
    thr: Option<f32>,
    /// the parts by their greatest scores of all rows, descending, and how many of them a row above the threshold has to
    /// have one of
    all: Vec<usize>,
    needed: usize,
    win: Window,
}

impl<'a> SumScorer<'a> {
    fn new(ps: Vec<Box<dyn DocScorer + 'a>>, min: usize, from: u32) -> SumScorer<'a> {
        let n = ps.len();
        let mut s = SumScorer {
            bounds: ps.iter().map(|p| p.max_score()).collect(),
            ps,
            min: min.max(1),
            doc: 0,
            on: vec![false; n],
            scores: vec![0.0; n],
            score: 0.0,
            order: (0..n).collect(),
            prefix: vec![0f64; n + 1],
            end: LAST_ROW,
            wide: None,
            ess: 0,
            max: 0.0,
            thr: None,
            all: Vec::new(),
            needed: n,
            win: Window {
                lo: 0,
                hi: 0,
                ess: 0,
                on: Vec::new(),
                scores: Vec::new(),
                any: Vec::new(),
                sums: Vec::new(),
            },
        };
        s.sort();
        s.max = s.prefix[n];
        s.all = s.order.iter().rev().copied().collect();
        s.doc = s.find(from);
        s
    }

    /// Orders the parts by their bounds.
    fn sort(&mut self) {
        let b = &self.bounds;
        self.order.sort_by(|&x, &y| b[x].total_cmp(&b[y]).then(x.cmp(&y)));
        for (k, &i) in self.order.iter().enumerate() {
            self.prefix[k + 1] = self.prefix[k] + b[i] as f64;
        }
    }

    /// The parts that lead: the others cannot beat the threshold together.
    fn lead(&mut self, thr: f32) {
        self.ess = 0;
        while self.ess < self.ps.len() && loose(self.prefix[self.ess + 1]) <= thr {
            self.ess += 1;
        }
    }

    /// The first row `>= target` whose range may have a competitive row; the range is set.
    fn in_range(&mut self, mut target: u32, thr: f32) -> u32 {
        let n = self.ps.len();
        loop {
            if target == NO_MORE {
                return NO_MORE;
            }
            crate::util::paced(n);
            let wide = self.wide.is_some_and(|w| target <= w);
            let mut end = LAST_ROW;
            // (the blocks of the parts that matter: those of a common word are short, and its bound hardly changes)
            for &i in &self.all[..self.needed] {
                let p = &mut self.ps[i];
                end = end.min(if wide { p.block_end(target) } else { p.group_end(target) });
            }
            let mut sum = 0f64;
            for (b, p) in self.bounds.iter_mut().zip(&mut self.ps) {
                *b = p.bound_upto(target, end);
                sum += *b as f64;
            }
            if loose(sum) <= thr {
                if end >= LAST_ROW {
                    return NO_MORE;
                }
                target = end + 1;
            } else if wide {
                self.end = end;
                self.sort();
                self.lead(thr);
                return target;
            } else {
                self.wide = Some(end);
            }
        }
    }

    fn find(&mut self, target: u32) -> u32 {
        match self.min {
            1 => self.find_any(target),
            _ => self.find_several(target),
        }
    }

    /// Reads the leading parts in the rows from `lo`, which one of them is on, within the range.
    fn fill(&mut self, lo: u32) {
        let (n, w) = (self.ps.len(), &mut self.win);
        let span = SPAN as usize;
        if w.any.is_empty() {
            w.on = vec![0; n * SPAN_WORDS];
            w.scores = vec![0.0; n * span];
            w.any = vec![0; SPAN_WORDS];
            w.sums = vec![0.0; span];
        }
        w.on.fill(0);
        w.any.fill(0);
        (w.lo, w.hi, w.ess) = (lo, lo.saturating_add(SPAN).min(self.end.saturating_add(1)), self.ess);
        for &i in &self.order[self.ess..] {
            let mut out = Filled {
                lo,
                on: &mut w.on[i * SPAN_WORDS..][..SPAN_WORDS],
                scores: &mut w.scores[i * span..][..span],
                any: &mut w.any,
                sums: &mut w.sums,
            };
            self.ps[i].fill(w.hi, &mut out);
        }
    }

    /// The first row `>= target` that any part is on, and above the threshold if there is one.
    fn find_any(&mut self, mut target: u32) -> u32 {
        let n = self.ps.len();
        loop {
            if let Some(thr) = self.thr.filter(|_| target > self.end || self.ess >= n) {
                // (a range whose parts all fail by now is over)
                if self.ess >= n && target <= self.end {
                    target = self.end.saturating_add(1);
                }
                target = self.in_range(target, thr);
            }
            if target == NO_MORE {
                return NO_MORE;
            }
            if target >= self.win.hi {
                crate::util::paced(n);
                let mut row = NO_MORE;
                for &i in &self.order[self.ess..] {
                    row = row.min(self.ps[i].advance(target));
                }
                if row > self.end {
                    // (no leading part has a row in the range; one that does not lead here may lead in the next)
                    if self.end >= LAST_ROW {
                        return NO_MORE;
                    }
                    target = self.end + 1;
                    continue;
                }
                self.fill(row);
                target = row;
            }
            let ess = self.win.ess;
            while let Some(row) = self.win.next(target) {
                let at = (row - self.win.lo) as usize;
                let mut sum = self.win.sums[at];
                target = row + 1;
                if self.thr.is_some_and(|thr| loose(sum + self.prefix[ess]) <= thr) {
                    continue;
                }
                for &i in &self.order[ess..] {
                    self.on[i] = self.win.on[i * SPAN_WORDS + at / 64] >> (at % 64) & 1 == 1;
                    self.scores[i] = self.win.scores[i * SPAN as usize + at];
                }
                // the parts that do not lead, the largest bounds first
                for k in (0..ess).rev() {
                    let i = self.order[k];
                    let on = self.ps[i].advance(row) == row;
                    self.on[i] = on;
                    if on {
                        let s = self.ps[i].score();
                        self.scores[i] = s;
                        sum += s as f64;
                    }
                    if self.thr.is_some_and(|thr| loose(sum + self.prefix[k]) <= thr) {
                        for &j in &self.order[..k] {
                            self.on[j] = false;
                        }
                        break;
                    }
                }
                let s = sum_in_order(&self.on, &self.scores);
                if self.thr.is_none_or(|t| s > t) {
                    self.score = s;
                    return row;
                }
            }
            target = self.win.hi;
        }
    }

    /// The first row `>= target` that at least `min` parts are on, and above the threshold if there is one.
    fn find_several(&mut self, mut target: u32) -> u32 {
        let mut docs: Vec<u32> = Vec::with_capacity(self.ps.len());
        loop {
            crate::util::paced(self.ps.len());
            if let Some(thr) = self.thr.filter(|_| target > self.end) {
                target = self.in_range(target, thr);
            }
            if target == NO_MORE {
                return NO_MORE;
            }
            docs.clear();
            docs.extend(self.ps.iter_mut().map(|p| p.advance(target)));
            // (fewer parts than it takes are on any row before this one)
            let row = match docs.len() < self.min {
                true => NO_MORE,
                false => *docs.select_nth_unstable(self.min - 1).1,
            };
            if row == NO_MORE {
                return NO_MORE;
            }
            if row > target {
                // (those behind may be on it, too; and what is known of the range may end before it)
                target = row;
                continue;
            }
            for (i, p) in self.ps.iter_mut().enumerate() {
                self.on[i] = p.doc() == row;
                if self.on[i] {
                    self.scores[i] = p.score();
                }
            }
            self.score = sum_in_order(&self.on, &self.scores);
            if self.thr.is_none_or(|thr| self.score > thr) {
                return row;
            }
            target = row + 1;
        }
    }
}

impl DocScorer for SumScorer<'_> {
    fn doc(&self) -> u32 {
        self.doc
    }
    fn next(&mut self) -> u32 {
        if self.doc != NO_MORE {
            self.doc = self.find(self.doc + 1);
        }
        self.doc
    }
    fn advance(&mut self, target: u32) -> u32 {
        if self.doc < target {
            self.doc = self.find(target);
        }
        self.doc
    }
    fn score(&mut self) -> f32 {
        self.score
    }
    fn max_score(&self) -> f32 {
        loose(self.max)
    }
    fn cost(&self) -> u64 {
        self.ps.iter().map(|p| p.cost()).sum()
    }
    fn set_min_competitive(&mut self, thr: f32) {
        if self.thr.is_none() {
            // (the bounds so far are those of all rows: ranges begin after the rows that are read already, for which the
            // parts, which have moved on, no longer tell a bound)
            self.end = self.doc.max(self.win.hi.saturating_sub(1));
        }
        self.thr = Some(thr);
        self.lead(thr);
        let mut rest: f64 = self.all[self.needed..]
            .iter()
            .map(|&i| self.ps[i].max_score() as f64)
            .sum();
        while self.needed > 1 {
            rest += self.ps[self.all[self.needed - 1]].max_score() as f64;
            if loose(rest) > thr {
                break;
            }
            self.needed -= 1;
        }
    }
    // The rows of the window are read already: the parts have moved on behind them and tell of later rows only.
    fn block_end(&mut self, target: u32) -> u32 {
        if target < self.win.hi {
            return self.win.hi - 1;
        }
        let ends = self.ps.iter_mut().map(|p| p.block_end(target));
        ends.min().unwrap_or(LAST_ROW)
    }
    fn group_end(&mut self, target: u32) -> u32 {
        let target = target.max(self.win.hi);
        let ends = self.ps.iter_mut().map(|p| p.group_end(target));
        ends.min().unwrap_or(LAST_ROW)
    }
    fn bound_upto(&mut self, target: u32, end: u32) -> f32 {
        let mut most = 0f64;
        if target < self.win.hi {
            if self.win.ess > 0 {
                // (the parts that did not lead are not in the window)
                return loose(self.max);
            }
            most = self.win.most(target, end);
            if end < self.win.hi {
                return loose(most);
            }
        }
        let target = target.max(self.win.hi);
        let later = self.ps.iter_mut().map(|p| p.bound_upto(target, end) as f64).sum();
        loose(most.max(later))
    }
    fn status(&self) -> EsResult<()> {
        self.ps.iter().try_for_each(|p| p.status())
    }
}

/// Membership test of a filter clause: its verifier, or its rows.
enum Check<'a> {
    V(Box<dyn Verifier + 'a>),
    B(RoaringBitmap),
}

impl Check<'_> {
    fn of(c: &dyn Clause) -> EsResult<Check<'_>> {
        Ok(match c.verifier() {
            Some(v) => Check::V(v),
            None => Check::B(c.bitmap(None)?),
        })
    }
    #[inline]
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        match self {
            Check::V(v) => v.matches(row),
            Check::B(b) => Ok(b.contains(row)),
        }
    }
}

/// A filter or an excluded clause as a part of a [`ConjScorer`]: it is asked about the rows the others lead to.
struct Fence<'a> {
    check: Check<'a>,
    /// whether the rows of the clause are wanted, or the others
    within: bool,
    doc: u32,
    err: Option<EsError>,
}

impl<'a> Fence<'a> {
    fn all(filter: &'a [Box<dyn Clause>], must_not: &'a [Box<dyn Clause>]) -> EsResult<Vec<Fence<'a>>> {
        let all = filter
            .iter()
            .map(|c| (c, true))
            .chain(must_not.iter().map(|c| (c, false)));
        all.map(|(c, within)| {
            Ok(Fence {
                check: Check::of(&**c)?,
                within,
                doc: 0,
                err: None,
            })
        })
        .collect()
    }

    /// Whether the row is let through. (False also for an error, which is kept.)
    #[inline]
    fn lets(&mut self, row: u32) -> bool {
        match self.check.matches(row) {
            Ok(is) => is == self.within,
            Err(e) => {
                self.err.get_or_insert(e);
                false
            }
        }
    }
}

impl DocScorer for Fence<'_> {
    fn doc(&self) -> u32 {
        self.doc
    }
    fn next(&mut self) -> u32 {
        self.advance(self.doc.saturating_add(1))
    }
    fn advance(&mut self, target: u32) -> u32 {
        self.doc = target;
        while self.doc != NO_MORE && self.err.is_none() && !self.lets(self.doc) {
            crate::util::paced(1);
            self.doc += 1;
        }
        if self.err.is_some() {
            self.doc = NO_MORE;
        }
        self.doc
    }
    fn approach(&mut self, target: u32) -> u32 {
        self.doc = match target {
            NO_MORE => NO_MORE,
            t if self.lets(t) => t,
            _ if self.err.is_some() => NO_MORE,
            t => t + 1,
        };
        self.doc
    }
    fn score(&mut self) -> f32 {
        0.0
    }
    fn max_score(&self) -> f32 {
        0.0
    }
    fn cost(&self) -> u64 {
        u64::MAX
    }
    fn status(&self) -> EsResult<()> {
        self.err.clone().map_or(Ok(()), Err)
    }
}

/// A `bool` ([`by_ranges`]) whose parts pass over ranges of rows that cannot be competitive: a [`ConjScorer`] of the
/// `must` parts, with the filters among them, or a [`SumScorer`] of the `should` parts, whose rows are tested here. Its
/// score is theirs times the boost.
struct BoundedBool<'a> {
    of: Box<dyn DocScorer + 'a>,
    tests: Vec<Fence<'a>>,
    boost: f32,
    doc: u32,
    /// no score is above it
    bound: f32,
    /// no later row is competitive
    done: bool,
}

impl<'a> BoundedBool<'a> {
    fn new(
        (must, should): (&'a [BPart], &'a [BPart]),
        (filter, must_not): (&'a [Box<dyn Clause>], &'a [Box<dyn Clause>]),
        min_should: usize,
        boost: f32,
        from: u32,
    ) -> EsResult<BoundedBool<'a>> {
        let (mut of, mut opt) = (scored_parts(must, from)?, scored_parts(should, from)?);
        let mut tests = Fence::all(filter, must_not)?;
        let most = |l: &[Box<dyn DocScorer + 'a>]| l.iter().map(|p| p.max_score().max(0.0) as f64).sum();
        // (the arithmetic of the score over the greatest ones of the parts: rounding is monotone)
        let bound = both(most(&of), most(&opt)) * boost;
        let of: Box<dyn DocScorer + 'a> = match (must.is_empty(), opt.len()) {
            (false, _) => {
                let n = tests.len();
                of.extend(tests.drain(..).map(|t| Box::new(t) as Box<dyn DocScorer + 'a>));
                Box::new(ConjScorer::new(of, n, opt, from))
            }
            (true, 1) => opt.remove(0),
            (true, _) => Box::new(SumScorer::new(opt, min_should, from)),
        };
        let mut s = BoundedBool {
            doc: of.doc(),
            of,
            tests,
            boost,
            bound: if bound.is_nan() { f32::INFINITY } else { bound },
            done: false,
        };
        s.pass();
        Ok(s)
    }

    /// Moves on from a row that a test does not let through.
    fn pass(&mut self) -> u32 {
        let mut pace = crate::util::Pace::default();
        while self.doc != NO_MORE && !self.tests.iter_mut().all(|t| t.lets(self.doc)) {
            pace.step(1 + self.tests.len());
            self.doc = match self.tests.iter().any(|t| t.err.is_some()) {
                true => NO_MORE,
                false => self.of.next(),
            };
        }
        self.doc
    }
}

impl DocScorer for BoundedBool<'_> {
    fn doc(&self) -> u32 {
        self.doc
    }
    fn next(&mut self) -> u32 {
        if self.done {
            self.doc = NO_MORE;
        } else if self.doc != NO_MORE {
            self.doc = self.of.next();
        }
        self.pass()
    }
    fn advance(&mut self, target: u32) -> u32 {
        if self.doc >= target {
            return self.doc;
        }
        self.doc = if self.done { NO_MORE } else { self.of.advance(target) };
        self.pass()
    }
    fn score(&mut self) -> f32 {
        self.of.score() * self.boost
    }
    fn max_score(&self) -> f32 {
        self.bound
    }
    fn cost(&self) -> u64 {
        self.of.cost()
    }
    fn set_min_competitive(&mut self, thr: f32) {
        // (a later row with an equal score loses the tie)
        if thr >= self.bound {
            self.done = true;
            return;
        }
        // the greatest score of the parts that is not above the threshold with the boost
        let mut own = thr / self.boost;
        while own * self.boost > thr {
            own = own.next_down();
        }
        if !own.is_nan() {
            self.of.set_min_competitive(own);
        }
    }
    fn block_end(&mut self, target: u32) -> u32 {
        self.of.block_end(target)
    }
    fn group_end(&mut self, target: u32) -> u32 {
        self.of.group_end(target)
    }
    fn bound_upto(&mut self, target: u32, end: u32) -> f32 {
        loose(self.of.bound_upto(target, end) as f64 * self.boost as f64)
    }
    fn status(&self) -> EsResult<()> {
        self.tests.iter().try_for_each(|t| t.status())?;
        self.of.status()
    }
}

enum Lead {
    /// the `must` scorers (leapfrog, by cost)
    Must(Vec<usize>),
    /// the `should` scorers (the smallest row of them)
    Should,
    /// the rows of the filters (or all rows)
    Rows(ConstScorer),
}

/// A `bool` (`eval_bool`): rows of every `must` part and filter, none of the `must_not` clauses, and at least
/// `min_should` of the `should` parts; score `(f64 sum of must then should scores) as f32 * boost`.
struct BoolScorer<'a> {
    pace: crate::util::Pace,
    must: Vec<Box<dyn DocScorer + 'a>>,
    /// the sum of the constant scores of `must` clauses that every row led to matches
    sure: f64,
    should: Vec<Box<dyn DocScorer + 'a>>,
    filter: Vec<Check<'a>>,
    must_not: Vec<Check<'a>>,
    lead: Lead,
    min_should: usize,
    boost: f32,
    doc: u32,
    score: f32,
    should_on: Vec<bool>,
    /// `should` parts that no longer lead (MaxScore): a row matching only such parts scores at most the
    /// minimum competitive score, so rows are taken from the other parts and these are only advanced to them
    trails: Vec<bool>,
    /// the `should` parts by their greatest scores, the smallest first; the first `trailing` of them trail, whose
    /// greatest scores have the sum `trailed`
    order: Vec<(f64, usize)>,
    trailing: usize,
    trailed: f64,
    err: Option<EsError>,
    /// an upper bound of every score (`f32::INFINITY` when the parts give none)
    bound: f32,
    /// no later row is competitive
    done: bool,
}

fn part_scorer(p: &BPart) -> EsResult<Box<dyn DocScorer + '_>> {
    Ok(match p {
        BPart::Scored(b) => scorer(b)?,
        BPart::Const(c, v) => {
            crate::memgov::check_search("<bitmap>")?;
            Box::new(ConstScorer::new(c.bitmap(None)?, *v))
        }
    })
}

impl<'a> BoolScorer<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        must: &'a [BPart],
        should: &'a [BPart],
        filter: &'a [Box<dyn Clause>],
        must_not: &'a [Box<dyn Clause>],
        min_should: usize,
        boost: f32,
        rows: u32,
    ) -> EsResult<BoolScorer<'a>> {
        let must: Vec<Box<dyn DocScorer + 'a>> = must.iter().map(part_scorer).collect::<EsResult<_>>()?;
        let should: Vec<Box<dyn DocScorer + 'a>> = should.iter().map(part_scorer).collect::<EsResult<_>>()?;
        let lead = if !must.is_empty() {
            let mut order: Vec<usize> = (0..must.len()).collect();
            order.sort_by_key(|&i| (must[i].cost(), i));
            Lead::Must(order)
        } else if min_should >= 1 && !should.is_empty() {
            Lead::Should
        } else {
            let rows_b = match filter.is_empty() {
                true => super::clause::universe(rows, None),
                false => super::conj::all_of(filter.iter().map(|c| &**c).collect())?,
            };
            Lead::Rows(ConstScorer::new(rows_b, 0.0))
        };
        let filter = match lead {
            Lead::Rows(_) => Vec::new(),
            _ => filter.iter().map(|c| Check::of(&**c)).collect::<EsResult<_>>()?,
        };
        let must_not = must_not.iter().map(|c| Check::of(&**c)).collect::<EsResult<_>>()?;
        Ok(BoolScorer::led(
            lead, must, 0.0, should, filter, must_not, min_should, boost,
        ))
    }

    /// The scorer of a `bool` whose rows were found to count them ([`const_bool_rows`]).
    fn of_counted(
        must: &'a [BPart],
        should: &'a [BPart],
        min_should: usize,
        boost: f32,
        found: Counted,
    ) -> EsResult<BoolScorer<'a>> {
        let worth = |p: &BPart| match p {
            BPart::Const(_, v) => *v as f64,
            BPart::Scored(_) => f64::NAN,
        };
        let sure = must.iter().map(worth).sum();
        let should = match found.should {
            Some(rows) => {
                let parts = should.iter().zip(rows);
                let of =
                    |(p, rows): (&BPart, _)| Box::new(ConstScorer::new(rows, worth(p) as f32)) as Box<dyn DocScorer>;
                parts.map(of).collect()
            }
            None => should.iter().map(part_scorer).collect::<EsResult<_>>()?,
        };
        let lead = match found.led {
            true => Lead::Rows(ConstScorer::new(found.rows, 0.0)),
            false => Lead::Should,
        };
        let must_not = match lead {
            Lead::Should => found.out.into_iter().map(Check::B).collect(),
            _ => Vec::new(),
        };
        Ok(BoolScorer::led(
            lead,
            Vec::new(),
            sure,
            should,
            Vec::new(),
            must_not,
            min_should,
            boost,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn led(
        lead: Lead,
        must: Vec<Box<dyn DocScorer + 'a>>,
        sure: f64,
        should: Vec<Box<dyn DocScorer + 'a>>,
        filter: Vec<Check<'a>>,
        must_not: Vec<Check<'a>>,
        min_should: usize,
        boost: f32,
    ) -> BoolScorer<'a> {
        let n = should.len();
        // the score's own arithmetic over the parts' maxima (an optional part that does not match adds 0): rounding
        // is monotone, so no row scores above it
        let bound = {
            let (mut req, mut opt) = (sure, 0f64);
            for p in &must {
                req += p.max_score() as f64;
            }
            for p in &should {
                opt += p.max_score().max(0.0) as f64;
            }
            let b = both(req, opt) * boost;
            if b.is_nan() || boost < 0.0 {
                f32::INFINITY
            } else {
                b
            }
        };
        let mut order: Vec<(f64, usize)> = should.iter().map(|p| p.max_score() as f64).zip(0..).collect();
        order.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        let mut s = BoolScorer {
            pace: Default::default(),
            must,
            sure,
            should,
            filter,
            must_not,
            lead,
            min_should,
            boost,
            doc: 0,
            score: 0.0,
            should_on: vec![false; n],
            trails: vec![false; n],
            order,
            trailing: 0,
            trailed: 0.0,
            err: None,
            bound,
            done: false,
        };
        s.doc = s.find(0);
        s
    }

    fn candidate(&mut self, mut target: u32) -> u32 {
        match &mut self.lead {
            Lead::Must(order) => 'outer: loop {
                if target == NO_MORE {
                    return NO_MORE;
                }
                target = self.must[order[0]].advance(target);
                if target == NO_MORE {
                    return NO_MORE;
                }
                for k in 1..order.len() {
                    let d = self.must[order[k]].advance(target);
                    if d != target {
                        target = d;
                        continue 'outer;
                    }
                }
                return target;
            },
            Lead::Should => {
                let mut c = NO_MORE;
                for (p, trails) in self.should.iter_mut().zip(&self.trails) {
                    if !trails {
                        c = c.min(p.advance(target));
                    }
                }
                c
            }
            Lead::Rows(r) => r.advance(target),
        }
    }

    fn find(&mut self, mut target: u32) -> u32 {
        loop {
            if target == NO_MORE {
                return NO_MORE;
            }
            self.pace
                .step(self.must.len() + self.should.len() + self.filter.len() + self.must_not.len());
            let cand = self.candidate(target);
            if cand == NO_MORE {
                return NO_MORE;
            }
            target = cand + 1;
            let mut ok = true;
            for f in self.filter.iter_mut() {
                match f.matches(cand) {
                    Ok(true) => {}
                    Ok(false) => {
                        ok = false;
                        break;
                    }
                    Err(e) => {
                        self.err = Some(e);
                        return NO_MORE;
                    }
                }
            }
            if !ok {
                continue;
            }
            for f in self.must_not.iter_mut() {
                match f.matches(cand) {
                    Ok(false) => {}
                    Ok(true) => {
                        ok = false;
                        break;
                    }
                    Err(e) => {
                        self.err = Some(e);
                        return NO_MORE;
                    }
                }
            }
            if !ok {
                continue;
            }
            let mut count = 0;
            for (i, p) in self.should.iter_mut().enumerate() {
                let on = p.advance(cand) == cand;
                self.should_on[i] = on;
                count += on as usize;
            }
            if count < self.min_should {
                continue;
            }
            // clause scores in request order: must, then should
            let (mut must, mut should) = (self.sure, 0f64);
            for p in self.must.iter_mut() {
                must += p.score() as f64;
            }
            for (i, p) in self.should.iter_mut().enumerate() {
                if self.should_on[i] {
                    should += p.score() as f64;
                }
            }
            self.score = both(must, should) * self.boost;
            return cand;
        }
    }
}

impl DocScorer for BoolScorer<'_> {
    fn doc(&self) -> u32 {
        self.doc
    }
    fn next(&mut self) -> u32 {
        if self.done {
            self.doc = NO_MORE;
        } else if self.doc != NO_MORE {
            self.doc = self.find(self.doc + 1);
        }
        self.doc
    }
    fn advance(&mut self, target: u32) -> u32 {
        if self.done && self.doc < target {
            self.doc = NO_MORE;
        } else if self.doc < target {
            self.doc = self.find(target);
        }
        self.doc
    }
    fn score(&mut self) -> f32 {
        self.score
    }
    fn max_score(&self) -> f32 {
        self.bound
    }
    /// Nothing can score above the bound: once it is not competitive, the iteration ends after the current row
    /// (a later row with an equal score loses the tie).
    fn set_min_competitive(&mut self, thr: f32) {
        if thr >= self.bound {
            self.done = true;
            return;
        }
        if !matches!(self.lead, Lead::Should) || self.boost.is_nan() || self.boost < 0.0 {
            return;
        }
        // the parts with the smallest maxima trail while the score of a row matching only them stays at or below
        // `thr`, which only rises: a part that trails does so for good; at least one part keeps leading
        while self.trailing + 1 < self.order.len() {
            let (most, i) = self.order[self.trailing];
            let sum = self.trailed + most.max(0.0);
            // (no less than what the score's own arithmetic gives, in whatever order it adds)
            let b = loose(sum) * self.boost;
            if b.is_nan() || b > thr {
                break;
            }
            self.trails[i] = true;
            self.trailed = sum;
            self.trailing += 1;
        }
    }
    fn cost(&self) -> u64 {
        match &self.lead {
            Lead::Must(o) => self.must[o[0]].cost(),
            Lead::Should => self.should.iter().map(|p| p.cost()).sum(),
            Lead::Rows(r) => r.cost(),
        }
    }
    fn status(&self) -> EsResult<()> {
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        self.must.iter().chain(&self.should).try_for_each(|p| p.status())
    }
}

// ------------------------------------------------------------------------------------------ unscored clause

/// A `match` of several terms, a `match_phrase` or a `match_phrase_prefix` compiled for a segment where nothing is scored (filter
/// context, or a request without scores): its rows are those its scorer visits (deleted rows included, as
/// the clause contract allows). `None` when the plan does not cover the query.
pub(crate) fn text_clause(ctx: &ShardCtx, q: &Q, st: &SegState) -> EsResult<Option<Box<dyn Clause>>> {
    if !matches!(q, Q::Match { .. } | Q::MatchPhrase { .. } | Q::MatchPhrasePrefix { .. }) {
        return Ok(None);
    }
    let Some(node) = plan_with(ctx, q, false)? else {
        return Ok(None);
    };
    let Some(b) = bind(ctx, st, &node)? else {
        return Ok(None);
    };
    let est = estimate(&b, st.seg.rows);
    Ok(Some(Box::new(TextClause {
        b,
        rows: st.seg.rows,
        est,
        all: Default::default(),
        bare: Default::default(),
    })))
}

fn estimate(b: &Bound, rows: u32) -> super::clause::Est {
    use super::clause::Est;
    match b {
        Bound::Nothing
        | Bound::Term { t: None, .. }
        | Bound::Phrase { terms: None, .. }
        | Bound::PhrasePrefix { terms: None, .. } => Est::exact(0),
        Bound::PhrasePrefix {
            terms: Some((lead, last)),
            ..
        } => {
            let any = last.iter().map(TermDocs::df).sum::<u64>();
            Est::bound(lead.iter().map(TermDocs::df).fold(any, u64::min))
        }
        Bound::Term { t: Some(t), .. } => Est::exact(t.df()),
        Bound::Phrase { terms: Some(ts), .. } => Est::bound(ts.iter().map(|t| t.df()).min().unwrap_or(0)),
        Bound::Sum { parts, min } => {
            let es: Vec<u64> = parts.iter().map(|p| estimate(p, rows).rows).collect();
            if *min >= parts.len() {
                Est::bound(es.iter().copied().min().unwrap_or(0))
            } else {
                Est::bound(es.iter().sum::<u64>().min(rows as u64))
            }
        }
        Bound::Codes { docs, .. } => Est::exact(docs.len()),
        Bound::Sparse { docs, .. } => Est::exact(docs.len() as u64),
        Bound::Const(c, _) => Est::bound(c.est().rows),
        Bound::DisMax { parts, .. } => Est::bound(
            parts
                .iter()
                .map(|p| estimate(p, rows).rows)
                .sum::<u64>()
                .min(rows as u64),
        ),
        Bound::Bool { .. } => Est::bound(rows as u64),
    }
}

struct TextClause {
    b: Bound,
    rows: u32,
    est: super::clause::Est,
    /// every match, once something asked for all of them
    all: rdb_common::sync::OnceLock<RoaringBitmap>,
    /// rows without a match, as (from, to) in one number: a window that finds none may have looked far beyond its end
    bare: std::sync::atomic::AtomicU64,
}

impl TextClause {
    /// The rows in `lo..hi`.
    fn rows_in(&self, lo: u32, hi: u32) -> EsResult<Vec<u32>> {
        use std::sync::atomic::Ordering::Relaxed;
        let bare = self.bare.load(Relaxed);
        let (from, to) = ((bare >> 32) as u32, bare as u32);
        let start = if from <= lo { lo.max(to) } else { lo };
        let mut out = Vec::new();
        if start >= hi {
            return Ok(out);
        }
        let mut s = scorer_from(&self.b, start)?;
        let mut d = s.advance(start);
        while d < hi {
            out.push(d);
            d = s.next();
        }
        s.status()?;
        self.bare.store(u64::from(hi) << 32 | u64::from(d), Relaxed);
        Ok(out)
    }

    /// The terms of the segment, when the rows are those of any of them.
    fn any_term(&self) -> Option<Vec<&TermDocs>> {
        let Bound::Sum { parts, min: 0 | 1 } = &self.b else {
            return None;
        };
        parts
            .iter()
            .filter(|p| !matches!(p, Bound::Term { t: None, .. }))
            .map(|p| match p {
                Bound::Term { t, .. } => t.as_ref(),
                _ => None,
            })
            .collect()
    }

    fn all(&self) -> EsResult<&RoaringBitmap> {
        if self.all.get().is_none() {
            let all = self.bitmap_in(0, self.rows)?;
            let _ = self.all.set(all);
        }
        Ok(self.all.get_or_init(RoaringBitmap::new))
    }

    /// The rows in `lo..hi` as a bitmap. A disjunction of terms sets the bits of each term's postings: a merge
    /// of the cursors in row order costs every row a look at every term.
    fn bitmap_in(&self, lo: u32, hi: u32) -> EsResult<RoaringBitmap> {
        use super::leaf_text::sorted_bitmap;
        let hi = hi.min(self.rows);
        let span = hi.saturating_sub(lo);
        let Some(terms) = self
            .any_term()
            .filter(|t| t.iter().map(|t| t.df()).sum::<u64>() * 64 >= span as u64)
        else {
            return Ok(sorted_bitmap(&self.rows_in(lo, hi)?, span));
        };
        let base = lo & !63;
        let mut words = vec![0u64; ((hi.max(base) - base) as usize).div_ceil(64)];
        for t in terms {
            let mut c = t.cursor()?;
            c.advance(lo);
            c.set_bits(base, hi, &mut words);
            c.status()?;
        }
        let mut sink = super::clause::BitSink::new();
        for (i, w) in words.iter().enumerate().filter(|(_, w)| **w != 0) {
            sink.put_word(base + i as u32 * 64, *w);
        }
        Ok(sink.finish())
    }
}

/// Membership by a scorer advanced to each row asked (a new scorer when a row goes back).
struct ScorerVerifier<'a> {
    b: &'a Bound,
    s: Box<dyn DocScorer + 'a>,
    last: u32,
    /// how many times a row went back
    back: u32,
    /// all matches, once rows went back often: a new scorer may read the lists of its words to the first match
    all: Option<RoaringBitmap>,
}

/// New scorers a verifier makes before it reads all matches instead.
const MAX_BACK: u32 = if cfg!(test) { 1 } else { 16 };

/// The words of a clause asked for one row at a time.
enum Words<'a> {
    /// any of these terms, the most frequent first
    Any(Vec<CursorVerifier<'a>>),
    Phrase(Box<PhraseScorer<'a>>),
}

impl<'a> Words<'a> {
    /// `None`: another kind of query, or a word of the phrase is not in the segment.
    fn of(c: &'a TextClause) -> EsResult<Option<Words<'a>>> {
        if let Some(mut terms) = c.any_term() {
            terms.sort_by_key(|t| std::cmp::Reverse(t.df()));
            return Ok(Some(Words::Any(
                terms.into_iter().map(CursorVerifier::new).collect::<EsResult<_>>()?,
            )));
        }
        Ok(match &c.b {
            Bound::Phrase {
                terms: Some(ts),
                offs,
                slop,
                sim,
                ..
            } => Some(Words::Phrase(Box::new(PhraseScorer::new(ts, offs, *slop, sim)?))),
            Bound::PhrasePrefix {
                terms: Some((lead, last)),
                offs,
                slop,
                repeats,
                sim,
            } => Some(Words::Phrase(Box::new(PhraseScorer::with_prefix(
                lead,
                last,
                offs,
                *slop,
                repeats.clone(),
                sim,
            )?))),
            _ => None,
        })
    }

    /// The words, and the rows read to find every match.
    fn size(&self, c: &TextClause) -> (usize, u64) {
        match self {
            Words::Any(t) => (t.len(), c.est.rows),
            Words::Phrase(p) => p.size(),
        }
    }

    fn contains(&mut self, row: u32) -> EsResult<bool> {
        match self {
            Words::Any(terms) => {
                for t in terms {
                    if t.contains(row)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Words::Phrase(p) => p.is_match(row),
        }
    }
}

/// Membership by the cursors of the words advanced to each row asked. A row that goes back starts them again (a
/// block of each is read); once that has cost as much as reading every match, all matches are read instead.
struct WordsVerifier<'a> {
    of: &'a TextClause,
    words: Words<'a>,
    last: u32,
    reread: u64,
}

impl Verifier for WordsVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        if let Some(all) = self.of.all.get() {
            return Ok(all.contains(row));
        }
        if row < self.last {
            let (n, rows) = self.words.size(self.of);
            self.reread += n as u64 * 128;
            if self.reread > rows {
                return Ok(self.of.all()?.contains(row));
            }
            if let (Words::Phrase(_), Some(w)) = (&self.words, Words::of(self.of)?) {
                self.words = w;
            }
        }
        self.last = row;
        self.words.contains(row)
    }
}

impl Verifier for ScorerVerifier<'_> {
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        if let Some(all) = &self.all {
            return Ok(all.contains(row));
        }
        if row < self.last {
            self.s = scorer(self.b)?;
            self.back += 1;
            let single = matches!(self.b, Bound::Term { .. } | Bound::Codes { .. } | Bound::Const(..));
            if self.back > MAX_BACK && !single {
                let mut all = RoaringBitmap::new();
                let mut d = self.s.advance(0);
                while d != NO_MORE {
                    all.push(d);
                    d = self.s.advance(d + 1);
                }
                self.s.status()?;
                let found = all.contains(row);
                self.all = Some(all);
                return Ok(found);
            }
        }
        self.last = row;
        let d = self.s.advance(row);
        if d == NO_MORE {
            self.s.status()?;
        }
        Ok(d == row)
    }
}

impl Clause for TextClause {
    fn est(&self) -> super::clause::Est {
        self.est
    }

    fn bitmap(&self, within: Option<&super::clause::Within>) -> EsResult<RoaringBitmap> {
        use super::clause::Within;
        Ok(match within {
            None => self.all()?.clone(),
            Some(Within::Set(set)) if self.all.get().is_some() => self.all()? & *set,
            Some(Within::Rows(w)) => self.bitmap_in(w.start, w.end)?,
            Some(Within::Set(set)) => {
                // few rows: each is looked for, and what lies between them is not read
                if set.len().saturating_mul(8) < self.est.rows {
                    if let Some(mut v) = self.verifier() {
                        return super::conj::filter_rows(set, &mut *v, true);
                    }
                }
                let (Some(lo), Some(hi)) = (set.min(), set.max()) else {
                    return Ok(RoaringBitmap::new());
                };
                let mut b = self.bitmap_in(lo, hi.saturating_add(1))?;
                b &= *set;
                b
            }
        })
    }

    /// Any of several terms: the postings set the bits of one part of the rows after another (so few that they stay in
    /// the nearest cache), and the set ones are counted.
    fn count(&self, deletes: Option<&RoaringBitmap>) -> EsResult<Option<u64>> {
        let Some(terms) = self.any_term().filter(|_| self.all.get().is_none()) else {
            return Ok(None);
        };
        count_terms(&terms, deletes, self.rows).map(Some)
    }

    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        match Words::of(self) {
            Ok(None) => {}
            Ok(Some(words)) => {
                return Some(Box::new(WordsVerifier {
                    of: self,
                    words,
                    last: 0,
                    reread: 0,
                }))
            }
            Err(e) => return Some(Box::new(super::leaf_text::Failed(e))),
        }
        Some(match scorer(&self.b) {
            Ok(s) => Box::new(ScorerVerifier {
                b: &self.b,
                s,
                last: 0,
                back: 0,
                all: None,
            }),
            Err(e) => Box::new(super::leaf_text::Failed(e)),
        })
    }

    fn const_score(&self) -> Option<f32> {
        // compiled only where nothing is scored
        Some(0.0)
    }

    fn name(&self) -> &'static str {
        "text_query"
    }
}

// ------------------------------------------------------------------------------------------ top-k

/// The ranked hits of a shard.
pub(crate) struct TopScored {
    pub total: u64,
    pub cands: Vec<Cand>,
    pub max_score: f32,
}

/// Heap entry: the greatest is the worst hit (lowest score, then highest doc).
#[derive(PartialEq)]
struct Entry {
    score: f32,
    doc: i64,
    seg: usize,
    row: u32,
}
impl Eq for Entry {}
impl PartialOrd for Entry {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Entry {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        o.score.total_cmp(&self.score).then(self.doc.cmp(&o.doc))
    }
}

/// How many rows that are not in `deletes` have any of the terms.
fn count_terms(terms: &[&TermDocs], deletes: Option<&RoaringBitmap>, rows: u32) -> EsResult<u64> {
    const ROWS: u32 = 1 << 17;
    let mut cs = terms.iter().map(|t| t.cursor()).collect::<EsResult<Vec<_>>>()?;
    let mut words = vec![0u64; (ROWS / 64) as usize];
    let mut n = 0;
    // a term far more frequent than the others: how many rows it has is known, and it is looked at only where the
    // others are
    let mut common = None;
    if let Some((i, t)) = terms.iter().enumerate().max_by_key(|(_, t)| t.df()) {
        let others = terms.iter().map(|t| t.df()).sum::<u64>() - t.df();
        if others.saturating_mul(32) < t.df() {
            n = live_df(t, deletes)?;
            common = Some(cs.swap_remove(i));
        }
    }
    if common.is_none() && terms.iter().map(|t| t.df()).sum::<u64>() > u64::from(rows) / 64 {
        return count_any(cs, deletes, rows);
    }
    // (the parts without a row of any term are passed over)
    while let Some(at) = cs.iter().map(|c| c.doc()).min().filter(|d| *d < rows) {
        crate::util::paced(1024);
        let lo = at & !(ROWS - 1);
        let hi = lo.saturating_add(ROWS).min(rows);
        for c in &mut cs {
            c.set_bits(lo, hi, &mut words);
        }
        for d in deletes.iter().flat_map(|d| d.range(lo..hi)) {
            words[((d - lo) / 64) as usize] &= !(1 << (d % 64));
        }
        if let Some(c) = &mut common {
            for (i, w) in words.iter_mut().enumerate().filter(|(_, w)| **w != 0) {
                let mut left = *w;
                while left != 0 {
                    let row = lo + i as u32 * 64 + left.trailing_zeros();
                    if c.advance_docs(row) == row {
                        *w &= !left.isolate_lowest_one();
                    }
                    left &= left - 1;
                }
            }
        }
        n += words.iter().map(|w| u64::from(w.count_ones())).sum::<u64>();
        words.fill(0);
    }
    cs.iter().chain(&common).try_for_each(|c| c.status())?;
    Ok(n)
}

/// How many rows that are not in `deletes` one of the cursors has, where they have many: with a byte per row.
fn count_any(
    mut cs: Vec<crate::textfmt::PostingsCursor<'_>>,
    deletes: Option<&RoaringBitmap>,
    rows: u32,
) -> EsResult<u64> {
    const ROWS: usize = 1 << 16;
    let mut has = Box::new([0u8; ROWS]);
    let mut n = 0u64;
    while let Some(at) = cs.iter().map(|c| c.doc()).min().filter(|d| *d < rows) {
        crate::util::paced(1024);
        let lo = at - at % ROWS as u32;
        let hi = lo.saturating_add(ROWS as u32).min(rows);
        for c in &mut cs {
            c.set_bytes(hi, &mut has);
        }
        for d in deletes.iter().flat_map(|d| d.range(lo..hi)) {
            has[(d - lo) as usize] = 0;
        }
        // (at most 128 ones fit a byte)
        for c in has.as_chunks_mut::<128>().0 {
            n += u64::from(c.iter().sum::<u8>());
            c.fill(0);
        }
    }
    cs.iter().try_for_each(|c| c.status())?;
    Ok(n)
}

/// The exact live rows of one term's postings: its document frequency less the deleted rows holding it.
fn live_df(t: &TermDocs, dels: Option<&RoaringBitmap>) -> EsResult<u64> {
    let df = t.df();
    let Some(d) = dels.filter(|d| !d.is_empty()) else {
        return Ok(df);
    };
    let mut dead = 0u64;
    crate::util::paced(d.len().min(df) as usize);
    if d.len() < df {
        let mut v = CursorVerifier::new(t)?;
        for r in d.iter() {
            dead += v.contains(r)? as u64;
        }
    } else {
        let mut c = t.cursor()?;
        while c.doc() != NO_MORE {
            dead += d.contains(c.doc()) as u64;
            c.next();
        }
        c.status()?;
    }
    Ok(df - dead)
}

/// The rows of a `bool` that were found to count them, deleted ones left out.
struct Counted {
    rows: RoaringBitmap,
    /// the rows of each `should` clause, where one of them has to match
    should: Option<Vec<RoaringBitmap>>,
    /// whether the scorer is to go by `rows`; it goes by those of the `should` clauses where nothing else is required,
    /// for they may fall behind (`BoolScorer::trails`)
    led: bool,
    /// the rows that are excluded then
    out: Vec<RoaringBitmap>,
}

/// The live matches of a `bool` whose scoring clauses are all constant-score, from the clauses' rows (`must` and filters
/// intersected, at least one `should` when one is required, no `must_not`), so that the scorer need not visit every
/// match to count it (and may stop at its score bound); `None` for any other shape (several required `should` clauses
/// among them). The scorer takes them from here ([`BoolScorer::of_counted`]): no clause is evaluated twice.
fn const_bool_rows(b: &Bound, dels: Option<&RoaringBitmap>) -> EsResult<Option<Counted>> {
    let Bound::Bool {
        must,
        should,
        filter,
        must_not,
        min_should,
        rows,
        ..
    } = b
    else {
        return Ok(None);
    };
    fn consts<'b>(parts: &'b [BPart]) -> Option<Vec<&'b dyn Clause>> {
        let mut out: Vec<&'b dyn Clause> = Vec::with_capacity(parts.len());
        for p in parts {
            match p {
                BPart::Const(c, _) => out.push(&**c),
                BPart::Scored(_) => return None,
            }
        }
        Some(out)
    }
    let (Some(mut req), Some(opt)) = (consts(must), consts(should)) else {
        return Ok(None);
    };
    if *min_should > 1 || (*min_should == 1 && opt.is_empty()) {
        return Ok(None);
    }
    req.extend(filter.iter().map(|c| &**c));
    let led = !req.is_empty() || *min_should == 0;
    let mut base = match req.is_empty() {
        true => None,
        false => Some(super::conj::all_of(req)?),
    };
    let mut each = None;
    if *min_should == 1 && base.as_ref().is_none_or(|b| !b.is_empty()) {
        let of = |c: &&dyn Clause| match &base {
            Some(b) => super::conj::and(*c, b),
            None => c.bitmap(None),
        };
        let rows: Vec<RoaringBitmap> = opt.iter().map(of).collect::<EsResult<_>>()?;
        let mut any = RoaringBitmap::new();
        rows.iter().for_each(|r| any |= r);
        base = Some(any);
        each = Some(rows);
    }
    let mut base = base.unwrap_or_else(|| super::clause::universe(*rows, None));
    let mut out = Vec::new();
    for c in must_not {
        if base.is_empty() {
            break;
        }
        if led {
            base = super::conj::minus(&**c, base)?;
        } else {
            let no = c.bitmap(Some(&super::clause::Within::Set(&base)))?;
            base -= &no;
            out.push(no);
        }
    }
    if let Some(d) = dels {
        base -= d;
    }
    Ok(Some(Counted {
        rows: base,
        should: each,
        led,
        out,
    }))
}

/// What [`scored_topk`] did with the shards of each index (tests: that the paths run; other tests search beside them).
#[cfg(test)]
pub(crate) mod seen {
    use rdb_common::sync::Mutex;
    static BY_INDEX: Mutex<Vec<(String, [u64; 2])>> = Mutex::new(Vec::new());
    /// segments left out by their score bound
    pub const SKIPPED: usize = 0;
    /// shards ranked
    pub const RANKED: usize = 1;

    pub fn bump(index: &str, what: usize) {
        let mut all = BY_INDEX.lock().unwrap();
        let at = all.iter().position(|x| x.0 == index).unwrap_or_else(|| {
            all.push((index.to_string(), [0; 2]));
            all.len() - 1
        });
        all[at].1[what] += 1;
    }

    pub fn count(s: &crate::api::Server, index: &str, what: usize) -> u64 {
        let uuid = s.cat().indices[index].uuid.clone();
        let all = BY_INDEX.lock().unwrap();
        all.iter().find(|x| x.0 == uuid).map_or(0, |x| x.1[what])
    }
}

/// The score of every match of a constant-score clause of a plan, known without compiling it on a segment:
/// `prefix`, `wildcard` and `regexp` over a text field (`compile` evaluates them with the score `boost`, the
/// legacy constant score, or 0 when nothing is scored). `None`: compile it to know.
fn known_const(ctx: &ShardCtx, q: &Q) -> Option<f32> {
    match q {
        Q::Named { query, .. } => known_const(ctx, query),
        Q::Prefix { field, boost, .. } | Q::MultiTerm { field, boost, .. } if super::clause::text_plain(ctx, field) => {
            Some(if ctx.scores { *boost } else { 0.0 })
        }
        _ => None,
    }
}

/// An upper bound of the score of every match of the plan in a segment, computed as the scorer computes its
/// own (`TermScorer` from the block bounds of the term, `BoolScorer` by its arithmetic over the parts'
/// maxima) but without compiling the constant-score clauses (their scores are known: [`known_const`]).
/// `None`: no bound is known this cheaply (the segment is bound and scored).
fn seg_bound(ctx: &ShardCtx, st: &SegState, n: &Node) -> EsResult<Option<f32>> {
    Ok(match n {
        Node::Nothing => Some(0.0),
        Node::Term { f, term, sim, pre } => {
            let tf = ctx.seg_text_field(st, f)?;
            match term_docs(tf, term, pre, st.seg.reader.file_id())? {
                None => Some(0.0),
                Some(t) => Some(TermScorer::new(&t, sim)?.max_score()),
            }
        }
        Node::Bool {
            must, should, boost, ..
        } => {
            let part = |p: &Part| -> EsResult<Option<f32>> {
                match p {
                    Part::Scored(n) => seg_bound(ctx, st, n),
                    Part::Const(q) => Ok(known_const(ctx, q)),
                }
            };
            // (as `BoolScorer::new`)
            let (mut req, mut opt) = (0f64, 0f64);
            for p in must {
                let Some(m) = part(p)? else { return Ok(None) };
                req += m as f64;
            }
            for p in should {
                let Some(m) = part(p)? else { return Ok(None) };
                opt += m.max(0.0) as f64;
            }
            let b = both(req, opt) * boost;
            if b.is_nan() || *boost < 0.0 {
                None
            } else {
                Some(b)
            }
        }
        Node::Const(q) => known_const(ctx, q),
        // (as `DisMaxScorer::new` with `tie` 0: the best part's bound times `boost`)
        Node::DisMax { parts, tie, boost } if *tie == 0.0 && *boost >= 0.0 => {
            let mut m = 0f32;
            for p in parts {
                match seg_bound(ctx, st, p)? {
                    Some(x) if x.is_finite() && x >= 0.0 => m = m.max(x),
                    _ => return Ok(None),
                }
            }
            Some(dis_max_bound0(m, *boost))
        }
        _ => None,
    })
}

/// The `k` best hits of a shard by `_score` (then doc) for a query the shard plan covers, with the total
/// counted up to `track_total_hits` and the best score; `None`: the query is not covered (legacy path).
/// A failing request also takes the other path: the plan compiles and scores the clauses of a `bool` in its
/// own order (`must` before `filter`), the legacy evaluation reports the error of the clause it runs first.
pub(crate) fn scored_topk(
    ctx: &ShardCtx,
    segs: &[SegState],
    shard_idx: usize,
    req: &SearchReq,
    k: usize,
) -> EsResult<Option<TopScored>> {
    match scored_topk_run(ctx, segs, shard_idx, req, k) {
        // (where there is no memory for this, there is none for the other path, which takes more)
        Err(e) if e.status == 429 => Err(e),
        r => Ok(r.unwrap_or(None)),
    }
}

fn scored_topk_run(
    ctx: &ShardCtx,
    segs: &[SegState],
    shard_idx: usize,
    req: &SearchReq,
    k: usize,
) -> EsResult<Option<TopScored>> {
    if k == 0 || req.knn.is_some() || req.rank.is_some() || req.dfs_collect.is_some() {
        return Ok(None);
    }
    // spans of level 2 (obs): the plan and binding of the shard, then each segment's scoring
    let trace = crate::obs::current();
    let t_bind = crate::obs::clock(&trace);
    let Some(node) = plan(ctx, &req.query)? else {
        return Ok(None);
    };
    crate::obs::stage(
        &trace,
        2,
        "shard.wand.bind",
        t_bind,
        || serde_json::json!({"segs": segs.len()}),
    );
    // count while the total is at most the cap (one more row tells that it is above)
    let cap = req.track_total;
    let mut total = 0u64;
    let mut heap: std::collections::BinaryHeap<Entry> = {
        // (no more than the shard has: `k` is what the request says)
        let rows: usize = segs.iter().map(|s| s.seg.rows as usize).sum();
        std::collections::BinaryHeap::with_capacity(k.min(rows) + 1)
    };
    let mut max_score = f32::NEG_INFINITY;
    let mut doc_base = 0i64;
    // the count the shards of the request share (`window::SharedTotal`): read as the segments start, added to
    // only once the shard is ranked here (a shard that leaves the plan for the legacy path counts again there)
    let shared = super::window::current_total();
    for (si, st) in segs.iter().enumerate() {
        ctx.next_segment();
        let _t = crate::obs::timer(
            &trace,
            2,
            "seg.wand",
            || serde_json::json!({"shard": shard_idx, "seg": st.seg.id, "rows": st.seg.rows}),
        );
        let dels = st.deletes.as_deref().filter(|d| !d.is_empty());
        let start = total;
        // (the shared count holds the other shards' counts only: this shard adds its own when it is done)
        let seen = total + super::window::seen(shared.as_ref(), 0);
        // rows this segment may count before the total passes the cap
        let room = cap.map_or(0, |c| c.saturating_sub(seen));
        let mut counting = cap.is_some_and(|c| seen <= c);
        // the total is counted and the page is full: a segment none of whose rows can beat the k-th score is
        // left out before its clauses are compiled (a row scoring equal to the k-th loses the tie)
        if !counting && heap.len() >= k {
            let thr = heap.peek().map_or(f32::NEG_INFINITY, |e| e.score);
            if seg_bound(ctx, st, &node)?.is_some_and(|b| thr >= b) {
                #[cfg(test)]
                seen::bump(&ctx.index.uuid, seen::SKIPPED);
                doc_base += st.seg.rows as i64;
                continue;
            }
        }
        // (bound to the segment as the loop reaches it: a segment left out is never compiled)
        let Some(b) = bind(ctx, st, &node)? else {
            return Ok(None);
        };
        let b = &b;
        let mut found = None;
        if counting {
            if let Bound::Term { t, .. } = b {
                total += match t {
                    Some(t) => live_df(t, dels)?,
                    None => 0,
                };
                counting = false;
            } else if let Some(c) = match cap {
                // only when the cap leaves every row of the segment to count: else the scorer counts up to the
                // cap and then stops at its score bound, without the clauses' whole row sets
                Some(_) if room >= st.seg.rows as u64 => const_bool_rows(b, dels)?,
                _ => None,
            } {
                total += c.rows.len();
                counting = false;
                if c.rows.is_empty() {
                    doc_base += st.seg.rows as i64;
                    continue;
                }
                found = Some(c);
            }
        }
        let mut s = match (found, b) {
            (
                Some(found),
                Bound::Bool {
                    must,
                    should,
                    min_should,
                    boost,
                    ..
                },
            ) => Box::new(BoolScorer::of_counted(must, should, *min_should, *boost, found)?),
            _ => scorer(b)?,
        };
        let mut thr: Option<f32> = (heap.len() >= k).then(|| heap.peek().map_or(f32::NEG_INFINITY, |e| e.score));
        if let (false, Some(t)) = (counting, thr) {
            s.set_min_competitive(t);
        }
        let mut d = s.doc();
        let mut pace = crate::util::Pace::default();
        while d != NO_MORE {
            pace.step(1);
            if dels.is_some_and(|x| x.contains(d)) {
                d = s.next();
                continue;
            }
            if counting {
                total += 1;
                if total - start > room {
                    counting = false;
                    if let Some(t) = thr {
                        s.set_min_competitive(t);
                    }
                }
            }
            let sc = s.score();
            if sc > max_score {
                max_score = sc;
            }
            if heap.len() < k {
                heap.push(Entry {
                    score: sc,
                    doc: doc_base + d as i64,
                    seg: si,
                    row: d,
                });
                if heap.len() == k {
                    let t = heap.peek().map_or(f32::NEG_INFINITY, |e| e.score);
                    thr = Some(t);
                    if !counting {
                        s.set_min_competitive(t);
                    }
                }
            } else if thr.is_some_and(|t| sc > t) {
                heap.pop();
                heap.push(Entry {
                    score: sc,
                    doc: doc_base + d as i64,
                    seg: si,
                    row: d,
                });
                let t = heap.peek().map_or(f32::NEG_INFINITY, |e| e.score);
                thr = Some(t);
                if !counting {
                    s.set_min_competitive(t);
                }
            }
            d = s.next();
        }
        s.status()?;
        doc_base += st.seg.rows as i64;
    }
    let cands = heap
        .into_iter()
        .map(|e| Cand {
            keys: vec![SK::Score(e.score)],
            shard_idx,
            seg: e.seg,
            row: e.row,
            score: e.score,
            doc: e.doc,
        })
        .collect();
    #[cfg(test)]
    seen::bump(&ctx.index.uuid, seen::RANKED);
    super::window::add_seen(shared.as_ref(), total);
    Ok(Some(TopScored {
        total,
        cands,
        max_score,
    }))
}

#[cfg(test)]
mod tests {
    use super::seen;
    use crate::oracle::{assert_same, http, run_both_at, server};
    use serde_json::json;

    /// Two shards of many small segments: text fields `name`, `alt` (place names), `cc` (one token per row, so
    /// that a term of it scores the same on every row) and a keyword `k`.
    fn places() -> crate::api::Server {
        let s = server();
        let body = json!({"settings": {"number_of_shards": 2},
            "mappings": {"properties": {"name": {"type": "text"}, "alt": {"type": "text"},
                "cc": {"type": "text"}, "k": {"type": "keyword"}}}});
        let (st, r) = http(&s, "PUT", "/pl", body.to_string().as_bytes());
        assert_eq!(st, 200, "{r}");
        let heads = [
            "san", "sankt", "santa", "new", "newport", "york", "georg", "george", "georgen", "jose",
        ];
        let tails = [
            "jose",
            "georgen",
            "york",
            "yorktown",
            "francisco",
            "maria",
            "city",
            "berg",
            "ville",
            "stadt",
        ];
        let mut x = 0x2545_F491_4F6C_DD1Du64;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        for part in 0..14 {
            let mut bulk = String::new();
            for _ in 0..(40 + rnd(80)) {
                let name = format!("{} {}", heads[rnd(10) as usize], tails[rnd(10) as usize]);
                let alt = if rnd(3) == 0 {
                    format!(
                        "{} {} {}",
                        tails[rnd(10) as usize],
                        heads[rnd(10) as usize],
                        tails[rnd(10) as usize]
                    )
                } else {
                    String::new()
                };
                let cc = ["us", "us", "at", "de", "fr"][rnd(5) as usize];
                bulk.push_str("{\"index\":{}}\n");
                bulk.push_str(&json!({"name": name, "alt": alt, "cc": cc, "k": format!("k{part}")}).to_string());
                bulk.push('\n');
            }
            let (st, r) = http(&s, "POST", "/pl/_bulk?refresh=true", bulk.as_bytes());
            assert_eq!(st, 200, "{r}");
        }
        // some deleted rows
        let del = json!({"query": {"term": {"k": "k3"}}});
        let (st, r) = http(
            &s,
            "POST",
            "/pl/_delete_by_query?refresh=true",
            del.to_string().as_bytes(),
        );
        assert_eq!(st, 200, "{r}");
        s
    }

    /// Fuzzy queries over text fields, `match` with fuzziness, `multi_match` (best fields with and without a
    /// tie breaker, most fields, `bool_prefix`, fuzziness), `dis_max`, `match_bool_prefix` and `query_string`
    /// rank on the scorers and give the responses of the legacy evaluation, whatever the page and total limit.
    #[test]
    fn term_matching_queries_rank_on_the_scorers_as_legacy() {
        let s = places();
        let queries = [
            json!({"fuzzy": {"name": {"value": "georgen", "fuzziness": "AUTO"}}}),
            json!({"fuzzy": {"name": {"value": "jsoe", "fuzziness": 2, "boost": 2.5}}}),
            json!({"fuzzy": {"name": {"value": "sant", "fuzziness": 1, "max_expansions": 2, "prefix_length": 1}}}),
            json!({"match": {"name": {"query": "sankt georgn", "fuzziness": "AUTO"}}}),
            json!({"match": {"name": {"query": "sankt georgn", "fuzziness": "AUTO", "operator": "and"}}}),
            json!({"bool": {"must": {"match": {"name": {"query": "sankt georgn", "fuzziness": "AUTO"}}},
                "filter": {"term": {"cc": "at"}}}}),
            json!({"multi_match": {"query": "sankt georgn", "fields": ["name", "alt"], "fuzziness": "AUTO"}}),
            json!({"multi_match": {"query": "san jose", "fields": ["name", "alt"]}}),
            json!({"multi_match": {"query": "san jose", "fields": ["name^2", "alt"], "tie_breaker": 0.3}}),
            json!({"multi_match": {"query": "san jose", "fields": ["name", "alt"], "type": "most_fields"}}),
            json!({"multi_match": {"query": "new yor", "type": "bool_prefix", "fields": ["name", "alt"]}}),
            json!({"match_bool_prefix": {"name": "new yor"}}),
            json!({"match_bool_prefix": {"name": "geo"}}),
            json!({"dis_max": {"queries": [{"match": {"name": "san"}}, {"prefix": {"alt": "geo"}},
                {"fuzzy": {"alt": "yrok"}}], "tie_breaker": 0.5}}),
            json!({"query_string": {"query": "georgen~2 OR sankt~1", "default_field": "name"}}),
            json!({"query_string": {"query": "san* AND cc:us", "default_field": "name"}}),
            json!({"bool": {"must": [{"prefix": {"name": "geo"}}, {"match": {"cc": "de"}}]}}),
        ];
        let ranked = seen::count(&s, "pl", seen::RANKED);
        for q in &queries {
            for (size, tth) in [
                (10, json!(null)),
                (3, json!(5)),
                (25, json!(true)),
                (1, json!(1)),
                (7, json!(false)),
            ] {
                let mut body = json!({"query": q, "size": size});
                if !tth.is_null() {
                    body["track_total_hits"] = tth;
                }
                let before = seen::count(&s, "pl", seen::RANKED);
                let (old, new) = run_both_at(&s, "/pl/_search", &body);
                assert_eq!(old.0, 200, "{body}\n{}", old.1);
                assert_same(&old, &new).unwrap_or_else(|d| panic!("{body}\n{d}"));
                assert!(
                    seen::count(&s, "pl", seen::RANKED) > before,
                    "not ranked on the scorers: {body}"
                );
            }
        }
        assert!(seen::count(&s, "pl", seen::RANKED) > ranked);
    }

    /// `match_phrase_prefix` (one word and several, a repeated word, `slop`, few expansions, words no segment or
    /// not every segment has) ranks on the scorers, filters and sorts by a field as the legacy evaluation does.
    /// A `bool` of constant scores that is counted reads the rows of each clause once, and scores as one that is not.
    #[test]
    fn rows_found_to_count_a_bool_are_scored_too() {
        use super::*;
        use rdb_common::sync::atomic::{AtomicU32, Ordering};
        struct Rows(RoaringBitmap, Arc<AtomicU32>);
        impl Clause for Rows {
            fn est(&self) -> super::super::clause::Est {
                super::super::clause::Est::exact(self.0.len())
            }
            fn bitmap(&self, within: Option<&super::super::clause::Within>) -> EsResult<RoaringBitmap> {
                self.1.fetch_add(1, Ordering::Relaxed);
                Ok(&self.0 & super::super::clause::universe(1000, within))
            }
            fn verifier(&self) -> Option<Box<dyn super::super::clause::Verifier + '_>> {
                None
            }
            fn const_score(&self) -> Option<f32> {
                Some(1.0)
            }
            fn name(&self) -> &'static str {
                "rows"
            }
        }
        let read = Arc::new(AtomicU32::new(0));
        let every = |n: u32| -> Box<dyn Clause> {
            let rows = (0..1000).filter(|r| r % n == 0).collect();
            Box::new(Rows(rows, read.clone()))
        };
        let dels: RoaringBitmap = (0..1000).filter(|r| r % 11 == 0).collect();
        // (must, should, filter, must_not, min_should)
        let shapes: [(&[u32], &[u32], &[u32], &[u32], usize); 6] = [
            (&[2], &[3, 5], &[], &[7], 0),
            (&[2], &[3, 5], &[], &[7], 1),
            (&[2, 3], &[], &[5], &[], 0),
            (&[], &[3, 5, 9], &[], &[7], 1),
            (&[], &[3, 5], &[2], &[], 1),
            (&[], &[3, 5], &[2], &[], 0),
        ];
        for (must, should, filter, must_not, min_should) in shapes {
            let parts = |of: &[u32]| {
                of.iter()
                    .map(|n| BPart::Const(every(*n), *n as f32))
                    .collect::<Vec<_>>()
            };
            let b = Bound::Bool {
                must: parts(must),
                should: parts(should),
                filter: filter.iter().map(|n| every(*n)).collect(),
                must_not: must_not.iter().map(|n| every(*n)).collect(),
                min_should,
                boost: 2.0,
                rows: 1000,
            };
            let run = |mut s: Box<dyn DocScorer + '_>| {
                let mut out = Vec::new();
                while s.doc() != NO_MORE {
                    if !dels.contains(s.doc()) {
                        out.push((s.doc(), s.score()));
                    }
                    s.next();
                }
                out
            };
            let want = run(scorer(&b).unwrap());
            read.store(0, Ordering::Relaxed);
            let found = const_bool_rows(&b, Some(&dels)).unwrap().unwrap();
            assert_eq!(found.rows.len() as usize, want.len());
            let Bound::Bool { must, should, .. } = &b else {
                unreachable!()
            };
            // (a `should` clause that need not match is read by its scorer)
            let clauses = must.len() + should.len() + filter.len() + must_not.len();
            let s = BoolScorer::of_counted(must, should, min_should, 2.0, found).unwrap();
            assert_eq!(run(Box::new(s)), want);
            assert_eq!(read.load(Ordering::Relaxed) as usize, clauses);
        }
    }

    /// Terms of every frequency, over more rows than are counted at a time.
    #[test]
    fn rows_with_all_or_any_terms_are_counted_as_they_are() {
        use super::{count_terms, TermDocs};
        use crate::textfmt::{encode_positions, TextWriter};
        use rdb_common::sync::Arc;
        use roaring::RoaringBitmap;
        let rows = 200_003u32;
        let mut x = 7u64;
        let mut rnd = move |n: u64| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 33) % n
        };
        let st = Arc::new(rdb_format::storage::MemStorage::new());
        let present: RoaringBitmap = (0..rows).collect();
        let norms = vec![1; rows as usize];
        let mut w = TextWriter::create(&*st, "x", &norms, &present, false).unwrap();
        let mut one = Vec::new();
        encode_positions(&[0], &mut one);
        let mut sets: Vec<RoaringBitmap> = Vec::new();
        for (t, every) in [1, 2, 5, 30, 70, 100, 900, 3000, 40_000, 0].into_iter().enumerate() {
            w.start_term(format!("t{t}").as_bytes());
            // (the last is in one part of the rows only, and there in all)
            let docs = (0..rows).filter(|d| match every {
                0 => (70_000..70_500).contains(d),
                n => rnd(n) == 0,
            });
            let docs: RoaringBitmap = docs.collect();
            docs.iter().for_each(|d| w.add_doc(d, 1, &one).unwrap());
            w.finish_term().unwrap();
            sets.push(docs);
        }
        let ttf = w.sum_ttf();
        w.finish(rows as u64, ttf).unwrap();
        let tf = Arc::new(crate::text::TextField::open(st, "x").unwrap());
        let open = |t: usize| TermDocs::open(tf.clone(), &format!("t{t}")).unwrap().unwrap();
        let terms: Vec<TermDocs> = (0..sets.len()).map(open).collect();
        let gone: RoaringBitmap = (0..rows)
            .filter(|d| d % 7 == 3 || (131_000..131_100).contains(d))
            .collect();
        for of in 1u32..1 << terms.len() {
            if of.count_ones() > 4 {
                continue;
            }
            let of: Vec<usize> = (0..terms.len()).filter(|t| of >> t & 1 == 1).collect();
            let asked: Vec<&TermDocs> = of.iter().map(|&t| &terms[t]).collect();
            let and = of.iter().map(|&t| sets[t].clone()).reduce(|a, b| a & b).unwrap();
            let or = of.iter().map(|&t| sets[t].clone()).reduce(|a, b| a | b).unwrap();
            for dels in [None, Some(&gone)] {
                let live = |m: &RoaringBitmap| m.len() - dels.map_or(0, |d| m.intersection_len(d));
                let got = crate::exec::leaf_text::count_all(asked.clone(), dels, rows).unwrap();
                assert_eq!(got, live(&and), "all of {of:?}");
                assert_eq!(count_terms(&asked, dels, rows).unwrap(), live(&or), "any of {of:?}");
            }
        }
    }

    #[test]
    fn phrase_prefixes_rank_on_the_scorers_as_legacy() {
        let s = places();
        let mut some = 0;
        for text in [
            "geo",
            "s",
            "york",
            "san jo",
            "san y",
            "new york",
            "newport s",
            "york new yo",
            "jose san j",
            "san san s",
            "zz",
            "zz s",
            "san zz",
            "",
        ] {
            for (slop, max) in [(0, 50), (0, 1), (2, 50), (1, 2)] {
                for field in ["name", "alt"] {
                    let q = json!({"match_phrase_prefix": {field: {"query": text, "slop": slop, "max_expansions": max,
                        "boost": 1.5}}});
                    for (body, ranked) in [
                        (json!({"query": q}), true),
                        (json!({"query": q, "size": 3, "track_total_hits": 5}), true),
                        (json!({"query": q, "size": 200, "track_total_hits": true}), true),
                        (
                            json!({"query": {"bool": {"must": q, "filter": {"term": {"cc": "us"}}}}}),
                            true,
                        ),
                        (json!({"query": q, "sort": [{"k": "desc"}, "_doc"]}), false),
                        (
                            json!({"query": {"bool": {"must_not": q}}, "size": 30, "sort": ["k", "_doc"]}),
                            false,
                        ),
                        (
                            json!({"query": q, "size": 0, "aggs": {"k": {"terms": {"field": "k"}}}}),
                            false,
                        ),
                    ] {
                        let before = seen::count(&s, "pl", seen::RANKED);
                        let (old, new) = run_both_at(&s, "/pl/_search", &body);
                        assert_eq!(old.0, 200, "{body}\n{}", old.1);
                        assert_same(&old, &new).unwrap_or_else(|d| panic!("{body}\n{d}"));
                        assert!(
                            !ranked || seen::count(&s, "pl", seen::RANKED) > before,
                            "not ranked on the scorers: {body}"
                        );
                        some += (new.1["hits"]["total"]["value"].as_u64() > Some(0)) as u32;
                    }
                }
            }
        }
        assert!(some > 300, "too few matches: {some}");
    }

    /// The best ten with rows passed over by the bounds are the first ten of all matches, which are scored one by one.
    #[test]
    fn rows_are_passed_over_only_below_the_best() {
        let s = server();
        let m = json!({"settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {"properties": {"t": {"type": "text"}}}});
        assert_eq!(http(&s, "PUT", "/w", m.to_string().as_bytes()).0, 200);
        let mut x = 7u64;
        let mut rnd = move |n: u64| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 33) % n
        };
        // (words from very common to rare, in documents of very different lengths, in runs)
        let rows = 12_000u64;
        let mut b = String::new();
        for r in 0..rows {
            let len = 1 + rnd(if (r / 500).is_multiple_of(3) { 6 } else { 60 });
            let words: Vec<String> = (0..len)
                .map(|_| format!("w{}", (rnd(1000) * rnd(1000) * rnd(40)) / 1_000_000))
                .collect();
            b += &format!("{{\"index\":{{\"_id\":\"{r}\"}}}}\n{{\"t\":\"{}\"}}\n", words.join(" "));
        }
        assert_eq!(http(&s, "POST", "/w/_bulk?refresh=true", b.as_bytes()).0, 200);
        assert_eq!(
            http(&s, "POST", "/w/_forcemerge?max_num_segments=1&flush=true", b"").0,
            200
        );
        let mut asked = 0;
        for i in 0..480 {
            if i == 240 {
                let b: String = (0..rows)
                    .step_by(7)
                    .map(|r| format!("{{\"delete\":{{\"_id\":\"{r}\"}}}}\n"))
                    .collect();
                assert_eq!(http(&s, "POST", "/w/_bulk?refresh=true", b.as_bytes()).0, 200);
            }
            let n = 1 + rnd(4);
            let w: Vec<u64> = (0..n).map(|_| rnd(if i % 2 == 0 { 4 } else { 30 })).collect();
            let word = |i: &u64| format!("w{i}");
            let text = w.iter().map(word).collect::<Vec<_>>().join(" ");
            let term = |i: &u64| json!({"match": {"t": word(i)}});
            let phrase = json!({"match_phrase": {"t": text}});
            let any = json!({"match": {"t": text}});
            let other = json!({"match": {"t": format!("w{} w{}", rnd(4), rnd(30))}});
            let q = match i % 16 {
                // (a part that is a sum itself)
                8 => json!({"bool": {"must": any, "filter": {"match_all": {}}}}),
                9 => json!({"bool": {"must": [any, other]}}),
                10 => json!({"bool": {"must": [any, other], "must_not": term(&rnd(30))}}),
                11 => json!({"bool": {"must": term(&rnd(4)), "should": [any, other]}}),
                12 => json!({"bool": {"should": [any, other, term(&rnd(9))]}}),
                13 => json!({"bool": {"should": [any, other, term(&rnd(9))], "minimum_should_match": 2}}),
                14 => json!({"bool": {"must": {"bool": {"must": [any, other]}}, "filter": {"match": {"t": "w1"}}}}),
                15 => json!({"dis_max": {"queries": [any, {"bool": {"must": [any, other]}}], "tie_breaker": 0.3}}),
                0 | 1 => json!({"match": {"t": text}}),
                2 | 3 => json!({"match": {"t": {"query": text, "operator": "and"}}}),
                4 => phrase,
                5 => json!({"bool": {"must": [phrase, term(&rnd(9))]}}),
                6 => {
                    json!({"bool": {"should": [phrase, term(&rnd(9)), {"bool": {"must": w.iter().map(term).collect::<Vec<_>>()}}]}})
                }
                _ => json!({"match_phrase": {"t": {"query": text, "slop": 2}}}),
            };
            let ask = |size: usize| {
                let body = json!({"size": size, "track_total_hits": false, "_source": false, "query": q});
                let (st, r) = http(
                    &s,
                    "POST",
                    "/w/_search?request_cache=false",
                    body.to_string().as_bytes(),
                );
                assert_eq!(st, 200, "{r}");
                let hit = |h: &serde_json::Value| (h["_id"].to_string(), h["_score"].to_string());
                r["hits"]["hits"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(hit)
                    .collect::<Vec<_>>()
            };
            let all = ask(10_000);
            for size in [1, 10, 100] {
                assert_eq!(ask(size), all[..size.min(all.len())], "{size} of {q}");
            }
            // (counted without scores, and as the scored matches are gone through)
            let total = |size: usize| {
                let body = json!({"size": size, "track_total_hits": true, "query": q});
                http(
                    &s,
                    "POST",
                    "/w/_search?request_cache=false",
                    body.to_string().as_bytes(),
                )
                .1["hits"]["total"]
                    .clone()
            };
            assert_eq!(total(0), total(1), "{q}");
            assert!(all.len() == 10_000 || total(0)["value"] == all.len(), "{q}");
            asked += usize::from(all.len() > 100);
        }
        assert!(asked > 100, "{asked}");
    }

    /// A conjunction whose rows all score the same (a prefix, constant, and a term of a one-token field): once
    /// the total is counted and the page is full, the later segments are left out uncompiled, and the response
    /// is the legacy one.
    #[test]
    fn segments_that_cannot_compete_are_left_out() {
        let s = places();
        let skipped = seen::count(&s, "pl", seen::SKIPPED);
        for body in [
            json!({"query": {"query_string": {"query": "san* AND cc:us", "default_field": "name"}},
                "track_total_hits": 20}),
            json!({"query": {"bool": {"must": [{"wildcard": {"name": "*berg"}}, {"match": {"cc": "fr"}}]}},
                "size": 2, "track_total_hits": 3}),
        ] {
            let (old, new) = run_both_at(&s, "/pl/_search", &body);
            assert_eq!(old.0, 200, "{body}\n{}", old.1);
            assert_same(&old, &new).unwrap_or_else(|d| panic!("{body}\n{d}"));
            assert_eq!(new.1["hits"]["total"]["relation"], json!("gte"), "{}", new.1);
        }
        assert!(seen::count(&s, "pl", seen::SKIPPED) > skipped, "no segment left out");
    }

    /// A `dis_max` without a tie breaker (`query_string` of a pattern over several fields): its bound is the best
    /// part's bound times the boost, so once the total is counted and the page is full the later segments are
    /// left out and a segment's scan stops; the response is the legacy one, also with a tie breaker and with
    /// scored parts.
    #[test]
    fn dis_max_without_tie_leaves_segments_out() {
        let s = places();
        let skipped = seen::count(&s, "pl", seen::SKIPPED);
        for q in [
            json!({"query_string": {"query": "*an*", "fields": ["name", "alt"]}}),
            json!({"query_string": {"query": "*e*", "fields": ["name^2", "alt"]}}),
            json!({"dis_max": {"queries": [{"wildcard": {"name": "s*"}}, {"prefix": {"alt": {"value": "geo", "boost": 2}}}],
                "boost": 1.5}}),
            json!({"dis_max": {"queries": [{"wildcard": {"name": "s*"}}, {"prefix": {"alt": "geo"}}],
                "tie_breaker": 0.5}}),
            json!({"dis_max": {"queries": [{"match": {"name": "san"}}, {"prefix": {"alt": "geo"}}]}}),
        ] {
            for (size, tth) in [(10, json!(null)), (3, json!(5)), (2, json!(20)), (25, json!(true))] {
                let mut body = json!({"query": q, "size": size});
                if !tth.is_null() {
                    body["track_total_hits"] = tth;
                }
                let (old, new) = run_both_at(&s, "/pl/_search", &body);
                assert_eq!(old.0, 200, "{body}\n{}", old.1);
                assert_same(&old, &new).unwrap_or_else(|d| panic!("{body}\n{d}"));
            }
        }
        assert!(seen::count(&s, "pl", seen::SKIPPED) > skipped, "no segment left out");
    }
}
