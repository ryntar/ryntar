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
use super::leaf_text::TextTermLeaf;
use crate::error::EsResult;
use crate::index::SegState;
use crate::mapping::{FType, FieldDef};
use crate::patterns::Found;
use crate::query::{range_pred, term_pred, terms_pred, value_text, Fuzz, ShardCtx, Q};
use crate::vix::VxKind;
use rdb_common::sync::Arc;
use rdb_engine::scan::Pred;
use rdb_format::segment::sort_dedup_by_bytes;
use rdb_format::SortedKeys;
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

    /// The rows of `acc` it matches, when it has a cheaper way than [`Verifier::matches`] row by row.
    fn matches_of(&mut self, _acc: &RoaringBitmap) -> EsResult<Option<RoaringBitmap>> {
        Ok(None)
    }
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

/// The key of a row that has one value has to be in one of the ranges, or (`within` is false) in none.
pub struct KeyTest<'a> {
    pub ranges: &'a [(i64, i64)],
    pub within: bool,
}

/// A query compiled for one segment (see the module documentation for the contract).
pub trait Clause: Send + Sync {
    /// Matches, deleted rows not subtracted.
    fn est(&self) -> Est;
    /// All matches, or the matches inside `within` (a row window or a candidate set).
    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap>;
    /// Per-row test by column point access, when the clause has one.
    fn verifier(&self) -> Option<Box<dyn Verifier + '_>>;
    /// Constant score of every match (filters, match_all, constant-score leaves); `None`: per-row scores (`take_scores`, or the scorers of `wand`).
    fn const_score(&self) -> Option<f32>;
    /// The clause is exactly "key of column c in [lo, hi]" (lets a sort or a histogram be answered by the index).
    fn as_key_range(&self) -> Option<KeyRange> {
        None
    }
    /// The clause is exactly "some value of column `col` has its key in one of these ranges" (ascending, apart).
    fn keys(&self, _col: u32) -> Option<&[(i64, i64)]> {
        None
    }
    /// What every match has to meet by its value of column `col` alone, as far as the clause can tell.
    fn key_tests<'a>(&'a self, col: u32, out: &mut Vec<KeyTest<'a>>) {
        if let Some(ranges) = self.keys(col) {
            out.push(KeyTest { ranges, within: true });
        }
    }
    /// The live matches in `st` and the total of their points in the `geo_point` field whose latitude column is
    /// `col`, when the clause can tell them without its rows (a region of that field, by the geo index).
    fn geo_total(&self, _st: &SegState, _col: u32) -> EsResult<Option<crate::geototals::Total>> {
        Ok(None)
    }
    /// The per-row scores a legacy evaluation computed for this clause, when it has no constant score (the
    /// caller that still needs dense scores takes them instead of evaluating the query a second time).
    fn take_scores(self: Box<Self>) -> Option<Vec<f32>> {
        None
    }
    /// A lower bound of the matches (deleted rows not subtracted) known without building them: lets a count that
    /// stops at a limit stop before any row window is read. `0`: none known.
    fn min_rows(&self) -> u64 {
        0
    }
    /// The number of matches that are not in `deletes`, where the clause can tell it without a bitmap of them.
    fn count(&self, _deletes: Option<&RoaringBitmap>) -> EsResult<Option<u64>> {
        Ok(None)
    }

    /// The postings of the one term of a text field whose rows these are; `None` inside: it is not in the segment.
    fn as_term(&self) -> Option<Option<&super::leaf_text::TermDocs>> {
        None
    }

    /// Short name of the physical clause (profiles, tests).
    #[cfg_attr(not(test), allow(dead_code))] // (used by tests: they name the clause they report)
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
    ctx.next_segment();
    let need = scored && ctx.scores;
    let rows = st.seg.rows;
    let legacy = || -> EsResult<Box<dyn Clause>> { Ok(Box::new(LegacyClause::new(ctx, q, st, scored, None)?)) };
    // a native leaf that cannot read its column: the legacy evaluation, with the score the leaf would give
    let fallback = |score: Option<f32>| -> EsResult<Box<dyn Clause>> {
        Ok(Box::new(LegacyClause::new(ctx, q, st, scored, score)?))
    };
    // inside a nested query the segments are tables of nested objects with their own rules (`_id`, scored
    // keyword statistics): only the leaves that do not depend on the level are native there
    if ctx.scope.is_some() && !super::leaf_nested::scope_native(ctx, q, need) {
        return legacy();
    }
    if let Q::Nested(n) = q {
        return super::leaf_nested::compile_nested(ctx, q, n, st, need);
    }
    if let Some(f) = q.searched_field().and_then(|f| ctx.mapping.get(f)) {
        if f.is_opaque() {
            return legacy();
        }
    }
    // (text that gives a token graph: the queries it stands for)
    if let Some(g) = ctx.graph_query(q)? {
        return compile(ctx, &g, st, scored);
    }
    if need {
        if let Some(form) = ctx.score_form(q)? {
            return compile(ctx, &form, st, scored);
        }
    }
    // `_id` (the id table) and `_ignored` (a per-segment map), as `ShardCtx::id_query` / `ignored_query`
    const ID: &str = "_id";
    match q {
        Q::Term { field, value, boost } if field == ID => {
            return Ok(Box::new(IdsLeaf::new(
                st,
                std::iter::once(value_text(value)),
                score_of(need, *boost),
            )));
        }
        Q::Terms { field, values, boost } if field == ID => {
            return Ok(Box::new(IdsLeaf::new(
                st,
                values.iter().map(value_text),
                score_of(need, *boost),
            )));
        }
        Q::Match {
            field, query, boost, ..
        }
        | Q::MatchPhrase {
            field, query, boost, ..
        } if field == ID => {
            return Ok(Box::new(IdsLeaf::new(
                st,
                std::iter::once(query.clone()),
                score_of(need, *boost),
            )));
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
    if let Some(c) = super::leaf_geo::compile(ctx, q, st, need)? {
        return Ok(c);
    }
    Ok(match q {
        Q::Named { query, .. } => return compile(ctx, query, st, scored),
        Q::MatchAll(b) => Box::new(MatchAll::new(rows, score_of(need, *b))),
        Q::IndexName { names, pattern, boost } if ctx.index_named(names, pattern) => {
            Box::new(MatchAll::new(rows, score_of(need, *boost)))
        }
        Q::IndexName { .. } | Q::MatchNone => Box::new(MatchNone::new(Some(0.0))),
        Q::Term { field, value, boost } => {
            let Some(f) = ctx.mapping.get(field) else {
                return Ok(Box::new(MatchNone::new(score_of(need, *boost))));
            };
            if f.ty.is_text() && !need {
                // (a term query is not analyzed)
                let tf = st.seg.text_field(f, &ctx.index.analyzers)?;
                return Ok(Box::new(TextTermLeaf::new(tf, &value_text(value), rows)?));
            }
            if f.ty.is_text() || matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
                return legacy();
            }
            let pred = term_pred(f, value)?;
            let score = if need && crate::query::scores_as_term(f) {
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
            match ColLeaf::new(st, pred.map(Arc::new), score_of(need, score), "term")? {
                Some(c) => Box::new(c),
                None => return fallback(score_of(need, score)),
            }
        }
        Q::Terms { field, values, boost } => {
            let Some(f) = ctx.mapping.get(field) else {
                return Ok(Box::new(MatchNone::new(score_of(need, *boost))));
            };
            if f.ty.is_text() || matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
                return legacy();
            }
            let (pred, keys) = terms_pred_cached(ctx, f, values)?;
            match ColLeaf::with_keys(st, pred, keys.as_deref(), score_of(need, *boost), "terms")? {
                Some(c) => Box::new(c),
                None => return fallback(score_of(need, *boost)),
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
            if f.ty.is_text() || matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
                return legacy();
            }
            let pred = range_pred_cached(ctx, f, [gt, gte, lt, lte], date)?;
            match ColLeaf::new(st, pred, score_of(need, *boost), "range")? {
                Some(c) => Box::new(c),
                None => return fallback(score_of(need, *boost)),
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
        Q::Ids(ids, boost) => Box::new(IdsLeaf::new(st, ids.iter().cloned(), score_of(need, *boost))),
        Q::ConstantScore { filter, boost } => {
            let inner = compile(ctx, filter, st, false)?;
            Box::new(ConstScore::new(inner, score_of(need, *boost)))
        }
        Q::Bool { .. } if q.has_script() => return legacy(),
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
        // `match` over a keyword, numeric, date or boolean field is a `term` query of the text (`eval_match`)
        Q::Match {
            field,
            query,
            fuzz,
            boost,
            ..
        } if matches!(fuzz, Fuzz::None | Fuzz::Fixed(0))
            && ctx.mapping.get(field).is_some_and(|f| {
                !f.ty.is_text()
                    && (f.ty.is_keyword_column()
                        || f.ty.is_numeric()
                        || matches!(f.ty, FType::Date { .. } | FType::Boolean))
            }) =>
        {
            let term = Q::Term {
                field: field.clone(),
                value: J::String(query.clone()),
                boost: *boost,
            };
            return compile(ctx, &term, st, scored);
        }
        // `match` over a text field whose text analyzes to one term, nothing scored: the term's postings
        // (`eval_match` → `text_graph` with one part, which `minimum_should_match` and the operator leave as is)
        Q::Match {
            field,
            query,
            and,
            fuzz,
            msm,
            analyzer,
            ..
        } if !need
            && matches!(fuzz, Fuzz::None | Fuzz::Fixed(0))
            && ctx.mapping.get(field).is_some_and(|f| f.ty.is_text()) =>
        {
            let Some(f) = ctx.mapping.get(field) else {
                return legacy();
            };
            let an = ctx.search_analyzer(f, analyzer.as_deref())?;
            let graph = ctx.query_graph(&an, query);
            if graph.is_empty() {
                return Ok(Box::new(MatchNone::new(Some(0.0))));
            }
            // several terms: the scorers' row iteration (`exec::wand`), else the legacy evaluation
            let several = || -> EsResult<Box<dyn Clause>> {
                match super::wand::text_clause(ctx, q, st)? {
                    Some(c) => Ok(c),
                    None => legacy(),
                }
            };
            let [alts] = graph.as_slice() else { return several() };
            let [alt] = alts.as_slice() else { return several() };
            let [term] = alt.as_slice() else { return several() };
            let tf = st.seg.text_field(f, &ctx.index.analyzers)?;
            Box::new(TextTermLeaf::new(tf, term, rows)?)
        }
        // `match_phrase` and `match_phrase_prefix` over a text field, nothing scored: the phrase scorer's rows
        Q::MatchPhrase { field, .. } | Q::MatchPhrasePrefix { field, .. }
            if !need && ctx.mapping.get(field).is_some_and(|f| f.ty.is_text()) =>
        {
            match super::wand::text_clause(ctx, q, st)? {
                Some(c) => c,
                None => return legacy(),
            }
        }
        // `prefix`, `wildcard` and `regexp` over a text field: constant score (`ShardCtx::multi_term`, the union
        // of the postings of the matching terms of the segment), evaluated once with that score known
        Q::Prefix { field, boost, .. } | Q::MultiTerm { field, boost, .. } if text_plain(ctx, field) => {
            return fallback(score_of(need, *boost))
        }
        // `query_string` / `simple_query_string`: the queries the string expands to (once per shard and request)
        Q::QueryString { ast, opts } => return compile(ctx, &*ctx.query_string(ast, opts)?, st, scored),
        // `prefix`, `wildcard`, `regexp` and `match_bool_prefix` over a keyword field: constant score, the rows
        // whose value is one of the dictionary values the pattern matches (`ShardCtx::multi_term`)
        Q::Prefix { field, boost, .. } | Q::MultiTerm { field, boost, .. } | Q::BoolPrefix { field, boost, .. }
            if keyword_plain(ctx, field) =>
        {
            match keyword_multi_term(ctx, q, st, need)? {
                Some(c) => c,
                None => return fallback(score_of(need, *boost)),
            }
        }
        _ => return legacy(),
    })
}

/// A field mapped as `keyword` (a column of dictionary codes) that the multi-term leaf reads.
fn keyword_plain(ctx: &ShardCtx, field: &str) -> bool {
    !field.starts_with('_')
        && ctx
            .mapping
            .get(field)
            .is_some_and(|f| matches!(f.ty, FType::Keyword { .. }) && !f.is_opaque())
}

/// A field mapped as `text` whose multi-term queries (`prefix`, `wildcard`, `regexp`) the legacy evaluation
/// answers with a constant score: not shadowed by a runtime field, not a `histogram`.
pub(crate) fn text_plain(ctx: &ShardCtx, field: &str) -> bool {
    !field.starts_with('_')
        && ctx.runtime_field(field).is_none()
        && ctx.mapping.get(field).is_some_and(|f| f.ty.is_text() && !f.is_opaque())
}

/// Segments whose pattern had more runs than intervals are made for (tests: that the path runs).
#[cfg(test)]
pub(crate) static MANY_RUNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Dictionary runs above which a pattern stays on the legacy evaluation (one interval per run).
const MAX_PATTERN_RUNS: usize = 256;

/// The leaf of a multi-term query over a keyword field (see [`keyword_plain`]): a prefix is the byte range
/// `[p, p + 1)`; a pattern is the runs of consecutive dictionary codes it matches in this segment, each the
/// range between its first and last value. The rows are those `ShardCtx::keyword_rows` gives (the values of
/// the segment's dictionary the matcher accepts, the further values of multi-valued rows included).
/// `Ok(None)`: not covered here (too many runs, a column of another type).
fn keyword_multi_term(ctx: &ShardCtx, q: &Q, st: &SegState, need: bool) -> EsResult<Option<Box<dyn Clause>>> {
    let (field, boost) = match q {
        Q::Prefix { field, boost, .. } | Q::MultiTerm { field, boost, .. } | Q::BoolPrefix { field, boost, .. } => {
            (field, *boost)
        }
        _ => return Ok(None),
    };
    let Some(f) = ctx.mapping.get(field) else {
        return Ok(None);
    };
    let score = score_of(need, boost);
    let leaf = |pred: Option<Pred>| -> EsResult<Option<Box<dyn Clause>>> {
        Ok(ColLeaf::new(st, pred.map(Arc::new), score, "multi_term")?.map(|c| Box::new(c) as Box<dyn Clause>))
    };
    let str_value = |s: &[u8]| rdb_engine::schema::Value::Str(s.to_vec());
    let prefix = |p: &[u8]| -> Pred {
        // the byte strings starting with `p`: from `p` up to (excluding) `p` with its last byte below 0xff raised
        let mut up = p.to_vec();
        while up.last() == Some(&0xff) {
            up.pop();
        }
        let hi = match up.last_mut() {
            Some(b) => {
                *b += 1;
                Some((str_value(&up), false))
            }
            None => None,
        };
        Pred::range(f.col, Some((str_value(p), true)), hi)
    };
    match q {
        Q::Prefix { value, .. } => leaf(Some(prefix(f.normalize(value).as_bytes()))),
        // the keyword analyzer (and the field's normalizer) gives one token: a prefix query (`eval_bool_prefix`)
        Q::BoolPrefix { query, .. } => leaf(Some(prefix(f.normalize(query).as_bytes()))),
        Q::MultiTerm { matcher, .. } => {
            let own = ctx.normalized(f, matcher)?;
            let matcher = own.as_ref().unwrap_or(matcher);
            let reader = &st.seg.reader;
            let Some(meta) = reader.column(f.col)? else {
                return leaf(None);
            };
            if meta.ty != rdb_format::ColType::Keyword {
                return Ok(None);
            }
            let n = meta.kw.as_ref().map_or(0, |k| k.dict_count);
            // the values that start with the literal start of the pattern
            let p = matcher.literal_prefix().as_bytes();
            let range = if p.is_empty() {
                0..n
            } else {
                let lo = reader.dict_rank(&meta, p, false)?;
                let mut up = p.to_vec();
                while up.last() == Some(&0xff) {
                    up.pop();
                }
                let hi = match up.last_mut() {
                    Some(b) => {
                        *b += 1;
                        reader.dict_rank(&meta, &up, false)?
                    }
                    None => n,
                };
                lo..hi
            };
            let looked = range.end - range.start;
            let find = || -> EsResult<(Found, usize)> {
                // the packed chunks of the dictionary, from the block cache: the column itself (its codes and the
                // values as strings) is read only when the runs are too many for intervals
                let mut runs: Vec<(u32, u32)> = Vec::new();
                matcher.codes(
                    range,
                    rdb_format::SegmentReader::dict_chunk_len(),
                    |c| reader.dict_chunk_at(&meta, c),
                    |c| match runs.last_mut() {
                        Some(r) if r.1 + 1 == c => r.1 = c,
                        _ => runs.push((c, c)),
                    },
                )?;
                if runs.len() > MAX_PATTERN_RUNS {
                    // too many runs for intervals: the rows of the matching codes as the legacy evaluation finds them
                    // (`ShardCtx::keyword_rows`)
                    let mut codes: Vec<u32> = Vec::with_capacity(runs.iter().map(|r| (r.1 - r.0 + 1) as usize).sum());
                    for &(a, b) in &runs {
                        codes.extend(a..=b);
                    }
                    let docs = ctx.keyword_rows_of(st, f, codes)?;
                    let bytes = crate::qmem::bitmap_bytes(&docs);
                    return Ok((Found::Rows(docs), bytes));
                }
                let mut bytes = 0;
                let mut value = |c: u32| -> EsResult<rdb_engine::schema::Value> {
                    let v = reader.dict_entry(&meta, c)?;
                    bytes += v.len() + 64;
                    Ok(str_value(&v))
                };
                let mut preds = Vec::with_capacity(runs.len());
                for &(a, b) in &runs {
                    preds.push(Pred::range(f.col, Some((value(a)?, true)), Some((value(b)?, true))));
                }
                let pred = match preds.len() {
                    0 | 1 => preds.pop(),
                    _ => Some(Pred::Or(preds)),
                };
                Ok((Found::Values(pred.map(Arc::new)), bytes))
            };
            match &*crate::patterns::known(reader.file_id(), f.col, looked, matcher.source(), find)? {
                Found::Values(pred) => {
                    Ok(ColLeaf::new(st, pred.clone(), score, "multi_term")?.map(|c| Box::new(c) as Box<dyn Clause>))
                }
                Found::Rows(docs) => {
                    #[cfg(test)]
                    MANY_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let docs = match &st.deletes {
                        Some(d) => docs - &**d,
                        None => docs.clone(),
                    };
                    Ok(Some(Box::new(LegacyClause::with_docs(ctx, docs, score)?)))
                }
            }
        }
        _ => Ok(None),
    }
}

/// The core predicate of a `terms` list: converted once per request for a long list (the same `values` reach
/// `compile` once per segment of every shard), keyword values sorted and distinct, and packed
/// ([`SortedKeys`]) so that the dictionary walks of the segments take them in order without sorting or
/// collecting them again. Errors are not kept: a failing conversion fails again the same way.
fn terms_pred_cached(ctx: &ShardCtx, f: &FieldDef, values: &Arc<Vec<J>>) -> EsResult<TermsPred> {
    if values.len() <= 64 {
        return Ok((terms_pred(f, values)?.map(Arc::new), None));
    }
    let entry = ctx.term_lists.entry(values, &ctx.index.uuid, f.col);
    let mut slot = entry.1.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(done) = &*slot {
        return Ok(done.clone());
    }
    let mut keys = None;
    let pred = terms_pred(f, values)?.map(|p| match p {
        Pred::In(c, mut vs) if vs.iter().all(|v| v.as_bytes().is_some()) => {
            sort_dedup_by_bytes(&mut vs, |v| v.as_bytes().unwrap_or_default());
            // the same values packed for the dictionary walks of the segments
            keys = SortedKeys::from_sorted(vs.iter().filter_map(|v| v.as_bytes())).map(Arc::new);
            Arc::new(Pred::In(c, vs))
        }
        p => Arc::new(p),
    });
    *slot = Some((pred.clone(), keys.clone()));
    Ok((pred, keys))
}

/// A `terms` predicate and, for a long keyword list, its values packed for the dictionary walks.
pub(crate) type TermsPred = (Option<Arc<Pred>>, Option<Arc<SortedKeys>>);

/// The core predicate of a `range` over `f`, converted once per request (date math, formats) and shared by the
/// segments. Errors are not kept: a failing conversion fails again the same way.
fn range_pred_cached(
    ctx: &ShardCtx,
    f: &FieldDef,
    [gt, gte, lt, lte]: [&Option<J>; 4],
    date: &crate::datemath::DateOpts,
) -> EsResult<Option<Arc<Pred>>> {
    let same = |e: &(u32, [Option<J>; 4], crate::datemath::DateOpts, Option<Arc<Pred>>)| {
        e.0 == f.col && e.1[0] == *gt && e.1[1] == *gte && e.1[2] == *lt && e.1[3] == *lte && e.2 == *date
    };
    if let Some(p) = ctx
        .range_preds
        .lock()
        .ok()
        .and_then(|v| v.iter().find(|e| same(e)).map(|e| e.3.clone()))
    {
        return Ok(p);
    }
    let pred = range_pred(f, gt, gte, lt, lte, date)?.map(Arc::new);
    if let Ok(mut v) = ctx.range_preds.lock() {
        if v.len() < 64 {
            v.push((
                f.col,
                [gt.clone(), gte.clone(), lt.clone(), lte.clone()],
                date.clone(),
                pred.clone(),
            ));
        }
    }
    Ok(pred)
}

/// Whether compiling `q` on a segment can fail only the way it fails on every segment (a value the request
/// cannot convert) or by reading the segment's files: queries of native leaves over keyword, numeric, date,
/// boolean, ip and version columns, `_id`, and `bool`/`constant_score` of them. A shard may then leave out the
/// segments whose clause it would compile only to drop it (`search::run_shard`, row windows), which changes no
/// response. Conservative: `false` keeps every segment compiled.
pub fn compile_pure(ctx: &ShardCtx, q: &Q) -> bool {
    if ctx.scope.is_some() {
        return false;
    }
    // a column a native leaf reads (or no field at all: nothing matches)
    let native = |field: &str| {
        !field.starts_with('_')
            && ctx.mapping.get(field).is_none_or(|f| {
                !f.is_opaque()
                    && (f.ty.is_keyword_column()
                        || f.ty.is_numeric()
                        || matches!(f.ty, FType::Date { .. } | FType::Boolean))
            })
    };
    match q {
        Q::Named { query, .. } => compile_pure(ctx, query),
        Q::MatchAll(_) | Q::MatchNone | Q::Ids(..) => true,
        Q::ConstantScore { filter, .. } => compile_pure(ctx, filter),
        Q::Term { field, .. } | Q::Terms { field, .. } | Q::Range { field, .. } => native(field),
        Q::Match { field, fuzz, .. } => {
            matches!(fuzz, Fuzz::None | Fuzz::Fixed(0)) && native(field) && ctx.mapping.get(field).is_some()
        }
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } => must
            .iter()
            .chain(filter)
            .chain(should)
            .chain(must_not)
            .all(|q| compile_pure(ctx, q)),
        // a prefix, `wildcard` or `regexp` over a keyword or text field: the matching terms of the segment's
        // dictionary and their rows, nothing converted per segment (a pattern is checked when the request is
        // read). The walks of the dictionaries are costly: `search::run_shard` compiles the segments in parallel
        // once the windows have the page (`dict_walk`), and leaves them out once the count passes its limit.
        Q::Prefix { field, .. } | Q::MultiTerm { field, .. } => keyword_plain(ctx, field) || text_plain(ctx, field),
        // (the expansion is built once per shard, before any segment is read: `ShardCtx::build_check`)
        Q::QueryString { ast, opts } => ctx.query_string(ast, opts).is_ok_and(|q| compile_pure(ctx, &q)),
        _ => false,
    }
}

/// Whether compiling `q` walks a segment's whole dictionary (a `wildcard` or `regexp` over a keyword or text
/// field, alone or in a `bool`): its segments are worth compiling in parallel even while the windows still look
/// for hits (`search::run_shard`).
pub fn dict_walk(ctx: &ShardCtx, q: &Q) -> bool {
    match q {
        Q::Named { query, .. } => dict_walk(ctx, query),
        Q::ConstantScore { filter, .. } => dict_walk(ctx, filter),
        Q::MultiTerm { field, .. } => keyword_plain(ctx, field) || text_plain(ctx, field),
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } => must
            .iter()
            .chain(filter)
            .chain(should)
            .chain(must_not)
            .any(|q| dict_walk(ctx, q)),
        Q::QueryString { ast, opts } => ctx.query_string(ast, opts).is_ok_and(|q| dict_walk(ctx, &q)),
        _ => false,
    }
}

/// Whether `q`, compiled in query context, has a constant score on every segment (`compile` gives a clause with
/// `const_score`): what decides that a scored request may take its scores from the clauses instead of the
/// legacy evaluator. Conservative: `false` sends the request to the legacy scores.
pub fn const_shape(ctx: &ShardCtx, q: &Q) -> bool {
    if ctx.scope.is_some() {
        return false;
    }
    // a field the native leaves read (or no field at all: nothing matches)
    let native = |field: &str| {
        field != "_ignored"
            && ctx.mapping.get(field).is_none_or(|f| {
                !f.is_opaque() && !(f.ty.is_text() || matches!(f.ty, FType::Range(_) | FType::DenseVector(_)))
            })
    };
    match q {
        Q::Named { query, .. } => const_shape(ctx, query),
        Q::MatchAll(_) | Q::MatchNone | Q::IndexName { .. } | Q::ConstantScore { .. } | Q::Ids(..) => true,
        Q::Term { field, .. } | Q::Terms { field, .. } => field == "_id" || native(field),
        Q::Range { field, .. } => field != "_id" && native(field),
        Q::Exists { field, .. } => {
            field == "_id"
                || (field != "_ignored"
                    && !ctx
                        .mapping
                        .matching(field)
                        .into_iter()
                        .chain(ctx.mapping.matching(&format!("{field}.*")))
                        .any(|f| f.ty.is_text() || f.is_opaque()))
        }
        Q::Match { field, fuzz, .. } => {
            field == "_id"
                || (matches!(fuzz, Fuzz::None | Fuzz::Fixed(0))
                    && native(field)
                    && ctx.mapping.get(field).is_some_and(|f| {
                        f.ty.is_keyword_column()
                            || f.ty.is_numeric()
                            || matches!(f.ty, FType::Date { .. } | FType::Boolean)
                    }))
        }
        Q::Bool { must, should, .. } => should.is_empty() && must.iter().all(|q| const_shape(ctx, q)),
        // multi-term queries over a keyword field (`keyword_multi_term`, or the legacy evaluation with the same
        // constant score)
        Q::Prefix { field, .. } | Q::MultiTerm { field, .. } => keyword_plain(ctx, field) || text_plain(ctx, field),
        Q::BoolPrefix { field, .. } => keyword_plain(ctx, field),
        // `query_string` / `simple_query_string`: what the string expands to (an expansion that fails: the legacy
        // evaluation reports it)
        Q::QueryString { ast, opts } => ctx.query_string(ast, opts).is_ok_and(|q| const_shape(ctx, &q)),
        // the geo queries `leaf_geo` runs natively: constant scores
        Q::GeoBox { field, .. }
        | Q::GeoDistance {
            field, plane: false, ..
        }
        | Q::GeoCircle { field, .. } => ctx.mapping.get(field).is_some_and(|f| matches!(f.ty, FType::GeoPoint)),
        Q::GeoGrid { field, cell, .. } => {
            ctx.mapping.get(field).is_some_and(|f| matches!(f.ty, FType::GeoPoint))
                && (matches!(cell, crate::geo::GridCell::Hex(_)) || cell.encoded().is_ok())
        }
        Q::GeoShape {
            field, rings, relation, ..
        } => {
            ctx.mapping.get(field).is_some_and(|f| matches!(f.ty, FType::GeoPoint))
                && rings.refused(relation).is_none()
                && !(relation == "contains" && rings.point().is_some())
        }
        Q::Nested(n) => super::leaf_nested::nested_const(ctx, n),
        _ => false,
    }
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
                (0..64u32)
                    .filter(move |b| w >> b & 1 == 1)
                    .map(move |b| base | (i as u32 * 64 + b))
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
