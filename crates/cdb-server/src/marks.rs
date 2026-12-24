//! Which words of a stored text the unified highlighter marks: those that make the query match the document, as
//! Lucene's `Weight.matches` finds them (Elasticsearch's `weight_matches` mode). The words of a clause that does not
//! match the document are not marked, a phrase is marked as one piece.
use crate::analysis::Token;
use crate::error::EsResult;
use crate::exec::{compile, Within};
use crate::index::SegState;
use crate::mapping::{FType, FieldDef};
use crate::phrasematch::{Repeats, Sloppy};
use crate::query::{highlight_terms, match_words, words_min, ShardCtx, PHRASE_SEP, Q, WORDS};
use crate::scoreform::least;
use roaring::RoaringBitmap;

/// A value of the field: where it starts in the joined text, and its tokens.
pub(crate) type Value = (usize, Vec<Token>);

/// A marked piece: its bytes in the joined text and the text of the query that found it.
pub(crate) type Mark = (usize, usize, cdb_common::sync::Arc<str>);

/// A word of a phrase: a term, or the start of one.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Word {
    Is(String),
    Starts(String),
}

impl Word {
    fn fits(&self, term: &str) -> bool {
        match self {
            Word::Is(t) => t == term,
            Word::Starts(p) => term.starts_with(p.as_str()),
        }
    }
}

struct Marker<'c, 'a> {
    ctx: &'c ShardCtx<'a>,
    st: &'c SegState,
    row: u32,
    field: &'c str,
    values: &'c [Value],
    marks: Vec<Mark>,
}

/// The marks of the field's values for a query that matches the row.
pub(crate) fn marks(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    row: u32,
    q: &Q,
    field: &FieldDef,
    values: &[Value],
) -> EsResult<Vec<Mark>> {
    let mut m = Marker {
        ctx,
        st,
        row,
        field: &field.path,
        values,
        marks: Vec::new(),
    };
    if by_terms(q) {
        m.terms_of(q)?;
    } else {
        m.query(q, true, false)?;
    }
    Ok(m.marks)
}

/// Whether the query can mark something in the field.
pub(crate) fn touches(ctx: &ShardCtx<'_>, q: &Q, field: &str) -> bool {
    match q {
        Q::MultiMatch { fields, .. } => ctx.multi_match_names(fields, field),
        // (an error of the query is reported where it is used)
        Q::QueryString { ast, opts } => ctx.query_string(ast, opts).map_or(true, |q| touches(ctx, &q, field)),
        Q::MoreLikeThis(_) => true,
        _ => q.searched_field() == Some(field) || q.children().into_iter().any(|c| touches(ctx, c, field)),
    }
}

/// Queries with such a part are highlighted by their terms, whatever clause they are in.
fn by_terms(q: &Q) -> bool {
    matches!(q, Q::Nested(_) | Q::Knn(_)) || q.children().into_iter().any(by_terms)
}

impl Marker<'_, '_> {
    /// Marks what makes `q` match the row; whether it matches. `known`: it is known to. `unscored`: the clause is a
    /// filter, or a part of one: Lucene leaves the clauses out of it that only add to the score.
    fn query(&mut self, q: &Q, known: bool, unscored: bool) -> EsResult<bool> {
        let from = self.marks.len();
        let hit = self.clauses(q, known, unscored)? || known;
        if !hit {
            self.marks.truncate(from);
        }
        Ok(hit)
    }

    fn touches(&self, q: &Q) -> bool {
        touches(self.ctx, q, self.field)
    }

    fn matches_row(&self, q: &Q) -> EsResult<bool> {
        let row = RoaringBitmap::from_iter([self.row]);
        let rows = compile(self.ctx, q, self.st, false)?.bitmap(Some(&Within::Set(&row)))?;
        Ok(rows.contains(self.row))
    }

    fn clauses(&mut self, q: &Q, known: bool, unscored: bool) -> EsResult<bool> {
        let ctx = self.ctx;
        Ok(match q {
            Q::MatchAll(_) => true,
            Q::MatchNone => false,
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                msm,
                boost,
            } => {
                let unscored = unscored || *boost == 0.0;
                let required = !must.is_empty() || !filter.is_empty();
                let min = least(msm.as_ref(), should.len(), required)?;
                let must = must.iter().map(|c| (c, unscored));
                for (c, unscored) in must.chain(filter.iter().map(|c| (c, true))) {
                    if known && !self.touches(c) {
                        continue;
                    }
                    if !self.query(c, known, unscored)? {
                        return Ok(false);
                    }
                }
                if !known {
                    for c in must_not {
                        if self.matches_row(c)? {
                            return Ok(false);
                        }
                    }
                }
                if unscored && required && min == 0 {
                    return Ok(true);
                }
                let all = known && min == should.len() as i64;
                let mut found = 0;
                for c in should {
                    if known && !self.touches(c) {
                        continue;
                    }
                    found += i64::from(self.query(c, all, unscored)?);
                }
                found >= min
            }
            Q::DisMax { queries, .. } => {
                let mut found = false;
                for c in queries {
                    if known && !self.touches(c) {
                        continue;
                    }
                    found |= self.query(c, known && queries.len() == 1, false)?;
                }
                found
            }
            Q::ConstantScore { filter, .. } => self.query(filter, known, true)?,
            Q::Named { query, .. } | Q::ScriptScore { query, .. } => self.query(query, known, unscored)?,
            Q::Tolerant {
                query, zero_terms_all, ..
            } => self.query(query, known, unscored)? || (*zero_terms_all && ctx.analyzes_to_nothing(query)?),
            Q::QueryString { ast, opts } => self.query(&*ctx.query_string(ast, opts)?, known, unscored)?,
            Q::Boosting { positive, .. } => self.query(positive, known, false)?,
            Q::FunctionScore(fs) => self.query(&fs.query, known, false)?,
            Q::Pinned { organic, .. } => self.query(organic, false, false)? || known || self.matches_row(q)?,
            Q::MoreLikeThis(m) => {
                let q = ctx.expand_once(cdb_common::sync::Arc::as_ptr(m) as usize, || m.expand(ctx))?;
                self.query(&q, known, unscored)?
            }
            Q::MultiMatch { .. } => match ctx.multi_match_expand(q) {
                Some(x) => self.query(&x, known, unscored)?,
                None => {
                    self.terms_of(q)?;
                    known || self.matches_row(q)?
                }
            },
            _ if q.searched_field() != Some(self.field) => known || self.matches_row(q)?,
            Q::Match { .. } | Q::BoolPrefix { .. } => {
                if let Some(g) = ctx.graph_query(q)? {
                    return self.query(&g, known, unscored);
                }
                let (words, last) = match_words(q, self.field, ctx)?;
                let n = words.len() + usize::from(last.is_some());
                let mut found = 0;
                for w in words {
                    let mut any = false;
                    for p in &w {
                        any |= self.pattern(p);
                    }
                    found += i64::from(any);
                }
                // (a prefix that is searched in another field marks nothing here)
                found += last.map_or(0, |p| {
                    i64::from(self.values.iter().any(|v| v.1.iter().any(|t| t.term.starts_with(&p))))
                });
                n > 0 && found >= words_min(q, n)?
            }
            Q::MatchPhrase { slop, .. } | Q::MatchPhrasePrefix { slop, .. } => {
                match ctx.graph_query(q)? {
                    Some(Q::Positional(..)) => return self.terms_of(q),
                    Some(g) => return self.query(&g, known, unscored),
                    None => {}
                }
                let (query, analyzer, max_exp) = match q {
                    Q::MatchPhrase { query, analyzer, .. } => (query, analyzer, None),
                    Q::MatchPhrasePrefix {
                        query,
                        analyzer,
                        max_expansions,
                        ..
                    } => (query, analyzer, Some(*max_expansions)),
                    _ => return Ok(known),
                };
                let prefix = max_exp.is_some();
                let Some(f) = ctx.mapping.get(self.field) else {
                    return Ok(false);
                };
                if !f.ty.is_text() {
                    self.pattern(&if prefix { format!("{query}*") } else { query.clone() });
                    return Ok(known || self.matches_row(q)?);
                }
                let toks = ctx.search_analyzer(f, analyzer.as_deref())?.analyze(query);
                let base = toks.first().map_or(0, |t| t.pos);
                let n = toks.len();
                let slots: Vec<(Vec<Word>, u32)> = toks
                    .into_iter()
                    .enumerate()
                    .map(|(i, t)| {
                        let last = prefix && i + 1 == n;
                        let word = if last { Word::Starts(t.term) } else { Word::Is(t.term) };
                        (vec![word], t.pos - base)
                    })
                    .collect::<Vec<_>>();
                // (the last word is the terms of the index it expands to: which slots repeat words depends on them)
                let mut slots = slots;
                if let (Some(max), Some((last, _))) = (max_exp, slots.last_mut()) {
                    if let [Word::Starts(p)] = &last[..] {
                        let exp = ctx.prefix_expansion(f, p, max, false, 0)?;
                        *last = exp.terms.iter().map(|(t, _)| Word::Is(t.clone())).collect();
                    }
                }
                self.phrase(&slots, *slop)
            }
            Q::MultiPhrase { positions, slop, .. } => {
                let slots: Vec<(Vec<Word>, u32)> = positions
                    .iter()
                    .map(|(terms, at)| (terms.iter().cloned().map(Word::Is).collect(), *at))
                    .collect();
                self.phrase(&slots, *slop)
            }
            Q::MultiTerm { matcher, .. } if self.is_text() => {
                let fits = |t: &Token| matcher.is_match(&t.term);
                self.tokens(fits)
            }
            Q::Term { .. } | Q::Synonyms { .. } | Q::Prefix { .. } => self.terms_of(q)?,
            Q::Fuzzy { .. } if self.is_text() => self.terms_of(q)?,
            _ => known || self.matches_row(q)?,
        })
    }

    fn is_text(&self) -> bool {
        self.ctx.mapping.get(self.field).is_some_and(|f| f.ty.is_text())
    }

    /// Marks the terms of a query, wherever they stand.
    fn terms_of(&mut self, q: &Q) -> EsResult<bool> {
        let mut terms = Vec::new();
        highlight_terms(q, self.field, self.ctx, &mut terms)?;
        Ok(terms.iter().fold(false, |any, t| self.pattern(t) | any))
    }

    fn tokens(&mut self, fits: impl Fn(&Token) -> bool) -> bool {
        let from = self.marks.len();
        for (base, toks) in self.values {
            let hits = toks.iter().filter(|t| fits(t));
            self.marks
                .extend(hits.map(|t| (base + t.start as usize, base + t.end as usize, t.term.as_str().into())));
        }
        self.marks.len() > from
    }

    /// Marks a term, a prefix (`x*`) or a phrase of [`highlight_terms`].
    fn pattern(&mut self, p: &str) -> bool {
        let (apart, p) = match p.strip_prefix(WORDS) {
            Some(p) => (true, p),
            None => (false, p),
        };
        let word = |w: &str| match w.strip_suffix('*') {
            Some(w) => Word::Starts(w.to_string()),
            None => Word::Is(w.to_string()),
        };
        if !p.contains(PHRASE_SEP) {
            let w = word(p);
            let from = self.marks.len();
            let hit = self.tokens(|t| w.fits(&t.term));
            self.marks[from..].iter_mut().for_each(|m| m.2 = p.into());
            return hit;
        }
        let slots: Vec<(Vec<Word>, u32)> = p
            .split(PHRASE_SEP)
            .zip(0..)
            .map(|(w, i)| (vec![Word::Is(w.to_string())], i))
            .collect();
        self.phrase_marks(&slots, 0, apart)
    }

    fn phrase(&mut self, slots: &[(Vec<Word>, u32)], slop: u32) -> bool {
        self.phrase_marks(slots, slop, false)
    }

    /// Marks a phrase as one piece from its first to its last word; `apart`: its words one by one.
    fn phrase_marks(&mut self, slots: &[(Vec<Word>, u32)], slop: u32, apart: bool) -> bool {
        if slots.is_empty() {
            return false;
        }
        let words: Vec<&[Word]> = slots.iter().map(|s| &s.0[..]).collect();
        let offs: Vec<u32> = slots.iter().map(|s| s.1).collect();
        let repeats = Repeats::of(&words);
        let name = |w: &[Word]| match w.first() {
            Some(Word::Is(t) | Word::Starts(t)) => t.clone(),
            None => String::new(),
        };
        let name = words.iter().map(|w| name(w)).collect::<Vec<_>>().join(PHRASE_SEP);
        let name: cdb_common::sync::Arc<str> = name.into();
        let forward = offs.is_sorted();
        // the first slot of every word there is, and for each slot which of these it repeats: the places of a word are
        // collected once
        let (mut distinct, mut list_of): (Vec<usize>, Vec<usize>) = (Vec::new(), Vec::with_capacity(words.len()));
        let mut known: std::collections::HashMap<&[Word], usize> = Default::default();
        for (k, w) in words.iter().enumerate() {
            let l = *known.entry(w).or_insert_with(|| {
                distinct.push(k);
                distinct.len() - 1
            });
            list_of.push(l);
        }
        let from = self.marks.len();
        for (base, toks) in self.values {
            // (each word has a place of its own)
            if words.len() > toks.len() {
                continue;
            }
            let fits = |k: usize, t: &Token| words[k].iter().any(|w| w.fits(&t.term));
            let mut lists: Vec<Vec<u32>> = Vec::with_capacity(distinct.len());
            // (for many words: where each term is, instead of a pass over the text for every word)
            let mut terms: std::collections::HashMap<&str, Vec<u32>> = Default::default();
            if distinct.len() > 8 {
                crate::memgov::take(toks.len() * 64, "highlight");
                toks.iter().for_each(|t| terms.entry(&t.term).or_default().push(t.pos));
            }
            for &k in &distinct {
                crate::util::in_time();
                let mut p: Vec<u32> = match words[k] {
                    [Word::Is(w)] if !terms.is_empty() => terms.get(w.as_str()).cloned().unwrap_or_default(),
                    _ => toks.iter().filter(|t| fits(k, t)).map(|t| t.pos).collect(),
                };
                p.dedup();
                if p.is_empty() {
                    break;
                }
                crate::memgov::tick("highlight");
                lists.push(p);
            }
            if lists.len() < distinct.len() {
                continue;
            }
            let pos: Vec<&[u32]> = list_of.iter().map(|&l| &lists[l][..]).collect();
            let marks = &mut self.marks;
            // (the words of a phrase come one after another: the first and the last give its bounds)
            let ends = !apart && forward && toks.is_sorted_by(|a, b| a.start <= b.start && a.end <= b.end);
            // (slots of the phrase with their places)
            let mut mark = |at: &[(usize, u32)]| {
                let tokens = at.iter().filter_map(|(k, p)| {
                    let from = toks.partition_point(|t| t.pos < *p);
                    let mut here = toks[from..].iter().take_while(|t| t.pos == *p);
                    here.find(|t| fits(*k, t))
                });
                let spans = tokens.map(|t| (base + t.start as usize, base + t.end as usize));
                if apart {
                    marks.extend(spans.map(|(a, b)| (a, b, name.clone())));
                } else if let Some((a, b)) = spans.reduce(|x, y| (x.0.min(y.0), x.1.max(y.1))) {
                    marks.push((a, b, name.clone()));
                }
            };
            if slop > 0 && words.len() > 1 {
                let mut m = Sloppy::new(&pos, &offs, slop, &repeats);
                while m.next().is_some() {
                    mark(&m.tokens().enumerate().collect::<Vec<_>>());
                }
            } else {
                crate::query::phrase_starts(&pos, &offs, |p| {
                    crate::memgov::tick("highlight");
                    crate::util::in_time();
                    let at = |k: usize| (k, p + offs[k] - offs[0]);
                    match ends {
                        true => mark(&[at(0), at(offs.len() - 1)]),
                        false => mark(&(0..offs.len()).map(at).collect::<Vec<_>>()),
                    }
                });
            }
        }
        self.marks.len() > from
    }
}

/// Whether the last word of a `match_bool_prefix` on the field is searched in a field of its own.
pub(crate) fn prefix_apart(f: &FieldDef) -> bool {
    matches!(f.ty, FType::SearchAsYouType { .. })
}
