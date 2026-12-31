//! The form of a compound query that gives its scores: what Lucene's rewriting (`BooleanQuery`,
//! `DisjunctionMaxQuery`, `BoostQuery`) makes of nested clauses before it scores them.
//!
//! The documents stay the same. The scores differ in their last digits: every `bool` adds up its clauses in double
//! precision and rounds the sum, so clauses pulled up into the outer query are rounded once; clauses named twice
//! become one with the sum of the boosts; and the boost of a compound query multiplies the boosts of its clauses,
//! not its score.
use crate::error::EsResult;
use crate::query::{parse_msm, Fuzz, ShardCtx, Q};
use rdb_common::sync::Arc;
use serde_json::{json, Value as J};
use std::collections::HashMap;

/// The boost of `q`; `None` for a kind that keeps none of its own.
fn boost_mut(q: &mut Q) -> Option<&mut f32> {
    match q {
        Q::MatchAll(boost)
        | Q::Positional(_, boost)
        | Q::Term { boost, .. }
        | Q::Terms { boost, .. }
        | Q::Range { boost, .. }
        | Q::Exists { boost, .. }
        | Q::Prefix { boost, .. }
        | Q::Bool { boost, .. }
        | Q::ConstantScore { boost, .. }
        | Q::DisMax { boost, .. }
        | Q::Match { boost, .. }
        | Q::Synonyms { boost, .. }
        | Q::MultiPhrase { boost, .. }
        | Q::MatchPhrase { boost, .. }
        | Q::MatchPhrasePrefix { boost, .. }
        | Q::MultiTerm { boost, .. }
        | Q::Fuzzy { boost, .. }
        | Q::MultiMatch { boost, .. }
        | Q::BoolPrefix { boost, .. }
        | Q::GeoGrid { boost, .. }
        | Q::GeoDistance { boost, .. } => Some(boost),
        Q::FunctionScore(fs) => Some(&mut std::sync::Arc::make_mut(fs).boost),
        Q::Named { query, .. }
        | Q::Tolerant {
            query,
            zero_terms_all: false,
            ..
        } => boost_mut(query),
        _ => None,
    }
}

/// `q` with its boost multiplied by `by`; `None` for a kind that keeps no boost of its own.
fn scaled(q: &Q, by: f32) -> Option<Q> {
    let mut q = q.clone();
    if !matches!(q, Q::MatchNone) {
        *boost_mut(&mut q)? *= by;
    }
    Some(q)
}

/// `q` without a boost.
fn unboosted(q: &Q) -> Q {
    let mut q = q.clone();
    if let Some(b) = boost_mut(&mut q) {
        *b = 1.0;
    }
    q
}

/// The only clause of a compound query of one clause, with the boosts of both.
fn only(q: &Q) -> Q {
    let (one, by) = match q {
        Q::Named { query, .. } => (&**query, 1.0),
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            msm,
            boost,
        } if filter.is_empty() && must_not.is_empty() => match (must.as_slice(), should.as_slice()) {
            ([one], []) if msm.is_none() => (one, *boost),
            ([], [one]) if least(msm.as_ref(), 1, false).is_ok_and(|m| m == 1) => (one, *boost),
            _ => return q.clone(),
        },
        Q::DisMax { queries, boost, .. } if queries.len() == 1 => (&queries[0], *boost),
        _ => return q.clone(),
    };
    // (a boost of zero asks the clause for no scores)
    match by {
        1.0 => only(one),
        by if by > 0.0 && by.is_finite() => scaled(one, by).map_or_else(|| q.clone(), |one| only(&one)),
        _ => q.clone(),
    }
}

/// Whether two lists hold the same clauses with the same boosts, in any order.
fn same_set(a: &[Q], b: &[Q]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    // (only those with the same print can be the same)
    let mut left: HashMap<u64, Vec<&Q>> = HashMap::new();
    for y in b {
        left.entry(print_of(y)).or_default().push(y);
    }
    a.iter().all(|x| {
        let Some(l) = left.get_mut(&print_of(x)) else {
            return false;
        };
        crate::util::paced(1 + l.len());
        let at = l.iter().position(|y| same(x, y).is_some_and(|(i, j)| i == j));
        at.map(|i| l.swap_remove(i)).is_some()
    })
}

/// The clauses with their boosts multiplied by `by`; `None` when one of them has none.
fn all_scaled(qs: &[Q], by: f32) -> Option<Vec<Q>> {
    qs.iter().map(|q| scaled(q, by)).collect()
}

/// Two clauses that differ at most in their boosts; the boosts. Only kinds that a text or a list of clauses names
/// twice are compared.
fn same(a: &Q, b: &Q) -> Option<(f32, f32)> {
    match (a, b) {
        (
            Q::Term { field, value, boost },
            Q::Term {
                field: f,
                value: v,
                boost: b,
            },
        ) if field == f && value == v => Some((*boost, *b)),
        (
            Q::Prefix { field, value, boost },
            Q::Prefix {
                field: f,
                value: v,
                boost: b,
            },
        ) if field == f && value == v => Some((*boost, *b)),
        (
            Q::Synonyms { field, terms, boost },
            Q::Synonyms {
                field: f,
                terms: t,
                boost: b,
            },
        ) if field == f && terms == t => Some((*boost, *b)),
        (
            Q::MultiPhrase {
                field,
                positions,
                slop,
                boost,
            },
            Q::MultiPhrase {
                field: f,
                positions: p,
                slop: s,
                boost: b,
            },
        ) if field == f && positions == p && slop == s => Some((*boost, *b)),
        (
            Q::MatchPhrase {
                field,
                query,
                slop,
                boost,
                analyzer,
            },
            Q::MatchPhrase {
                field: f,
                query: q,
                slop: s,
                boost: b,
                analyzer: a,
            },
        ) if field == f && query == q && slop == s && analyzer == a => Some((*boost, *b)),
        (
            Q::Fuzzy {
                field,
                value,
                fuzz,
                prefix_length,
                max_expansions,
                transpositions,
                boost,
            },
            Q::Fuzzy {
                field: f,
                value: v,
                fuzz: z,
                prefix_length: p,
                max_expansions: m,
                transpositions: t,
                boost: b,
            },
        ) if (field, value, fuzz) == (f, v, z) && (prefix_length, max_expansions, transpositions) == (p, m, t) => {
            Some((*boost, *b))
        }
        (Q::ConstantScore { filter, boost }, Q::ConstantScore { filter: f, boost: b }) => {
            same(filter, f).map(|_| (*boost, *b))
        }
        (Q::MatchAll(a), Q::MatchAll(b)) => Some((*a, *b)),
        (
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
                split_synonyms,
            },
            Q::Match {
                field: f,
                query: q,
                and: n,
                fuzz: z,
                prefix_length: p,
                max_expansions: m,
                transpositions: t,
                msm: s,
                boost: b,
                analyzer: a,
                split_synonyms: y,
            },
        ) if (field, query, and, fuzz) == (f, q, n, z)
            && (prefix_length, max_expansions, transpositions, msm) == (p, m, t, s)
            && (analyzer, split_synonyms) == (a, y) =>
        {
            Some((*boost, *b))
        }
        (
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                msm,
                boost,
            },
            Q::Bool {
                must: m,
                filter: f,
                should: s,
                must_not: n,
                msm: k,
                boost: b,
            },
        ) if msm == k && same_set(must, m) && same_set(filter, f) && same_set(should, s) && same_set(must_not, n) => {
            Some((*boost, *b))
        }
        (
            Q::DisMax { queries, tie, boost },
            Q::DisMax {
                queries: q,
                tie: t,
                boost: b,
            },
        ) if tie == t && same_set(queries, q) => Some((*boost, *b)),
        // (the parts that differ first; what is left, rarely needed, the long way)
        (
            Q::Range {
                field,
                gt,
                gte,
                lt,
                lte,
                boost,
                ..
            },
            Q::Range {
                field: f,
                gt: g,
                gte: h,
                lt: l,
                lte: m,
                boost: c,
                ..
            },
        ) if field == f && (gt, gte, lt, lte) == (g, h, l, m) && alike(a, b) => Some((*boost, *c)),
        (Q::Exists { field, boost }, Q::Exists { field: f, boost: c }) if field == f => Some((*boost, *c)),
        (
            Q::MatchPhrasePrefix {
                field, query, boost, ..
            },
            Q::MatchPhrasePrefix {
                field: f,
                query: q,
                boost: c,
                ..
            },
        )
        | (
            Q::BoolPrefix {
                field, query, boost, ..
            },
            Q::BoolPrefix {
                field: f,
                query: q,
                boost: c,
                ..
            },
        ) if field == f && query == q && alike(a, b) => Some((*boost, *c)),
        _ => None,
    }
}

fn alike(a: &Q, b: &Q) -> bool {
    format!("{:?}", unboosted(a)) == format!("{:?}", unboosted(b))
}

/// A number that is the same for clauses that are [`same`] (and seldom for others).
///
/// Clauses that differ must seldom have the same: those that do are compared with each other.
fn print_of(q: &Q) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = rustc_hash::FxHasher::default();
    print_into(q, &mut h);
    return h.finish();

    fn print_into(q: &Q, h: &mut rustc_hash::FxHasher) {
        std::mem::discriminant(q).hash(h);
        // (lists are the same in any order)
        let set = |l: &[Q], h: &mut rustc_hash::FxHasher| {
            l.len().hash(h);
            l.iter().fold(0u64, |n, q| n.wrapping_add(print_of(q))).hash(h);
        };
        match q {
            Q::Term { field, value, .. } => {
                field.hash(h);
                value.to_string().hash(h);
            }
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                ..
            } => {
                for l in [must, filter, should, must_not] {
                    set(l, h);
                }
            }
            Q::DisMax { queries, .. } => set(queries, h),
            Q::Exists { field, .. } => field.hash(h),
            Q::ConstantScore { filter, .. } => print_into(filter, h),
            Q::Prefix { field, value, .. } => (field, value).hash(h),
            // (all that is said beside the boost, as text)
            Q::Match { .. }
            | Q::Synonyms { .. }
            | Q::MultiPhrase { .. }
            | Q::MatchPhrase { .. }
            | Q::Fuzzy { .. }
            | Q::Range { .. }
            | Q::MatchPhrasePrefix { .. }
            | Q::BoolPrefix { .. } => {
                format!("{:?}", unboosted(q)).hash(h);
            }
            _ => {}
        }
    }
}

/// Clauses named several times become one with the sum of the boosts; whether there were any.
fn merge(clauses: &mut Vec<Q>) -> bool {
    if clauses.len() < 2 {
        return false;
    }
    let mut sums: crate::btree::BTreeMap<usize, f64> = Default::default();
    let all = std::mem::take(clauses);
    let n = all.len();
    // (the places in `clauses` of those that may be the same: thousands of clauses are not compared in pairs)
    let mut seen: std::collections::HashMap<u64, Vec<usize>> = Default::default();
    for q in all {
        let at = seen.entry(print_of(&q)).or_default();
        let twin = at.iter().find_map(|&k| same(&clauses[k], &q).map(|(a, b)| (k, a, b)));
        match twin {
            Some((k, first, b)) => *sums.entry(k).or_insert(first as f64) += b as f64,
            None => {
                at.push(clauses.len());
                clauses.push(q);
            }
        }
    }
    let merged = clauses.len() < n;
    for (k, sum) in sums {
        if let Some(boost) = boost_mut(&mut clauses[k]) {
            *boost = sum as f32;
        }
    }
    merged
}

/// The words of a `match`, unless there are more than a query may have clauses.
fn checked(words: (Vec<Q>, i64)) -> EsResult<(Vec<Q>, i64)> {
    crate::query::limits::check_clauses(words.0.len())?;
    Ok(words)
}

/// What a clause is made of.
#[derive(Clone)]
enum Parts {
    /// any of these (at least one)
    Any(Vec<Q>),
    /// all of these, and the filters and exclusions beside them
    All(Vec<Q>, Vec<Q>, Vec<Q>),
}

/// The optional clauses that must match, of `n`; more than there are: nothing does. Without required clauses it is one
/// at least, whatever the minimum says (Lucene).
pub(crate) fn least(msm: Option<&J>, n: usize, required: bool) -> EsResult<i64> {
    let n = n as i64;
    Ok(match msm {
        Some(v) if !required => parse_msm(v, n)?.max(1.min(n)),
        Some(v) => parse_msm(v, n)?.max(0),
        None if !required => 1.min(n),
        None => 0,
    })
}

type KnownParts = (usize, HashMap<String, Option<Parts>>);

thread_local! {
    /// The calls of `score_form` and `parts` this thread is in, and the parts found in them.
    static KNOWN: std::cell::RefCell<KnownParts> = std::cell::RefCell::new((0, HashMap::new()));
}

struct Known;

impl Known {
    fn enter() -> Known {
        KNOWN.with(|k| k.borrow_mut().0 += 1);
        Known
    }
}

impl Drop for Known {
    fn drop(&mut self) {
        KNOWN.with(|k| {
            let mut k = k.borrow_mut();
            k.0 -= 1;
            if k.0 == 0 {
                k.1 = HashMap::new();
            }
        })
    }
}

/// Whether a compound query has another one right in it.
fn holds_compound(q: &Q) -> bool {
    let compound = |q: &Q| {
        matches!(
            q,
            Q::Bool { .. } | Q::DisMax { .. } | Q::Named { .. } | Q::Tolerant { .. }
        )
    };
    match q {
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } => [must, filter, should, must_not].into_iter().flatten().any(compound),
        Q::DisMax { queries, .. } => queries.iter().any(compound),
        Q::Named { query, .. } | Q::Tolerant { query, .. } => compound(query),
        _ => false,
    }
}

impl ShardCtx<'_> {
    /// The query that scores as Lucene would score `q`, when it is another one than `q` itself.
    pub(crate) fn score_form(&self, q: &Q) -> EsResult<Option<Q>> {
        let _known = holds_compound(q).then(Known::enter);
        match q {
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                msm,
                boost,
            } => {
                let required = !must.is_empty() || !filter.is_empty();
                if least(msm.as_ref(), should.len(), required)? > should.len() as i64 {
                    return Ok(None);
                }
                let mut new = Form {
                    must: must.iter().map(only).collect(),
                    filter: filter.clone(),
                    should: should.iter().map(only).collect(),
                    must_not: must_not.clone(),
                    min: least(msm.as_ref(), should.len(), required)?,
                    changed: false,
                };
                // in the order of `BooleanQuery.rewrite`: clauses named twice are one before any is pulled up
                self.demanded(&mut new)?;
                new.merge();
                self.pull_up(&mut new)?;
                self.demanded(&mut new)?;
                new.merge();
                // (a `minimum_should_match` of all optional clauses makes them required; without one, Lucene's is 0)
                if new.min > 0 && (msm.is_some() || !new.must.is_empty()) && new.should.len() as i64 == new.min {
                    new.must.append(&mut new.should);
                    new.min = 0;
                    new.changed = true;
                    self.pull_up(&mut new)?;
                }
                let required = !new.must.is_empty() || !new.filter.is_empty();
                let msm = if !new.changed {
                    msm.clone()
                } else if new.should.is_empty() || least(None, new.should.len(), required)? == new.min {
                    None
                } else {
                    Some(json!(new.min))
                };
                let mut boost = *boost;
                if boost != 1.0 && boost > 0.0 && boost.is_finite() {
                    if let (Some(m), Some(s)) = (all_scaled(&new.must, boost), all_scaled(&new.should, boost)) {
                        (new.must, new.should, boost) = (m, s, 1.0);
                        new.changed = true;
                    }
                }
                Ok(new.changed.then_some(Q::Bool {
                    must: new.must,
                    filter: new.filter,
                    should: new.should,
                    must_not: new.must_not,
                    msm,
                    boost,
                }))
            }
            Q::DisMax { queries, tie, boost } => {
                let inner = match queries.as_slice() {
                    [one] => scaled(one, *boost),
                    _ if *tie == 1.0 => Some(Q::Bool {
                        must: vec![],
                        filter: vec![],
                        should: queries.clone(),
                        must_not: vec![],
                        msm: None,
                        boost: *boost,
                    }),
                    _ if *boost != 1.0 && *boost > 0.0 && boost.is_finite() => {
                        return Ok(all_scaled(queries, *boost).map(|queries| Q::DisMax {
                            queries,
                            tie: *tie,
                            boost: 1.0,
                        }))
                    }
                    _ => None,
                };
                match inner {
                    Some(q) => Ok(Some(self.score_form(&q)?.unwrap_or(q))),
                    None => Ok(None),
                }
            }
            // a word named twice is one clause with twice the boost
            Q::Match { .. } => {
                let Some((mut terms, min)) = self.match_clauses(q)? else {
                    return Ok(None);
                };
                // (the limit counts the words as written)
                crate::query::limits::check_clauses(terms.len())?;
                let n = terms.len() as i64;
                if min > n || (min > 1 && min < n) || !merge(&mut terms) {
                    return Ok(None);
                }
                let (must, should) = if min > 1 { (terms, vec![]) } else { (vec![], terms) };
                Ok(Some(Q::Bool {
                    must,
                    filter: vec![],
                    should,
                    must_not: vec![],
                    msm: None,
                    boost: 1.0,
                }))
            }
            _ => Ok(None),
        }
    }

    /// The words of a `cross_fields` `multi_match`, each a query of its own (a blended `dis_max` over the fields)
    /// that Lucene pulls up into the query around it.
    fn cross_parts(&self, q: &Q) -> EsResult<Option<Parts>> {
        let Q::MultiMatch {
            fields,
            query,
            and,
            fuzz,
            boost,
            more,
            ..
        } = q
        else {
            return Ok(None);
        };
        if !matches!(fuzz, Fuzz::None) {
            return Ok(None);
        }
        if self.cross_groups(q)?.is_some() {
            return Ok(None);
        }
        let texts = self.multi_match_texts(fields);
        let Some(f) = texts.first().and_then(|(f, _)| self.mapping.get(f)) else {
            return Ok(None);
        };
        let an = self.search_analyzer(f, more.analyzer.as_deref())?;
        let words = an.terms(query);
        let n = words.len();
        crate::query::limits::check_clauses(n)?;
        // (a word must stay itself when analyzed again)
        if n < 2 || *boost != 1.0 || words.iter().any(|w| an.terms(w) != std::slice::from_ref(w)) {
            return Ok(None);
        }
        let min = crate::query::words_least(more.msm.as_ref(), *and, n)?;
        let one = |w: &String| match q {
            Q::MultiMatch {
                fields,
                typ,
                fuzz,
                prefix_length,
                tie,
                boost,
                more,
                ..
            } => Q::MultiMatch {
                fields: fields.clone(),
                query: w.clone(),
                typ: typ.clone(),
                and: false,
                fuzz: fuzz.clone(),
                prefix_length: *prefix_length,
                tie: *tie,
                boost: *boost,
                more: Arc::new(crate::query::MultiMatchMore {
                    msm: None,
                    ..(**more).clone()
                }),
            },
            _ => unreachable!(),
        };
        let v: Vec<Q> = words.iter().map(one).collect();
        Ok(if min <= 1 {
            Some(Parts::Any(v))
        } else if min == n as i64 {
            Some(Parts::All(v, vec![], vec![]))
        } else {
            None
        })
    }

    /// Puts the clauses of nested queries in the place of these.
    fn pull_up(&self, form: &mut Form) -> EsResult<()> {
        for c in std::mem::take(&mut form.must) {
            match self.parts(&c)? {
                Some(Parts::All(m, f, n)) => {
                    form.must.extend(m);
                    form.filter.extend(f);
                    form.must_not.extend(n);
                    form.changed = true;
                }
                _ => form.must.push(c),
            }
            form.check()?;
        }
        if form.min > 1 {
            return Ok(());
        }
        for c in std::mem::take(&mut form.should) {
            match self.parts(&c)? {
                Some(Parts::Any(v)) => {
                    form.should.extend(v);
                    form.changed = true;
                }
                _ => form.should.push(c),
            }
            form.check()?;
        }
        Ok(())
    }

    /// An optional clause that is also a filter is a required one, which changes what its score is added to.
    fn demanded(&self, form: &mut Form) -> EsResult<()> {
        if form.filter.is_empty() {
            return Ok(());
        }
        if form.should.is_empty() && form.must.len() != 1 {
            return Ok(());
        }
        let mut filters = Vec::new();
        for f in &form.filter {
            self.filter_parts(f, &mut filters)?;
            crate::query::limits::check_clauses(filters.len())?;
        }
        // (few are compared as they are, many are looked up: not each clause with each filter)
        const FEW: usize = 8;
        let mut known: HashMap<u64, Vec<&Q>> = HashMap::new();
        if filters.len() > FEW {
            for f in &filters {
                known.entry(print_of(f)).or_default().push(f);
            }
        }
        let is = |f: &Q, c: &Q| same(f, c).is_some_and(|(_, boost)| boost == 1.0);
        let is_filter = |c: &Q| match filters.len() > FEW {
            true => known.get(&print_of(c)).is_some_and(|fs| fs.iter().any(|f| is(f, c))),
            false => filters.iter().any(|f| is(f, c)),
        };
        // any of several words, with nothing else to score, are optional clauses beside the filter
        if let ([one], true) = (form.must.as_slice(), form.should.is_empty()) {
            if let Some(Parts::Any(v)) = self.parts(one)? {
                if v.len() > 1 && v.iter().any(is_filter) {
                    (form.must, form.should, form.min, form.changed) = (vec![], v, 1, true);
                }
            }
        }
        if !form.should.iter().any(is_filter) {
            return Ok(());
        }
        for c in std::mem::take(&mut form.should) {
            if is_filter(&c) {
                form.must.push(c);
                form.min = (form.min - 1).max(0);
            } else {
                form.should.push(c);
            }
        }
        form.changed = true;
        Ok(())
    }

    /// The clauses that a filter demands, itself included, without boosts.
    fn filter_parts(&self, q: &Q, out: &mut Vec<Q>) -> EsResult<()> {
        crate::query::limits::check_clauses(out.len())?;
        let q = unboosted(&only(q));
        match &q {
            Q::ConstantScore { filter, .. } => return self.filter_parts(filter, out),
            Q::Bool {
                must,
                filter,
                should,
                msm,
                ..
            } if !(must.is_empty() && filter.is_empty()) => {
                if least(msm.as_ref(), should.len(), true)? == 0 {
                    for c in must.iter().chain(filter) {
                        self.filter_parts(c, out)?;
                    }
                    return Ok(());
                }
            }
            Q::Match { .. } => match self.parts(&q)? {
                Some(Parts::Any(mut v)) if v.len() == 1 => out.append(&mut v),
                Some(Parts::All(v, ..)) => out.extend(v),
                _ => {}
            },
            _ => {}
        }
        out.push(q);
        Ok(())
    }

    /// The clauses a nested query is made of when Lucene pulls them up into the query around it: those of a `bool`
    /// without a boost that has only optional, or only required ones.
    ///
    /// Each level of nested queries asks for the parts of the level below several times, so those of queries
    /// around other compound queries are kept until the outermost call is done.
    fn parts(&self, q: &Q) -> EsResult<Option<Parts>> {
        if !holds_compound(q) {
            return self.parts_of(q);
        }
        let _known = Known::enter();
        let key = format!("{q:?}");
        if let Some(p) = KNOWN.with(|k| k.borrow().1.get(&key).cloned()) {
            return Ok(p);
        }
        let p = self.parts_of(q)?;
        KNOWN.with(|k| k.borrow_mut().1.insert(key, p.clone()));
        Ok(p)
    }

    fn parts_of(&self, q: &Q) -> EsResult<Option<Parts>> {
        if let Some(g) = self.graph_query(q)? {
            // (the clauses in `g` have the boost of the query; a query of several clauses with one stays together)
            let boosted = matches!(q, Q::Match { boost, .. }
                | Q::BoolPrefix { boost, .. }
                | Q::MatchPhrase { boost, .. }
                | Q::MatchPhrasePrefix { boost, .. } if *boost != 1.0);
            if boosted && matches!(g, Q::Bool { .. } | Q::Match { .. }) {
                return Ok(None);
            }
            return Ok(Some(self.parts(&g)?.unwrap_or_else(|| Parts::Any(vec![g]))));
        }
        Ok(match q {
            Q::Named { query, .. } => self.parts(query)?,
            Q::Tolerant {
                query,
                lenient,
                zero_terms_all,
            } => {
                if *zero_terms_all && self.analyzes_to_nothing(query)? {
                    return Ok(None);
                }
                // (a clause on a text field has no value that the field cannot hold)
                let keep = |c: Q| -> Q {
                    let text = |f: &str| {
                        let f = self.mapping.get(f).filter(|f| f.ty.is_text());
                        f.is_some_and(|f| !crate::ip::disabled(f, "index"))
                    };
                    if !*lenient || c.searched_field().is_some_and(text) {
                        return c;
                    }
                    Q::Tolerant {
                        query: Box::new(c),
                        lenient: true,
                        zero_terms_all: false,
                    }
                };
                match self.parts(query)? {
                    Some(Parts::Any(v)) => Some(Parts::Any(v.into_iter().map(keep).collect())),
                    Some(Parts::All(v, f, n)) if f.is_empty() && n.is_empty() => {
                        Some(Parts::All(v.into_iter().map(keep).collect(), f, n))
                    }
                    _ => None,
                }
            }
            Q::QueryString { ast, opts } => {
                let q = self.query_string(ast, opts)?;
                Some(self.parts(&q)?.unwrap_or_else(|| Parts::Any(vec![(*q).clone()])))
            }
            Q::MultiMatch { typ, .. } if typ == "cross_fields" => self.cross_parts(q)?,
            Q::MultiMatch { .. } => match self.multi_match_expand(q) {
                Some(x) => Some(self.parts(&x)?.unwrap_or_else(|| Parts::Any(vec![x]))),
                None => None,
            },
            Q::Bool { .. } | Q::DisMax { .. } => {
                let form = self.score_form(q)?;
                match form.as_ref().unwrap_or(q) {
                    Q::Bool {
                        must,
                        filter,
                        should,
                        must_not,
                        msm,
                        boost,
                    } if !boosted(q) && *boost == 1.0 => {
                        // (more clauses than there are: nothing is found, which is no part)
                        let required = !must.is_empty() || !filter.is_empty();
                        if least(msm.as_ref(), should.len(), required)? > should.len() as i64 {
                            return Ok(None);
                        }
                        let bare = filter.is_empty() && must_not.is_empty();
                        if must.is_empty() && bare && !should.is_empty() {
                            match should.as_slice() {
                                [one] => Some(self.parts(one)?.unwrap_or_else(|| Parts::Any(vec![one.clone()]))),
                                _ if least(msm.as_ref(), should.len(), false)? > 1 => None,
                                _ => Some(Parts::Any(should.clone())),
                            }
                        } else if let ([one], true, true) = (must.as_slice(), bare, should.is_empty()) {
                            Some(self.parts(one)?.unwrap_or_else(|| Parts::Any(vec![one.clone()])))
                        } else if should.is_empty() && !must.is_empty() {
                            Some(Parts::All(must.clone(), filter.clone(), must_not.clone()))
                        } else {
                            None
                        }
                    }
                    Q::Bool { .. } | Q::DisMax { .. } => None,
                    one => Some(self.parts(one)?.unwrap_or_else(|| Parts::Any(vec![one.clone()]))),
                }
            }
            Q::Match { boost, .. } => match self.match_clauses(q)?.map(checked).transpose()? {
                Some((terms, _)) if terms.len() > 1 && *boost != 1.0 => None,
                // (more words than there are: nothing is found, which is no part)
                Some((terms, min)) if min > terms.len() as i64 => None,
                Some((terms, min)) if min <= 1 || terms.len() == 1 => Some(Parts::Any(terms)),
                Some((terms, min)) if min == terms.len() as i64 => Some(Parts::All(terms, vec![], vec![])),
                _ => None,
            },
            Q::BoolPrefix {
                field,
                query,
                boost,
                more,
            } => {
                let Some(f) = self.mapping.get(field).filter(|f| f.ty.is_text()) else {
                    return Ok(None);
                };
                let an = self.search_analyzer(f, more.analyzer.as_deref())?;
                let mut terms =
                    crate::text::shingle_for(if f.shingle == 255 { 0 } else { f.shingle }, an.analyze(query));
                let n = terms.len();
                crate::query::limits::check_clauses(n)?;
                let Some(last) = terms.pop() else { return Ok(None) };
                if n > 1 && *boost != 1.0 {
                    return Ok(None);
                }
                let mut v: Vec<Q> = terms
                    .into_iter()
                    .map(|t| Q::Term {
                        field: field.clone(),
                        value: J::String(t.term),
                        boost: *boost,
                    })
                    .collect();
                v.push(self.last_prefix(f, &last.term, *boost));
                match more.min(n)? {
                    _ if n == 1 => Some(Parts::Any(v)),
                    m if m <= 1 => Some(Parts::Any(v)),
                    m if m == n as i64 => Some(Parts::All(v, vec![], vec![])),
                    _ => None,
                }
            }
            _ => None,
        })
    }

    /// The words of a `match` as clauses, and how many of them must match; `None` when it is not made of single
    /// words of a text field.
    fn match_clauses(&self, q: &Q) -> EsResult<Option<(Vec<Q>, i64)>> {
        let Q::Match {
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
        } = q
        else {
            return Ok(None);
        };
        let Some(f) = self.mapping.get(field).filter(|f| f.ty.is_text()) else {
            return Ok(None);
        };
        let an = self.search_analyzer(f, analyzer.as_deref())?;
        let graph = self.query_graph(f.shingle, &an, query);
        let n = graph.len();
        if n == 0 || graph.iter().any(|a| a.len() != 1 || a[0].len() != 1) {
            return Ok(None);
        }
        let min = crate::query::words_least(msm.as_ref(), *and, n)?;
        let exact = matches!(fuzz, Fuzz::None | Fuzz::Fixed(0));
        let terms = graph
            .into_iter()
            .map(|mut a| a.remove(0).remove(0))
            .map(|t| match exact {
                true => Q::Term {
                    field: field.clone(),
                    value: J::String(t),
                    boost: *boost,
                },
                false => Q::Fuzzy {
                    field: field.clone(),
                    value: t,
                    fuzz: fuzz.clone(),
                    prefix_length: *prefix_length,
                    max_expansions: *max_expansions,
                    transpositions: *transpositions,
                    boost: *boost,
                },
            })
            .collect();
        Ok(Some((terms, min)))
    }

    /// The last word of a `match_bool_prefix`: a prefix, on a `search_as_you_type` field a term of its prefixes.
    pub(crate) fn last_prefix(&self, f: &crate::mapping::FieldDef, prefix: &str, boost: f32) -> Q {
        let field = format!("{}._index_prefix", f.source_path);
        if matches!(f.ty, crate::mapping::FType::SearchAsYouType { .. }) && self.mapping.get(&field).is_some() {
            return Q::ConstantScore {
                filter: Box::new(Q::Term {
                    field,
                    value: J::String(prefix.to_string()),
                    boost: 1.0,
                }),
                boost,
            };
        }
        Q::Prefix {
            field: f.path.clone(),
            value: prefix.to_string(),
            boost,
        }
    }
}

struct Form {
    must: Vec<Q>,
    filter: Vec<Q>,
    should: Vec<Q>,
    must_not: Vec<Q>,
    /// how many of `should` must match
    min: i64,
    changed: bool,
}

impl Form {
    /// One query has no more clauses than Lucene takes, those pulled up included.
    fn check(&self) -> EsResult<()> {
        let n = self.must.len() + self.filter.len() + self.should.len() + self.must_not.len();
        crate::query::limits::check_clauses(n)
    }

    fn merge(&mut self) {
        self.changed |= merge(&mut self.must);
        self.changed |= self.min <= 1 && merge(&mut self.should);
    }
}

/// Whether the compound query has a boost of its own (its clauses stay together).
fn boosted(q: &Q) -> bool {
    matches!(q, Q::Bool { boost, .. } | Q::DisMax { boost, .. } if *boost != 1.0)
}

/// What a `match_bool_prefix` says beside its text.
#[derive(Clone, Debug, Default)]
pub struct PrefixMore {
    pub analyzer: Option<String>,
    pub and: bool,
    pub msm: Option<J>,
    /// how far the words before the last may be from what is written, and the other options of that
    pub fuzz: crate::query::Fuzz,
    pub prefix_length: usize,
    pub max_expansions: usize,
    pub transpositions: bool,
}

impl PrefixMore {
    pub(crate) fn is_fuzzy(&self) -> bool {
        !matches!(self.fuzz, crate::query::Fuzz::None | crate::query::Fuzz::Fixed(0))
    }

    /// How many of `n` words must match.
    pub fn min(&self, n: usize) -> EsResult<i64> {
        crate::query::words_least(self.msm.as_ref(), self.and, n)
    }
    pub fn none() -> Arc<PrefixMore> {
        Arc::new(PrefixMore::default())
    }
}

/// The score of a document of a `bool`: the sum of its required clauses and that of its optional ones.
#[inline]
pub fn both(must: f64, should: f64) -> f32 {
    must as f32 + should as f32
}

/// The score of a document of a `dis_max`: the best clause and a part of the others.
#[inline]
pub fn best(scores: impl Iterator<Item = f32>, tie: f32) -> f32 {
    let (mut max, mut others) = (0f32, 0f64);
    for s in scores {
        if s >= max {
            others += max as f64;
            max = s;
        } else {
            others += s as f64;
        }
    }
    (max as f64 + others * tie as f64) as f32
}
