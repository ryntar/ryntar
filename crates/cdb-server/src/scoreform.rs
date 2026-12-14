//! The form of a compound query that gives its scores: what Lucene's rewriting (`BooleanQuery`,
//! `DisjunctionMaxQuery`, `BoostQuery`) makes of nested clauses before it scores them.
//!
//! The documents stay the same. The scores differ in their last digits: every `bool` adds up its clauses in double
//! precision and rounds the sum, so clauses pulled up into the outer query are rounded once; clauses named twice
//! become one with the sum of the boosts; and the boost of a compound query multiplies the boosts of its clauses,
//! not its score.
use crate::error::EsResult;
use crate::query::{parse_msm, Fuzz, ShardCtx, Q};
use serde_json::{json, Value as J};
use std::sync::Arc;

/// `q` with its boost multiplied by `by`; `None` for a kind that keeps no boost of its own.
fn scaled(q: &Q, by: f32) -> Option<Q> {
    let mut q = q.clone();
    match &mut q {
        Q::MatchNone => {}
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
        | Q::GeoDistance { boost, .. } => *boost *= by,
        Q::Named { query, .. }
        | Q::Tolerant {
            query,
            zero_terms_all: false,
            ..
        } => **query = scaled(query, by)?,
        _ => return None,
    }
    Some(q)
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
        (Q::ConstantScore { filter, boost }, Q::ConstantScore { filter: f, boost: b }) => {
            same(filter, f).map(|_| (*boost, *b))
        }
        _ => None,
    }
}

/// Clauses named several times become one with the sum of the boosts; whether there were any.
fn merge(clauses: &mut Vec<Q>) -> bool {
    let mut sums: Vec<(usize, f64)> = Vec::new();
    let mut merged = false;
    let mut i = 0;
    while i < clauses.len() {
        let twin = (0..i).find_map(|k| same(&clauses[k], &clauses[i]).map(|(_, b)| (k, b)));
        let Some((k, b)) = twin else {
            i += 1;
            continue;
        };
        clauses.remove(i);
        merged = true;
        match sums.iter_mut().find(|(at, _)| *at == k) {
            Some((_, sum)) => *sum += b as f64,
            None => {
                let first = same(&clauses[k], &clauses[k]).map_or(1.0, |(b, _)| b);
                sums.push((k, first as f64 + b as f64));
            }
        }
    }
    for (k, sum) in sums {
        if let Q::Term { boost, .. }
        | Q::Prefix { boost, .. }
        | Q::Synonyms { boost, .. }
        | Q::MultiPhrase { boost, .. }
        | Q::MatchPhrase { boost, .. }
        | Q::ConstantScore { boost, .. } = &mut clauses[k]
        {
            *boost = sum as f32;
        }
    }
    merged
}

/// What a clause is made of.
enum Parts {
    /// any of these (at least one)
    Any(Vec<Q>),
    /// all of these, and the filters and exclusions beside them
    All(Vec<Q>, Vec<Q>, Vec<Q>),
}

/// The optional clauses that must match, of `n`.
fn least(msm: Option<&J>, n: usize, required: bool) -> EsResult<i64> {
    let n = n as i64;
    Ok(match msm {
        Some(v) if !required => parse_msm(v, n)?.max(1.min(n)),
        Some(v) => parse_msm(v, n)?.max(0),
        None if !required => 1.min(n),
        None => 0,
    })
}

impl ShardCtx<'_> {
    /// The query that scores as Lucene would score `q`, when it is another one than `q` itself.
    pub(crate) fn score_form(&self, q: &Q) -> EsResult<Option<Q>> {
        match q {
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                msm,
                boost,
            } => {
                let mut new = Form {
                    must: Vec::new(),
                    filter: filter.clone(),
                    should: Vec::new(),
                    must_not: must_not.clone(),
                    changed: false,
                };
                for c in must {
                    match self.parts(c)? {
                        Some(Parts::All(m, f, n)) => {
                            new.must.extend(m);
                            new.filter.extend(f);
                            new.must_not.extend(n);
                            new.changed = true;
                        }
                        _ => new.must.push(c.clone()),
                    }
                }
                let required = !must.is_empty() || !filter.is_empty();
                let min = least(msm.as_ref(), should.len(), required)?;
                for c in should {
                    match self.parts(c)? {
                        Some(Parts::Any(v)) if min <= 1 => {
                            new.should.extend(v);
                            new.changed = true;
                        }
                        _ => new.should.push(c.clone()),
                    }
                }
                new.changed |= merge(&mut new.must);
                new.changed |= min <= 1 && merge(&mut new.should);
                let mut msm = msm.clone();
                if new.changed {
                    msm = msm.map(|_| json!(min));
                }
                if min > 0 && !new.must.is_empty() && new.should.len() as i64 == min {
                    new.must.append(&mut new.should);
                    msm = None;
                    new.changed = true;
                }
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
            _ => Ok(None),
        }
    }

    /// The clauses a nested query is made of when Lucene pulls them up into the query around it: those of a `bool`
    /// without a boost that has only optional, or only required ones.
    fn parts(&self, q: &Q) -> EsResult<Option<Parts>> {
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
                    let text = |f: &str| self.mapping.get(f).is_some_and(|f| f.ty.is_text());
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
                        let bare = filter.is_empty() && must_not.is_empty();
                        if must.is_empty() && bare && !should.is_empty() {
                            (least(msm.as_ref(), should.len(), false)? <= 1).then(|| Parts::Any(should.clone()))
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
            Q::Match {
                field,
                query,
                and,
                fuzz,
                prefix_length,
                max_expansions,
                msm,
                boost,
                analyzer,
                ..
            } => {
                let Some(f) = self.mapping.get(field).filter(|f| f.ty.is_text()) else {
                    return Ok(None);
                };
                let an = self.search_analyzer(f, analyzer.as_deref())?;
                let graph = self.query_graph(&an, query);
                let n = graph.len();
                if n == 0 || (n > 1 && *boost != 1.0) || graph.iter().any(|a| a.len() != 1 || a[0].len() != 1) {
                    return Ok(None);
                }
                let min = if *and { n as i64 } else { least(msm.as_ref(), n, false)? };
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
                            transpositions: true,
                            boost: *boost,
                        },
                    })
                    .collect();
                if n == 1 || min <= 1 {
                    Some(Parts::Any(terms))
                } else if min >= n as i64 {
                    Some(Parts::All(terms, vec![], vec![]))
                } else {
                    None
                }
            }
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
                    m if m >= n as i64 => Some(Parts::All(v, vec![], vec![])),
                    _ => None,
                }
            }
            _ => None,
        })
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
    changed: bool,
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
}

impl PrefixMore {
    /// How many of `n` words must match.
    pub fn min(&self, n: usize) -> EsResult<i64> {
        if self.and {
            return Ok(n as i64);
        }
        least(self.msm.as_ref(), n, false)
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
