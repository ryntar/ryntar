//! Positional queries: the `span_*` family and `intervals`. Both describe where in a field terms must stand
//! relative to each other; both are evaluated here over the positions kept in the postings.
use crate::error::{EsError, EsResult};
use crate::index::SegState;
use crate::multiterm::TermMatcher;
use crate::query::{Res, ShardCtx};
use crate::text::{idf, Postings, TextField};
use roaring::RoaringBitmap;
use serde_json::{Map, Value as J};
use std::sync::Arc;

/// No limit on the distance between the parts (`max_gaps: -1`).
pub const UNBOUNDED: u32 = u32::MAX;

#[derive(Debug)]
pub enum SpanQ {
    /// one exact term of the field
    Term {
        term: String,
    },
    /// every term of the field a pattern matches (`span_multi`, intervals `prefix` / `wildcard` / `regexp`)
    Multi {
        matcher: Arc<TermMatcher>,
    },
    /// text analyzed with the field's search analyzer (intervals `match`): its terms as a `Near`
    Text {
        text: String,
        analyzer: Option<String>,
        slop: u32,
        in_order: bool,
    },
    Near {
        clauses: Vec<SpanQ>,
        slop: u32,
        in_order: bool,
    },
    Or(Vec<SpanQ>),
    /// clauses right after each other, each with the number of positions to leave out before it
    Adjacent(Vec<(u32, SpanQ)>),
    /// spans of `include` that no span of `exclude` overlaps, widened by `pre` / `post` positions
    Not {
        include: Box<SpanQ>,
        exclude: Box<SpanQ>,
        pre: u32,
        post: u32,
    },
    /// spans that end no later than position `end`
    First {
        inner: Box<SpanQ>,
        end: u32,
    },
    /// spans of `a` that stand in a relation to some (or, negated, to no) span of `b`
    Filter {
        a: Box<SpanQ>,
        b: Box<SpanQ>,
        rel: Rel,
        negate: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Rel {
    /// `a` contains `b`
    Containing,
    /// `a` lies within `b`
    ContainedBy,
    Overlapping,
    /// `a` ends before `b` starts
    Before,
    /// `a` starts after `b` ends
    After,
}

/// A positional query on one field.
#[derive(Debug)]
pub struct Positional {
    pub field: String,
    pub query: SpanQ,
    /// `intervals` scores by saturation of the interval frequency; spans score as a sloppy phrase
    pub interval_scoring: bool,
}

fn bad(reason: impl Into<String>) -> EsError {
    EsError::parsing(reason)
}

fn obj<'a>(v: &'a J, name: &str) -> EsResult<&'a Map<String, J>> {
    v.as_object()
        .ok_or_else(|| bad(format!("[{name}] query malformed, no start_object after query name")))
}

/// Checks that the fields of all clauses agree and returns the field.
fn same_field(name: &str, fields: impl IntoIterator<Item = String>) -> EsResult<String> {
    let mut it = fields.into_iter();
    let first = it
        .next()
        .ok_or_else(|| bad(format!("[{name}] must include [clauses]")))?;
    for f in it {
        if f != first {
            return Err(EsError::illegal(format!(
                "[{name}] clauses must have same field: found [{first}] and [{f}]"
            )));
        }
    }
    Ok(first)
}

/// A `span_*` query: `(field, query)`.
pub fn parse_span(name: &str, body: &J) -> EsResult<(String, SpanQ)> {
    let one = |v: &J| -> EsResult<(String, SpanQ)> {
        let o = obj(v, "span")?;
        let (k, b) = o
            .iter()
            .next()
            .filter(|_| o.len() == 1)
            .ok_or_else(|| bad("a span clause must hold exactly one span query"))?;
        if !k.starts_with("span_") && k != "field_masking_span" {
            return Err(bad(format!(
                "[{k}] is not a span query: span clauses must be span queries"
            )));
        }
        parse_span(k, b)
    };
    let list = |v: Option<&J>, what: &str| -> EsResult<Vec<(String, SpanQ)>> {
        v.and_then(|x| x.as_array())
            .filter(|a| !a.is_empty())
            .ok_or_else(|| bad(format!("[{name}] must include [{what}]")))?
            .iter()
            .map(one)
            .collect()
    };
    let part = |key: &str| -> EsResult<(String, SpanQ)> {
        one(body
            .get(key)
            .ok_or_else(|| bad(format!("[{name}] must include [{key}]")))?)
    };
    let num = |key: &str, default: u32| body.get(key).and_then(|x| x.as_u64()).map_or(default, |x| x as u32);
    match name {
        "span_term" => {
            let o = obj(body, name)?;
            let (field, v) = o
                .iter()
                .find(|(k, _)| !matches!(k.as_str(), "boost" | "_name"))
                .ok_or_else(|| bad("[span_term] requires a field"))?;
            let term = match v {
                J::Object(m) => m.get("value").or(m.get("term")).cloned().unwrap_or(J::Null),
                other => other.clone(),
            };
            let term = match term {
                J::String(s) => s,
                J::Null => return Err(bad("[span_term] requires a value")),
                other => other.to_string(),
            };
            Ok((field.clone(), SpanQ::Term { term }))
        }
        "span_near" => {
            let parts = list(body.get("clauses"), "clauses")?;
            let field = same_field(name, parts.iter().map(|p| p.0.clone()))?;
            Ok((
                field,
                SpanQ::Near {
                    clauses: parts.into_iter().map(|p| p.1).collect(),
                    slop: num("slop", 0),
                    in_order: body.get("in_order").and_then(|x| x.as_bool()).unwrap_or(true),
                },
            ))
        }
        "span_or" => {
            let parts = list(body.get("clauses"), "clauses")?;
            let field = same_field(name, parts.iter().map(|p| p.0.clone()))?;
            Ok((field, SpanQ::Or(parts.into_iter().map(|p| p.1).collect())))
        }
        "span_not" => {
            let (inc, exc) = (part("include")?, part("exclude")?);
            let field = same_field(name, [inc.0, exc.0])?;
            let dist = body.get("dist").and_then(|x| x.as_u64()).map(|x| x as u32);
            Ok((
                field,
                SpanQ::Not {
                    include: Box::new(inc.1),
                    exclude: Box::new(exc.1),
                    pre: dist.unwrap_or(num("pre", 0)),
                    post: dist.unwrap_or(num("post", 0)),
                },
            ))
        }
        "span_first" => {
            let (field, inner) = part("match")?;
            let end = body
                .get("end")
                .and_then(|x| x.as_u64())
                .ok_or_else(|| bad("[span_first] must include [end]"))? as u32;
            Ok((
                field,
                SpanQ::First {
                    inner: Box::new(inner),
                    end,
                },
            ))
        }
        "span_containing" | "span_within" => {
            let (big, little) = (part("big")?, part("little")?);
            let field = same_field(name, [big.0, little.0])?;
            let (a, b, rel) = if name == "span_containing" {
                (big.1, little.1, Rel::Containing)
            } else {
                (little.1, big.1, Rel::ContainedBy)
            };
            Ok((
                field,
                SpanQ::Filter {
                    a: Box::new(a),
                    b: Box::new(b),
                    rel,
                    negate: false,
                },
            ))
        }
        "span_multi" => {
            let m = obj(
                body.get("match")
                    .ok_or_else(|| bad("[span_multi] must have [match] multi term query clause"))?,
                name,
            )?;
            let (kind, spec) = m.iter().next().ok_or_else(|| bad("[span_multi] [match] is empty"))?;
            let (field, p) = obj(spec, kind)?
                .iter()
                .find(|(k, _)| !matches!(k.as_str(), "boost" | "_name"))
                .ok_or_else(|| bad(format!("[{kind}] requires a field")))?;
            let text = |keys: &[&str]| -> EsResult<String> {
                match p {
                    J::String(s) => Ok(s.clone()),
                    J::Object(o) => keys
                        .iter()
                        .find_map(|k| o.get(*k).and_then(|x| x.as_str()))
                        .map(String::from)
                        .ok_or_else(|| bad(format!("[{kind}] requires a value"))),
                    _ => Err(bad(format!("[{kind}] malformed"))),
                }
            };
            let ci = p.get("case_insensitive").and_then(|x| x.as_bool()).unwrap_or(false);
            let matcher = match kind.as_str() {
                "prefix" => TermMatcher::prefix(&text(&["value", "prefix"])?, ci),
                "wildcard" => TermMatcher::wildcard(&text(&["value", "wildcard"])?, ci),
                "regexp" => TermMatcher::regexp(&text(&["value"])?, ci)?,
                other => {
                    return Err(EsError::unsupported(format!(
                        "[span_multi] over a [{other}] query (prefix, wildcard and regexp are supported)"
                    )))
                }
            };
            Ok((
                field.clone(),
                SpanQ::Multi {
                    matcher: Arc::new(matcher),
                },
            ))
        }
        "field_masking_span" => Err(EsError::unsupported("query [field_masking_span]")),
        other => Err(bad(format!("unknown span query [{other}]"))),
    }
}

/// One `intervals` rule (`match`, `prefix`, `wildcard`, `regexp`, `all_of`, `any_of`), with its `filter`.
fn parse_rule(rule: &J) -> EsResult<SpanQ> {
    let o = obj(rule, "intervals")?;
    let (kind, p) = o.iter().next().filter(|_| o.len() == 1).ok_or_else(|| {
        bad("an intervals rule must hold exactly one of [match, prefix, wildcard, regexp, fuzzy, all_of, any_of]")
    })?;
    let text = |key: &str| -> EsResult<String> {
        p.get(key)
            .and_then(|x| x.as_str())
            .map(String::from)
            .ok_or_else(|| bad(format!("[intervals] [{kind}] requires [{key}]")))
    };
    if p.get("use_field").is_some() {
        return Err(EsError::unsupported("intervals [use_field]"));
    }
    // max_gaps: -1 (the default) — any distance
    let gaps = match p.get("max_gaps").and_then(|x| x.as_i64()) {
        None | Some(-1) => UNBOUNDED,
        Some(n) if n >= 0 => n as u32,
        Some(n) => {
            return Err(EsError::illegal(format!(
                "[max_gaps] must be -1 or a positive number, got [{n}]"
            )))
        }
    };
    let in_order = p.get("ordered").and_then(|x| x.as_bool()).unwrap_or(false);
    let base = match kind.as_str() {
        "match" => SpanQ::Text {
            text: text("query")?,
            analyzer: p.get("analyzer").and_then(|x| x.as_str()).map(String::from),
            slop: gaps,
            in_order,
        },
        "prefix" => SpanQ::Multi {
            matcher: Arc::new(TermMatcher::prefix(&text("prefix")?, false)),
        },
        "wildcard" => SpanQ::Multi {
            matcher: Arc::new(TermMatcher::wildcard(&text("pattern")?, false)),
        },
        "regexp" => SpanQ::Multi {
            matcher: Arc::new(TermMatcher::regexp(&text("pattern")?, false)?),
        },
        "all_of" | "any_of" => {
            let parts: Vec<SpanQ> = p
                .get("intervals")
                .and_then(|x| x.as_array())
                .filter(|a| !a.is_empty())
                .ok_or_else(|| bad(format!("[intervals] [{kind}] requires [intervals]")))?
                .iter()
                .map(parse_rule)
                .collect::<EsResult<_>>()?;
            if kind == "any_of" {
                SpanQ::Or(parts)
            } else {
                SpanQ::Near {
                    clauses: parts,
                    slop: gaps,
                    in_order,
                }
            }
        }
        other => return Err(EsError::unsupported(format!("intervals rule [{other}]"))),
    };
    let Some(filter) = p.get("filter").filter(|f| !f.is_null()) else {
        return Ok(base);
    };
    let fo = obj(filter, "intervals filter")?;
    let (fk, fv) = fo
        .iter()
        .next()
        .filter(|_| fo.len() == 1)
        .ok_or_else(|| bad("an intervals [filter] must hold exactly one relation"))?;
    let (rel, negate) = match fk.as_str() {
        "containing" => (Rel::Containing, false),
        "not_containing" => (Rel::Containing, true),
        "contained_by" => (Rel::ContainedBy, false),
        "not_contained_by" => (Rel::ContainedBy, true),
        "overlapping" => (Rel::Overlapping, false),
        "not_overlapping" => (Rel::Overlapping, true),
        "before" => (Rel::Before, false),
        "after" => (Rel::After, false),
        other => return Err(EsError::unsupported(format!("intervals filter [{other}]"))),
    };
    Ok(SpanQ::Filter {
        a: Box::new(base),
        b: Box::new(parse_rule(fv)?),
        rel,
        negate,
    })
}

/// `{"intervals": {"field": {rule}}}`.
pub fn parse_intervals(body: &J) -> EsResult<Positional> {
    let o = obj(body, "intervals")?;
    let (field, rule) = o
        .iter()
        .find(|(k, _)| !matches!(k.as_str(), "boost" | "_name"))
        .ok_or_else(|| bad("[intervals] requires a field"))?;
    let rule_obj = obj(rule, "intervals")?;
    // the rule object may carry its own boost next to the rule
    let mut only = Map::new();
    for (k, v) in rule_obj {
        if !matches!(k.as_str(), "boost" | "_name") {
            only.insert(k.clone(), v.clone());
        }
    }
    Ok(Positional {
        field: field.clone(),
        query: parse_rule(&J::Object(only))?,
        interval_scoring: true,
    })
}

// ---------------------------------------------------------------------------------------------------------
// evaluation

/// One occurrence: positions `[start, end)` and the positions inside it that no term covers.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Span {
    start: u32,
    end: u32,
    gaps: u32,
}

/// A query bound to the postings of one segment.
enum Node<'a> {
    /// the positions of any of these terms
    Terms(Vec<&'a Postings>),
    Adjacent(Vec<(u32, Node<'a>)>),
    Near {
        clauses: Vec<Node<'a>>,
        slop: u32,
        in_order: bool,
    },
    Or(Vec<Node<'a>>),
    Not {
        include: Box<Node<'a>>,
        exclude: Box<Node<'a>>,
        pre: u32,
        post: u32,
    },
    First(Box<Node<'a>>, u32),
    Filter {
        a: Box<Node<'a>>,
        b: Box<Node<'a>>,
        rel: Rel,
        negate: bool,
    },
    /// nothing can match (a term absent from the segment)
    Empty,
}

/// Binds a query to a segment. `terms` collects every term involved (for the idf of the query).
fn bind<'a>(
    q: &SpanQ,
    tf: &'a TextField,
    ctx: &ShardCtx<'_>,
    f: &crate::mapping::FieldDef,
    terms: &mut Vec<String>,
) -> EsResult<Node<'a>> {
    Ok(match q {
        SpanQ::Term { term } => {
            terms.push(term.clone());
            match tf.term(term) {
                Some(p) => Node::Terms(vec![p]),
                None => Node::Empty,
            }
        }
        SpanQ::Multi { matcher } => {
            let mut lists = Vec::new();
            let terms = tf.terms()?;
            for i in terms.matching(matcher) {
                crate::query::limits::check_clauses(lists.len() + 1)?;
                lists.push(tf.try_posting(i as usize)?);
            }
            if lists.is_empty() {
                Node::Empty
            } else {
                Node::Terms(lists)
            }
        }
        SpanQ::Text { .. } => return Err(EsError::illegal("not a span query")),
        SpanQ::Near {
            clauses,
            slop,
            in_order,
        } => Node::Near {
            clauses: clauses
                .iter()
                .map(|c| bind(c, tf, ctx, f, terms))
                .collect::<EsResult<_>>()?,
            slop: *slop,
            in_order: *in_order,
        },
        SpanQ::Adjacent(clauses) => Node::Adjacent(
            clauses
                .iter()
                .map(|(gap, c)| Ok((*gap, bind(c, tf, ctx, f, terms)?)))
                .collect::<EsResult<_>>()?,
        ),
        SpanQ::Or(clauses) => Node::Or(
            clauses
                .iter()
                .map(|c| bind(c, tf, ctx, f, terms))
                .collect::<EsResult<_>>()?,
        ),
        SpanQ::Not {
            include,
            exclude,
            pre,
            post,
        } => {
            // the excluded terms do not take part in scoring
            let mut unused = Vec::new();
            Node::Not {
                include: Box::new(bind(include, tf, ctx, f, terms)?),
                exclude: Box::new(bind(exclude, tf, ctx, f, &mut unused)?),
                pre: *pre,
                post: *post,
            }
        }
        SpanQ::First { inner, end } => Node::First(Box::new(bind(inner, tf, ctx, f, terms)?), *end),
        SpanQ::Filter { a, b, rel, negate } => {
            let mut unused = Vec::new();
            Node::Filter {
                a: Box::new(bind(a, tf, ctx, f, terms)?),
                b: Box::new(bind(b, tf, ctx, f, if *negate { &mut unused } else { terms })?),
                rel: *rel,
                negate: *negate,
            }
        }
    })
}

pub(crate) fn postings_docs(p: &Postings) -> RoaringBitmap {
    RoaringBitmap::from_sorted_iter(p.docs.iter().copied()).unwrap_or_default()
}

impl Node<'_> {
    /// Documents that can have a span (a superset: positions are checked per document).
    fn candidates(&self) -> RoaringBitmap {
        match self {
            Node::Empty => RoaringBitmap::new(),
            Node::Terms(lists) => {
                let mut out = RoaringBitmap::new();
                for p in lists {
                    out |= postings_docs(p);
                }
                out
            }
            Node::Near { clauses, .. } => {
                let mut it = clauses.iter();
                let mut out = it.next().map(|c| c.candidates()).unwrap_or_default();
                for c in it {
                    if out.is_empty() {
                        break;
                    }
                    out &= c.candidates();
                }
                out
            }
            Node::Or(clauses) => {
                let mut out = RoaringBitmap::new();
                for c in clauses {
                    out |= c.candidates();
                }
                out
            }
            Node::Adjacent(clauses) => {
                let mut it = clauses.iter().map(|(_, c)| c.candidates());
                let first = it.next().unwrap_or_default();
                it.fold(first, |a, b| a & b)
            }
            Node::Not { include, .. } => include.candidates(),
            Node::First(inner, _) => inner.candidates(),
            Node::Filter { a, b, negate, .. } => {
                let mut out = a.candidates();
                if !*negate {
                    out &= b.candidates();
                }
                out
            }
        }
    }

    /// Spans of a document, ordered by start then end.
    fn spans(&self, doc: u32) -> Vec<Span> {
        match self {
            Node::Empty => Vec::new(),
            Node::Terms(lists) => {
                let mut out = Vec::new();
                for p in lists {
                    if let Ok(i) = p.docs.binary_search(&doc) {
                        let range = p.pos_start[i] as usize..p.pos_start[i + 1] as usize;
                        out.extend(p.positions[range].iter().map(|&pos| Span {
                            start: pos,
                            end: pos + 1,
                            gaps: 0,
                        }));
                    }
                }
                if lists.len() > 1 {
                    sort_spans(&mut out);
                }
                out
            }
            Node::Or(clauses) => {
                let mut out: Vec<Span> = clauses.iter().flat_map(|c| c.spans(doc)).collect();
                sort_spans(&mut out);
                out
            }
            Node::First(inner, end) => inner.spans(doc).into_iter().filter(|s| s.end <= *end).collect(),
            Node::Not {
                include,
                exclude,
                pre,
                post,
            } => {
                let ex = exclude.spans(doc);
                include
                    .spans(doc)
                    .into_iter()
                    .filter(|s| {
                        let (lo, hi) = (s.start.saturating_sub(*pre), s.end.saturating_add(*post));
                        !ex.iter().any(|e| e.start < hi && lo < e.end)
                    })
                    .collect()
            }
            Node::Filter { a, b, rel, negate } => {
                let other = b.spans(doc);
                a.spans(doc)
                    .into_iter()
                    .filter(|s| {
                        let related = other.iter().any(|o| match rel {
                            Rel::Containing => s.start <= o.start && o.end <= s.end,
                            Rel::ContainedBy => o.start <= s.start && s.end <= o.end,
                            Rel::Overlapping => s.start < o.end && o.start < s.end,
                            Rel::Before => s.end <= o.start,
                            Rel::After => s.start >= o.end,
                        });
                        related != *negate
                    })
                    .collect()
            }
            Node::Adjacent(clauses) => {
                let lists: Vec<(u32, Vec<Span>)> = clauses.iter().map(|(gap, c)| (*gap, c.spans(doc))).collect();
                adjacent(&lists)
            }
            Node::Near {
                clauses,
                slop,
                in_order,
            } => {
                let lists: Vec<Vec<Span>> = clauses.iter().map(|c| c.spans(doc)).collect();
                if lists.iter().any(|l| l.is_empty()) {
                    return Vec::new();
                }
                if *in_order {
                    near_ordered(&lists, *slop)
                } else {
                    near_unordered(&lists, *slop)
                }
            }
        }
    }
}

fn sort_spans(v: &mut [Span]) {
    v.sort_by_key(|s| (s.start, s.end));
}

/// Ordered proximity: for every span of the first clause, the closest following spans of the others, each
/// starting where the previous one ended or later.
fn near_ordered(lists: &[Vec<Span>], slop: u32) -> Vec<Span> {
    let mut out = Vec::new();
    for first in &lists[0] {
        let (mut end, mut gaps, mut ok) = (first.end, first.gaps, true);
        for l in &lists[1..] {
            let i = l.partition_point(|s| s.start < end);
            match l.get(i) {
                Some(s) => {
                    gaps = gaps.saturating_add(s.start - end).saturating_add(s.gaps);
                    end = s.end;
                }
                None => {
                    ok = false;
                    break;
                }
            }
        }
        if ok && gaps <= slop {
            out.push(Span {
                start: first.start,
                end,
                gaps,
            });
        }
    }
    out
}

/// Spans without anything between them but the gaps asked for, as Lucene's `NearSpansOrdered` finds them with a
/// slop of 0: every clause only moves forward, to the first span that starts where the one before ends or later.
fn adjacent(lists: &[(u32, Vec<Span>)]) -> Vec<Span> {
    let mut out = Vec::new();
    let Some(((gap, first), rest)) = lists.split_first() else {
        return out;
    };
    let mut at = vec![0usize; rest.len()];
    for s in first.iter().filter(|s| s.start >= *gap) {
        let (mut end, mut width) = (s.end, 0);
        for ((gap, l), i) in rest.iter().zip(at.iter_mut()) {
            while l.get(*i).is_some_and(|n| n.start < end + gap) {
                *i += 1;
            }
            let Some(n) = l.get(*i) else { return out };
            width += n.start - end - gap;
            end = n.end;
        }
        if width == 0 {
            out.push(Span {
                start: s.start - gap,
                end,
                gaps: 0,
            });
        }
    }
    out
}

/// Unordered proximity: windows that hold one span of every clause, found by always advancing the clause
/// whose span starts first.
fn near_unordered(lists: &[Vec<Span>], slop: u32) -> Vec<Span> {
    let mut at = vec![0usize; lists.len()];
    let mut out: Vec<Span> = Vec::new();
    loop {
        let (mut min_i, mut start, mut end, mut covered) = (0, u32::MAX, 0u32, 0u32);
        for (i, l) in lists.iter().enumerate() {
            let s = l[at[i]];
            if s.start < start {
                start = s.start;
                min_i = i;
            }
            end = end.max(s.end);
            covered = covered.saturating_add((s.end - s.start).saturating_sub(s.gaps));
        }
        let gaps = (end - start).saturating_sub(covered);
        if gaps <= slop {
            let span = Span { start, end, gaps };
            if out.last() != Some(&span) {
                out.push(span);
            }
        }
        at[min_i] += 1;
        if at[min_i] >= lists[min_i].len() {
            break;
        }
    }
    sort_spans(&mut out);
    out
}

/// Evaluates a positional query on a segment.
pub fn eval(ctx: &ShardCtx<'_>, q: &Positional, boost: f32, st: &SegState, need: bool) -> EsResult<Res> {
    let rows = st.seg.rows;
    let mut docs = RoaringBitmap::new();
    let mut scores = need.then(|| vec![0f32; rows as usize]);
    let Some(f) = ctx.mapping.get(&q.field) else {
        return Ok(Res { docs, scores });
    };
    if !f.ty.is_text() {
        return Err(EsError::illegal(format!(
            "Can only use positional queries (span, intervals) on text fields - not on [{}] which is of type [{}]",
            q.field,
            f.ty.name()
        )));
    }
    let tf = st.seg.text_field(f, &ctx.index.analyzers)?;
    if q.interval_scoring {
        let deletes = st.deletes.as_deref();
        crate::intervals::eval(&q.query, ctx, f, &tf, deletes, |doc, score| {
            docs.insert(doc);
            if let Some(s) = scores.as_mut() {
                s[doc as usize] = boost * score;
            }
        })?;
        return Ok(Res { docs, scores });
    }
    let mut terms = Vec::new();
    let node = bind(&q.query, &tf, ctx, f, &mut terms)?;
    let mut candidates = node.candidates();
    if let Some(d) = &st.deletes {
        candidates -= &**d;
    }
    let sim = if need {
        let (dc, ttf) = ctx.field_stats(f)?;
        terms.sort();
        terms.dedup();
        let mut sum_idf = 0f64;
        for t in &terms {
            // (a term no document holds weighs nothing: other clauses matched)
            let df = ctx.doc_freq(f, t)?;
            if df > 0 {
                sum_idf += idf(df, dc) as f64;
            }
        }
        Some(ctx.bm25(boost, sum_idf as f32, dc, ttf))
    } else {
        None
    };
    for doc in candidates {
        let spans = node.spans(doc);
        if spans.is_empty() {
            continue;
        }
        docs.insert(doc);
        if let (Some(s), Some(sim)) = (scores.as_mut(), &sim) {
            // a span scores as a sloppy phrase: every occurrence weighs 1 / (1 + gaps)
            let freq: f32 = spans.iter().map(|x| 1.0 / (1.0 + x.gaps as f32)).sum();
            s[doc as usize] = sim.score(freq, tf.norms[doc as usize]);
        }
    }
    Ok(Res { docs, scores })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sp(start: u32, end: u32) -> Span {
        Span { start, end, gaps: 0 }
    }

    #[test]
    fn ordered_and_unordered_proximity() {
        // "a x b a b": a at 0 and 3, b at 2 and 4
        let (a, b) = (vec![sp(0, 1), sp(3, 4)], vec![sp(2, 3), sp(4, 5)]);
        let lists = [a.clone(), b.clone()];
        assert_eq!(
            near_ordered(&lists, 0),
            vec![Span {
                start: 3,
                end: 5,
                gaps: 0
            }]
        );
        assert_eq!(near_ordered(&lists, 1).len(), 2);
        // b before a counts only unordered
        let rev = [b, a];
        assert_eq!(
            near_ordered(&rev, 0),
            vec![Span {
                start: 2,
                end: 4,
                gaps: 0
            }]
        );
        let un = near_unordered(&rev, 0);
        assert!(
            un.contains(&Span {
                start: 2,
                end: 4,
                gaps: 0
            }) && un.contains(&Span {
                start: 3,
                end: 5,
                gaps: 0
            })
        );
        assert!(near_unordered(&rev, 1).contains(&Span {
            start: 0,
            end: 3,
            gaps: 1
        }));
    }

    #[test]
    fn adjacent_spans_leave_out_only_their_gaps() {
        let l = |v: &[(u32, u32)]| v.iter().map(|&(a, b)| sp(a, b)).collect::<Vec<_>>();
        // [a | b c] d
        let first = l(&[(0, 1), (0, 2), (4, 5)]);
        assert_eq!(
            adjacent(&[(0, first), (0, l(&[(2, 3), (5, 6)]))]),
            vec![sp(0, 3), sp(4, 6)]
        );
        assert_eq!(
            adjacent(&[(0, l(&[(0, 1), (3, 4)])), (1, l(&[(2, 3), (4, 5)]))]),
            vec![sp(0, 3)]
        );
        assert_eq!(
            adjacent(&[(1, l(&[(0, 1), (3, 4)])), (0, l(&[(4, 5)]))]),
            vec![sp(2, 5)]
        );
        assert!(adjacent(&[(0, l(&[(0, 1)])), (0, Vec::new())]).is_empty());
    }

    #[test]
    fn span_queries_parse_and_check_fields() {
        let (f, q) = parse_span(
            "span_near",
            &json!({"clauses": [{"span_term": {"t": "a"}}, {"span_or": {"clauses": [{"span_term": {"t": {"value": "b"}}}, {"span_multi": {"match": {"prefix": {"t": "c"}}}}]}}], "slop": 2, "in_order": false}),
        )
        .unwrap();
        assert_eq!(f, "t");
        assert!(matches!(q, SpanQ::Near { slop: 2, in_order: false, ref clauses } if clauses.len() == 2));
        assert!(parse_span(
            "span_near",
            &json!({"clauses": [{"span_term": {"t": "a"}}, {"span_term": {"u": "b"}}]})
        )
        .is_err());
        assert!(parse_span("span_near", &json!({"clauses": [{"term": {"t": "a"}}]})).is_err());
        assert!(parse_span("span_near", &json!({"clauses": []})).is_err());
        assert!(parse_span("span_first", &json!({"match": {"span_term": {"t": "a"}}})).is_err());
        assert!(parse_span("span_multi", &json!({"match": {"fuzzy": {"t": "a"}}})).is_err());
        let p = parse_intervals(&json!({"t": {"all_of": {"ordered": true, "max_gaps": 1, "intervals": [
            {"match": {"query": "a b", "max_gaps": 0, "ordered": true}},
            {"any_of": {"intervals": [{"match": {"query": "c"}}, {"prefix": {"prefix": "d"}}]}}],
            "filter": {"not_containing": {"match": {"query": "x"}}}}}}))
        .unwrap();
        assert!(
            p.interval_scoring
                && matches!(
                    p.query,
                    SpanQ::Filter {
                        negate: true,
                        rel: Rel::Containing,
                        ..
                    }
                )
        );
        assert!(parse_intervals(&json!({"t": {"match": {"query": "a", "max_gaps": -2}}})).is_err());
        assert!(parse_intervals(&json!({"t": {"bogus": {}}})).is_err());
    }
}
