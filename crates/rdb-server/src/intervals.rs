//! The `intervals` query: minimal intervals over the positions of terms, in documents one by one.
//!
//! The sources, the rewriting of disjunctions and the iterators follow the `intervals` package of Lucene
//! (Apache License 2.0), and so do the intervals they leave out; the choice of sources for a text is that of
//! Elasticsearch. The iterators run over the lists of their parts in a document instead of postings.
use crate::analysis::Analyzer;
use crate::error::{EsError, EsResult};
use crate::graphquery::{toks_of, Graph, Tok};
use crate::multiterm::TermMatcher;
use crate::query::{limits, ShardCtx};
use crate::rowscript::RowScript;
use crate::spans::{postings_docs, Rel, SpanQ, NEVER, UNBOUNDED};
use crate::text::{Postings, TextField};
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

/// The end of an iterator.
const END: i64 = i32::MAX as i64;

/// What intervals are made of.
#[derive(Clone, Debug)]
enum Source {
    /// a text without words
    Nothing,
    Term(String),
    Multi(Arc<TermMatcher>),
    Or(Vec<Source>),
    /// right after each other
    Block(Vec<Source>),
    Ordered(Vec<Source>),
    Unordered(Vec<Source>),
    /// as many intervals of the source one after another
    Repeated(Box<Source>, usize),
    MaxGaps(Box<Source>, i64),
    Extended(Box<Source>, i64, i64),
    /// the position before (`true`) or after an interval
    Beside(Box<Source>, bool),
    /// those a script accepts
    Script(Box<Source>, Arc<RowScript>),
    Related {
        a: Box<Source>,
        b: Box<Source>,
        rel: Rel,
        negate: bool,
    },
}

impl Source {
    /// The same digest for equal sources, and for no others. (Of one size: the text of rules in rules multiplies.)
    fn key(&self) -> [u8; 32] {
        use sha2::Digest;
        use Source::*;
        let of = |name: String, keys: &[[u8; 32]]| -> [u8; 32] {
            let mut h = sha2::Sha256::new();
            h.update((name.len() as u64).to_le_bytes());
            h.update(name);
            keys.iter().for_each(|k| h.update(k));
            h.finalize().into()
        };
        let list = |name: &str, l: &[Source]| of(name.into(), &l.iter().map(Source::key).collect::<Vec<_>>());
        match self {
            Or(l) => {
                let mut keys: Vec<[u8; 32]> = l.iter().map(Source::key).collect();
                keys.sort_unstable();
                of("or".into(), &keys)
            }
            Block(l) => list("block", l),
            Ordered(l) => list("ordered", l),
            Unordered(l) => list("unordered", l),
            Repeated(s, n) => of(format!("repeated {n}"), &[s.key()]),
            MaxGaps(s, n) => of(format!("gaps {n}"), &[s.key()]),
            Extended(s, a, b) => of(format!("extended {a},{b}"), &[s.key()]),
            Beside(s, before) => of(format!("beside {before}"), &[s.key()]),
            Script(s, code) => of(format!("script {:p}", Arc::as_ptr(code)), &[s.key()]),
            Related { a, b, rel, negate } => of(format!("{rel:?} {negate}"), &[a.key(), b.key()]),
            // (the pattern, not the automaton made of it)
            Multi(m) => of(format!("= {:?}", m.source()), &[]),
            Nothing | Term(_) => of(format!("= {self:?}"), &[]),
        }
    }
}

impl PartialEq for Source {
    fn eq(&self, other: &Source) -> bool {
        use Source::*;
        match (self, other) {
            (Nothing, Nothing) => true,
            (Term(a), Term(b)) => a == b,
            (Multi(a), Multi(b)) => Arc::ptr_eq(a, b) || a.source() == b.source(),
            // (a set)
            (Or(a), Or(b)) => a.len() == b.len() && self.key() == other.key(),
            (Block(a), Block(b)) | (Ordered(a), Ordered(b)) | (Unordered(a), Unordered(b)) => a == b,
            (Repeated(a, n), Repeated(b, m)) => a == b && n == m,
            (MaxGaps(a, n), MaxGaps(b, m)) => a == b && n == m,
            (Extended(a, n, i), Extended(b, m, j)) => a == b && (n, i) == (m, j),
            (Beside(a, n), Beside(b, m)) => a == b && n == m,
            (Script(a, n), Script(b, m)) => a == b && Arc::ptr_eq(n, m),
            (
                Related { a, b, rel, negate },
                Related {
                    a: c,
                    b: d,
                    rel: r,
                    negate: n,
                },
            ) => a == c && b == d && rel == r && negate == n,
            _ => false,
        }
    }
}

fn or(parts: Vec<Source>) -> Source {
    let mut set: Vec<Source> = Vec::new();
    // (the words are looked up: there may be very many)
    let mut words = HashSet::new();
    let mut others = HashSet::new();
    for p in parts {
        let each = match p {
            Source::Or(inner) => inner,
            p => vec![p],
        };
        for p in each {
            let new = match &p {
                Source::Term(t) => words.insert(t.clone()),
                p => others.insert(p.key()),
            };
            if new {
                set.push(p);
            }
        }
    }
    if set.len() == 1 {
        return set.remove(0);
    }
    Source::Or(set)
}

/// The alternatives of a source, those of one position together.
fn alternatives(s: &Source) -> EsResult<Vec<Source>> {
    let (single, long): (Vec<_>, Vec<_>) = s.split()?.into_iter().partition(|s| s.min_extent() == 1);
    let mut out = Vec::new();
    if !single.is_empty() {
        out.push(or(single));
    }
    out.extend(long);
    Ok(out)
}

/// `of` every row of alternatives of the parts.
fn pull_up(parts: &[Source], of: impl Fn(Vec<Source>) -> Source) -> EsResult<Vec<Source>> {
    let mut rows: Vec<Vec<Source>> = vec![Vec::new()];
    // the parts of all rows
    let mut size = 0usize;
    for p in parts {
        let alt = alternatives(p)?;
        // (before the copies are made: one part may be a text of any length)
        size = size
            .saturating_mul(alt.len())
            .saturating_add(rows.len().saturating_mul(alt.iter().map(Source::parts).sum()));
        if rows.len() * alt.len() > 1 && size > MAX_PARTS {
            return Err(EsError::illegal("Too many disjunctions to expand"));
        }
        if alt.len() == 1 {
            rows.iter_mut().for_each(|r| r.push(alt[0].clone()));
            continue;
        }
        if rows.len() * alt.len() > limits::MAX_CLAUSE_COUNT {
            return Err(EsError::illegal("Too many disjunctions to expand"));
        }
        rows = alt
            .iter()
            .flat_map(|a| {
                rows.iter().map(move |r| {
                    let mut r = r.clone();
                    r.push(a.clone());
                    r
                })
            })
            .collect();
    }
    Ok(rows.into_iter().map(of).collect())
}

fn repeated(s: Source, n: usize) -> Source {
    if n == 1 {
        s
    } else {
        Source::Repeated(Box::new(s), n)
    }
}

fn block(mut parts: Vec<Source>) -> EsResult<Source> {
    if parts.len() == 1 {
        return Ok(parts.remove(0));
    }
    let rows = pull_up(&parts, |row| {
        Source::Block(
            row.into_iter()
                .flat_map(|s| match s {
                    Source::Block(inner) => inner,
                    s => vec![s],
                })
                .collect(),
        )
    })?;
    Ok(or(rows))
}

fn ordered(parts: Vec<Source>) -> Source {
    let mut runs: Vec<(Source, usize)> = Vec::new();
    // (sources of many parts are compared by their digests, that of the last one taken once)
    let mut last: Option<[u8; 32]> = None;
    for p in parts {
        let key = (!matches!(p, Source::Term(_))).then(|| p.key());
        match runs.last_mut() {
            Some((s, n)) if key == last && (key.is_some() || *s == p) => *n += 1,
            _ => runs.push((p, 1)),
        }
        last = key;
    }
    let mut parts: Vec<Source> = runs.into_iter().map(|(s, n)| repeated(s, n)).collect();
    if parts.len() == 1 {
        return parts.remove(0);
    }
    Source::Ordered(parts)
}

fn unordered(parts: Vec<Source>) -> Source {
    let mut counts: Vec<(Source, usize)> = Vec::new();
    let mut words: HashMap<String, usize> = HashMap::new();
    let mut others: HashMap<[u8; 32], usize> = HashMap::new();
    for p in parts {
        let at = match &p {
            Source::Term(t) => match words.get(t) {
                Some(i) => Some(*i),
                None => {
                    words.insert(t.clone(), counts.len());
                    None
                }
            },
            p => match others.entry(p.key()) {
                std::collections::hash_map::Entry::Occupied(e) => Some(*e.get()),
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(counts.len());
                    None
                }
            },
        };
        match at {
            Some(i) => counts[i].1 += 1,
            None => counts.push((p, 1)),
        }
    }
    let mut parts: Vec<Source> = counts.into_iter().map(|(s, n)| repeated(s, n)).collect();
    if parts.len() == 1 {
        return parts.remove(0);
    }
    Source::Unordered(parts)
}

/// The parts together, as `max_gaps` and `ordered` want them.
fn combine(mut parts: Vec<Source>, slop: u32, in_order: bool) -> EsResult<Source> {
    match parts.len() {
        0 => return Ok(Source::Nothing),
        1 => return Ok(parts.remove(0)),
        _ if slop == NEVER => return Ok(Source::Nothing),
        _ => {}
    }
    if slop == 0 && in_order {
        return block(parts);
    }
    let inner = if in_order { ordered(parts) } else { unordered(parts) };
    if slop == UNBOUNDED {
        return Ok(inner);
    }
    Ok(or(inner
        .split()?
        .into_iter()
        .map(|s| Source::MaxGaps(Box::new(s), slop as i64))
        .collect()))
}

/// `s` with the positions left out before it.
fn after_gap(s: Source, gap: u32) -> Source {
    match gap {
        0 => s,
        n => Source::Extended(Box::new(s), n as i64, 0),
    }
}

fn row(toks: Vec<Tok>) -> Vec<Source> {
    toks.into_iter()
        .map(|t| after_gap(Source::Term(t.term), t.incr.saturating_sub(1)))
        .collect()
}

/// The source of a text (`match`).
fn of_text(an: &Analyzer, text: &str, slop: u32, in_order: bool) -> EsResult<Source> {
    let mut toks = toks_of(an.analyze(text), false);
    if toks.is_empty() {
        return Ok(Source::Nothing);
    }
    if toks.len() == 1 {
        return Ok(Source::Term(toks.remove(0).term));
    }
    if toks.iter().any(|t| t.len > 1) {
        let g = Graph::new(toks);
        if g.is_empty() {
            return Ok(Source::Nothing);
        }
        let mut clauses = Vec::new();
        for (from, to) in g.parts()? {
            let strings = g.strings(from, to)?;
            if g.has_side_path(from) {
                let ways = strings.into_iter().map(|s| combine(row(s), 0, true));
                clauses.push(or(ways.collect::<EsResult<_>>()?));
            } else {
                // (only the first of the words that stand at one position, as in Elasticsearch)
                clauses.extend(strings.into_iter().next().map(row).unwrap_or_default());
            }
        }
        return combine(clauses, slop, in_order);
    }
    if toks.iter().skip(1).all(|t| t.incr > 0) {
        return combine(row(toks), slop, in_order);
    }
    let mut groups: Vec<(u32, Vec<Source>)> = Vec::new();
    for t in toks {
        if t.incr > 0 || groups.is_empty() {
            groups.push((t.incr.saturating_sub(1), Vec::new()));
        }
        if let Some((_, g)) = groups.last_mut() {
            g.push(Source::Term(t.term));
        }
    }
    let parts = groups.into_iter().map(|(gap, g)| after_gap(or(g), gap)).collect();
    combine(parts, slop, in_order)
}

/// The source of a parsed rule. `made`: the parts of the sources of all rules so far.
fn of_rule(q: &SpanQ, ctx: &ShardCtx<'_>, f: &crate::mapping::FieldDef, made: &mut usize) -> EsResult<Source> {
    let mut all = |v: &[SpanQ]| -> EsResult<Vec<Source>> { v.iter().map(|c| of_rule(c, ctx, f, made)).collect() };
    let source = match q {
        SpanQ::Multi {
            matcher,
            analyzer: None,
        } => Source::Multi(matcher.clone()),
        SpanQ::Multi {
            matcher,
            analyzer: Some(by),
        } => {
            let an = ctx.search_analyzer(f, by.as_deref())?;
            let of = matcher.source().analyzed(&mut |t| Ok(an.terms(t)))?;
            Source::Multi(match of == *matcher.source() {
                true => matcher.clone(),
                false => Arc::new(of.matcher()?),
            })
        }
        SpanQ::Text {
            text,
            analyzer,
            slop,
            in_order,
        } => {
            let an = ctx.search_analyzer(f, analyzer.as_deref())?;
            of_text(&an, text, *slop, *in_order)?
        }
        SpanQ::Near {
            clauses,
            slop,
            in_order,
        } => combine(all(clauses)?, u32::try_from(*slop).unwrap_or(0), *in_order)?,
        SpanQ::Or(clauses) => or(all(clauses)?),
        SpanQ::Filter { a, b, rel, negate } => {
            let a = of_rule(a, ctx, f, made)?;
            relate(a, of_rule(b, ctx, f, made)?, *rel, *negate)?
        }
        SpanQ::Script(a, script) => Source::Script(Box::new(of_rule(a, ctx, f, made)?), script.clone()),
        _ => return Err(EsError::illegal("not a rule of an [intervals] query")),
    };
    count_parts(&source, made)?;
    Ok(source)
}

/// Rules side by side each hold what they made: together they get twice what one may have.
fn count_parts(s: &Source, made: &mut usize) -> EsResult<()> {
    let parts = s.parts();
    *made += parts;
    if *made > 2 * MAX_PARTS {
        return Err(EsError::illegal("Too many disjunctions to expand"));
    }
    if parts > MAX_PARTS / 64 {
        crate::memgov::check_search("intervals")?;
    }
    Ok(())
}

/// The parts of the sources of one rule: alternatives copy what they are related to, so rules in rules multiply.
const MAX_PARTS: usize = 1 << 18;

/// Before `n` copies of `s` are made.
fn check_copies(n: usize, s: &Source) -> EsResult<()> {
    if n > 1 && n.saturating_mul(s.parts()) > MAX_PARTS {
        return Err(too_many());
    }
    Ok(())
}

fn too_many() -> EsError {
    EsError::illegal("Too many disjunctions to expand")
}

fn relate(a: Source, b: Source, rel: Rel, negate: bool) -> EsResult<Source> {
    let pair = |a: &Source, b: &Source, rel: Rel| Source::Related {
        a: Box::new(a.clone()),
        b: Box::new(b.clone()),
        rel,
        negate,
    };
    let bigger = |b: Source| -> EsResult<Source> {
        let alt = alternatives(&b)?;
        check_copies(alt.len(), &a)?;
        Ok(or(alt.iter().map(|b| pair(&a, b, Rel::ContainedBy)).collect()))
    };
    Ok(match rel {
        Rel::Containing => {
            let alt = alternatives(&a)?;
            check_copies(alt.len(), &b)?;
            or(alt.iter().map(|a| pair(a, &b, rel)).collect())
        }
        Rel::ContainedBy => bigger(b)?,
        Rel::Overlapping => pair(&a, &b, rel),
        Rel::Before => bigger(Source::Extended(Box::new(Source::Beside(Box::new(b), true)), END, 0))?,
        Rel::After => bigger(Source::Extended(Box::new(Source::Beside(Box::new(b), false)), 0, END))?,
    })
}

impl Source {
    /// The number of sources this one is made of.
    fn parts(&self) -> usize {
        let all = |v: &[Source]| v.iter().map(Source::parts).sum::<usize>();
        1 + match self {
            // (a long word is as much as many short ones)
            Source::Term(t) => t.len() / 64,
            Source::Nothing | Source::Multi(_) => 0,
            Source::Or(v) | Source::Block(v) | Source::Ordered(v) | Source::Unordered(v) => all(v),
            Source::Repeated(s, _)
            | Source::MaxGaps(s, _)
            | Source::Extended(s, ..)
            | Source::Beside(s, _)
            | Source::Script(s, _) => s.parts(),
            Source::Related { a, b, .. } => a.parts() + b.parts(),
        }
    }

    /// Lucene's `pullUpDisjunctions`: the sources this one is the alternative of.
    fn split(&self) -> EsResult<Vec<Source>> {
        Ok(match self {
            Source::Nothing => Vec::new(),
            Source::Or(parts) => parts.clone(),
            Source::Ordered(parts) => pull_up(parts, Source::Ordered)?,
            Source::Unordered(parts) => pull_up(parts, Source::Unordered)?,
            Source::Extended(s, before, after) => {
                let parts = s.split()?;
                if parts.len() == 1 {
                    return Ok(vec![self.clone()]);
                }
                parts
                    .into_iter()
                    .map(|s| Source::Extended(Box::new(s), *before, *after))
                    .collect()
            }
            Source::Related {
                a,
                b,
                rel,
                negate: false,
            } => {
                let pair = |a: Source, b: Source| Source::Related {
                    a: Box::new(a),
                    b: Box::new(b),
                    rel: *rel,
                    negate: false,
                };
                match rel {
                    Rel::Containing => {
                        let alt = alternatives(a)?;
                        check_copies(alt.len(), b)?;
                        alt.into_iter().map(|a| pair(a, (**b).clone())).collect()
                    }
                    Rel::Overlapping => {
                        let (left, right) = (alternatives(a)?, alternatives(b)?);
                        check_copies(right.len(), a)?;
                        check_copies(left.len(), b)?;
                        right
                            .iter()
                            .flat_map(|b| left.iter().map(|a| pair(a.clone(), b.clone())))
                            .collect()
                    }
                    _ => {
                        let alt = alternatives(b)?;
                        check_copies(alt.len(), a)?;
                        alt.into_iter().map(|b| pair((**a).clone(), b)).collect()
                    }
                }
            }
            _ => vec![self.clone()],
        })
    }

    /// The positions an interval spans at least, as scores count them.
    fn min_extent(&self) -> i64 {
        match self {
            Source::Nothing => 0,
            Source::Term(_) | Source::Multi(_) | Source::Beside(..) => 1,
            Source::Or(parts) => parts.iter().map(Source::min_extent).min().unwrap_or(END),
            Source::Block(parts) | Source::Ordered(parts) | Source::Unordered(parts) => {
                parts.iter().map(Source::min_extent).sum()
            }
            Source::Repeated(s, _) | Source::MaxGaps(s, _) | Source::Script(s, _) | Source::Related { a: s, .. } => {
                s.min_extent()
            }
            Source::Extended(s, before, after) => (before + s.min_extent() + after).min(END),
        }
    }

    /// The source in a segment. The terms of a prefix or a pattern are listed in each copy of it, so they count together
    /// as the parts do ([`MAX_PARTS`]).
    fn bind<'a>(&self, tf: &'a TextField, own: &crate::spans::Own<'_>) -> EsResult<Node<'a>> {
        self.bound(tf, own, &std::cell::Cell::new(MAX_PARTS))
    }

    fn bound<'a>(
        &self,
        tf: &'a TextField,
        own: &crate::spans::Own<'_>,
        left: &std::cell::Cell<usize>,
    ) -> EsResult<Node<'a>> {
        let all = |v: &[Source]| -> EsResult<Vec<Node<'a>>> { v.iter().map(|s| s.bound(tf, own, left)).collect() };
        // (a part that is nowhere in the segment leaves nothing)
        let every = |v: &[Source], of: fn(Vec<Node<'a>>) -> Node<'a>| -> EsResult<Node<'a>> {
            let parts = all(v)?;
            Ok(if parts.iter().any(|p| matches!(p, Node::Empty)) {
                Node::Empty
            } else {
                of(parts)
            })
        };
        let one = |s: &Source, of: &dyn Fn(Box<Node<'a>>) -> Node<'a>| -> EsResult<Node<'a>> {
            Ok(match s.bound(tf, own, left)? {
                Node::Empty => Node::Empty,
                n => of(Box::new(n)),
            })
        };
        Ok(match self {
            Source::Nothing => Node::Empty,
            Source::Term(t) => tf.term(t).map_or(Node::Empty, Node::Term),
            Source::Multi(m) => {
                let mut lists = Vec::new();
                for &i in own(m)?.iter() {
                    limits::check_clauses(lists.len() + 1)?;
                    let more = left.get().checked_sub(1).ok_or_else(too_many)?;
                    left.set(more);
                    crate::util::paced(1);
                    crate::memgov::try_made(256, "intervals")?;
                    lists.push(Node::Term(tf.try_posting(i as usize)?));
                }
                Node::Or(lists)
            }
            Source::Or(v) => Node::Or(all(v)?),
            Source::Block(v) => every(v, Node::Block)?,
            Source::Ordered(v) => every(v, Node::Ordered)?,
            Source::Unordered(v) => every(v, Node::Unordered)?,
            Source::Repeated(s, n) => one(s, &|s| Node::Repeated(s, *n))?,
            Source::MaxGaps(s, n) => one(s, &|s| Node::MaxGaps(s, *n))?,
            Source::Extended(s, b, a) => one(s, &|s| Node::Extended(s, *b, *a))?,
            Source::Beside(s, before) => one(s, &|s| Node::Beside(s, *before))?,
            Source::Script(s, code) => one(s, &|s| Node::Script(s, code.clone()))?,
            Source::Related { a, b, rel, negate } => match (a.bound(tf, own, left)?, b.bound(tf, own, left)?) {
                (Node::Empty, _) => Node::Empty,
                (a, Node::Empty) if *negate => a,
                (_, Node::Empty) => Node::Empty,
                (a, b) => Node::Related {
                    a: Box::new(a),
                    b: Box::new(b),
                    rel: *rel,
                    negate: *negate,
                },
            },
        })
    }
}

/// An interval: positions `start..=end`, the positions inside that no part covers, and those the parts cover.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Interval {
    start: i64,
    end: i64,
    gaps: i64,
    width: i64,
}

impl Interval {
    /// Only a repeated source tells what it covers; the sources around it count the whole interval.
    fn whole(self) -> Interval {
        Interval::new(self.start, self.end, self.gaps)
    }
    fn new(start: i64, end: i64, gaps: i64) -> Interval {
        Interval {
            start,
            end,
            gaps,
            width: end - start + 1,
        }
    }
}

/// A list of intervals read like a Lucene iterator: before the first one its ends are -1, after the last `END`.
struct Cursor {
    list: Vec<Interval>,
    /// one more than the index of the current interval
    at: usize,
}

impl Cursor {
    fn new(list: Vec<Interval>) -> Cursor {
        Cursor { list, at: 0 }
    }
    fn current(&self) -> Interval {
        match self.at {
            0 => Interval::new(-1, -1, 0),
            i => self.list.get(i - 1).copied().unwrap_or(Interval::new(END, END, 0)),
        }
    }
    fn start(&self) -> i64 {
        self.current().start
    }
    fn end(&self) -> i64 {
        self.current().end
    }
    /// Moves on; the start of the next interval.
    fn next(&mut self) -> i64 {
        if self.at <= self.list.len() {
            self.at += 1;
        }
        self.start()
    }
}

/// A source bound to the postings of one segment.
enum Node<'a> {
    Empty,
    Term(&'a Postings),
    Or(Vec<Node<'a>>),
    Block(Vec<Node<'a>>),
    Ordered(Vec<Node<'a>>),
    Unordered(Vec<Node<'a>>),
    Repeated(Box<Node<'a>>, usize),
    MaxGaps(Box<Node<'a>>, i64),
    Extended(Box<Node<'a>>, i64, i64),
    Beside(Box<Node<'a>>, bool),
    Script(Box<Node<'a>>, Arc<RowScript>),
    Related {
        a: Box<Node<'a>>,
        b: Box<Node<'a>>,
        rel: Rel,
        negate: bool,
    },
}

impl Node<'_> {
    /// Documents that can have an interval.
    fn candidates(&self) -> RoaringBitmap {
        crate::util::in_time();
        match self {
            Node::Empty => RoaringBitmap::new(),
            Node::Term(p) => postings_docs(p),
            Node::Or(v) => v.iter().fold(RoaringBitmap::new(), |all, n| all | n.candidates()),
            Node::Block(v) | Node::Ordered(v) | Node::Unordered(v) => {
                let mut all = v.first().map(Node::candidates).unwrap_or_default();
                for n in v.iter().skip(1) {
                    if all.is_empty() {
                        break;
                    }
                    all &= n.candidates();
                }
                all
            }
            Node::Repeated(s, _)
            | Node::MaxGaps(s, _)
            | Node::Extended(s, ..)
            | Node::Beside(s, _)
            | Node::Script(s, _) => s.candidates(),
            Node::Related { a, negate: true, .. } => a.candidates(),
            Node::Related { a, b, .. } => a.candidates() & b.candidates(),
        }
    }

    fn intervals(&self, doc: u32) -> Vec<Interval> {
        let cursors = |v: &[Node]| -> Vec<Cursor> {
            let one = |n: &Node| {
                // (every word has its places of its own)
                crate::memgov::tick("intervals");
                Cursor::new(n.intervals(doc))
            };
            v.iter().map(one).collect()
        };
        match self {
            Node::Empty => Vec::new(),
            Node::Term(p) => match p.docs.binary_search(&doc) {
                Ok(i) => p.positions[p.pos_start[i] as usize..p.pos_start[i + 1] as usize]
                    .iter()
                    .map(|&p| Interval::new(p as i64, p as i64, 0))
                    .collect(),
                Err(_) => Vec::new(),
            },
            Node::Or(v) => any_of(cursors(v)),
            Node::Block(v) => adjacent(cursors(v)),
            Node::Ordered(v) => in_order(cursors(v)),
            Node::Unordered(v) => in_any_order(cursors(v)),
            Node::Repeated(s, n) => {
                let all = s.intervals(doc);
                // what the intervals before each cover
                let mut covered = 0;
                let before: Vec<i64> = std::iter::once(0)
                    .chain(all.iter().map(|i| {
                        covered += i.end - i.start + 1;
                        covered
                    }))
                    .collect();
                all.windows(*n)
                    .enumerate()
                    .map(|(at, w)| {
                        let mut i = Interval::new(w[0].start, w[*n - 1].end, 0);
                        let covered = before[at + n] - before[at];
                        i.gaps = i.width - covered;
                        i.width = covered;
                        i
                    })
                    .collect()
            }
            Node::MaxGaps(s, n) => {
                let mut v = s.intervals(doc);
                v.retain(|i| i.gaps <= *n);
                v.into_iter().map(Interval::whole).collect()
            }
            Node::Script(s, code) => {
                let mut v = s.intervals(doc);
                v.retain(|i| {
                    let accepted = FAILED
                        .with_borrow(|f| f.is_none())
                        .then(|| code.interval(i.start as i32, i.end as i32, i.gaps as i32));
                    match accepted {
                        Some(Ok(yes)) => yes,
                        Some(Err(e)) => {
                            FAILED.set(Some(e));
                            false
                        }
                        None => false,
                    }
                });
                v
            }
            Node::Extended(s, before, after) => s
                .intervals(doc)
                .into_iter()
                .map(|i| Interval::new((i.start - before).max(0), (i.end + after).min(END - 1), i.gaps))
                .collect(),
            Node::Beside(s, before) => s
                .intervals(doc)
                .into_iter()
                .map(|i| {
                    let at = if *before { (i.start - 1).max(0) } else { i.end + 1 };
                    Interval::new(at, at, 0)
                })
                .collect(),
            Node::Related { a, b, rel, negate } => related(
                Cursor::new(a.intervals(doc)),
                Cursor::new(b.intervals(doc)),
                *rel,
                *negate,
            ),
        }
    }
}

/// The intervals of any of the sources that hold no other one.
fn any_of(mut v: Vec<Cursor>) -> Vec<Interval> {
    // the interval that ends first is on top, the shortest of those
    let place = |i: Interval, at: usize| Reverse((i.end, Reverse(i.start), at));
    let mut heap: BinaryHeap<_> = v
        .iter_mut()
        .enumerate()
        .filter(|(_, c)| c.at > 0 || !c.list.is_empty())
        .filter_map(|(at, c)| (c.next() != END).then(|| place(c.current(), at)))
        .collect();
    let mut out = Vec::new();
    while let Some(&Reverse((.., at))) = heap.peek() {
        let c = v[at].current();
        out.push(c.whole());
        // the sources move behind the intervals that hold this one: one below the top that does holds the top, too, and
        // is reached once that is given
        while let Some(&Reverse((end, Reverse(start), at))) = heap.peek() {
            if c.start < start || c.end > end {
                break;
            }
            crate::util::paced(1);
            heap.pop();
            if v[at].next() != END {
                heap.push(place(v[at].current(), at));
            }
        }
    }
    out
}

fn adjacent(mut v: Vec<Cursor>) -> Vec<Interval> {
    let mut out = Vec::new();
    'next: while v[0].next() != END {
        crate::util::paced(1);
        let mut i = 1;
        while i < v.len() {
            let before = v[i - 1].end();
            while v[i].start() <= before {
                if v[i].next() == END {
                    return out;
                }
            }
            if v[i].start() != before + 1 {
                continue 'next;
            }
            i += 1;
        }
        out.push(Interval::new(v[0].start(), v[v.len() - 1].end(), 0));
    }
    out
}

fn in_order(mut v: Vec<Cursor>) -> Vec<Interval> {
    let n = v.len();
    let mut out = Vec::new();
    v[0].next();
    let mut i = 1;
    // one interval per turn
    loop {
        let (mut found, mut limit, mut minimizing) = (None, END, false);
        'shrink: loop {
            let mut before = v[i - 1].end();
            loop {
                if before >= limit {
                    break 'shrink;
                }
                if i == n || (minimizing && v[i].start() > before) {
                    break;
                }
                loop {
                    if v[i].end() >= limit {
                        break 'shrink;
                    }
                    let next = v[i].next();
                    if next == END {
                        break 'shrink;
                    }
                    if next > before {
                        break;
                    }
                }
                before = v[i].end();
                i += 1;
            }
            let (start, end) = (v[0].start(), v[n - 1].end());
            if start == END {
                found = None;
                break;
            }
            crate::util::paced(n);
            let covered: i64 = v.iter().map(|c| c.current().width).sum();
            found = Some(Interval::new(start, end, end - start + 1 - covered));
            i = 1;
            if v[0].next() == END {
                break;
            }
            limit = v[n - 1].start();
            minimizing = true;
        }
        match found {
            Some(i) => out.push(i),
            None => return out,
        }
    }
}

fn in_any_order(mut v: Vec<Cursor>) -> Vec<Interval> {
    let mut out = Vec::new();
    if v.iter_mut().any(|c| c.next() == END) {
        return out;
    }
    let mut last = v.iter().map(Cursor::end).max().unwrap_or(END);
    // what the intervals of all sources cover together
    let mut covered: i64 = v.iter().map(|c| c.current().width).sum();
    // the interval that starts first is on top, the longest of those
    let place = |c: &Cursor, at: usize| Reverse((c.start(), Reverse(c.end()), at));
    type Places = BinaryHeap<Reverse<(i64, Reverse<i64>, usize)>>;
    let mut heap: Places = v.iter().enumerate().map(|(at, c)| place(c, at)).collect();
    let mut start = -1;
    // moves the source on top on; `false`: it has no more
    let mut on = |heap: &mut Places, last: &mut i64, covered: &mut i64| {
        crate::util::paced(1);
        let Some(Reverse((.., at))) = heap.pop() else {
            return false;
        };
        *covered -= v[at].current().width;
        if v[at].next() == END {
            return false;
        }
        *covered += v[at].current().width;
        *last = (*last).max(v[at].end());
        heap.push(place(&v[at], at));
        true
    };
    loop {
        while heap.peek().is_some_and(|Reverse((s, ..))| *s == start) {
            if !on(&mut heap, &mut last, &mut covered) {
                return out;
            }
        }
        loop {
            let Some(&Reverse((first, Reverse(first_end), _))) = heap.peek() else {
                return out;
            };
            let end = last;
            start = first;
            let found = Interval::new(start, end, end - start + 1 - covered);
            if first_end == end {
                out.push(found);
                break;
            }
            if !on(&mut heap, &mut last, &mut covered) {
                out.push(found);
                return out;
            }
            if end != last {
                out.push(found);
                break;
            }
        }
    }
}

fn related(mut a: Cursor, mut b: Cursor, rel: Rel, negate: bool) -> Vec<Interval> {
    let mut out = Vec::new();
    if !negate && b.next() == END {
        return out;
    }
    // whether `b` still has an interval
    let mut more = !negate || !b.list.is_empty();
    while a.next() != END {
        let i = a.current().whole();
        if !more {
            out.push(i);
            continue;
        }
        // `b` moves on while it stands before the place where it could relate to this interval
        let behind = |b: &Cursor| match rel {
            Rel::Containing => b.start() < i.start && b.end() < i.end,
            Rel::Overlapping => b.end() < i.start,
            _ => b.end() < i.end,
        };
        while behind(&b) {
            if b.next() == END {
                more = false;
                break;
            }
        }
        if !more {
            if !negate {
                return out;
            }
            out.push(i);
            continue;
        }
        let keep = match (rel, negate) {
            (Rel::Containing, false) => i.start <= b.start() && i.end >= b.end(),
            (Rel::Containing, true) | (Rel::Overlapping, true) => b.start() > i.end,
            (Rel::Overlapping, false) => b.start() <= i.end,
            (_, false) => b.start() <= i.start,
            (_, true) => i.start < b.start(),
        };
        if keep {
            out.push(i);
        }
    }
    out
}

/// The positions of the text of a document, from and to, where the rule matches.
pub fn places(
    q: &SpanQ,
    ctx: &ShardCtx<'_>,
    f: &crate::mapping::FieldDef,
    tf: &TextField,
    own: &crate::spans::Own<'_>,
    doc: u32,
) -> EsResult<Vec<(u32, u32)>> {
    let list = checked(&of_rule(q, ctx, f, &mut 0)?.bind(tf, own)?, doc)?;
    Ok(list.iter().map(|i| (i.start as u32, i.end as u32 + 1)).collect())
}

thread_local! {
    /// What went wrong in a script over intervals.
    static FAILED: std::cell::RefCell<Option<EsError>> = const { std::cell::RefCell::new(None) };
}

fn checked(node: &Node, doc: u32) -> EsResult<Vec<Interval>> {
    // (that of a request which was ended before it was looked at)
    FAILED.take();
    let list = node.intervals(doc);
    FAILED.take().map_or(Ok(list), Err)
}

/// An `intervals` rule bound to a segment: its documents, and the score of each.
pub fn eval(
    q: &SpanQ,
    ctx: &ShardCtx<'_>,
    f: &crate::mapping::FieldDef,
    tf: &TextField,
    deletes: Option<&RoaringBitmap>,
    mut found: impl FnMut(u32, f32),
) -> EsResult<()> {
    let source = of_rule(q, ctx, f, &mut 0)?;
    let node = source.bind(tf, &|m| Ok(Arc::new(tf.terms()?.matching(m))))?;
    let least = source.min_extent();
    let mut candidates = node.candidates();
    if let Some(d) = deletes {
        candidates -= d;
    }
    for doc in candidates {
        crate::util::paced(16);
        let list = checked(&node, doc)?;
        if list.is_empty() {
            continue;
        }
        // a saturation of the number of intervals, longer ones counting less
        let mut freq = 0f32;
        for i in &list {
            freq = (freq as f64 + 1.0 / (i.end - i.start + 1 - least + 1).max(1) as f64) as f32;
        }
        found(doc, 1.0 - 1.0 / (1.0 + freq));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The sources in heaps give what a look at all of them for each step gives.
    #[test]
    fn many_sources_as_one_by_one() {
        fn slow_any(mut v: Vec<Cursor>) -> Vec<Interval> {
            v.retain_mut(|c| c.next() != END);
            let mut out = Vec::new();
            while let Some(c) = v.iter().map(Cursor::current).min_by_key(|i| (i.end, Reverse(i.start))) {
                out.push(c.whole());
                for s in &mut v {
                    while s.current().start != END && c.start >= s.start() && c.end <= s.end() {
                        s.next();
                    }
                }
                v.retain(|c| c.start() != END);
            }
            out
        }
        // the smallest window over a turn of positions, by trying all
        fn slow_all(v: &[Vec<Interval>]) -> Vec<(i64, i64)> {
            let ends: Vec<i64> = v.iter().flatten().map(|i| i.end).collect();
            let mut all: Vec<(i64, i64)> = Vec::new();
            for from in v.iter().flatten().map(|i| i.start) {
                let has = |to: i64| v.iter().all(|s| s.iter().any(|i| i.start >= from && i.end <= to));
                if let Some(to) = ends.iter().copied().filter(|&to| has(to)).min() {
                    all.push((from, to));
                }
            }
            all.sort_unstable();
            all.dedup();
            let holds = |a: &(i64, i64), b: &(i64, i64)| a != b && a.0 <= b.0 && a.1 >= b.1;
            all.iter()
                .filter(|a| !all.iter().any(|b| holds(a, b)))
                .copied()
                .collect()
        }
        let mut seed = 7u64;
        let mut next = |n: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        for _ in 0..3000 {
            let sources: Vec<Vec<Interval>> = (0..1 + next(5))
                .map(|_| {
                    // (starts and ends both grow)
                    let (mut a, mut b) = (0, 0);
                    (0..next(6))
                        .map(|_| {
                            a += 1 + next(5) as i64;
                            b = (b + 1).max(a + next(4) as i64);
                            Interval::new(a, b, 0)
                        })
                        .collect()
                })
                .collect();
            let of = || sources.iter().cloned().map(Cursor::new).collect::<Vec<_>>();
            let ends = |v: Vec<Interval>| v.iter().map(|i| (i.start, i.end, i.gaps)).collect::<Vec<_>>();
            assert_eq!(ends(any_of(of())), ends(slow_any(of())), "{sources:?}");
            let found: Vec<(i64, i64)> = in_any_order(of()).iter().map(|i| (i.start, i.end)).collect();
            assert_eq!(found, slow_all(&sources), "{sources:?}");
        }
        // a document of many words, all of them asked for
        let n = 3000;
        let words = (0..n).map(|w| (0..100).map(|i| Interval::new(w + i * n, w + i * n, 0)).collect());
        let words: Vec<Cursor> = words.map(Cursor::new).collect();
        assert_eq!(in_any_order(words).len(), 99 * n as usize + 1);
    }

    #[test]
    fn rules_side_by_side_share_one_limit() {
        let big = Source::Ordered(vec![Source::Term("w".into()); MAX_PARTS / 4]);
        let mut made = 0;
        let n = (0..100).take_while(|_| count_parts(&big, &mut made).is_ok()).count();
        assert_eq!(n, 7);
    }

    #[test]
    fn keys_tell_sources_apart_as_equality_does() {
        let t = |w: &str| Source::Term(w.into());
        let all = [
            t("a"),
            t("b"),
            Source::Or(vec![t("a"), t("b")]),
            Source::Or(vec![t("b"), t("a")]),
            Source::Ordered(vec![t("a"), t("b")]),
            Source::Ordered(vec![t("b"), t("a")]),
            Source::Unordered(vec![t("a"), t("b")]),
            Source::Block(vec![t("a"), t("b")]),
            Source::Ordered(vec![Source::Or(vec![t("a"), t("b")]), t("c")]),
            Source::Ordered(vec![Source::Or(vec![t("b"), t("a")]), t("c")]),
            Source::Nothing,
        ];
        for x in &all {
            for y in &all {
                assert_eq!(x.key() == y.key(), x == y, "{x:?} {y:?}");
            }
        }
    }

    #[test]
    fn rules_in_rules_do_not_multiply_without_end() {
        let words = |s: &str| {
            let w = s.split(' ').map(|w| Source::Term(w.into())).collect();
            Source::Unordered(w)
        };
        for rel in [Rel::Containing, Rel::ContainedBy, Rel::Overlapping, Rel::Before] {
            let mut rule = Ok(words("a b"));
            for _ in 0..35 {
                let any = or(vec![words("a b"), words("a c")]);
                rule = rule.and_then(|r| match rel {
                    Rel::Containing => relate(any, r, rel, false),
                    _ => relate(r, any, rel, false),
                });
                rule = rule.and_then(|r| Ok(or(r.split()?)));
            }
            if let Ok(r) = &rule {
                assert!(r.parts() <= 4 * MAX_PARTS, "{rel:?}");
            } else {
                assert!(rule.unwrap_err().reason.contains("Too many disjunctions"));
            }
        }
    }
}
