//! Queries built from token graphs: what a `match`, `match_phrase`, `match_phrase_prefix` or `match_bool_prefix`
//! becomes when the analysis of its text gives several tokens at a position or tokens that span positions
//! (synonyms, word parts, compounds). Text without any of that never comes here.
//!
//! The graph (its articulation points and the strings it stands for) follows Lucene's
//! `GraphTokenStreamFiniteStrings` (Apache License 2.0); the choice of the queries is that of Elasticsearch.
use crate::analysis::{Analyzer, Filter, Token};
use crate::error::{EsError, EsResult};
use crate::mapping::FieldDef;
use crate::query::{limits, Fuzz, ShardCtx, Q};
use crate::spans::{Positional, SpanQ};
use rdb_common::sync::Arc;
use serde_json::Value as J;

/// Lucene refuses graphs deeper than this.
const MAX_DEPTH: usize = 1000;

/// A token as a query sees it: the distance from the token before, and the positions it spans.
#[derive(Clone, Debug, PartialEq)]
pub struct Tok {
    pub term: String,
    pub incr: u32,
    pub len: u32,
}

/// The tokens of a text, when queries of them differ from queries of a plain row of words.
pub fn stacked(an: &Analyzer, text: &str) -> Option<Vec<Tok>> {
    if !an.graph {
        return None;
    }
    // a shingle filter whose output has several sizes: the lengths it gives do not make a graph
    let sizes = an
        .filters
        .iter()
        .any(|f| matches!(f, Filter::Shingle(o) if o.unigrams || o.min != o.max));
    let toks = toks_of(an.analyze(text), sizes);
    toks.iter()
        .skip(1)
        .any(|t| t.incr == 0)
        .then_some(())
        .or_else(|| toks.iter().any(|t| t.len > 1).then_some(()))
        .map(|_| toks)
}

/// `flat`: tokens end at the next position whatever they span.
pub fn toks_of(toks: Vec<Token>, flat: bool) -> Vec<Tok> {
    let mut last = None;
    toks.into_iter()
        .map(|t| {
            let incr = match last {
                None => t.pos + 1,
                Some(p) => t.pos.saturating_sub(p),
            };
            last = Some(t.pos);
            Tok {
                term: t.term,
                incr,
                len: if flat { 1 } else { t.len as u32 },
            }
        })
        .collect()
}

/// The tokens as an automaton: transitions are numbers of tokens, every way from state 0 to the last state
/// spells one of the texts the graph stands for.
pub struct Graph {
    toks: Vec<Tok>,
    /// transitions of each state: (token, target), by token
    next: Vec<Vec<(usize, usize)>>,
    end: usize,
}

impl Graph {
    pub fn new(mut toks: Vec<Tok>) -> Graph {
        let mut arcs = Vec::with_capacity(toks.len());
        let (mut pos, mut gap, mut prev, mut last) = (-1i64, 0i64, 1u32, 0i64);
        for (id, t) in toks.iter_mut().enumerate() {
            let incr = t.incr as i64;
            if incr == 0 {
                pos = (pos - gap).max(0);
            } else {
                pos += 1;
                gap = incr - 1;
            }
            let end = pos + t.len as i64 + gap;
            arcs.push((id, pos as usize, end as usize));
            last = last.max(end);
            pos += gap;
            t.len = 1;
            if incr == 0 {
                // a stacked token stands as far from the one before as the first token of its position
                t.incr = prev;
            } else {
                prev = t.incr;
            }
        }
        // the states on some way from the first to the last one
        let n = last as usize + 1;
        let (mut from, mut to) = (vec![false; n], vec![false; n]);
        from[0] = true;
        to[n - 1] = true;
        // (arcs go forward only)
        let mut order = arcs.clone();
        order.sort_by_key(|a| a.1);
        order.iter().for_each(|&(_, a, b)| from[b] |= from[a]);
        order.sort_by_key(|a| std::cmp::Reverse(a.2));
        order.iter().for_each(|&(_, a, b)| to[a] |= to[b]);
        let live: Vec<bool> = (0..n).map(|s| from[s] && to[s]).collect();
        let mut number = vec![0; n];
        let mut states = 0;
        for s in 0..n {
            number[s] = states;
            states += live[s] as usize;
        }
        let mut next = vec![Vec::new(); states];
        for (id, a, b) in arcs {
            if live[a] && live[b] {
                next[number[a]].push((id, number[b]));
            }
        }
        Graph {
            toks,
            next,
            end: states.saturating_sub(1),
        }
    }

    /// Whether tokens of different lengths start at the state.
    pub fn has_side_path(&self, state: usize) -> bool {
        let t = self.next.get(state).map_or(&[][..], |t| t);
        t.iter().any(|(_, to)| *to != t[0].1)
    }

    /// No way leads through it (stop words took a part of every one): it matches nothing, as in Lucene.
    pub fn is_empty(&self) -> bool {
        self.next.is_empty()
    }

    fn terms(&self, state: usize) -> Vec<String> {
        self.next[state]
            .iter()
            .map(|(id, _)| self.toks[*id].term.clone())
            .collect()
    }

    /// The states every way goes through, in order (Lucene's depth-first search).
    fn articulation_points(&self) -> EsResult<Vec<usize>> {
        struct Dfs<'a> {
            edges: &'a [Vec<(usize, usize)>],
            depth: Vec<usize>,
            low: Vec<usize>,
            parent: Vec<Option<usize>>,
            seen: Vec<bool>,
            points: Vec<usize>,
        }
        fn visit(d: &mut Dfs, s: usize, depth: usize) -> EsResult<()> {
            d.seen[s] = true;
            d.depth[s] = depth;
            d.low[s] = depth;
            let (mut children, mut cut) = (0, false);
            let edges = d.edges;
            for &(_, to) in &edges[s] {
                if !d.seen[to] {
                    d.parent[to] = Some(s);
                    if depth >= MAX_DEPTH {
                        return Err(EsError::illegal(
                            "Exceeded maximum recursion level during graph analysis",
                        ));
                    }
                    visit(d, to, depth + 1)?;
                    children += 1;
                    cut |= d.low[to] >= d.depth[s];
                    d.low[s] = d.low[s].min(d.low[to]);
                } else if d.parent[s] != Some(to) {
                    d.low[s] = d.low[s].min(d.depth[to]);
                }
            }
            if (d.parent[s].is_some() && cut) || (d.parent[s].is_none() && children > 1) {
                d.points.push(s);
            }
            Ok(())
        }
        let n = self.next.len();
        let mut edges: Vec<Vec<(usize, usize)>> = vec![Vec::new(); n];
        for (s, arcs) in self.next.iter().enumerate() {
            for &(id, to) in arcs {
                edges[s].push((id, to));
                edges[to].push((id, s));
            }
        }
        edges.iter_mut().for_each(|e| e.sort_unstable());
        let mut d = Dfs {
            edges: &edges,
            depth: vec![0; n],
            low: vec![0; n],
            parent: vec![None; n],
            seen: vec![false; n],
            points: Vec::new(),
        };
        if n > 0 {
            visit(&mut d, 0, 0)?;
        }
        d.points.reverse();
        Ok(d.points)
    }

    /// The parts of the graph between its articulation points: (from, to).
    pub fn parts(&self) -> EsResult<Vec<(usize, usize)>> {
        let mut from = 0;
        let mut out = Vec::new();
        if self.is_empty() {
            return Ok(out);
        }
        for p in self.articulation_points()?.into_iter().chain([self.end]) {
            out.push((from, p));
            from = p;
        }
        Ok(out)
    }

    /// The token rows between two states.
    pub fn strings(&self, from: usize, to: usize) -> EsResult<Vec<Vec<Tok>>> {
        struct Walk<'g> {
            g: &'g Graph,
            to: usize,
            way: Vec<usize>,
            out: Vec<Vec<Tok>>,
            /// tokens in `out`: each is a clause (as Lucene counts the terms of phrases)
            toks: usize,
        }
        fn walk(w: &mut Walk<'_>, s: usize) -> EsResult<()> {
            crate::memgov::tick("<query>");
            crate::util::in_time();
            if s == w.to {
                // (the last one may go over the limit)
                limits::check_clauses(w.toks)?;
                w.toks += w.way.len();
                w.out.push(w.way.iter().map(|i| w.g.toks[*i].clone()).collect());
                return limits::check_clauses(w.out.len());
            }
            for &(id, next) in &w.g.next[s] {
                if next <= w.to {
                    w.way.push(id);
                    walk(w, next)?;
                    w.way.pop();
                }
            }
            Ok(())
        }
        // (the depth was checked by `parts`, or is that of a whole graph)
        if to - from > MAX_DEPTH {
            return Err(EsError::illegal(
                "Exceeded maximum recursion level during graph analysis",
            ));
        }
        let mut w = Walk {
            g: self,
            to,
            way: Vec::new(),
            out: Vec::new(),
            toks: 0,
        };
        walk(&mut w, from)?;
        Ok(w.out)
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Boolean,
    BooleanPrefix,
    Phrase(u32),
    PhrasePrefix(u32),
}

struct Builder<'a, 'b> {
    ctx: &'a ShardCtx<'b>,
    f: &'a FieldDef,
    boost: f32,
    fuzz: Fuzz,
    prefix_length: usize,
    max_expansions: usize,
    transpositions: bool,
    /// multi-word alternatives are phrases (`auto_generate_synonyms_phrase_query`)
    phrases: bool,
}

/// A query of `should` (or, with `and`, of `must`) clauses. (A number of `should` clauses that have to match is also asked
/// for where there are none: nothing is found then, as in Elasticsearch.)
fn bool_of(parts: Vec<Q>, and: bool, msm: Option<J>) -> Q {
    let (must, should) = if and { (parts, vec![]) } else { (vec![], parts) };
    Q::Bool {
        must,
        filter: vec![],
        should,
        must_not: vec![],
        msm,
        boost: 1.0,
    }
}

impl Builder<'_, '_> {
    fn exact_term(&self, term: &str) -> Q {
        Q::Term {
            field: self.f.path.clone(),
            value: J::String(term.to_string()),
            boost: self.boost,
        }
    }

    fn term(&self, term: &str) -> Q {
        if matches!(self.fuzz, Fuzz::None | Fuzz::Fixed(0)) {
            return self.exact_term(term);
        }
        Q::Fuzzy {
            field: self.f.path.clone(),
            value: term.to_string(),
            fuzz: self.fuzz.clone(),
            prefix_length: self.prefix_length,
            max_expansions: self.max_expansions,
            transpositions: self.transpositions,
            boost: self.boost,
        }
    }

    fn prefix(&self, prefix: &str) -> Q {
        self.ctx.last_prefix(self.f, prefix, self.boost)
    }

    /// The terms of one position.
    fn position(&self, mut terms: Vec<String>, prefix: bool) -> Q {
        match terms.len() {
            1 if prefix => self.prefix(&terms[0]),
            1 => self.term(&terms[0]),
            _ => Q::Synonyms {
                field: self.f.path.clone(),
                terms: Arc::new(std::mem::take(&mut terms)),
                boost: self.boost,
            },
        }
    }

    /// A phrase over positions that may hold several terms each.
    fn phrase(&self, toks: &[Tok], slop: u32, last_is_prefix: bool) -> EsResult<Q> {
        let mut positions: Vec<(Vec<String>, u32)> = Vec::new();
        let mut pos = 0;
        for (i, t) in toks.iter().enumerate() {
            if i == 0 || t.incr > 0 {
                pos += if i == 0 { 0 } else { t.incr };
                positions.push((Vec::new(), pos));
            }
            if let Some(p) = positions.last_mut() {
                p.0.push(t.term.clone());
            }
        }
        if last_is_prefix {
            if let Some(p) = positions.last_mut() {
                p.0 = self.ctx.prefixed_terms(self.f, &p.0, self.max_expansions)?;
                if p.0.is_empty() {
                    return Ok(Q::MatchNone);
                }
            }
        }
        if positions.len() == 1 {
            return Ok(bool_of(
                positions[0].0.iter().map(|t| self.exact_term(t)).collect(),
                false,
                None,
            ));
        }
        Ok(Q::MultiPhrase {
            field: self.f.path.clone(),
            positions: Arc::new(positions),
            slop,
            boost: self.boost,
        })
    }

    /// The query of a token stream.
    fn build(&self, toks: Vec<Tok>, kind: Kind, and: bool, msm: Option<J>) -> EsResult<Option<Q>> {
        if toks.len() < 2 {
            let Some(t) = toks.first() else { return Ok(None) };
            return Ok(Some(match kind {
                Kind::PhrasePrefix(slop) => self.phrase(&toks, slop, true)?,
                Kind::BooleanPrefix => self.prefix(&t.term),
                _ => self.term(&t.term),
            }));
        }
        if toks.iter().any(|t| t.len > 1) {
            let g = Graph::new(toks);
            return Ok(match kind {
                Kind::Phrase(slop) => self.graph_phrase(&g, slop, false)?,
                Kind::PhrasePrefix(slop) => self.graph_phrase(&g, slop, true)?,
                Kind::Boolean => Some(self.graph_boolean(&g, false, and, msm)?),
                Kind::BooleanPrefix => Some(self.graph_boolean(&g, true, and, msm)?),
            });
        }
        let positions: u32 = toks.iter().map(|t| t.incr).sum();
        Ok(Some(match kind {
            Kind::Phrase(slop) if positions > 1 => self.phrase(&toks, slop, false)?,
            Kind::PhrasePrefix(slop) => self.phrase(&toks, slop, true)?,
            _ if positions == 1 => self.position(toks.into_iter().map(|t| t.term).collect(), false),
            _ => {
                let mut groups: Vec<Vec<String>> = Vec::new();
                for t in toks {
                    if t.incr > 0 || groups.is_empty() {
                        groups.push(Vec::new());
                    }
                    if let Some(g) = groups.last_mut() {
                        g.push(t.term);
                    }
                }
                let n = groups.len();
                let parts = groups
                    .into_iter()
                    .enumerate()
                    .map(|(i, g)| self.position(g, kind == Kind::BooleanPrefix && i + 1 == n))
                    .collect();
                bool_of(parts, and, msm)
            }
        }))
    }

    fn graph_boolean(&self, g: &Graph, prefix: bool, and: bool, msm: Option<J>) -> EsResult<Q> {
        if g.is_empty() {
            return Ok(Q::MatchNone);
        }
        let mut clauses = Vec::new();
        for (from, to) in g.parts()? {
            let prefix = prefix && to == g.end;
            if !g.has_side_path(from) {
                clauses.push(self.position(g.terms(from), prefix));
                continue;
            }
            let kind = match (self.phrases, prefix) {
                (true, true) => Kind::PhrasePrefix(0),
                (true, false) => Kind::Phrase(0),
                (false, _) => Kind::Boolean,
            };
            let mut ways = Vec::new();
            for s in g.strings(from, to)? {
                ways.extend(self.build(s, kind, true, None)?);
            }
            match ways.len() {
                0 => {}
                1 => clauses.append(&mut ways),
                _ => clauses.push(bool_of(ways, false, None)),
            }
        }
        Ok(bool_of(clauses, and, msm))
    }

    /// The phrase as spans next to each other; with a slop, a phrase for every string of the graph.
    fn graph_phrase(&self, g: &Graph, slop: u32, prefix: bool) -> EsResult<Option<Q>> {
        if g.is_empty() {
            return Ok(Some(Q::MatchNone));
        }
        if slop > 0 {
            let kind = if prefix {
                Kind::PhrasePrefix(slop)
            } else {
                Kind::Phrase(slop)
            };
            let mut ways = Vec::new();
            for s in g.strings(0, g.end)? {
                ways.extend(self.build(s, kind, true, None)?);
            }
            return Ok(Some(bool_of(ways, false, None)));
        }
        let mut clauses = Vec::new();
        for (from, to) in g.parts()? {
            let prefix = prefix && to == g.end;
            if !g.has_side_path(from) {
                clauses.push((0, or(self.span_terms(&g.terms(from), prefix)?)));
                continue;
            }
            let mut ways = Vec::new();
            let mut words_of = 0;
            for s in g.strings(from, to)? {
                let n = s.len();
                let mut row = Vec::with_capacity(n);
                for (i, t) in s.into_iter().enumerate() {
                    let words = self.span_terms(&[t.term], prefix && i + 1 == n)?;
                    words_of += words.len();
                    crate::query::limits::check_clauses(words_of)?;
                    row.push((t.incr.saturating_sub(1), or(words)));
                }
                match row.len() {
                    0 => {}
                    1 if row[0].0 == 0 => ways.push(row.remove(0).1),
                    _ => ways.push(SpanQ::Adjacent(row)),
                }
            }
            clauses.push((0, or(ways)));
        }
        let query = match clauses.len() {
            0 => return Ok(None),
            1 => clauses.remove(0).1,
            _ => SpanQ::Adjacent(clauses),
        };
        Ok(Some(Q::Positional(
            Arc::new(Positional {
                field: self.f.path.clone(),
                query,
                interval_scoring: false,
            }),
            self.boost,
        )))
    }

    fn span_terms(&self, terms: &[String], prefix: bool) -> EsResult<Vec<SpanQ>> {
        let mut out = Vec::new();
        for t in terms {
            // (each string of a graph has its own)
            crate::memgov::check_search("<query>")?;
            let words = match prefix {
                true => self
                    .ctx
                    .prefixed_terms(self.f, std::slice::from_ref(t), self.max_expansions)?,
                false => vec![t.clone()],
            };
            out.extend(words.into_iter().map(|term| SpanQ::Term { term }));
        }
        Ok(out)
    }
}

fn or(mut ways: Vec<SpanQ>) -> SpanQ {
    match ways.len() {
        1 => ways.remove(0),
        _ => SpanQ::Or(ways),
    }
}

impl ShardCtx<'_> {
    /// `split_queries_on_whitespace` of a keyword: a `match` with several words is one of each of them.
    fn words_of_keyword(&self, f: &FieldDef, q: &Q) -> EsResult<Option<Q>> {
        let root = f
            .hidden
            .then(|| self.mapping.get(&f.source_path))
            .flatten()
            .unwrap_or(f);
        let split = root.extra.get("split_queries_on_whitespace") == Some(&serde_json::Value::Bool(true));
        let (query, and, msm, boost) = match q {
            Q::Match {
                query,
                and,
                msm,
                boost,
                analyzer: None,
                ..
            } => (query, and, msm, boost),
            Q::BoolPrefix { query, boost, more, .. } if more.analyzer.is_none() => (query, &more.and, &more.msm, boost),
            _ => return Ok(None),
        };
        // (no text is split for the normalizer every index has)
        let split = split && root.normalizer.as_deref() != Some("lowercase");
        if !split || !query.contains(crate::folding::is_space) {
            return Ok(None);
        }
        let list: Vec<&str> = query
            .split(crate::folding::is_space)
            .filter(|w| !w.is_empty())
            .take(crate::query::limits::MAX_CLAUSE_COUNT + 1)
            .collect();
        crate::query::limits::check_clauses(list.len())?;
        // (without the text: it is as long as all words together)
        let mut form = match q {
            Q::Match { .. } | Q::BoolPrefix { .. } => q.clone(),
            _ => return Ok(None),
        };
        match &mut form {
            Q::Match { query, msm, boost, .. } => (*query, *msm, *boost) = (String::new(), None, 1.0),
            Q::BoolPrefix { query, boost, .. } => (*query, *boost) = (String::new(), 1.0),
            _ => {}
        }
        let one = |word: &str| {
            let mut one = form.clone();
            if let Q::Match { query, .. } | Q::BoolPrefix { query, .. } = &mut one {
                *query = word.to_string();
            }
            one
        };
        let words: Vec<Q> = match (q, list.split_last()) {
            (Q::BoolPrefix { field, .. }, Some((last, before))) => {
                let whole = |w: &&str| match q {
                    Q::BoolPrefix { more, .. } if more.is_fuzzy() => Q::Fuzzy {
                        field: field.clone(),
                        value: w.to_string(),
                        fuzz: more.fuzz.clone(),
                        prefix_length: more.prefix_length,
                        max_expansions: more.max_expansions,
                        transpositions: more.transpositions,
                        boost: 1.0,
                    },
                    _ => Q::Term {
                        field: field.clone(),
                        value: serde_json::Value::String(w.to_string()),
                        boost: 1.0,
                    },
                };
                let ended = query.ends_with(crate::folding::is_space);
                let last = if ended { whole(last) } else { one(last) };
                before.iter().map(whole).chain(std::iter::once(last)).collect()
            }
            _ => list.iter().map(|w| one(w)).collect(),
        };
        if words.is_empty() {
            return Ok(Some(Q::MatchNone));
        }
        // (a query of one word is that word)
        let msm = msm.clone().filter(|_| words.len() > 1);
        let (must, should) = if *and { (words, vec![]) } else { (vec![], words) };
        Ok(Some(Q::Bool {
            must,
            filter: vec![],
            should,
            must_not: vec![],
            msm,
            boost: *boost,
        }))
    }

    /// What a query on a `sparse_vector` field stands for, and a full-text query when its text gives a token graph; `None` when it does not, and the
    /// query is one of a plain row of words.
    pub(crate) fn graph_query(&self, q: &Q) -> EsResult<Option<Q>> {
        if self.elsewhere(q) {
            return Ok(Some(Q::MatchNone));
        }
        if let Some(s) = crate::semantic::form(self, q)? {
            return Ok(Some(s));
        }
        if let Some(s) = crate::sparse::form(self, q) {
            return Ok(Some(s));
        }
        let (field, text, analyzer, boost) = match q {
            Q::Match {
                field,
                query,
                analyzer,
                boost,
                ..
            }
            | Q::MatchPhrase {
                field,
                query,
                analyzer,
                boost,
                ..
            }
            | Q::MatchPhrasePrefix {
                field,
                query,
                analyzer,
                boost,
                ..
            } => (field, query, analyzer.as_deref(), *boost),
            Q::BoolPrefix {
                field,
                query,
                boost,
                more,
            } => (field, query, more.analyzer.as_deref(), *boost),
            _ => return Ok(None),
        };
        let Some(f) = self.mapping.get(field) else {
            return Ok(None);
        };
        if !f.ty.is_text() {
            return self.words_of_keyword(f, q);
        }
        let an = match q {
            Q::MatchPhrase { .. } | Q::MatchPhrasePrefix { .. } => self.phrase_analyzer(f, analyzer)?,
            _ => self.search_analyzer(f, analyzer)?,
        };
        if let Q::BoolPrefix { more, .. } = q {
            // a word with something after it (a space, a stop word) is a whole word, not the start of one; only a
            // text that is a graph takes its last part for a prefix in any case
            let toks = an.analyze(text);
            let whole = toks.last().is_some_and(|t| (t.end as usize) < text.len());
            if whole && (!an.graph || f.shingle != 0 || toks.iter().all(|t| t.len <= 1)) {
                return Ok(Some(Q::Match {
                    field: field.clone(),
                    query: text.clone(),
                    and: more.and,
                    fuzz: more.fuzz.clone(),
                    prefix_length: more.prefix_length,
                    max_expansions: more.max_expansions.max(1),
                    transpositions: more.transpositions,
                    msm: more.msm.clone(),
                    boost,
                    analyzer: more.analyzer.clone(),
                    split_synonyms: false,
                }));
            }
        }
        let fuzzy = matches!(q, Q::BoolPrefix { more, .. } if more.is_fuzzy());
        // (the shingle fields of `search_as_you_type` count words their own way)
        let toks = match stacked(&an, text).filter(|_| f.shingle == 0) {
            Some(toks) => toks,
            None if fuzzy => {
                let size = if f.shingle == 255 { 0 } else { f.shingle };
                toks_of(crate::text::shingle_for(size, an.analyze(text)), true)
            }
            None => return Ok(None),
        };
        let mut b = Builder {
            ctx: self,
            f,
            boost,
            fuzz: Fuzz::None,
            prefix_length: 0,
            max_expansions: 50,
            transpositions: true,
            phrases: true,
        };
        let built = match q {
            Q::Match {
                and,
                fuzz,
                prefix_length,
                max_expansions,
                transpositions,
                msm,
                split_synonyms,
                ..
            } => {
                b.fuzz = fuzz.clone();
                b.prefix_length = *prefix_length;
                b.max_expansions = *max_expansions;
                b.transpositions = *transpositions;
                b.phrases = !*split_synonyms;
                b.build(toks, Kind::Boolean, *and, msm.clone())?
            }
            Q::MatchPhrase { slop, .. } => b.build(toks, Kind::Phrase(*slop), false, None)?,
            Q::MatchPhrasePrefix {
                slop, max_expansions, ..
            } => {
                b.max_expansions = *max_expansions;
                b.build(toks, Kind::PhrasePrefix(*slop), false, None)?
            }
            Q::BoolPrefix { more, .. } => {
                b.fuzz = more.fuzz.clone();
                b.prefix_length = more.prefix_length;
                b.max_expansions = more.max_expansions;
                b.transpositions = more.transpositions;
                b.build(toks, Kind::BooleanPrefix, more.and, more.msm.clone())?
            }
            _ => None,
        }
        .unwrap_or(Q::MatchNone);
        crate::query::check_limits(&built, 0, &mut 0)?;
        Ok(Some(built))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn toks(spec: &str) -> Vec<Tok> {
        // `term:increment:length`
        spec.split(' ')
            .map(|t| {
                let p: Vec<&str> = t.split(':').collect();
                Tok {
                    term: p[0].into(),
                    incr: p[1].parse().unwrap(),
                    len: p[2].parse().unwrap(),
                }
            })
            .collect()
    }

    fn ways(g: &Graph, from: usize, to: usize) -> Vec<String> {
        let s = g.strings(from, to).unwrap();
        s.iter()
            .map(|s| {
                let w: Vec<String> = s.iter().map(|t| format!("{}:{}", t.term, t.incr)).collect();
                w.join(" ")
            })
            .collect()
    }

    #[test]
    fn an_empty_graph_has_no_parts() {
        // (the way of the second token ends nowhere)
        let g = Graph::new(toks("a:1:2 b:1:3"));
        assert!(g.is_empty() && !g.has_side_path(0));
        assert!(g.parts().unwrap().is_empty());
    }

    #[test]
    fn graphs_are_cut_at_the_states_every_way_goes_through() {
        // "the [dns | domain name system] is [down | off]"
        let g = Graph::new(toks(
            "the:1:1 dns:1:3 domain:0:1 name:1:1 system:1:1 is:1:1 down:1:1 off:0:1",
        ));
        assert_eq!(g.parts().unwrap(), vec![(0, 1), (1, 4), (4, 5), (5, 6)]);
        assert!(!g.has_side_path(0) && g.has_side_path(1) && !g.has_side_path(5));
        assert_eq!(ways(&g, 1, 4), vec!["dns:1", "domain:1 name:1 system:1"]);
        assert_eq!(g.terms(5), vec!["down", "off"]);
        assert_eq!(g.strings(0, g.end).unwrap().len(), 4);
    }

    #[test]
    fn a_hole_lengthens_the_token_after_it() {
        // "[wifi | wi fi] . x": one position is missing before `x` and its synonym of two words
        let g = Graph::new(toks("wifi:1:2 wi:0:1 fi:1:1 x:2:2 y:0:1 z:1:1"));
        assert_eq!(g.parts().unwrap(), vec![(0, 2), (2, g.end)]);
        assert_eq!(ways(&g, 2, g.end), vec!["x:2", "y:2 z:1"]);
        // a way that does not reach the end is no way
        let g = Graph::new(toks("a:1:1 b:0:3 c:1:1"));
        assert_eq!(ways(&g, 0, g.end), vec!["b:1"]);
    }

    /// Few ways, each over a long text: Lucene counts the terms of phrases.
    #[test]
    fn ways_are_counted_by_their_words() {
        let graph = |forks: usize| {
            let fork = (0..forks).map(|i| format!("a{i}:1:2 b{i}:0:1 c{i}:1:1"));
            let words = (0..800).map(|i| format!("w{i}:1:1"));
            Graph::new(toks(&fork.chain(words).collect::<Vec<_>>().join(" ")))
        };
        let (few, many) = (graph(2), graph(3));
        assert_eq!(few.strings(0, few.end).unwrap().len(), 4);
        assert!(many.strings(0, many.end).is_err());
    }

    #[test]
    fn endless_ways_are_refused() {
        let many: Vec<String> = (0..20).map(|i| format!("a{i}:1:2 b{i}:0:1 c{i}:1:1")).collect();
        let g = Graph::new(toks(&many.join(" ")));
        assert_eq!(g.parts().unwrap().len(), 20);
        assert!(g.strings(0, g.end).is_err());
    }
}
