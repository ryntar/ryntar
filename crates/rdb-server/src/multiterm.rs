//! Term patterns of the multi-term queries: `prefix`, `wildcard`, `regexp`.
//!
//! A pattern is matched against the terms of a sorted dictionary (text index terms, keyword values). Whatever
//! literal text the pattern starts with narrows the scan to one contiguous range of the dictionary by binary
//! search; only the terms inside it are tested.
//!
//! `regexp` takes the Lucene regular-expression syntax (always anchored at both ends). It is parsed here —
//! so syntax errors are reported the Lucene way and the literal prefix is known — and executed by the `regex`
//! crate's automaton. The optional Lucene operators that need automaton algebra (`~` complement,
//! `&` intersection, `<n-m>` numeric interval) are rejected with a clear error instead of being read as
//! literal characters.
use crate::error::{EsError, EsResult};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

/// The characters a regular expression may have whatever `index.max_regex_length` says (1000 when it says nothing), which
/// is looked at where the query meets an index.
pub const MAX_REGEX_LENGTH: usize = 10_000;
/// The groups and repetitions of repetitions in a regular expression: each may stand in the one before.
const MAX_DEPTH: usize = 1000;
/// Compiled size of a regular expression (states of the automaton, bytes). A pattern over the limit is the
/// analogue of Lucene's `too_complex_to_determinize_exception`.
const REGEX_SIZE_LIMIT: usize = 8 << 20;

#[derive(Clone, Debug)]
// (a pattern has a few of them; the searcher is large on x86-64 only)
#[allow(clippy::large_enum_variant)]
enum Tok {
    /// literal bytes, and a searcher for them (where a `*` before them may resume)
    Lit(Vec<u8>, memchr::memmem::Finder<'static>),
    /// `?` — exactly one character
    One,
    /// `*` — any sequence
    Many,
}

#[derive(Clone, Debug)]
enum Kind {
    /// every term in the prefix range matches
    Prefix,
    Glob(Vec<Tok>),
    /// the regular expression, and the same as a lazy DFA for the dictionary walk (`None`: it could not be
    /// built, every term is tested with the regular expression)
    Regex(regex::Regex, Option<Box<LazyDfa>>),
}

type LazyDfa = regex_automata::hybrid::dfa::DFA;

/// What a pattern was made of.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Source {
    kind: Syntax,
    text: std::sync::Arc<str>,
    case_insensitive: bool,
    /// `max_determinized_states`
    effort: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Syntax {
    Prefix,
    Wildcard,
    Regexp,
}

impl Source {
    /// The pattern with each of its characters as the analyzer of the field makes it, where that gives one token of it
    /// (`Analyzer.normalize` of Lucene: what changes characters one by one, over the whole of the pattern).
    pub fn analyzed(&self, terms: &mut dyn FnMut(&str) -> EsResult<Vec<String>>) -> EsResult<Source> {
        let lowers = terms("Xq")?.first().is_some_and(|t| t.starts_with('x'));
        let mut out = String::with_capacity(self.text.len());
        for c in self.text.chars() {
            if !(c.is_uppercase() || c.is_alphabetic() && !c.is_ascii()) {
                out.push(c);
                continue;
            }
            match terms(c.encode_utf8(&mut [0; 4]))?.as_slice() {
                [one] if !one.is_empty() => out.push_str(one),
                _ if lowers => out.extend(c.to_lowercase()),
                _ => out.push(c),
            }
        }
        Ok(Source {
            text: out.into(),
            ..self.clone()
        })
    }

    /// The bytes of its text.
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.text.len()
    }

    /// The characters of a regular expression, as Java counts them.
    pub fn regexp_len(&self) -> Option<usize> {
        matches!(self.kind, Syntax::Regexp).then(|| self.text.encode_utf16().count())
    }

    pub fn matcher(&self) -> EsResult<TermMatcher> {
        let ci = self.case_insensitive;
        Ok(match self.kind {
            Syntax::Prefix => TermMatcher::prefix(&self.text, ci),
            Syntax::Wildcard => TermMatcher::wildcard(&self.text, ci),
            Syntax::Regexp => TermMatcher::regexp_within(&self.text, ci, self.effort)?,
        })
    }

    /// The pattern with its text as the normalizer of the field makes it. As in Elasticsearch: a regular
    /// expression goes through it whole, the operators and escaped characters of a wildcard pattern stay.
    pub fn normalized(&self, f: &crate::mapping::FieldDef) -> Source {
        let text = match self.kind {
            Syntax::Prefix | Syntax::Regexp => f.normalize(&self.text).into_owned(),
            Syntax::Wildcard => {
                let mut out = String::with_capacity(self.text.len());
                let mut from = 0;
                let mut it = self.text.char_indices();
                while let Some((at, c)) = it.next() {
                    if !matches!(c, '*' | '?' | '\\') {
                        continue;
                    }
                    let end = match c {
                        '\\' => it.next().map_or(self.text.len(), |(i, c)| i + c.len_utf8()),
                        _ => at + 1,
                    };
                    out.push_str(&f.normalize(&self.text[from..at]));
                    out.push_str(&self.text[at..end]);
                    from = end;
                }
                out.push_str(&f.normalize(&self.text[from..]));
                out
            }
        };
        Source {
            text: text.into(),
            ..self.clone()
        }
    }
}

#[derive(Clone, Debug)]
pub struct TermMatcher {
    source: Source,
    /// literal start of every matching term (empty when the pattern does not start with literal text or
    /// ignores case)
    prefix: String,
    kind: Kind,
    /// ASCII letters of the terms match in either case (those of the pattern are in lower case); others as they are, as
    /// `AutomatonQueries` of Elasticsearch has it. (A regular expression knows the cases of all letters.)
    fold: bool,
    /// a literal every matching term holds, to look for over many terms at once ([`TermMatcher::codes`])
    need: Option<Box<Need>>,
}

/// A literal every matching term of a wildcard pattern holds, searched for over the packed bytes of a
/// dictionary chunk.
#[derive(Clone, Debug)]
struct Need {
    find: memchr::memmem::Finder<'static>,
    len: usize,
    shape: Shape,
}

/// What the literal of a [`Need`] decides about a term that holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// `*literal*`: the term matches
    Contains,
    /// `*literal`: the term matches when it ends with the literal
    EndsWith,
    /// anything else: the term is tested
    Test,
}

impl Need {
    /// The literal of a wildcard pattern to search for (`None`: none worth it).
    fn of(toks: &[Tok], fold: bool) -> Option<Box<Need>> {
        let exact = match toks {
            [Tok::Many, Tok::Lit(l, _), Tok::Many] => Some((l, Shape::Contains)),
            [Tok::Many, Tok::Lit(l, _)] => Some((l, Shape::EndsWith)),
            _ => None,
        };
        let (lit, shape) = match exact {
            Some((l, shape)) => (l.clone(), shape),
            _ => {
                // (the literal a case-sensitive pattern starts with is the prefix range already: every term there
                // holds it, so only another one is worth a search)
                let skip = (!fold && matches!(toks.first(), Some(Tok::Lit(..)))) as usize;
                let best = toks[skip..]
                    .iter()
                    .filter_map(|t| match t {
                        Tok::Lit(l, _) => Some(l.clone()),
                        _ => None,
                    })
                    .max_by_key(|l| l.len())?;
                if best.len() < 2 {
                    return None;
                }
                (best, Shape::Test)
            }
        };
        if lit.is_empty() {
            return None;
        }
        let finder = |l: &[u8]| memchr::memmem::Finder::new(l).into_owned();
        Some(Box::new(Need {
            len: lit.len(),
            find: finder(&lit),
            shape,
        }))
    }
}

fn utf8_len(first: u8) -> usize {
    match first {
        0..=0x7f => 1,
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        _ => 4,
    }
}

/// `*?` finds what `?*` does, and a literal after the star can be searched for.
fn stars_last(toks: Vec<Tok>) -> Vec<Tok> {
    let mut out: Vec<Tok> = Vec::with_capacity(toks.len());
    for t in toks {
        match (&t, out.last()) {
            (Tok::Many, Some(Tok::Many)) => {}
            (Tok::One, Some(Tok::Many)) => {
                let star = out.len() - 1;
                out.insert(star, t);
            }
            _ => out.push(t),
        }
    }
    out
}

/// Whether `s` ends with what `toks`, which has no star, stands for.
fn ends_as<const FOLD: bool>(toks: &[Tok], mut s: &[u8]) -> bool {
    for t in toks.iter().rev() {
        let at = match t {
            Tok::Lit(l, _) if s.len() >= l.len() && starts::<FOLD>(&s[s.len() - l.len()..], l) => s.len() - l.len(),
            // (the first byte of the last character)
            Tok::One => match s.iter().rposition(|b| b & 0xc0 != 0x80) {
                Some(at) => at,
                None => return false,
            },
            _ => return false,
        };
        s = &s[..at];
    }
    true
}

fn lit(l: Vec<u8>) -> Tok {
    let f = memchr::memmem::Finder::new(&l).into_owned();
    Tok::Lit(l, f)
}

/// The position of the next try of the token after a `*` at or after `from`: a literal can only match where it
/// occurs (`None`: nowhere), any other token anywhere. With `FOLD` the literal (lower case) is looked for with
/// ASCII letters of any case.
#[inline]
fn resume<const FOLD: bool>(next: Option<&Tok>, s: &[u8], from: usize) -> Option<usize> {
    match next {
        Some(Tok::Lit(l, _)) if FOLD => find_folded(l, &s[from..]).map(|o| from + o),
        Some(Tok::Lit(_, f)) => f.find(&s[from..]).map(|o| from + o),
        _ => Some(from),
    }
}

/// The first position of `l` (lower case, not empty) in `s` with ASCII letters of `s` in either case.
#[inline]
fn find_folded(l: &[u8], s: &[u8]) -> Option<usize> {
    let (first, rest) = l.split_first()?;
    // (a long one could be compared in full at each place)
    if rest.len() > 64 {
        return memchr::memmem::find(&s.to_ascii_lowercase(), l);
    }
    let up = first.to_ascii_uppercase();
    let mut at = 0;
    while at + l.len() <= s.len() {
        let hay = &s[at..=s.len() - l.len()];
        let o = if up == *first {
            memchr::memchr(*first, hay)?
        } else {
            memchr::memchr2(*first, up, hay)?
        };
        let i = at + o;
        if s[i + 1..i + l.len()].eq_ignore_ascii_case(rest) {
            return Some(i);
        }
        at = i + 1;
    }
    None
}

/// Whether `s` starts with `l`; with `FOLD` (`l` in lower case) ASCII letters of `s` in either case.
#[inline]
fn starts<const FOLD: bool>(s: &[u8], l: &[u8]) -> bool {
    if FOLD {
        s.len() >= l.len() && s[..l.len()].eq_ignore_ascii_case(l)
    } else {
        s.starts_with(l)
    }
}

/// Whether `s` ends as a pattern that ends with a literal needs (cheaper than the glob for a term that does not).
#[inline]
fn ends<const FOLD: bool>(toks: &[Tok], s: &[u8]) -> bool {
    match toks.last() {
        Some(Tok::Lit(l, _)) => s.len() >= l.len() && starts::<FOLD>(&s[s.len() - l.len()..], l),
        _ => true,
    }
}

/// The glob `toks` over `s`; with `FOLD` ASCII letters match the literals (lower case) in either case.
fn glob<const FOLD: bool>(toks: &[Tok], s: &[u8]) -> bool {
    let (mut ti, mut si) = (0usize, 0usize);
    // where to resume after the last `*`: (token after it, position it has consumed up to)
    let mut star: Option<(usize, usize)> = None;
    loop {
        let step = match toks.get(ti) {
            Some(Tok::Many) => {
                // (what follows the last star stands at the end, or nowhere)
                let rest = &toks[ti + 1..];
                if !rest.iter().any(|t| matches!(t, Tok::Many)) {
                    return ends_as::<FOLD>(rest, &s[si..]);
                }
                // the positions before the next occurrence of the literal after the star would all fail
                let Some(at) = resume::<FOLD>(toks.get(ti + 1), s, si) else {
                    return false;
                };
                si = at;
                star = Some((ti + 1, si));
                ti += 1;
                continue;
            }
            Some(Tok::One) if si < s.len() => Some(utf8_len(s[si])),
            Some(Tok::Lit(l, _)) if starts::<FOLD>(&s[si..], l) => Some(l.len()),
            None if si == s.len() => return true,
            _ => None,
        };
        match (step, star) {
            (Some(n), _) => {
                si += n;
                ti += 1;
            }
            (None, Some((t, p))) if p < s.len() => {
                let Some(next) = resume::<FOLD>(toks.get(t), s, p + utf8_len(s[p])) else {
                    return false;
                };
                crate::util::paced(1 + ti - t);
                star = Some((t, next));
                ti = t;
                si = next;
            }
            _ => return false,
        }
    }
}

impl TermMatcher {
    pub fn prefix(value: &str, case_insensitive: bool) -> TermMatcher {
        let source = Source {
            kind: Syntax::Prefix,
            text: value.into(),
            case_insensitive,
            effort: EFFORT,
        };
        if case_insensitive {
            let mut toks = vec![lit(value.to_ascii_lowercase().into_bytes())];
            toks.push(Tok::Many);
            return TermMatcher {
                source,
                prefix: String::new(),
                need: Need::of(&toks, true),
                kind: Kind::Glob(toks),
                fold: true,
            };
        }
        TermMatcher {
            source,
            prefix: value.to_string(),
            kind: Kind::Prefix,
            fold: false,
            need: None,
        }
    }

    /// `*` — any sequence, `?` — one character, `\` escapes the next character.
    pub fn wildcard(pattern: &str, case_insensitive: bool) -> TermMatcher {
        let source = Source {
            kind: Syntax::Wildcard,
            text: pattern.into(),
            case_insensitive,
            effort: EFFORT,
        };
        let pattern = if case_insensitive {
            pattern.to_ascii_lowercase()
        } else {
            pattern.to_string()
        };
        let mut toks: Vec<Tok> = Vec::new();
        let mut lits = Vec::new();
        let mut chars = pattern.chars();
        let mut buf = [0u8; 4];
        while let Some(c) = chars.next() {
            let tok = match c {
                '*' => Tok::Many,
                '?' => Tok::One,
                '\\' => {
                    lits.extend_from_slice(chars.next().unwrap_or('\\').encode_utf8(&mut buf).as_bytes());
                    continue;
                }
                c => {
                    lits.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
                    continue;
                }
            };
            if !lits.is_empty() {
                toks.push(lit(std::mem::take(&mut lits)));
            }
            // `**` is `*`
            if !(matches!(tok, Tok::Many) && matches!(toks.last(), Some(Tok::Many))) {
                toks.push(tok);
            }
        }
        if !lits.is_empty() {
            toks.push(lit(lits));
        }
        let toks = stars_last(toks);
        let prefix = match toks.first() {
            Some(Tok::Lit(l, _)) if !case_insensitive => String::from_utf8_lossy(l).into_owned(),
            _ => String::new(),
        };
        TermMatcher {
            source,
            prefix,
            need: Need::of(&toks, case_insensitive),
            kind: Kind::Glob(toks),
            fold: case_insensitive,
        }
    }

    pub fn regexp(pattern: &str, case_insensitive: bool) -> EsResult<TermMatcher> {
        Self::regexp_with(pattern, case_insensitive, true, EFFORT)
    }

    /// [`TermMatcher::regexp`] with the `max_determinized_states` of a request.
    pub fn regexp_within(pattern: &str, case_insensitive: bool, effort: i64) -> EsResult<TermMatcher> {
        Self::regexp_with(pattern, case_insensitive, true, effort)
    }

    /// [`TermMatcher::regexp`]; with `as_glob`, a pattern made only of literal text, `.` and `.*` (or `@`, `.+`)
    /// and matched case-sensitively runs as the wildcard pattern it equals (`.` is one character as `?` is, `.*`
    /// any sequence as `*` is, both anchored at the two ends), whose literal search after a star is faster than
    /// the automaton on patterns that start with `.*`.
    fn regexp_with(pattern: &str, case_insensitive: bool, as_glob: bool, effort: i64) -> EsResult<TermMatcher> {
        let source = Source {
            kind: Syntax::Regexp,
            text: pattern.into(),
            case_insensitive,
            effort,
        };
        let len = pattern.encode_utf16().count();
        if len > MAX_REGEX_LENGTH {
            return Err(EsError::illegal(format!(
                "The length of regex [{}] used in the Regexp Query request has exceeded the allowed maximum of [{MAX_REGEX_LENGTH}].",
                len
            )));
        }
        let mut parser = Parser::new(pattern);
        // (single letters alone, as Elasticsearch: a range of a class and `\w` are what they are)
        parser.fold = case_insensitive;
        let ast = parser.parse()?;
        if as_glob && !case_insensitive {
            let (mut toks, mut lits) = (Vec::new(), Vec::new());
            if ast.glob(&mut toks, &mut lits) {
                if !lits.is_empty() {
                    toks.push(lit(lits));
                }
                let toks = stars_last(toks);
                let prefix = match toks.first() {
                    Some(Tok::Lit(l, _)) => String::from_utf8_lossy(l).into_owned(),
                    _ => String::new(),
                };
                return Ok(TermMatcher {
                    source,
                    prefix,
                    need: Need::of(&toks, false),
                    kind: Kind::Glob(toks),
                    fold: false,
                });
            }
        }
        // (an automaton is made of the parts that are used only, so it is known now whether that ends)
        check_effort(&ast, pattern, false, effort)?;
        // (up to three automata of [`REGEX_SIZE_LIMIT`] each, for as many patterns as the request has)
        crate::memgov::check_search("regexp")?;
        let mut anchored = String::with_capacity(pattern.len() + 16);
        anchored.push_str("^(?:");
        ast.emit(&mut anchored);
        anchored.push_str(")$");
        let re = regex::RegexBuilder::new(&anchored)
            .dot_matches_new_line(true)
            .size_limit(REGEX_SIZE_LIMIT)
            .build()
            .map_err(|e| match e {
                regex::Error::CompiledTooBig(_) => EsError::new(
                    400,
                    "too_complex_to_determinize_exception",
                    format!("Determinizing automaton for regexp [{pattern}] would require too many states"),
                ),
                e => EsError::illegal(format!("failed to compile regexp [{pattern}]: {e}")),
            })?;
        let prefix = if case_insensitive {
            String::new()
        } else {
            ast.literal_prefix().0
        };
        let dfa = LazyDfa::builder()
            .syntax(regex_automata::util::syntax::Config::new().dot_matches_new_line(true))
            .thompson(regex_automata::nfa::thompson::Config::new().nfa_size_limit(Some(REGEX_SIZE_LIMIT)))
            .build(&anchored)
            .ok()
            .map(Box::new);
        Ok(TermMatcher {
            source,
            prefix,
            kind: Kind::Regex(re, dfa),
            fold: false,
            need: None,
        })
    }

    /// What it was made of.
    pub fn source(&self) -> &Source {
        &self.source
    }

    /// Literal start of every matching term (empty when there is none).
    pub fn literal_prefix(&self) -> &str {
        &self.prefix
    }

    #[inline]
    pub fn is_match(&self, term: &str) -> bool {
        match &self.kind {
            Kind::Prefix => term.starts_with(self.prefix.as_str()),
            Kind::Glob(toks) if self.fold => ends::<true>(toks, term.as_bytes()) && glob::<true>(toks, term.as_bytes()),
            Kind::Glob(toks) => ends::<false>(toks, term.as_bytes()) && glob::<false>(toks, term.as_bytes()),
            Kind::Regex(re, _) => crate::util::regex_matches(re, term),
        }
    }

    /// Calls `hit` with the code of every matching value of a sorted dictionary kept in packed chunks, in code
    /// order. `chunk(c)` gives the values of codes `c * chunk_len ..`; `range` is the code range of the values
    /// that start with [`TermMatcher::literal_prefix`] (all of them without one). The values are UTF-8.
    ///
    /// A wildcard pattern with a literal looks for it over the bytes of a whole chunk at once and tests only the
    /// terms that hold it (none for `*literal*` and `*literal`, which the literal decides): matching costs the
    /// search, not a call per term.
    pub fn codes<E>(
        &self,
        range: std::ops::Range<u32>,
        chunk_len: usize,
        mut chunk: impl FnMut(usize) -> Result<rdb_common::sync::Arc<rdb_format::StrVec>, E>,
        mut hit: impl FnMut(u32),
    ) -> Result<(), E> {
        if range.is_empty() {
            return Ok(());
        }
        let test = |b: &[u8]| match std::str::from_utf8(b) {
            Ok(t) => self.is_match(t),
            Err(_) => self.is_match(&String::from_utf8_lossy(b)),
        };
        let mut walk = match &self.kind {
            Kind::Regex(_, Some(dfa)) => Some(DfaWalk::new(dfa)),
            _ => None,
        };
        let mut lower: Vec<u8> = Vec::new();
        let mut cands: Vec<(usize, bool)> = Vec::new();
        let (first, last) = (range.start as usize / chunk_len, (range.end as usize - 1) / chunk_len);
        let mut next = first;
        while next <= last {
            let c = next;
            next += 1;
            let ch = chunk(c)?;
            let base = c * chunk_len;
            let a = (range.start as usize).saturating_sub(base);
            let b = ch.len().min(range.end as usize - base);
            if a >= b {
                continue;
            }
            if matches!(self.kind, Kind::Prefix) {
                (a..b).for_each(|i| hit((base + i) as u32));
                continue;
            }
            let Some(need) = &self.need else {
                let mut i = a;
                while i < b {
                    let t = ch.get(i);
                    crate::util::paced(1 + t.len());
                    i += 1;
                    let m = match walk.as_mut().map(|w| w.feed(t)) {
                        None | Some(Walked::Unknown) => test(t),
                        Some(Walked::Match) => true,
                        Some(Walked::Miss) => false,
                        Some(Walked::Dead(end)) => {
                            let dead = &t[..end];
                            i += run_by(b - i, |k| ch.get(i + k).starts_with(dead));
                            // (a run that reaches the end of the chunk may cover the next ones: the last chunk
                            // that begins with the dead prefix is the first that may hold another term)
                            if i == b && c < last {
                                let (mut lo, mut hi, mut step) = (c, last + 1, 1);
                                while lo + 1 < hi {
                                    let mid = if hi > last {
                                        (lo + step).min(last)
                                    } else {
                                        lo + (hi - lo) / 2
                                    };
                                    if chunk(mid)?.get(0).starts_with(dead) {
                                        lo = mid;
                                        step *= 2;
                                    } else {
                                        hi = mid;
                                    }
                                }
                                next = lo.max(c + 1);
                            }
                            false
                        }
                    };
                    if m {
                        hit((base + i - 1) as u32);
                    }
                }
                continue;
            };
            let (offs, bytes) = ch.arrow_buffers();
            let (from, to) = (offs[a] as usize, offs[b] as usize);
            crate::util::paced(to - from);
            let hay: &[u8] = if self.fold {
                lower.clear();
                lower.extend_from_slice(&bytes[..to]);
                lower.make_ascii_lowercase();
                &lower
            } else {
                &bytes[..to]
            };
            cands.clear();
            let mut t = a;
            let mut at = from;
            while let Some(o) = need.find.find(&hay[at..]) {
                let p = at + o;
                // the term that holds byte `p`
                t += offs[t + 1..=b].partition_point(|&e| e as usize <= p);
                let end = offs[t + 1] as usize;
                // (a literal that runs into the next term: no later one starts in this term and ends in it)
                if p + need.len <= end {
                    match need.shape {
                        Shape::Contains => cands.push((t, true)),
                        Shape::EndsWith => {
                            if &hay[end - need.len..end] == need.find.needle() {
                                cands.push((t, true));
                            }
                        }
                        Shape::Test => cands.push((t, false)),
                    }
                }
                at = end;
                if at >= to {
                    break;
                }
            }
            for &(i, sure) in &cands {
                if sure || test(ch.get(i)) {
                    hit((base + i) as u32);
                }
            }
        }
        Ok(())
    }

    /// Indexes of the matching terms of a dictionary sorted in byte order.
    pub fn matches<'a, S: AsRef<str>>(&'a self, sorted: &'a [S]) -> impl Iterator<Item = usize> + 'a {
        let p = self.prefix.as_bytes();
        let from = sorted.partition_point(|t| t.as_ref().as_bytes() < p);
        let len = sorted[from..].partition_point(|t| t.as_ref().as_bytes().starts_with(p));
        let all = matches!(self.kind, Kind::Prefix);
        let mut walk = match &self.kind {
            Kind::Regex(_, Some(dfa)) => Some(DfaWalk::new(dfa)),
            _ => None,
        };
        let terms = &sorted[from..from + len];
        let mut i = 0;
        std::iter::from_fn(move || {
            while i < terms.len() {
                let t = terms[i].as_ref();
                crate::util::paced(1 + t.len());
                i += 1;
                let hit = match walk.as_mut().map(|w| w.feed(t.as_bytes())) {
                    None => all || self.is_match(t),
                    Some(Walked::Match) => true,
                    Some(Walked::Miss) => false,
                    Some(Walked::Dead(end)) => {
                        i += run_len(&terms[i..], &t.as_bytes()[..end]);
                        false
                    }
                    Some(Walked::Unknown) => self.is_match(t),
                };
                if hit {
                    return Some(from + i - 1);
                }
            }
            None
        })
    }
}

/// What [`DfaWalk::feed`] learned about a term.
enum Walked {
    Match,
    Miss,
    /// no match, nor for any term that starts with the first `n` bytes of this one
    Dead(usize),
    /// the automaton gave up: ask the regular expression
    Unknown,
}

/// Runs the terms of a sorted dictionary, in order, through the lazy DFA of an anchored regular expression.
/// The states after each byte of the previous term are kept, so only the bytes after the prefix a term shares
/// with it are stepped, and a prefix that leads to the dead state rules out every term that starts with it.
struct DfaWalk<'d> {
    dfa: &'d LazyDfa,
    cache: regex_automata::hybrid::dfa::Cache,
    /// `states[k]`: the state after the first `k` bytes of `bytes` (`states[0]` the start state)
    states: Vec<regex_automata::hybrid::LazyStateID>,
    bytes: Vec<u8>,
}

impl<'d> DfaWalk<'d> {
    fn new(dfa: &'d LazyDfa) -> DfaWalk<'d> {
        DfaWalk {
            dfa,
            cache: dfa.create_cache(),
            states: Vec::new(),
            bytes: Vec::new(),
        }
    }

    fn feed(&mut self, t: &[u8]) -> Walked {
        let clears = self.cache.clear_count();
        let r = self.step(t);
        if r.is_none() || self.cache.clear_count() != clears {
            // the cache was cleared: the kept states are no longer valid
            self.states.clear();
            self.bytes.clear();
        }
        r.unwrap_or(Walked::Unknown)
    }

    fn step(&mut self, t: &[u8]) -> Option<Walked> {
        if self.states.is_empty() {
            let cfg = regex_automata::util::start::Config::new().anchored(regex_automata::Anchored::Yes);
            self.states.push(self.dfa.start_state(&mut self.cache, &cfg).ok()?);
            self.bytes.clear();
        }
        let shared = self.bytes.iter().zip(t).take_while(|(a, b)| a == b).count();
        self.bytes.truncate(shared);
        self.states.truncate(shared + 1);
        let mut sid = self.states[shared];
        if sid.is_dead() {
            return Some(Walked::Dead(shared));
        }
        for (k, &b) in t.iter().enumerate().skip(shared) {
            sid = self.dfa.next_state(&mut self.cache, sid, b).ok()?;
            if sid.is_quit() {
                return None;
            }
            self.bytes.push(b);
            self.states.push(sid);
            if sid.is_dead() {
                return Some(Walked::Dead(k + 1));
            }
        }
        let end = self.dfa.next_eoi_state(&mut self.cache, sid).ok()?;
        if end.is_quit() {
            return None;
        }
        Some(if end.is_match() { Walked::Match } else { Walked::Miss })
    }
}

/// The number of leading terms of a sorted slice that start with `p` (an exponential search: the run is
/// usually short).
pub(crate) fn run_len<S: AsRef<str>>(s: &[S], p: &[u8]) -> usize {
    run_by(s.len(), |i| s[i].as_ref().as_bytes().starts_with(p))
}

/// Sorted terms read by number: the dictionary of a segment, as a slice of strings or packed.
pub trait SortedTerms {
    fn len(&self) -> usize;
    fn get(&self, i: usize) -> &str;

    /// Calls `hit` for every term of `range` that may be within `edits` edits of `q` (a superset, in order), when
    /// the dictionary can tell without reading the terms; `false`: it cannot, and nothing was called.
    fn near(&self, _range: std::ops::Range<usize>, _q: &str, _edits: u32, _hit: &mut dyn FnMut(usize, &str)) -> bool {
        false
    }
}

impl<S: AsRef<str>> SortedTerms for [S] {
    fn len(&self) -> usize {
        <[S]>::len(self)
    }
    #[inline]
    fn get(&self, i: usize) -> &str {
        self[i].as_ref()
    }
}

/// The characters of a text as two sets of 32 classes: the classes it holds (low half) and those it holds at least
/// twice (high half). The class of a character is its low five bits, which tells the letters of an alphabet apart
/// (Latin, Cyrillic and Greek lie in runs of at most 32). One edit adds at most one character and removes at most
/// one, a transposition none; so the sets of two texts within `d` edits differ by at most `d` bits each way (a class
/// held `n` times in one text and `m < n` times in the other differs in at most `n - m` bits).
pub fn letters(t: &str) -> u64 {
    let add = |m: u64, c: u32| {
        let bit = 1u64 << (c & 31);
        m | bit | (m & bit) << 32
    };
    if t.is_ascii() {
        t.bytes().fold(0, |m, b| add(m, b as u32))
    } else {
        t.chars().fold(0, |m, c| add(m, c as u32))
    }
}

/// `flags[i]`: whether the sets `sets[i]` and `q` each hold at most `D` bits the other does not.
#[inline]
fn close_sets<const D: usize>(sets: &[u32], q: u32, flags: &mut [u8]) {
    for (f, &t) in flags.iter_mut().zip(sets) {
        let (mut more, mut less) = (t & !q, q & !t);
        for _ in 0..D {
            more &= more.wrapping_sub(1);
            less &= less.wrapping_sub(1);
        }
        *f = ((more | less) == 0) as u8;
    }
}

/// The [`letters`] of the terms of a dictionary, the two halves apart: a search scans the first (four terms per
/// SSE2 register) and looks at the second only for the terms the first lets through.
pub struct LetterSets {
    held: Vec<u32>,
    twice: Vec<u32>,
}

impl LetterSets {
    pub fn of<'a>(terms: impl Iterator<Item = &'a str>, n: usize) -> LetterSets {
        let (mut held, mut twice) = (Vec::with_capacity(n), Vec::with_capacity(n));
        for t in terms {
            crate::util::paced(1);
            let s = letters(t);
            held.push(s as u32);
            twice.push((s >> 32) as u32);
        }
        LetterSets { held, twice }
    }

    pub fn heap_bytes(&self) -> usize {
        (self.held.capacity() + self.twice.capacity()) * 4 + 64
    }

    /// Whether the term `i` and `q` each hold at most `d` bits the other does not, over both halves.
    #[inline]
    fn close(&self, i: usize, q: u64, d: u32) -> bool {
        let s = self.held[i] as u64 | (self.twice[i] as u64) << 32;
        (s & !q).count_ones() <= d && (q & !s).count_ones() <= d
    }
}

/// A dictionary with the [`letters`] of its terms.
pub struct Lettered<'a, D: ?Sized> {
    pub terms: &'a D,
    pub sets: rdb_common::sync::Arc<LetterSets>,
}

impl<D: SortedTerms + ?Sized> SortedTerms for Lettered<'_, D> {
    fn len(&self) -> usize {
        self.terms.len()
    }
    #[inline]
    fn get(&self, i: usize) -> &str {
        self.terms.get(i)
    }
    fn near(&self, range: std::ops::Range<usize>, q: &str, edits: u32, hit: &mut dyn FnMut(usize, &str)) -> bool {
        let scan = match edits {
            1 => close_sets::<1>,
            2 => close_sets::<2>,
            _ => return false,
        };
        let set = letters(q);
        // (a term has at least as many bytes as characters, and at most four for each)
        let chars = q.chars().count();
        let bytes = chars.saturating_sub(edits as usize)..=4 * (chars + edits as usize);
        let mut flags = [0u8; 1024];
        let mut at = range.start;
        while at < range.end {
            let n = (range.end - at).min(flags.len());
            crate::util::paced(n);
            scan(&self.sets.held[at..at + n], set as u32, &mut flags[..n]);
            for (k, eight) in flags[..n].chunks(8).enumerate() {
                if eight.iter().fold(0, |x, f| x | f) == 0 {
                    continue;
                }
                for (j, _) in eight.iter().enumerate().filter(|(_, f)| **f != 0) {
                    let i = at + k * 8 + j;
                    if !self.sets.close(i, set, edits) {
                        continue;
                    }
                    let t = self.terms.get(i);
                    if bytes.contains(&t.len()) {
                        hit(i, t);
                    }
                }
            }
            at += n;
        }
        true
    }
}

/// The number of leading indexes below `n` for which `starts` holds, when it holds for a run from 0 on (an
/// exponential search).
pub(crate) fn run_by(n: usize, starts: impl Fn(usize) -> bool) -> usize {
    let mut hi = 1;
    while hi <= n && starts(hi - 1) {
        hi *= 2;
    }
    let (mut lo, mut hi) = (hi / 2, hi.min(n));
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if starts(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

// ------------------------------------------------------------------ Lucene regular expressions

#[derive(Debug)]
enum Node {
    Lit(String),
    /// `.`
    Any,
    /// `@`
    AnyString,
    /// `#` — matches nothing
    Nothing,
    /// a character class, already in the target syntax
    Class(String),
    Concat(Vec<Node>),
    Alt(Vec<Node>),
    Repeat(Box<Node>, u32, Option<u32>),
}

impl Node {
    fn emit(&self, out: &mut String) {
        match self {
            Node::Lit(s) => out.push_str(&regex::escape(s)),
            Node::Any => out.push('.'),
            Node::AnyString => out.push_str(".*"),
            Node::Nothing => out.push_str(r"\P{any}"),
            Node::Class(c) => out.push_str(c),
            Node::Concat(items) => items.iter().for_each(|n| n.emit(out)),
            Node::Alt(items) => {
                out.push_str("(?:");
                for (i, n) in items.iter().enumerate() {
                    if i > 0 {
                        out.push('|');
                    }
                    n.emit(out);
                }
                out.push(')');
            }
            Node::Repeat(n, min, max) => {
                out.push_str("(?:");
                n.emit(out);
                out.push(')');
                match (min, max) {
                    (0, None) => out.push('*'),
                    (1, None) => out.push('+'),
                    (0, Some(1)) => out.push('?'),
                    (a, None) => out.push_str(&format!("{{{a},}}")),
                    (a, Some(b)) => out.push_str(&format!("{{{a},{b}}}")),
                }
            }
        }
    }

    /// Appends the node as wildcard tokens (literal bytes gathered in `lits` until a wildcard token comes);
    /// `false` when it has another form.
    fn glob(&self, toks: &mut Vec<Tok>, lits: &mut Vec<u8>) -> bool {
        let push = |toks: &mut Vec<Tok>, lits: &mut Vec<u8>, t: Tok| {
            if !lits.is_empty() {
                toks.push(lit(std::mem::take(lits)));
            }
            // (`**` is `*`)
            if !(matches!(t, Tok::Many) && matches!(toks.last(), Some(Tok::Many))) {
                toks.push(t);
            }
        };
        match self {
            Node::Lit(s) => lits.extend_from_slice(s.as_bytes()),
            Node::Any => push(toks, lits, Tok::One),
            Node::AnyString => push(toks, lits, Tok::Many),
            Node::Repeat(n, 0, None) if matches!(**n, Node::Any) => push(toks, lits, Tok::Many),
            Node::Repeat(n, 1, None) if matches!(**n, Node::Any) => {
                push(toks, lits, Tok::One);
                push(toks, lits, Tok::Many);
            }
            Node::Concat(items) => return items.iter().all(|n| n.glob(toks, lits)),
            _ => return false,
        }
        true
    }

    /// (literal text every match starts with, whether the node is exactly that literal)
    fn literal_prefix(&self) -> (String, bool) {
        match self {
            Node::Lit(s) => (s.clone(), true),
            Node::Concat(items) => {
                let mut out = String::new();
                for n in items {
                    let (p, exact) = n.literal_prefix();
                    out.push_str(&p);
                    if !exact {
                        return (out, false);
                    }
                }
                (out, true)
            }
            Node::Repeat(n, min, _) if *min >= 1 => (n.literal_prefix().0, false),
            _ => (String::new(), false),
        }
    }
}

/// The work Lucene puts into making an automaton deterministic before it gives up (`max_determinized_states`).
pub const EFFORT: i64 = 10_000;

/// The `max_determinized_states` of a request.
pub fn effort_of(v: &serde_json::Value) -> EsResult<i64> {
    let n = v.as_i64().or_else(|| v.as_str()?.parse().ok());
    n.filter(|n| i32::try_from(*n).is_ok()).ok_or_else(|| {
        let v = v.as_str().map_or_else(|| v.to_string(), String::from);
        EsError::new(400, "number_format_exception", format!("For input string: \"{v}\""))
    })
}

/// Refuses a pattern whose automaton takes Elasticsearch more than `effort` to make deterministic: `(a|b)*a(a|b){500}`
/// has more states than anyone can count. What is counted is what `Operations.determinize` counts, the states of the
/// automaton in every state of the deterministic one, ten of them for one of `effort`.
fn check_effort(ast: &Node, pattern: &str, case_insensitive: bool, effort: i64) -> EsResult<()> {
    let refused = || {
        EsError::new(
            400,
            "query_shard_exception",
            format!("failed to create query: Determinizing automaton of [{pattern}] would require more than {effort} effort."),
        )
    };
    let nfa = Nfa::new(ast, case_insensitive).ok_or_else(refused)?;
    let most = usize::try_from(effort.saturating_mul(10)).unwrap_or(0);
    match nfa.determinizes(most) {
        true => Ok(()),
        false => Err(refused()),
    }
}

/// A state of an [`Nfa`].
enum St {
    /// one of the characters of a class, then a state
    Char(u32, u32),
    /// any of these states
    Any(Vec<u32>),
    End,
}

/// The automaton of a pattern, as wide as the pattern is long.
struct Nfa {
    states: Vec<St>,
    /// the first and last characters of each class, sorted
    classes: Vec<Vec<(u32, u32)>>,
    names: HashMap<String, u32>,
    case_insensitive: bool,
    start: u32,
}

impl Nfa {
    /// The states an automaton may have (the regular expression itself refuses what is larger).
    const MOST: usize = 1 << 20;

    /// `None`: it is too large.
    fn new(ast: &Node, case_insensitive: bool) -> Option<Nfa> {
        let mut nfa = Nfa {
            states: vec![St::End],
            classes: Vec::new(),
            names: HashMap::new(),
            case_insensitive,
            start: 0,
        };
        nfa.start = nfa.add(ast, 0)?;
        Some(nfa)
    }

    fn push(&mut self, s: St) -> Option<u32> {
        crate::util::paced(1);
        self.states.push(s);
        (self.states.len() <= Nfa::MOST).then_some(self.states.len() as u32 - 1)
    }

    /// The class `text` stands for in the syntax of regular expressions.
    fn class(&mut self, text: String) -> Option<u32> {
        use regex_automata::util::syntax;
        use regex_syntax::hir::{Class, HirKind};
        if let Some(c) = self.names.get(&text) {
            return Some(*c);
        }
        let config = syntax::Config::new()
            .case_insensitive(self.case_insensitive)
            .dot_matches_new_line(true);
        let hir = syntax::parse_with(&text, &config).ok()?;
        let ranges = match hir.kind() {
            HirKind::Class(Class::Unicode(c)) => {
                c.ranges().iter().map(|r| (r.start() as u32, r.end() as u32)).collect()
            }
            HirKind::Class(Class::Bytes(c)) => c.ranges().iter().map(|r| (r.start() as u32, r.end() as u32)).collect(),
            HirKind::Literal(l) => {
                let c = std::str::from_utf8(&l.0).ok()?.chars().next()? as u32;
                vec![(c, c)]
            }
            _ => Vec::new(),
        };
        self.classes.push(ranges);
        self.names.insert(text, self.classes.len() as u32 - 1);
        Some(self.classes.len() as u32 - 1)
    }

    /// The state that reads `n` and goes on with `next`.
    fn add(&mut self, n: &Node, next: u32) -> Option<u32> {
        match n {
            Node::Lit(s) => s.chars().rev().try_fold(next, |next, c| {
                let c = self.class(regex::escape(c.encode_utf8(&mut [0; 4])))?;
                self.push(St::Char(c, next))
            }),
            Node::Any => {
                let c = self.class("(?s:.)".into())?;
                self.push(St::Char(c, next))
            }
            Node::AnyString => self.add(&Node::Repeat(Box::new(Node::Any), 0, None), next),
            Node::Nothing => self.push(St::Any(Vec::new())),
            Node::Class(t) => {
                let c = self.class(t.clone())?;
                self.push(St::Char(c, next))
            }
            Node::Concat(items) => items.iter().rev().try_fold(next, |next, n| self.add(n, next)),
            Node::Alt(items) => {
                let to = items.iter().map(|n| self.add(n, next)).collect::<Option<Vec<u32>>>()?;
                self.push(St::Any(to))
            }
            Node::Repeat(n, min, max) => {
                let mut at = next;
                match max {
                    None => {
                        at = self.push(St::Any(Vec::new()))?;
                        let body = self.add(n, at)?;
                        self.states[at as usize] = St::Any(vec![body, next]);
                    }
                    Some(max) => {
                        for _ in *min..*max {
                            let body = self.add(n, at)?;
                            at = self.push(St::Any(vec![body, next]))?;
                        }
                    }
                }
                for _ in 0..*min {
                    let (was, states) = (at, self.states.len());
                    at = self.add(n, at)?;
                    // (an empty text is no state: another one of it changes nothing, and repeats of repeats multiply)
                    if at == was && self.states.len() == states {
                        break;
                    }
                }
                Some(at)
            }
        }
    }

    /// Whether the states of the automaton in all states of the deterministic one are fewer than `most`.
    fn determinizes(&self, most: usize) -> bool {
        // the characters no class tells apart, as the classes that hold them
        let mut ends: Vec<u32> = self.classes.iter().flatten().flat_map(|r| [r.0, r.1 + 1]).collect();
        ends.sort_unstable();
        ends.dedup();
        let mut kinds: HashMap<Vec<u32>, u32> = HashMap::new();
        let mut held: Vec<Vec<u32>> = vec![Vec::new(); self.classes.len()];
        for c in ends {
            crate::util::paced(self.classes.len());
            let classes = self.classes.iter().enumerate();
            let of: Vec<u32> = classes
                .filter(|(_, r)| {
                    let at = r.partition_point(|r| r.1 < c);
                    r.get(at).is_some_and(|r| r.0 <= c)
                })
                .map(|(i, _)| i as u32)
                .collect();
            let next = kinds.len() as u32;
            if let std::collections::hash_map::Entry::Vacant(e) = kinds.entry(of) {
                e.key().iter().for_each(|&i| held[i as usize].push(next));
                e.insert(next);
            }
        }
        let first: Rc<[u32]> = [self.start].into();
        let mut seen = HashSet::from([first.clone()]);
        let mut left = vec![first];
        let (mut spent, mut single) = (0usize, true);
        let mut marks = vec![0u32; self.states.len()];
        let mut round = 0;
        let mut open: Vec<u32> = Vec::new();
        let mut to: Vec<(u32, u32)> = Vec::new();
        while let Some(set) = left.pop() {
            spent += set.len();
            single &= set.len() < 2;
            // (one that is deterministic as it is is left as it is)
            if spent >= most && !single {
                return false;
            }
            crate::memgov::made(set.len() * 4 + 64, "regexp");
            round += 1;
            open.extend_from_slice(&set);
            to.clear();
            while let Some(s) = open.pop() {
                if std::mem::replace(&mut marks[s as usize], round) == round {
                    continue;
                }
                crate::util::paced(1);
                match &self.states[s as usize] {
                    St::Char(c, next) => {
                        // (64 MB of pairs: no expression that anybody means has as many ways to go on)
                        if to.len() + held[*c as usize].len() > 8 << 20 {
                            return false;
                        }
                        to.extend(held[*c as usize].iter().map(|k| (*k, *next)));
                    }
                    St::Any(next) => open.extend_from_slice(next),
                    St::End => {}
                }
            }
            crate::util::paced(4 * to.len());
            to.sort_unstable();
            to.dedup();
            for one in to.chunk_by(|a, b| a.0 == b.0) {
                let set: Rc<[u32]> = one.iter().map(|t| t.1).collect();
                if seen.insert(set.clone()) {
                    left.push(set);
                }
            }
        }
        true
    }
}

struct Parser<'a> {
    src: &'a str,
    chars: Vec<char>,
    pos: usize,
    /// a letter stands for both of its cases
    fold: bool,
    /// see [`Parser::deeper`]
    depth: usize,
}

impl<'a> Parser<'a> {
    /// The node of a text that is matched as it is.
    fn lit(&self, s: String) -> Node {
        if !self.fold || s.is_empty() {
            return Node::Lit(s);
        }
        let one = |c: char| {
            let all = cases(c);
            if all.len() < 2 {
                return Node::Lit(c.to_string());
            }
            let mut out = String::from("[");
            all.into_iter().for_each(|c| Self::class_char(&mut out, c));
            out.push(']');
            Node::Class(out)
        };
        let mut all: Vec<Node> = s.chars().map(one).collect();
        match all.len() {
            1 => all.remove(0),
            _ => Node::Concat(all),
        }
    }

    fn new(src: &'a str) -> Self {
        Parser {
            src,
            chars: src.chars().collect(),
            pos: 0,
            fold: false,
            depth: 0,
        }
    }

    fn err(&self, what: &str) -> EsError {
        EsError::illegal(format!(
            "failed to parse regexp [{}]: {what} at position {}",
            self.src, self.pos
        ))
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn eat(&mut self, c: char) -> bool {
        if self.peek() == Some(c) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse(mut self) -> EsResult<Node> {
        if self.chars.is_empty() {
            return Ok(Node::Lit(String::new()));
        }
        let n = self.union()?;
        if self.pos < self.chars.len() {
            return Err(self.err("end-of-string expected"));
        }
        Ok(n)
    }

    fn union(&mut self) -> EsResult<Node> {
        let mut alts = vec![self.concat()?];
        while self.eat('|') {
            alts.push(self.concat()?);
        }
        Ok(if alts.len() == 1 {
            alts.remove(0)
        } else {
            Node::Alt(alts)
        })
    }

    fn concat(&mut self) -> EsResult<Node> {
        let mut items: Vec<Node> = Vec::new();
        while let Some(c) = self.peek() {
            // (the first character of a branch is one, whatever it is)
            if (c == '|' || c == ')') && !items.is_empty() {
                break;
            }
            if c == '&' {
                return Err(EsError::unsupported(
                    "regexp intersection operator [&] (escape it to match the character)",
                ));
            }
            let n = self.repeat()?;
            // adjacent literals form one literal: a longer dictionary prefix and a simpler program
            match (items.last_mut(), n) {
                (Some(Node::Lit(a)), Node::Lit(b)) => a.push_str(&b),
                (_, n) => items.push(n),
            }
        }
        Ok(match items.len() {
            0 => return Err(self.err("unexpected end-of-string")),
            1 => items.remove(0),
            _ => Node::Concat(items),
        })
    }

    fn number(&mut self) -> Option<u32> {
        let start = self.pos;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.pos += 1;
        }
        self.chars[start..self.pos].iter().collect::<String>().parse().ok()
    }

    fn repeat(&mut self) -> EsResult<Node> {
        let mut n = self.simple()?;
        loop {
            n = match self.peek() {
                Some('?') => Node::Repeat(Box::new(n), 0, Some(1)),
                Some('*') => Node::Repeat(Box::new(n), 0, None),
                Some('+') => Node::Repeat(Box::new(n), 1, None),
                Some('{') => {
                    self.pos += 1;
                    let min = self.number().ok_or_else(|| self.err("integer expected"))?;
                    let max = if self.eat(',') {
                        if self.peek() == Some('}') {
                            None
                        } else {
                            Some(self.number().ok_or_else(|| self.err("integer expected"))?)
                        }
                    } else {
                        Some(min)
                    };
                    if !self.eat('}') {
                        return Err(self.err("expected '}'"));
                    }
                    if let Some(max) = max.filter(|m| *m < min) {
                        return Err(self.err(&format!("invalid repetition range(out of order): {min}..{max}")));
                    }
                    n = Node::Repeat(Box::new(n), min, max);
                    self.deeper()?;
                    continue;
                }
                _ => return Ok(n),
            };
            self.pos += 1;
            self.deeper()?;
        }
    }

    /// Counts a part that others are in.
    fn deeper(&mut self) -> EsResult<()> {
        self.depth += 1;
        match self.depth > MAX_DEPTH {
            true => Err(EsError::unsupported(format!(
                "a regexp of more than {MAX_DEPTH} groups and repetitions"
            ))),
            false => Ok(()),
        }
    }

    /// The character after a backslash as itself: a letter has to be one of the classes.
    fn escaped(&self, c: char) -> EsResult<char> {
        match c.is_ascii_alphabetic() {
            true => Err(self.err(&format!("invalid character class \\{}", c as u32))),
            false => Ok(c),
        }
    }

    /// `\d`, `\w`, `\s` and their negations (Lucene 9 predefined classes); `None` — an ordinary escaped character.
    fn predefined(c: char) -> Option<&'static str> {
        Some(match c {
            'd' => "[0-9]",
            'D' => "[^0-9]",
            's' => r"[ \t\n\r]",
            'S' => r"[^ \t\n\r]",
            'w' => "[A-Za-z0-9_]",
            'W' => "[^A-Za-z0-9_]",
            _ => return None,
        })
    }

    fn class_char(out: &mut String, c: char) {
        // everything the target syntax gives a meaning inside brackets is escaped
        if matches!(c, '\\' | ']' | '[' | '^' | '-' | '&' | '~') {
            out.push('\\');
        }
        out.push(c);
    }

    fn class(&mut self) -> EsResult<Node> {
        let mut out = String::from("[");
        if self.eat('^') {
            out.push('^');
        }
        let mut any = false;
        loop {
            let Some(c) = self.peek() else {
                return Err(self.err("expected ']'"));
            };
            if c == ']' && any {
                self.pos += 1;
                break;
            }
            self.pos += 1;
            let lo = if c == '\\' {
                let e = self.peek().ok_or_else(|| self.err("unexpected end-of-string"))?;
                self.pos += 1;
                if let Some(p) = Self::predefined(e) {
                    // a class inside a class: the target syntax nests bracket expressions
                    out.push_str(p);
                    any = true;
                    continue;
                }
                self.escaped(e)?
            } else {
                c
            };
            Self::class_char(&mut out, lo);
            if c != '\\' && self.peek() == Some('-') {
                self.pos += 1;
                let mut hi = self.peek().ok_or_else(|| self.err("unexpected end-of-string"))?;
                self.pos += 1;
                if hi == '\\' {
                    hi = self.peek().ok_or_else(|| self.err("unexpected end-of-string"))?;
                    self.pos += 1;
                }
                if hi < lo {
                    return Err(self.err("illegal character range"));
                }
                out.push('-');
                Self::class_char(&mut out, hi);
            } else if self.fold {
                cases(lo)
                    .into_iter()
                    .filter(|c| *c != lo)
                    .for_each(|c| Self::class_char(&mut out, c));
            }
            any = true;
        }
        out.push(']');
        Ok(Node::Class(out))
    }

    fn simple(&mut self) -> EsResult<Node> {
        let c = self.peek().ok_or_else(|| self.err("unexpected end-of-string"))?;
        self.pos += 1;
        Ok(match c {
            '.' => Node::Any,
            '@' => Node::AnyString,
            '#' => Node::Nothing,
            '[' => self.class()?,
            '(' => {
                if self.eat(')') {
                    Node::Lit(String::new())
                } else {
                    self.deeper()?;
                    let n = self.union()?;
                    if !self.eat(')') {
                        return Err(self.err("expected ')'"));
                    }
                    n
                }
            }
            '"' => {
                let start = self.pos;
                while self.peek().is_some_and(|c| c != '"') {
                    self.pos += 1;
                }
                let s: String = self.chars[start..self.pos].iter().collect();
                if !self.eat('"') {
                    return Err(self.err("expected '\"'"));
                }
                self.lit(s)
            }
            '\\' => {
                let e = self.peek().ok_or_else(|| self.err("unexpected end-of-string"))?;
                self.pos += 1;
                match Self::predefined(e) {
                    Some(p) => Node::Class(p.to_string()),
                    None => self.lit(self.escaped(e)?.to_string()),
                }
            }
            '~' => {
                return Err(EsError::unsupported(
                    "regexp complement operator [~] (escape it to match the character)",
                ))
            }
            '<' => {
                return Err(EsError::unsupported(
                    "regexp interval operator [<n-m>] (escape [<] to match the character)",
                ))
            }
            // (an operator with nothing before it is a character as any other)
            c => self.lit(c.to_string()),
        })
    }
}

/// The characters that are `c` whatever the case (the simple folding of Unicode, as `RegExp` of Lucene has it: `s` is
/// `ſ` too).
fn cases(c: char) -> Vec<char> {
    let one = regex_syntax::hir::ClassUnicodeRange::new(c, c);
    let mut all = regex_syntax::hir::ClassUnicode::new([one]);
    // (without the tables of the cases every letter has one)
    let _ = all.try_case_fold_simple();
    all.iter().flat_map(|r| r.start()..=r.end()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The matcher as it was before literals were searched for: every position after a `*` is tried.
    fn glob_reference(toks: &[Tok], s: &[u8]) -> bool {
        let (mut ti, mut si) = (0usize, 0usize);
        let mut star: Option<(usize, usize)> = None;
        loop {
            let step = match toks.get(ti) {
                Some(Tok::Many) => {
                    star = Some((ti + 1, si));
                    ti += 1;
                    continue;
                }
                Some(Tok::One) if si < s.len() => Some(utf8_len(s[si])),
                Some(Tok::Lit(l, _)) if s[si..].starts_with(l) => Some(l.len()),
                None if si == s.len() => return true,
                _ => None,
            };
            match (step, star) {
                (Some(n), _) => {
                    si += n;
                    ti += 1;
                }
                (None, Some((t, p))) if p < s.len() => {
                    let next = p + utf8_len(s[p]);
                    star = Some((t, next));
                    ti = t;
                    si = next;
                }
                _ => return false,
            }
        }
    }

    #[test]
    fn dictionary_walk_of_a_regexp_finds_what_the_regexp_matches() {
        let alphabet = ['a', 'b', 'c', 'é', 'A', '\n'];
        let mut seed = 0x1234_5678_9abc_def1u64;
        let mut next = move |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let patterns = [
            "a.*",
            ".*b",
            "[a-b]+c",
            "(ab|ba)*",
            "a?b?c?",
            ".*é.*",
            "[^a]*",
            "ab{1,3}c?",
            "a|bc|cab",
            "#",
            "@",
            ".",
            "(a|é)(b|c)*a",
            "[abc]{2}",
            ".*(aa|bb).*",
            "c[a-c]*é",
        ];
        for p in patterns {
            for ci in [false, true] {
                let m = TermMatcher::regexp_with(p, ci, false, EFFORT).unwrap();
                let Kind::Regex(re, Some(_)) = &m.kind else {
                    panic!("no automaton for {p}")
                };
                for _ in 0..40 {
                    let mut dict: Vec<String> = (0..next(300))
                        .map(|_| (0..next(7)).map(|_| alphabet[next(alphabet.len())]).collect())
                        .collect();
                    dict.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
                    dict.dedup();
                    let got: Vec<usize> = m.matches(&dict).collect();
                    let want: Vec<usize> = (0..dict.len())
                        .filter(|i| dict[*i].starts_with(m.literal_prefix()) && re.is_match(&dict[*i]))
                        .collect();
                    assert_eq!(got, want, "{p} ci {ci}");
                }
            }
        }
    }

    /// Regular expressions of literals, `.`, `.*`, `.+` and `@` run as wildcard patterns and match what the
    /// automaton matches; the others (and case-insensitive ones) keep the automaton.
    #[test]
    fn regexps_that_are_wildcards_match_as_the_automaton() {
        let alphabet = ['a', 'b', 'é', 'A', '\n', '.', '*'];
        let parts = ["a", "b", "é", "ab", ".", ".*", ".+", "@", "\\.", "\\*", "\"a*\""];
        let mut seed = 0x51ed_270b_27a9_4f3du64;
        let mut next = move |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let mut globs = 0;
        for _ in 0..400 {
            let pattern: String = (0..next(5)).map(|_| parts[next(parts.len())]).collect();
            let fast = TermMatcher::regexp(&pattern, false).unwrap();
            let slow = TermMatcher::regexp_with(&pattern, false, false, EFFORT).unwrap();
            assert!(matches!(slow.kind, Kind::Regex(..)));
            globs += matches!(fast.kind, Kind::Glob(_)) as u32;
            assert_eq!(fast.literal_prefix(), slow.literal_prefix(), "{pattern:?}");
            let mut dict: Vec<String> = (0..next(200))
                .map(|_| (0..next(6)).map(|_| alphabet[next(alphabet.len())]).collect())
                .collect();
            dict.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            dict.dedup();
            let got: Vec<usize> = fast.matches(&dict).collect();
            let want: Vec<usize> = slow.matches(&dict).collect();
            assert_eq!(got, want, "{pattern:?}");
            for t in &dict {
                assert_eq!(fast.is_match(t), slow.is_match(t), "{pattern:?} {t:?}");
            }
        }
        assert!(globs > 300, "{globs}");
        for p in ["a|b", "[ab].*", "a*", "(ab)+", "a.{2}"] {
            assert!(
                matches!(TermMatcher::regexp(p, false).unwrap().kind, Kind::Regex(..)),
                "{p}"
            );
        }
        assert!(matches!(
            TermMatcher::regexp(".*b", true).unwrap().kind,
            Kind::Regex(..)
        ));
        assert!(matches!(TermMatcher::regexp(".*b", false).unwrap().kind, Kind::Glob(_)));
    }

    #[test]
    fn literal_search_after_star_matches_like_trying_every_position() {
        let alphabet = ['a', 'b', 'é', 'A', 'É', 'B', 'a', 'B'];
        let pattern_chars = ['a', 'b', 'é', 'A', 'B', '*', '?', '*'];
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        for _ in 0..3000 {
            let pattern: String = (0..next(7)).map(|_| pattern_chars[next(pattern_chars.len())]).collect();
            for ci in [false, true] {
                let m = TermMatcher::wildcard(&pattern, ci);
                let Kind::Glob(toks) = &m.kind else { unreachable!() };
                for _ in 0..30 {
                    let term: String = (0..next(9)).map(|_| alphabet[next(alphabet.len())]).collect();
                    let folded = if ci { term.to_ascii_lowercase() } else { term.clone() };
                    let want = glob_reference(toks, folded.as_bytes());
                    assert_eq!(glob::<false>(toks, folded.as_bytes()), want, "{pattern:?} {term:?}");
                    assert_eq!(m.is_match(&term), want, "{pattern:?} {term:?} ci {ci}");
                }
            }
        }
    }

    /// The answers of Elasticsearch 9.5.7: only ASCII letters have two cases, but in regular expressions.
    #[test]
    fn letters_outside_ascii_have_one_case() {
        let mut dict = [
            "ΟΔΟΣΑ",
            "ΟΔΟΣ",
            "οδος",
            "οδοσ",
            "İstanbul",
            "istanbul",
            "ISTANBUL",
            "Éa",
            "éa",
            "KELVIN\u{212a}",
            "ſa",
            "Sa",
        ];
        dict.sort_unstable();
        for (p, found) in [
            ("ΟΔΟΣ", &["ΟΔΟΣ", "ΟΔΟΣΑ"][..]),
            ("οδος", &["οδος"]),
            ("İ", &["İstanbul"]),
            ("i", &["ISTANBUL", "istanbul"]),
            ("É", &["Éa"]),
            ("kelvin\u{212a}", &["KELVIN\u{212a}"]),
            ("kelvink", &[]),
            ("s", &["Sa"]),
        ] {
            assert_eq!(hits(&TermMatcher::prefix(p, true), &dict), found, "{p}");
            assert_eq!(
                hits(&TermMatcher::wildcard(&format!("{p}*"), true), &dict),
                found,
                "{p}"
            );
        }
        let re = TermMatcher::regexp("É.*", true).unwrap();
        assert_eq!(hits(&re, &dict), ["Éa", "éa"]);
    }

    /// [`TermMatcher::codes`] over packed chunks gives the codes [`TermMatcher::matches`] gives over the whole
    /// dictionary: wildcards of every shape, case-insensitive ones, regular expressions, prefixes.
    #[test]
    fn packed_chunks_match_as_the_walk_of_the_dictionary() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = move |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let alphabet = ["a", "b", "ab", "A", "B", "é", "É", "\u{130}", "\u{212a}", "k", "ß", "-"];
        let patterns: &[(&str, bool)] = &[
            ("*ab*", false),
            ("*ab*", true),
            ("*ab", false),
            ("*ab", true),
            ("*k*", true),
            ("*k", true),
            ("*éa*", true),
            ("*É*", true),
            ("ab*a*", false),
            ("a*b", false),
            ("a*b", true),
            ("*a?b*", false),
            ("*a?b*", true),
            ("ab", false),
            ("ab", true),
            ("*", false),
            ("*\\**", false),
            ("", true),
            ("*i*", true),
        ];
        let regexes = [
            ".*ab",
            "a.*b",
            "[ab]+k",
            ".*(ab|ba).*",
            "ab.*",
            "(a|b)*",
            ".*b.*a.*",
            "[Ak\\-]b.*",
            "é.*",
        ];
        for round in 0..60 {
            let len = 1 + next(40);
            let mut dict: Vec<String> = (0..len)
                .map(|_| (0..next(7)).map(|_| alphabet[next(alphabet.len())]).collect::<String>())
                .collect();
            dict.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            dict.dedup();
            let chunk_len = 1 + next(5);
            let chunks: Vec<rdb_common::sync::Arc<rdb_format::StrVec>> = dict
                .chunks(chunk_len)
                .map(|c| rdb_common::sync::Arc::new(rdb_format::StrVec::from_iter(c.iter().map(|s| s.as_bytes()))))
                .collect();
            let mut ms: Vec<(String, TermMatcher)> = patterns
                .iter()
                .map(|(p, ci)| (format!("wildcard {p} {ci}"), TermMatcher::wildcard(p, *ci)))
                .collect();
            for r in regexes {
                for ci in [false, true] {
                    ms.push((format!("regexp {r} {ci}"), TermMatcher::regexp(r, ci).unwrap()));
                }
            }
            ms.push(("prefix a".into(), TermMatcher::prefix("a", false)));
            ms.push(("prefix ab ci".into(), TermMatcher::prefix("ab", true)));
            for (name, m) in &ms {
                let want: Vec<u32> = m.matches(&dict).map(|i| i as u32).collect();
                let p = m.literal_prefix().as_bytes();
                let lo = dict.partition_point(|t| t.as_bytes() < p) as u32;
                let hi = dict.partition_point(|t| t.as_bytes() < p || t.as_bytes().starts_with(p)) as u32;
                let mut got = Vec::new();
                m.codes(lo..hi, chunk_len, |c| Ok::<_, ()>(chunks[c].clone()), |c| got.push(c))
                    .unwrap();
                assert_eq!(got, want, "round {round} {name} {dict:?}");
            }
        }
    }

    fn hits(m: &TermMatcher, dict: &[&str]) -> Vec<String> {
        m.matches(dict).map(|i| dict[i].to_string()).collect()
    }

    const DICT: [&str; 9] = ["", "Bar", "a", "ab", "abc", "abd", "b", "bar", "x*y"];

    #[test]
    fn wildcard_patterns() {
        let w = |p: &str| hits(&TermMatcher::wildcard(p, false), &DICT);
        assert_eq!(w("ab*"), ["ab", "abc", "abd"]);
        assert_eq!(w("ab?"), ["abc", "abd"]);
        assert_eq!(w("*"), DICT);
        assert_eq!(w("?"), ["a", "b"]);
        assert_eq!(w("*b*"), ["ab", "abc", "abd", "b", "bar"]);
        assert_eq!(w("a*c"), ["abc"]);
        assert_eq!(w("**a**r**"), ["Bar", "bar"]);
        assert_eq!(w(r"x\*y"), ["x*y"]);
        assert_eq!(w(""), [""]);
        assert_eq!(hits(&TermMatcher::wildcard("BA?", true), &DICT), ["Bar", "bar"]);
        // `?` is one character, not one byte
        let uni = ["δα", "δ", "δομ", "ξη"];
        let mut sorted = uni;
        sorted.sort_unstable();
        assert_eq!(hits(&TermMatcher::wildcard("δ?", false), &sorted), ["δα"]);
        assert_eq!(hits(&TermMatcher::wildcard("?η", false), &sorted), ["ξη"]);
    }

    #[test]
    fn prefix_patterns() {
        assert_eq!(hits(&TermMatcher::prefix("ab", false), &DICT), ["ab", "abc", "abd"]);
        assert_eq!(hits(&TermMatcher::prefix("", false), &DICT), DICT);
        assert_eq!(hits(&TermMatcher::prefix("BA", true), &DICT), ["Bar", "bar"]);
    }

    #[test]
    fn regexp_patterns() {
        let r = |p: &str| hits(&TermMatcher::regexp(p, false).unwrap(), &DICT);
        // anchored at both ends
        assert_eq!(r("ab"), ["ab"]);
        assert_eq!(r("ab."), ["abc", "abd"]);
        assert_eq!(r("ab.*"), ["ab", "abc", "abd"]);
        assert_eq!(r("a(b|bc)"), ["ab", "abc"]);
        assert_eq!(r("ab[c-d]"), ["abc", "abd"]);
        assert_eq!(r("ab[^c]"), ["abd"]);
        assert_eq!(r("[ab]{1,2}"), ["a", "ab", "b"]);
        assert_eq!(r("a?b+a?r?"), ["ab", "b", "bar"]);
        assert_eq!(r("@"), DICT);
        assert_eq!(r("#"), Vec::<String>::new());
        assert_eq!(r("()"), [""]);
        assert_eq!(r(r#""x*y""#), ["x*y"]);
        assert_eq!(r(r"x\*y"), ["x*y"]);
        assert_eq!(r(r"\w+"), ["Bar", "a", "ab", "abc", "abd", "b", "bar"]);
        assert_eq!(hits(&TermMatcher::regexp("BAR", true).unwrap(), &DICT), ["Bar", "bar"]);
        // the literal start narrows the scan
        assert_eq!(TermMatcher::regexp("ab(c|d)x", false).unwrap().prefix, "ab");
        assert_eq!(TermMatcher::regexp("(ab)+c", false).unwrap().prefix, "ab");
        assert_eq!(TermMatcher::regexp("a|b", false).unwrap().prefix, "");
    }

    #[test]
    fn regexp_errors() {
        for bad in ["(", "a)", "[a", "a{2", "a{3,1}", r"a\", r"\bfoo", r"a\tb", r"[\n]"] {
            assert_eq!(
                TermMatcher::regexp(bad, false).err().map(|e| e.status),
                Some(400),
                "{bad}"
            );
        }
        assert!(TermMatcher::regexp("*a", false).is_ok());
        for unsupported in ["~a", "a&b", "<1-10>"] {
            let e = TermMatcher::regexp(unsupported, false).unwrap_err();
            assert!(e.reason.starts_with("not supported"), "{unsupported}: {}", e.reason);
        }
        assert!(TermMatcher::regexp(&"a".repeat(MAX_REGEX_LENGTH + 1), false).is_err());
        let many = TermMatcher::regexp("a{1001}", false).unwrap();
        assert!(many.is_match(&"a".repeat(1001)) && !many.is_match(&"a".repeat(1000)));
        // (neither depth nor length ends the process)
        for deep in [
            "(".repeat(5000) + &")".repeat(5000),
            "a".to_string() + &"*".repeat(9000),
        ] {
            assert_eq!(TermMatcher::regexp(&deep, false).err().map(|e| e.status), Some(400));
        }
        for huge in ["a{4294967295}", "((a{65535}){65535}){65535}", "(a|b{0,4000000000})*"] {
            let e = TermMatcher::regexp(huge, false).unwrap_err();
            assert!(e.reason.contains("effort"), "{huge}: {}", e.reason);
        }
        // a pattern whose automaton would be huge is refused, not compiled
        let e = TermMatcher::regexp("((a|b|c|d){1000}){1000}", false).unwrap_err();
        assert!(e.reason.contains("effort"), "{}", e.reason);
    }

    /// Patterns are refused where Elasticsearch 9.5.7 refuses them (asked from it).
    #[test]
    fn automata_that_grow_too_large_are_refused() {
        let ok = |p: &str, effort: i64| match TermMatcher::regexp_within(p, false, effort) {
            Ok(_) => true,
            Err(e) => {
                assert!(e.status == 400 && e.reason.contains("effort"), "{p}: {}", e.reason);
                false
            }
        };
        for (p, up_to) in [
            ("(a|b)*a(a|b){N}", 12),
            ("[ab]*a[ab]{N}", 12),
            (".*a.{N}", 12),
            ("(a?){N}", 300),
        ] {
            assert!(ok(&p.replace('N', &up_to.to_string()), EFFORT), "{p}");
            let more = if up_to == 300 { 500 } else { up_to + 1 };
            assert!(!ok(&p.replace('N', &more.to_string()), EFFORT), "{p}");
        }
        assert!(!ok("(a|b)*a(a|b){500}", EFFORT));
        for p in [
            "(abc){900}",
            "(ab|a|b)*",
            "(.*a){20}",
            "(a*)*b",
            "a{1,900}",
            "(a|ab|abc){200}",
        ] {
            assert!(ok(p, EFFORT), "{p}");
        }
        let six = "(a|b)*a(a|b){6}";
        assert!([0, 1, 5, 50, -1].iter().all(|n| !ok(six, *n)) && ok(six, 100));
        assert!(ok("abc", 0));
    }

    /// Characters after a star are counted, not tried from every place.
    #[test]
    fn many_single_characters_after_a_star() {
        let long = "a".repeat(32_000) + "b";
        let marks = "?".repeat(8000);
        for (p, found) in [
            (format!("*{marks}b"), true),
            (format!("*{marks}c?"), false),
            (format!("*a{marks}c?"), false),
            (format!("*{marks}*a{marks}b*{marks}"), false),
        ] {
            let m = TermMatcher::wildcard(&p, false);
            let began = std::time::Instant::now();
            assert_eq!(m.is_match(&long), found, "{}", &p[..20.min(p.len())]);
            assert!(began.elapsed().as_secs() < 5);
        }
        for (p, t, found) in [
            ("*?b", "ab", true),
            ("*?b", "b", false),
            ("*??*b", "\u{e9}\u{1f600}b", true),
            ("*??*b", "\u{e9}b", false),
            ("a*?*?", "abc", true),
            ("a*?*?", "ab", false),
            ("*a?c", "xabcabc", true),
            ("*a?c*?", "abcabc", true),
            ("*a?c*?", "xxabc", false),
        ] {
            assert_eq!(TermMatcher::wildcard(p, false).is_match(t), found, "{p} {t}");
            assert_eq!(
                TermMatcher::wildcard(p, true).is_match(&t.to_uppercase()),
                found,
                "{p} {t}"
            );
        }
    }
}
