//! `query_string`, `simple_query_string` and the `?q=` URL parameter.
//!
//! Both syntaxes are parsed into one small tree ([`Node`]) when the request is parsed. The tree is turned
//! into ordinary queries ([`Q`]) on the shard, where the mapping is known: which fields a pattern such as `*`
//! covers, and what a word means for a field of each type (analyzed text, an exact keyword, a number, a
//! date). Nothing new is executed — the expansion is made of the queries the server already has.
//!
//! `query_string` follows the Lucene classic parser as Elasticsearch configures it: boolean operators and
//! `+`/`-` modifiers combined by Lucene's flat clause rule, `field:value`, `field:(group)`, phrases with slop,
//! wildcards, `/regex/`, `term~` fuzziness, `[a TO b]` / `{a TO b}` ranges, `field:>=10`, `^boost`,
//! `_exists_:field`, adjacent words analyzed together. A syntax error is a 400.
//!
//! `simple_query_string` never fails on syntax: `+` and, `|` or, `-` not, `"phrase"`, `prefix*`,
//! `(precedence)`, `term~N` fuzziness, `"phrase"~N` slop.
use crate::error::{EsError, EsResult};
use crate::mapping::{FType, FieldDef, Mapping};
use crate::query::{Fuzz, Q};
use cdb_common::sync::Arc;
use serde_json::{json, Value as J};
use std::collections::HashSet;

/// Fields a default-field pattern may expand to (the Elasticsearch limit derives from
/// `indices.query.bool.max_clause_count`).
const MAX_FIELDS: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Occur {
    Must,
    Should,
    MustNot,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Node {
    /// one or more words, analyzed by each field
    Text {
        field: Option<Arc<str>>,
        text: String,
    },
    Phrase {
        field: Option<Arc<str>>,
        text: String,
        slop: Option<u32>,
    },
    Prefix {
        field: Option<Arc<str>>,
        value: String,
    },
    Wildcard {
        field: Option<Arc<str>>,
        pattern: String,
    },
    Regex {
        field: Option<Arc<str>>,
        pattern: String,
    },
    Fuzzy {
        field: Option<Arc<str>>,
        term: String,
        edits: Option<u32>,
    },
    Range {
        field: Option<Arc<str>>,
        lo: Option<(String, bool)>,
        hi: Option<(String, bool)>,
    },
    Exists(Arc<str>),
    MatchAll,
    MatchNone,
    Bool(Vec<(Occur, Node)>),
    Boost(Box<Node>, f32),
}

impl Node {
    /// The bytes of all its texts.
    pub(crate) fn bytes(&self) -> usize {
        match self {
            Node::Text { text, .. } | Node::Phrase { text, .. } => text.len(),
            Node::Prefix { value, .. } => value.len(),
            Node::Wildcard { pattern, .. } | Node::Regex { pattern, .. } => pattern.len(),
            Node::Fuzzy { term, .. } => term.len(),
            Node::Range { lo, hi, .. } => [lo, hi].into_iter().flatten().map(|x| x.0.len()).sum(),
            Node::Bool(all) => all.iter().map(|x| x.1.bytes()).sum(),
            Node::Boost(x, _) => x.bytes(),
            Node::Exists(_) | Node::MatchAll | Node::MatchNone => 0,
        }
    }
}

/// How words become queries: the `query_string` / `simple_query_string` parameters.
#[derive(Clone, Debug)]
pub struct Opts {
    /// default fields with boosts; a name may be a pattern
    pub fields: Vec<(String, f32)>,
    pub and: bool,
    pub analyzer: Option<String>,
    /// skip a field whose type cannot take the value instead of failing
    pub lenient: bool,
    /// no default field was given: words go to every field (`index.query.default_field` = `*`)
    pub all_fields: bool,
    pub msm: Option<J>,
    pub tie_breaker: f32,
    /// plain words are matched as phrases
    pub phrase: bool,
    /// `auto_generate_synonyms_phrase_query: false`
    pub split_synonyms: bool,
    pub phrase_slop: u32,
    /// edits of `term~` without a number
    pub fuzziness: Fuzz,
    pub fuzzy_prefix_length: usize,
    pub fuzzy_max_expansions: usize,
    pub fuzzy_transpositions: bool,
    pub date: Arc<crate::datemath::DateOpts>,
    pub boost: f32,
}

/// A number as Java's `Float.parseFloat` reads it: Rust knows more names of infinity.
pub(crate) fn java_float(s: &str) -> Option<f32> {
    let s = s.trim();
    let plain = s.trim_start_matches(['+', '-']);
    if s.len() - plain.len() > 1 {
        return None;
    }
    if matches!(plain, "NaN" | "Infinity") {
        return s.parse().ok();
    }
    let digits = plain.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(plain);
    if !digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        return None;
    }
    format!("{}{digits}", &s[..s.len() - plain.len()]).parse().ok()
}

/// A pattern without wildcards as the text it stands for.
fn unescaped(p: &str) -> String {
    let mut out = String::with_capacity(p.len());
    let mut it = p.chars();
    while let Some(c) = it.next() {
        match c {
            '\\' => out.push(it.next().unwrap_or('\\')),
            c => out.push(c),
        }
    }
    out
}

impl Opts {
    /// Parameters shared by both query types. `name` — for messages.
    fn parse(name: &str, p: &J) -> EsResult<Opts> {
        let mut fields: Vec<(String, f32)> = Vec::new();
        let field = |s: &str| -> EsResult<(String, f32)> {
            match s.rsplit_once('^') {
                Some((f, b)) => Ok((
                    f.to_string(),
                    java_float(b)
                        .ok_or_else(|| EsError::parsing(format!("[{name}] bad boost in field [{s}]")))
                        .and_then(|b| crate::query::valid_boost(b, s))?,
                )),
                None => Ok((s.to_string(), 1.0)),
            }
        };
        match p.get("fields") {
            Some(J::Array(a)) => {
                for f in a {
                    fields.push(field(f.as_str().ok_or_else(|| {
                        EsError::parsing(format!("[{name}] [fields] must be strings"))
                    })?)?);
                }
            }
            Some(J::String(s)) => fields.push(field(s)?),
            _ => {}
        }
        if let Some(df) = p.get("default_field").and_then(|x| x.as_str()) {
            if !fields.is_empty() {
                return Err(EsError::illegal(format!(
                    "[{name}] cannot use [fields] parameter in conjunction with [default_field]"
                )));
            }
            fields.push(field(df)?);
        }
        let all_fields = fields.is_empty();
        if all_fields {
            // index.query.default_field
            fields.push(("*".into(), 1.0));
        }
        let ty = p.get("type").and_then(|x| x.as_str()).unwrap_or("best_fields");
        let tie_default = match ty {
            "best_fields" | "phrase" => 0.0,
            "most_fields" => 1.0,
            other => return Err(EsError::unsupported(format!("[{name}] type [{other}]"))),
        };
        let and = match p.get("default_operator").and_then(|x| x.as_str()) {
            None => false,
            Some(s) if s.eq_ignore_ascii_case("or") => false,
            Some(s) if s.eq_ignore_ascii_case("and") => true,
            Some(s) => {
                return Err(EsError::illegal(format!(
                    "[{name}] default operator [{s}] is not allowed"
                )))
            }
        };
        let fuzziness = match p.get("fuzziness") {
            None => Fuzz::AUTO,
            f => crate::query::parse_fuzz(f)?,
        };
        Ok(Opts {
            // (a query over the default fields, `*`, is lenient unless told otherwise, even for the fields
            // its text names)
            lenient: p.get("lenient").and_then(|x| x.as_bool()).unwrap_or(all_fields),
            all_fields,
            fields,
            and,
            analyzer: p.get("analyzer").and_then(|x| x.as_str()).map(String::from),
            split_synonyms: crate::query::split_synonyms(p),
            msm: p.get("minimum_should_match").cloned(),
            tie_breaker: p
                .get("tie_breaker")
                .and_then(|x| x.as_f64())
                .map_or(tie_default, |x| x as f32),
            phrase: ty == "phrase",
            phrase_slop: p.get("phrase_slop").and_then(|x| x.as_u64()).unwrap_or(0) as u32,
            fuzziness,
            fuzzy_prefix_length: p.get("fuzzy_prefix_length").and_then(|x| x.as_u64()).unwrap_or(0) as usize,
            fuzzy_max_expansions: p.get("fuzzy_max_expansions").and_then(|x| x.as_u64()).unwrap_or(50) as usize,
            fuzzy_transpositions: p.get("fuzzy_transpositions").and_then(|x| x.as_bool()).unwrap_or(true),
            date: Arc::new(
                crate::datemath::DateOpts::new(None, p.get("time_zone").and_then(|x| x.as_str()))
                    .map_err(EsError::illegal)?,
            ),
            boost: crate::query::boost_in(p)?,
        })
    }
}

fn query_text<'a>(name: &str, p: &'a J) -> EsResult<&'a str> {
    p.get("query")
        .and_then(|x| x.as_str())
        .ok_or_else(|| EsError::parsing(format!("[{name}] must be provided with a [query]")))
}

/// Parses the body of a `query_string` query.
pub fn parse_query_string(p: &J) -> EsResult<Q> {
    let text = query_text("query_string", p)?;
    let opts = Opts::parse("query_string", p)?;
    let allow_leading = p
        .get("allow_leading_wildcard")
        .and_then(|x| x.as_bool())
        .unwrap_or(true);
    let mut parser = Classic {
        s: text.chars().collect(),
        at: 0,
        and: opts.and,
        allow_leading,
        depth: 0,
        clauses: 0,
    };
    let fail = |why: String| {
        let mut e = EsError::new(400, "query_shard_exception", format!("Failed to parse query [{text}]"));
        let cause = |typ: &str, reason: String, inner: Option<serde_json::Value>| {
            let mut m = serde_json::Map::new();
            m.insert("type".into(), typ.into());
            m.insert("reason".into(), reason.into());
            if let Some(i) = inner {
                m.insert("caused_by".into(), i);
            }
            serde_json::Value::Object(m)
        };
        // Lucene's own wording when its parser rejects the syntax too
        let c = match crate::qsyntax::check(text) {
            Some(se) => cause(
                "parse_exception",
                format!("Cannot parse '{text}': {}", se.message),
                Some(cause(se.typ, se.message, None)),
            ),
            None => cause("parse_exception", format!("Cannot parse '{text}': {why}"), None),
        };
        e.extra.push(("caused_by".into(), c));
        e
    };
    // Lucene's parser decides on the syntax; ours builds the query
    if crate::qsyntax::check(text).is_some() {
        return Err(fail(String::new()));
    }
    let node = parser.query(None).map_err(&fail)?;
    if parser.at < parser.s.len() {
        return Err(fail(format!(
            "unexpected [{}] at position {}",
            parser.s[parser.at], parser.at
        )));
    }
    Ok(Q::QueryString {
        ast: Arc::new(node),
        opts: Arc::new(opts),
    })
}

/// Parses the body of a `simple_query_string` query.
pub fn parse_simple_query_string(p: &J) -> EsResult<Q> {
    let text = query_text("simple_query_string", p)?;
    let mut opts = Opts::parse("simple_query_string", p)?;
    // this query type is lenient about field types only on request, but its patterns are never an error
    opts.fuzziness = Fuzz::AUTO;
    let node = Simple {
        s: text.chars().collect(),
        at: 0,
        and: opts.and,
        depth: 0,
        too_deep: false,
        clauses: 0,
    }
    .parse()?;
    Ok(Q::QueryString {
        ast: Arc::new(node),
        opts: Arc::new(opts),
    })
}

/// The `query_string` query the URL parameters `q`, `df`, `default_operator`, `analyzer`, `lenient` stand for.
pub fn from_url(params: &[(String, String)]) -> Option<J> {
    let get = |k: &str| params.iter().rev().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let q = get("q")?;
    let mut body = json!({"query": q});
    for (param, key) in [
        ("df", "default_field"),
        ("default_operator", "default_operator"),
        ("analyzer", "analyzer"),
    ] {
        if let Some(v) = get(param) {
            body[key] = json!(v);
        }
    }
    if let Some(v) = get("lenient") {
        body["lenient"] = json!(v != "false");
    }
    Some(json!({ "query_string": body }))
}

// ------------------------------------------------------------------ query_string syntax

struct Classic {
    s: Vec<char>,
    at: usize,
    and: bool,
    allow_leading: bool,
    depth: usize,
    /// clauses read so far, of all levels
    clauses: usize,
}

#[derive(Clone, Copy, PartialEq)]
enum Conj {
    None,
    And,
    Or,
}

#[derive(Clone, Copy, PartialEq)]
enum Mods {
    None,
    Req,
    Not,
}

/// Characters that end a bare word.
fn is_special(c: char) -> bool {
    matches!(c, '(' | ')' | '"' | '^' | '[' | ']' | '{' | '}' | '~' | ':' | '/') || c.is_whitespace()
}

impl Classic {
    fn peek(&self) -> Option<char> {
        self.s.get(self.at).copied()
    }

    fn skip_ws(&mut self) {
        while self.peek().is_some_and(char::is_whitespace) {
            self.at += 1;
        }
    }

    fn eat(&mut self, c: char) -> bool {
        if self.peek() == Some(c) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    /// A keyword such as AND at the cursor, followed by a boundary.
    fn word(&mut self, w: &str) -> bool {
        let n = w.chars().count();
        let end = self.at + n;
        if end <= self.s.len()
            && self.s[self.at..end].iter().copied().eq(w.chars())
            && self
                .s
                .get(end)
                .is_none_or(|c| c.is_whitespace() || *c == '(' || *c == ')')
        {
            self.at = end;
            true
        } else {
            false
        }
    }

    /// Lucene's flat clause rule (`QueryParserBase.addClause`): an operator changes the clause before it.
    fn add(&self, clauses: &mut Vec<(Occur, Node)>, conj: Conj, mods: Mods, node: Node) {
        if let Some(last) = clauses.last_mut() {
            if conj == Conj::And && last.0 != Occur::MustNot {
                last.0 = Occur::Must;
            }
            if self.and && conj == Conj::Or && last.0 != Occur::MustNot {
                last.0 = Occur::Should;
            }
        }
        let prohibited = mods == Mods::Not;
        let required = if self.and {
            !prohibited && conj != Conj::Or
        } else {
            mods == Mods::Req || (conj == Conj::And && !prohibited)
        };
        clauses.push((
            if prohibited {
                Occur::MustNot
            } else if required {
                Occur::Must
            } else {
                Occur::Should
            },
            node,
        ));
    }

    /// A sequence of clauses up to `)` or the end.
    fn query(&mut self, field: Option<&Arc<str>>) -> Result<Node, String> {
        self.depth += 1;
        if self.depth > 64 {
            return Err("too many nested clauses".into());
        }
        let mut clauses: Vec<(Occur, Node)> = Vec::new();
        // whether the last clause is a bare word that the next bare word may join
        let mut joinable = false;
        loop {
            self.skip_ws();
            if self.peek().is_none() || self.peek() == Some(')') {
                break;
            }
            let conj = if self.word("AND") || self.two("&&") {
                Conj::And
            } else if self.word("OR") || self.two("||") {
                Conj::Or
            } else {
                Conj::None
            };
            self.skip_ws();
            let mods = if self.word("NOT") {
                Mods::Not
            } else {
                match self.peek() {
                    Some('+') => {
                        self.at += 1;
                        Mods::Req
                    }
                    Some('-') | Some('!') => {
                        self.at += 1;
                        Mods::Not
                    }
                    _ => Mods::None,
                }
            };
            self.skip_ws();
            if self.peek().is_none() || self.peek() == Some(')') {
                return Err("an operator or modifier without a clause".into());
            }
            let before = self.clauses;
            let (node, bare) = self.clause(field)?;
            // Adjacent words with no operator between them are one piece of text for the analyzer
            // (the classic parser with split_on_whitespace = false).
            let plain = conj == Conj::None && mods == Mods::None;
            if bare && plain && joinable {
                if let (Some((_, Node::Text { text, field: f0 })), Node::Text { text: more, field: f1 }) =
                    (clauses.last_mut(), &node)
                {
                    if f0 == f1 {
                        text.push(' ');
                        text.push_str(more);
                        continue;
                    }
                }
            }
            joinable = bare && plain;
            // (each becomes a clause at least: more of them than a query may have are not kept until it is made. A
            // group is none of its own, its clauses are counted)
            if self.clauses == before {
                self.clauses += 1;
            }
            if self.clauses > crate::query::limits::MAX_CLAUSE_COUNT {
                return Err("too many boolean clauses".into());
            }
            self.add(&mut clauses, conj, mods, node);
        }
        self.depth -= 1;
        Ok(match clauses.len() {
            0 => Node::MatchNone,
            1 if clauses[0].0 != Occur::MustNot => clauses.remove(0).1,
            _ => Node::Bool(clauses),
        })
    }

    fn two(&mut self, op: &str) -> bool {
        let c: Vec<char> = op.chars().collect();
        if self.s.get(self.at) == Some(&c[0]) && self.s.get(self.at + 1) == Some(&c[1]) {
            self.at += 2;
            true
        } else {
            false
        }
    }

    /// `^2.5` after a clause.
    fn boost(&mut self, node: Node) -> Result<Node, String> {
        // (whitespace may come before `^`, as Lucene's token manager skips it)
        let save = self.at;
        while self.peek().is_some_and(char::is_whitespace) {
            self.at += 1;
        }
        if !self.eat('^') {
            self.at = save;
            return Ok(node);
        }
        let start = self.at;
        while self.peek().is_some_and(|c| c.is_ascii_digit() || c == '.') {
            self.at += 1;
        }
        let b: f32 = self.s[start..self.at]
            .iter()
            .collect::<String>()
            .parse()
            .map_err(|_| "a number is expected after [^]".to_string())?;
        if !b.is_finite() {
            return Err("the number after [^] is too large".to_string());
        }
        Ok(Node::Boost(Box::new(node), b))
    }

    /// An optional number after `~`: `None` — just `~`.
    fn tilde(&mut self) -> Option<Option<f32>> {
        if !self.eat('~') {
            return None;
        }
        let start = self.at;
        while self.peek().is_some_and(|c| c.is_ascii_digit() || c == '.') {
            self.at += 1;
        }
        Some(self.s[start..self.at].iter().collect::<String>().parse().ok())
    }

    /// Reads a bare word: its text and whether it has an unescaped `*` or `?`. Escapes are removed — except,
    /// in a word that is a pattern, those of wildcard characters, which the pattern matcher needs.
    fn bare(&mut self) -> (String, bool) {
        let (mut plain, mut pattern) = (String::new(), String::new());
        let mut wild = false;
        while let Some(c) = self.peek() {
            if c == '\\' {
                self.at += 1;
                if let Some(e) = self.peek() {
                    if e == '*' || e == '?' || e == '\\' {
                        pattern.push('\\');
                    }
                    pattern.push(e);
                    plain.push(e);
                    self.at += 1;
                }
                continue;
            }
            if is_special(c) {
                break;
            }
            wild |= c == '*' || c == '?';
            pattern.push(c);
            plain.push(c);
            self.at += 1;
        }
        (if wild { pattern } else { plain }, wild)
    }

    /// One clause; the flag says whether it is a bare word (which adjacent bare words may join).
    fn clause(&mut self, field: Option<&Arc<str>>) -> Result<(Node, bool), String> {
        // `field:` prefix
        let save = self.at;
        if !matches!(self.peek(), Some('(' | '"' | '[' | '{' | '/')) {
            let (name, _) = self.bare();
            // (Lucene's token manager skips whitespace on both sides of the colon: `message: fox` is a field too)
            self.skip_ws();
            if !name.is_empty() && self.eat(':') {
                let name: Arc<str> = name.into();
                self.skip_ws();
                if &*name == "_exists_" {
                    let (f, _) = self.bare();
                    return Ok((self.boost(Node::Exists(f.into()))?, false));
                }
                if self.eat('(') {
                    let inner = self.query(Some(&name))?;
                    if !self.eat(')') {
                        return Err("missing [)]".into());
                    }
                    return Ok((self.boost(inner)?, false));
                }
                let (n, _) = self.primary(Some(&name))?;
                return Ok((n, false));
            }
            self.at = save;
        }
        if self.eat('(') {
            let inner = self.query(field)?;
            if !self.eat(')') {
                return Err("missing [)]".into());
            }
            return Ok((self.boost(inner)?, false));
        }
        self.primary(field)
    }

    fn range_bound(&mut self) -> Result<Option<String>, String> {
        self.skip_ws();
        let v = if self.eat('"') {
            let start = self.at;
            while self.peek().is_some_and(|c| c != '"') {
                self.at += 1;
            }
            let v: String = self.s[start..self.at].iter().collect();
            if !self.eat('"') {
                return Err("missing closing quote in a range".into());
            }
            v
        } else {
            let mut v = String::new();
            while let Some(c) = self.peek() {
                if c.is_whitespace() || c == ']' || c == '}' {
                    break;
                }
                if c == '\\' {
                    self.at += 1;
                }
                if let Some(c) = self.peek() {
                    v.push(c);
                    self.at += 1;
                }
            }
            v
        };
        if v.is_empty() {
            return Err("a range bound is expected".into());
        }
        Ok((v != "*").then_some(v))
    }

    fn primary(&mut self, field: Option<&Arc<str>>) -> Result<(Node, bool), String> {
        let f = field.cloned();
        let Some(c) = self.peek() else {
            return Err("unexpected end of the query".into());
        };
        if c == '"' {
            self.at += 1;
            let mut text = String::new();
            loop {
                match self.peek() {
                    None => return Err("missing closing quote".into()),
                    Some('"') => break,
                    Some('\\') => {
                        self.at += 1;
                        if let Some(e) = self.peek() {
                            text.push(e);
                            self.at += 1;
                        }
                    }
                    Some(c) => {
                        text.push(c);
                        self.at += 1;
                    }
                }
            }
            self.at += 1;
            let slop = self.tilde().map(|n| n.unwrap_or(0.0) as u32);
            return Ok((self.boost(Node::Phrase { field: f, text, slop })?, false));
        }
        if c == '[' || c == '{' {
            self.at += 1;
            let lo = self.range_bound()?;
            self.skip_ws();
            if !self.word("TO") {
                return Err("[TO] is expected in a range".into());
            }
            let hi = self.range_bound()?;
            self.skip_ws();
            let close = self
                .peek()
                .filter(|c| *c == ']' || *c == '}')
                .ok_or("a range must end with ] or }")?;
            self.at += 1;
            let node = Node::Range {
                field: f,
                lo: lo.map(|v| (v, c == '[')),
                hi: hi.map(|v| (v, close == ']')),
            };
            return Ok((self.boost(node)?, false));
        }
        if c == '/' {
            self.at += 1;
            let mut pattern = String::new();
            loop {
                match self.peek() {
                    None => return Err("missing closing [/] of a regular expression".into()),
                    Some('/') => break,
                    Some('\\') if self.s.get(self.at + 1) == Some(&'/') => {
                        pattern.push('/');
                        self.at += 2;
                    }
                    Some(c) => {
                        pattern.push(c);
                        self.at += 1;
                    }
                }
            }
            self.at += 1;
            return Ok((self.boost(Node::Regex { field: f, pattern })?, false));
        }
        // `field:>=10`
        if field.is_some() && (c == '>' || c == '<') {
            self.at += 1;
            let inclusive = self.eat('=');
            let (v, _) = self.bare();
            if v.is_empty() {
                return Err("a value is expected after a comparison".into());
            }
            let bound = Some((v, inclusive));
            let node = if c == '>' {
                Node::Range {
                    field: f,
                    lo: bound,
                    hi: None,
                }
            } else {
                Node::Range {
                    field: f,
                    lo: None,
                    hi: bound,
                }
            };
            return Ok((self.boost(node)?, false));
        }
        let (text, wild) = self.bare();
        if text.is_empty() {
            return Err(format!("unexpected [{c}] at position {}", self.at));
        }
        if wild {
            if !self.allow_leading && text.starts_with(['*', '?']) && text.len() > 1 {
                return Err("'*' or '?' not allowed as first character in WildcardQuery".into());
            }
            let node = if text == "*" {
                match &f {
                    Some(name) if &**name != "*" => Node::Exists(name.clone()),
                    _ => Node::MatchAll,
                }
            } else if text.ends_with('*') && !text.ends_with("\\*") && !text[..text.len() - 1].contains(['*', '?']) {
                Node::Prefix {
                    field: f,
                    // (an escaped character stands for itself: a prefix has no pattern)
                    value: unescaped(&text[..text.len() - 1]),
                }
            } else {
                Node::Wildcard {
                    field: f,
                    pattern: text,
                }
            };
            return Ok((self.boost(node)?, false));
        }
        if let Some(n) = self.tilde() {
            let node = Node::Fuzzy {
                field: f,
                term: text,
                edits: n.map(|x| x as u32),
            };
            return Ok((self.boost(node)?, false));
        }
        let boosted = self.s[self.at..].iter().find(|c| !c.is_whitespace()) == Some(&'^');
        let node = self.boost(Node::Text { field: f, text })?;
        Ok((node, !boosted))
    }
}

// ------------------------------------------------------------------ simple_query_string syntax

struct Simple {
    s: Vec<char>,
    at: usize,
    and: bool,
    /// parentheses open around the current position
    depth: usize,
    /// the query nests deeper than [`SIMPLE_MAX_DEPTH`]
    too_deep: bool,
    /// clauses read so far, of all levels
    clauses: usize,
}

/// Bound on the parentheses nesting and on the height of the tree built by `simple_query_string`: the
/// parser, the expansion and the drop of the tree recurse over it.
const SIMPLE_MAX_DEPTH: usize = 256;

/// Accumulator of Lucene's `SimpleQueryParser`: operators fold the clauses left to right.
#[derive(Default)]
struct State {
    top: Option<Node>,
    current: Option<Occur>,
    previous: Option<Occur>,
    not: u32,
    /// height of `top`
    height: usize,
}

impl Simple {
    fn parse(mut self) -> EsResult<Node> {
        let node = self.sub().map_or(Node::MatchNone, |(n, _)| n);
        crate::query::limits::check_clauses(self.clauses)?;
        if self.too_deep {
            return Err(EsError::parsing(format!(
                "[simple_query_string] query nests deeper than {SIMPLE_MAX_DEPTH} levels"
            )));
        }
        Ok(node)
    }

    fn peek(&self) -> Option<char> {
        self.s.get(self.at).copied()
    }

    fn push(&mut self, st: &mut State, mut branch: Node, mut bh: usize) {
        if self.too_deep {
            return;
        }
        self.clauses += 1;
        if self.clauses > crate::query::limits::MAX_CLAUSE_COUNT {
            // (`parse` reports it)
            self.at = self.s.len();
            return;
        }
        if st.not % 2 == 1 {
            branch = Node::Bool(vec![(Occur::Must, Node::MatchAll), (Occur::MustNot, branch)]);
            bh += 1;
        }
        st.not = 0;
        let op = st
            .current
            .take()
            .unwrap_or(if self.and { Occur::Must } else { Occur::Should });
        st.top = Some(match st.top.take() {
            None => {
                st.height = bh;
                branch
            }
            Some(Node::Bool(mut clauses)) if st.previous == Some(op) => {
                st.height = st.height.max(bh + 1);
                clauses.push((op, branch));
                Node::Bool(clauses)
            }
            // the operator changed: what was built so far becomes one clause of a new level
            Some(top) => {
                st.height = st.height.max(bh) + 1;
                Node::Bool(vec![(op, top), (op, branch)])
            }
        });
        if st.height > SIMPLE_MAX_DEPTH {
            self.too_deep = true;
            st.top = None;
            self.at = self.s.len();
        }
        st.previous = Some(op);
    }

    /// Clauses up to `)` or the end.
    fn sub(&mut self) -> Option<(Node, usize)> {
        let mut st = State::default();
        while let Some(c) = self.peek() {
            match c {
                ')' => {
                    self.at += 1;
                    break;
                }
                '(' => {
                    self.at += 1;
                    if self.depth >= SIMPLE_MAX_DEPTH {
                        self.too_deep = true;
                        self.at = self.s.len();
                        break;
                    }
                    self.depth += 1;
                    let sub = self.sub();
                    self.depth -= 1;
                    if let Some((n, h)) = sub {
                        // (a group is no clause of its own: there is one in it at least, and `push` counts it)
                        self.clauses = self.clauses.saturating_sub(1);
                        self.push(&mut st, n, h);
                    }
                }
                '+' => {
                    self.at += 1;
                    st.current = Some(Occur::Must);
                }
                '|' => {
                    self.at += 1;
                    st.current = Some(Occur::Should);
                }
                '-' => {
                    self.at += 1;
                    st.not += 1;
                }
                '"' => {
                    self.at += 1;
                    let start = self.at;
                    while self.peek().is_some_and(|c| c != '"') {
                        self.at += 1;
                    }
                    let text: String = self.s[start..self.at].iter().collect();
                    if self.peek() == Some('"') {
                        self.at += 1;
                    }
                    let slop = self.number_after_tilde();
                    if !text.trim().is_empty() {
                        self.push(
                            &mut st,
                            Node::Phrase {
                                field: None,
                                text,
                                slop,
                            },
                            1,
                        );
                    }
                }
                c if c.is_whitespace() => self.at += 1,
                _ => {
                    let mut text = String::new();
                    while let Some(c) = self.peek() {
                        if c == '\\' {
                            self.at += 1;
                            if let Some(e) = self.peek() {
                                text.push(e);
                                self.at += 1;
                            }
                            continue;
                        }
                        if c.is_whitespace() || matches!(c, '(' | ')' | '|' | '+' | '"' | '~') {
                            break;
                        }
                        text.push(c);
                        self.at += 1;
                    }
                    let edits = self.number_after_tilde();
                    let node = if let Some(e) = edits {
                        Node::Fuzzy {
                            field: None,
                            term: text,
                            edits: Some(e.min(2)),
                        }
                    } else if text.len() > 1 && text.ends_with('*') {
                        Node::Prefix {
                            field: None,
                            value: text[..text.len() - 1].to_string(),
                        }
                    } else {
                        Node::Text { field: None, text }
                    };
                    self.push(&mut st, node, 1);
                }
            }
        }
        st.top.map(|n| (n, st.height))
    }

    /// `~N` right after a term or phrase; a `~` without digits is not an operator.
    fn number_after_tilde(&mut self) -> Option<u32> {
        if self.peek() != Some('~') {
            return None;
        }
        let mut end = self.at + 1;
        while self.s.get(end).is_some_and(|c| c.is_ascii_digit()) {
            end += 1;
        }
        let n = self.s[self.at + 1..end].iter().collect::<String>().parse().ok();
        // the tilde is consumed either way: alone it is dropped, as the Lucene parser does
        self.at = end;
        n
    }
}

// ------------------------------------------------------------------ expansion

/// Whether a field takes part in a pattern over all fields: values that queries can address by term.
fn searchable(f: &FieldDef) -> bool {
    f.shingle == 0 && !matches!(f.ty, FType::GeoPoint | FType::GeoShape)
}

struct Expander<'a> {
    mapping: &'a Mapping,
    opts: &'a Opts,
    /// Whether the clause being expanded skips fields its value does not fit: on request (`lenient`), and
    /// always when the fields come from a pattern — a pattern meets fields of every type. A field the query
    /// names explicitly is strict.
    skip_misfits: std::cell::Cell<bool>,
    /// the fields of a clause that names none
    default: std::cell::OnceCell<Vec<(&'a FieldDef, f32)>>,
    /// queries made so far
    made: std::cell::Cell<usize>,
}

impl<'a> Expander<'a> {
    /// The fields a clause addresses, with their boosts.
    fn fields(&self, field: &Option<Arc<str>>) -> EsResult<Vec<(&'a FieldDef, f32)>> {
        let mut out: Vec<(&'a FieldDef, f32)> = Vec::new();
        self.skip_misfits.set(match field {
            Some(f) => self.opts.lenient || f.contains('*'),
            None => self.opts.lenient || self.opts.all_fields || self.opts.fields.iter().any(|(f, _)| f.contains('*')),
        });
        if let Some(known) = self.default.get().filter(|_| field.is_none()) {
            return Ok(known.clone());
        }
        let mapping: &'a Mapping = self.mapping;
        let (mut there, mut asked) = (HashSet::<&'a str>::new(), HashSet::<String>::new());
        let mut add = |pattern: &str, boost: f32| {
            if !asked.insert(pattern.to_string()) {
                return;
            }
            for f in mapping.matching(pattern) {
                if (searchable(f) || !pattern.contains('*')) && there.insert(f.path.as_str()) {
                    out.push((f, boost));
                }
            }
        };
        match field {
            Some(f) => add(f, 1.0),
            None => {
                for (f, b) in &self.opts.fields {
                    add(f, *b);
                }
            }
        }
        if out.len() > MAX_FIELDS {
            return Err(EsError::illegal(format!(
                "field expansion matches too many fields, limit: {MAX_FIELDS}, got: {}",
                out.len()
            )));
        }
        // a vector field among the default fields, named and not lenient, refuses every word
        if field.is_none() && !self.skip_misfits.get() {
            if let Some((f, _)) = out.iter().find(|(f, _)| matches!(f.ty, FType::DenseVector(_))) {
                return Err(crate::vectors::no_query(f, "match"));
            }
        }
        if field.is_none() {
            let _ = self.default.set(out.clone());
        }
        Ok(out)
    }

    /// Counts queries as they are made: the limit of clauses is checked once all of them are there.
    fn count(&self, n: usize) -> EsResult<()> {
        self.made.set(self.made.get() + n);
        if self.made.get() > 4 * crate::query::limits::MAX_CLAUSE_COUNT {
            return Err(crate::query::limits::too_many_clauses());
        }
        crate::memgov::check_search("query_string")
    }

    /// Whether a word can be a value of the field (numbers, dates and booleans are picky).
    fn fits(&self, f: &FieldDef, v: &str) -> bool {
        match &f.ty {
            FType::Date { .. } => crate::datemath::resolve(&json!(v), false, &self.opts.date).is_ok(),
            FType::Boolean => matches!(v, "true" | "false"),
            FType::Ip => crate::ip::parse(v).is_some() || (v.contains('/') && crate::ip::cidr(v).is_ok()),
            FType::Range(kind) => crate::ranges::fits(f, kind, v, &self.opts.date),
            // nothing is a term of a vector
            FType::DenseVector(_) => false,
            t if t.is_numeric() => v.trim().parse::<f64>().is_ok(),
            _ => true,
        }
    }

    /// One clause over its fields: the best field wins (`dis_max`), `most_fields` adds them up.
    fn over_fields(
        &self,
        field: &Option<Arc<str>>,
        mut leaf: impl FnMut(&FieldDef) -> EsResult<Option<Q>>,
    ) -> EsResult<Q> {
        let mut queries = Vec::new();
        for (f, boost) in self.fields(field)? {
            if let Some(q) = leaf(f)? {
                queries.push(with_boost(q, boost));
                self.count(1)?;
            }
        }
        Ok(match queries.len() {
            0 => Q::MatchNone,
            1 => queries.remove(0),
            _ => Q::DisMax {
                queries,
                tie: self.opts.tie_breaker,
                boost: 1.0,
            },
        })
    }

    /// A value for a field of a strict type; `Ok(None)` — the field is skipped.
    fn typed(&self, f: &FieldDef, v: &str) -> EsResult<Option<J>> {
        if self.fits(f, v) {
            return Ok(Some(J::String(v.to_string())));
        }
        // (range and vector fields are skipped by any clause whose value does not fit, as in Elasticsearch)
        // (a field that ignores malformed values ignores them in a query too)
        if self.skip_misfits.get() || f.ignore_malformed || matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
            return Ok(None);
        }
        if f.ty.is_numeric() && !matches!(f.ty, FType::Date { .. } | FType::Boolean) {
            return Err(EsError::new(
                400,
                "number_format_exception",
                format!("For input string: \"{v}\""),
            ));
        }
        Err(EsError::new(
            400,
            "query_shard_exception",
            format!(
                "failed to create query: For input string: \"{v}\" on field [{}] of type [{}]",
                f.path,
                f.ty.name()
            ),
        ))
    }

    fn expand(&self, n: &Node) -> EsResult<Q> {
        let o = self.opts;
        Ok(match n {
            Node::MatchAll => Q::MatchAll(1.0),
            Node::MatchNone => Q::MatchNone,
            Node::Exists(field) => {
                let n = self.mapping.matching(field).len();
                // (a clause for each: only their number is limited, as in Lucene)
                const MOST: usize = crate::query::limits::MAX_CLAUSE_COUNT;
                if n > MOST {
                    return Err(EsError::illegal(format!(
                        "field expansion matches too many fields, limit: {MOST}, got: {n}"
                    )));
                }
                self.count(n)?;
                let names: Vec<String> = self.mapping.matching(field).iter().map(|f| f.path.clone()).collect();
                let mut should: Vec<Q> = names.into_iter().map(|field| Q::Exists { field, boost: 1.0 }).collect();
                match should.len() {
                    0 => Q::MatchNone,
                    1 => should.remove(0),
                    _ => bool_of(vec![], should, vec![]),
                }
            }
            Node::Boost(inner, b) => with_boost(self.expand(inner)?, *b),
            Node::Text { field, text } if o.phrase => self.expand(&Node::Phrase {
                field: field.clone(),
                text: text.clone(),
                slop: None,
            })?,
            Node::Text { field, text } => self.over_fields(field, |f| {
                Ok(if f.ty.is_text() || matches!(f.ty, FType::Keyword { .. }) {
                    Some(Q::Match {
                        field: f.path.clone(),
                        query: text.clone(),
                        and: o.and,
                        fuzz: Fuzz::None,
                        prefix_length: 0,
                        max_expansions: 50,
                        transpositions: true,
                        msm: None,
                        boost: 1.0,
                        analyzer: o.analyzer.clone(),
                        split_synonyms: o.split_synonyms,
                    })
                } else {
                    self.typed(f, text)?.map(|value| Q::Term {
                        field: f.path.clone(),
                        value,
                        boost: 1.0,
                    })
                })
            })?,
            Node::Phrase { field, text, slop } => self.over_fields(field, |f| {
                Ok(if f.ty.is_text() {
                    Some(Q::MatchPhrase {
                        field: f.path.clone(),
                        query: text.clone(),
                        slop: slop.unwrap_or(o.phrase_slop),
                        boost: 1.0,
                        analyzer: o.analyzer.clone(),
                    })
                } else {
                    self.typed(f, text)?.map(|value| Q::Term {
                        field: f.path.clone(),
                        value,
                        boost: 1.0,
                    })
                })
            })?,
            Node::Prefix { field, value } => self.over_fields(field, |f| {
                Ok(pattern_field(f).then(|| Q::Prefix {
                    field: f.path.clone(),
                    value: normalized(f, value),
                    boost: 1.0,
                }))
            })?,
            Node::Wildcard { field, pattern } => self.over_fields(field, |f| {
                Ok(pattern_field(f).then(|| Q::MultiTerm {
                    field: f.path.clone(),
                    matcher: Arc::new(crate::multiterm::TermMatcher::wildcard(&normalized(f, pattern), false)),
                    name: "wildcard",
                    boost: 1.0,
                }))
            })?,
            Node::Regex { field, pattern } => {
                let matcher = Arc::new(crate::multiterm::TermMatcher::regexp(pattern, false)?);
                self.over_fields(field, |f| {
                    Ok(pattern_field(f).then(|| Q::MultiTerm {
                        field: f.path.clone(),
                        matcher: matcher.clone(),
                        name: "regexp",
                        boost: 1.0,
                    }))
                })?
            }
            Node::Fuzzy { field, term, edits } => self.over_fields(field, |f| {
                Ok(pattern_field(f).then(|| Q::Fuzzy {
                    field: f.path.clone(),
                    value: normalized(f, term),
                    fuzz: match edits {
                        Some(n) => Fuzz::Fixed((*n).min(crate::query::limits::MAX_FUZZY_EDITS)),
                        None => o.fuzziness.clone(),
                    },
                    prefix_length: o.fuzzy_prefix_length,
                    max_expansions: o.fuzzy_max_expansions,
                    transpositions: o.fuzzy_transpositions,
                    boost: 1.0,
                }))
            })?,
            Node::Range { field, lo, hi } => self.over_fields(field, |f| {
                let bound = |b: &Option<(String, bool)>| -> EsResult<Option<Option<(J, bool)>>> {
                    Ok(match b {
                        None => Some(None),
                        Some((v, inc)) => self.typed(f, &normalized(f, v))?.map(|j| Some((j, *inc))),
                    })
                };
                let (Some(lo), Some(hi)) = (bound(lo)?, bound(hi)?) else {
                    return Ok(None);
                };
                let pick = |b: &Option<(J, bool)>, inclusive: bool| {
                    b.as_ref().filter(|(_, inc)| *inc == inclusive).map(|(v, _)| v.clone())
                };
                Ok(Some(Q::Range {
                    field: f.path.clone(),
                    gt: pick(&lo, false),
                    gte: pick(&lo, true),
                    lt: pick(&hi, false),
                    lte: pick(&hi, true),
                    boost: 1.0,
                    date: o.date.clone(),
                    relation: Default::default(),
                }))
            })?,
            Node::Bool(clauses) => {
                let (mut must, mut should, mut must_not) = (vec![], vec![], vec![]);
                for (occur, node) in clauses {
                    let q = self.expand(node)?;
                    match occur {
                        Occur::Must => must.push(q),
                        Occur::Should => should.push(q),
                        Occur::MustNot => must_not.push(q),
                    }
                }
                // a query of exclusions alone means "everything except" (Elasticsearch fixes pure negatives)
                // (as a filter: the documents score 0)
                if must.is_empty() && should.is_empty() {
                    return Ok(Q::Bool {
                        must,
                        filter: vec![Q::MatchAll(1.0)],
                        should,
                        must_not,
                        msm: None,
                        boost: 1.0,
                    });
                }
                bool_of(must, should, must_not)
            }
        })
    }
}

fn bool_of(must: Vec<Q>, should: Vec<Q>, must_not: Vec<Q>) -> Q {
    Q::Bool {
        must,
        filter: vec![],
        should,
        must_not,
        msm: None,
        boost: 1.0,
    }
}

fn with_boost(q: Q, boost: f32) -> Q {
    if boost == 1.0 {
        return q;
    }
    Q::Bool {
        must: vec![q],
        filter: vec![],
        should: vec![],
        must_not: vec![],
        msm: None,
        boost,
    }
}

/// Fields that hold terms a pattern can run over.
fn pattern_field(f: &FieldDef) -> bool {
    f.ty.is_text() || matches!(f.ty, FType::Keyword { .. })
}

/// Pattern terms are not analyzed; for analyzed text they are lower-cased like the indexed terms
/// (the normalization Elasticsearch applies to wildcard, prefix and fuzzy terms of a text field).
fn normalized(f: &FieldDef, s: &str) -> String {
    if f.ty.is_text() {
        s.to_lowercase()
    } else {
        s.to_string()
    }
}

/// Turns a parsed query string into ordinary queries for an index with this mapping.
pub fn expand(ast: &Node, opts: &Opts, mapping: &Mapping) -> EsResult<Q> {
    let q = Expander {
        mapping,
        opts,
        skip_misfits: std::cell::Cell::new(false),
        default: Default::default(),
        made: Default::default(),
    }
    .expand(ast)?;
    // minimum_should_match and boost apply to the query as a whole
    Ok(match q {
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } if opts.msm.is_some() => Q::Bool {
            must,
            filter,
            should,
            must_not,
            msm: opts.msm.clone(),
            boost: opts.boost,
        },
        // (words that make one full-text query are its clauses)
        Q::Match {
            field,
            query,
            and,
            fuzz,
            prefix_length,
            max_expansions,
            transpositions,
            msm: None,
            boost,
            analyzer,
            split_synonyms,
        } if opts.msm.is_some() => with_boost(
            Q::Match {
                field,
                query,
                and,
                fuzz,
                prefix_length,
                max_expansions,
                transpositions,
                msm: opts.msm.clone(),
                boost,
                analyzer,
                split_synonyms,
            },
            opts.boost,
        ),
        q => with_boost(q, opts.boost),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qs(text: &str, and: bool) -> Result<Node, String> {
        let mut p = Classic {
            s: text.chars().collect(),
            at: 0,
            and,
            allow_leading: true,
            depth: 0,
            clauses: 0,
        };
        let n = p.query(None)?;
        if p.at < p.s.len() {
            return Err("trailing input".into());
        }
        Ok(n)
    }

    fn t(text: &str) -> Node {
        Node::Text {
            field: None,
            text: text.into(),
        }
    }

    fn ft(field: &str, text: &str) -> Node {
        Node::Text {
            field: Some(field.into()),
            text: text.into(),
        }
    }

    use Occur::{Must, MustNot, Should};

    #[test]
    fn words_and_operators() {
        // adjacent words are one text for the analyzer
        assert_eq!(qs("quick brown fox", false).unwrap(), t("quick brown fox"));
        assert_eq!(
            qs("a AND b", false).unwrap(),
            Node::Bool(vec![(Must, t("a")), (Must, t("b"))])
        );
        assert_eq!(
            qs("a OR b", false).unwrap(),
            Node::Bool(vec![(Should, t("a")), (Should, t("b"))])
        );
        assert_eq!(
            qs("a && b || c", false).unwrap(),
            Node::Bool(vec![(Must, t("a")), (Must, t("b")), (Should, t("c"))])
        );
        assert_eq!(
            qs("+a -b c", false).unwrap(),
            Node::Bool(vec![(Must, t("a")), (MustNot, t("b")), (Should, t("c"))])
        );
        assert_eq!(
            qs("a NOT b", false).unwrap(),
            Node::Bool(vec![(Should, t("a")), (MustNot, t("b"))])
        );
        assert_eq!(qs("NOT a", false).unwrap(), Node::Bool(vec![(MustNot, t("a"))]));
        // default operator AND: OR relaxes the clause before it
        assert_eq!(qs("a b", true).unwrap(), t("a b"));
        assert_eq!(
            qs("a OR b", true).unwrap(),
            Node::Bool(vec![(Should, t("a")), (Should, t("b"))])
        );
        assert_eq!(
            qs("+a b", true).unwrap(),
            Node::Bool(vec![(Must, t("a")), (Must, t("b"))])
        );
        assert_eq!(qs("", false).unwrap(), Node::MatchNone);
    }

    #[test]
    fn fields_groups_and_leaves() {
        assert_eq!(qs("title:fox", false).unwrap(), ft("title", "fox"));
        // whitespace around the colon; the field covers the first word only
        assert_eq!(qs("title: fox", false).unwrap(), ft("title", "fox"));
        assert_eq!(qs("title :\tfox", false).unwrap(), ft("title", "fox"));
        assert_eq!(
            qs("title: quick brown fox", false).unwrap(),
            Node::Bool(vec![(Should, ft("title", "quick")), (Should, t("brown fox"))])
        );
        assert_eq!(
            qs("title: (quick OR brown)", false).unwrap(),
            qs("title:(quick OR brown)", false).unwrap()
        );
        assert_eq!(qs("_exists_: title", false).unwrap(), Node::Exists("title".into()));
        assert_eq!(
            qs("title:(quick OR brown)", false).unwrap(),
            Node::Bool(vec![(Should, ft("title", "quick")), (Should, ft("title", "brown"))])
        );
        assert_eq!(
            qs("(a OR b) AND c", false).unwrap(),
            Node::Bool(vec![
                (Must, Node::Bool(vec![(Should, t("a")), (Should, t("b"))])),
                (Must, t("c"))
            ])
        );
        assert_eq!(
            qs(r#"title:"quick fox"~2"#, false).unwrap(),
            Node::Phrase {
                field: Some("title".into()),
                text: "quick fox".into(),
                slop: Some(2)
            }
        );
        assert_eq!(
            qs("qu*", false).unwrap(),
            Node::Prefix {
                field: None,
                value: "qu".into()
            }
        );
        assert_eq!(
            qs("q?ick*x", false).unwrap(),
            Node::Wildcard {
                field: None,
                pattern: "q?ick*x".into()
            }
        );
        assert_eq!(qs(r"a\*b", false).unwrap(), t("a*b"));
        // an escaped wildcard keeps the word a pattern for the matcher, which understands the escape
        assert_eq!(
            qs(r"a\*b*", false).unwrap(),
            Node::Wildcard {
                field: None,
                pattern: r"a\*b*".into()
            }
        );
        assert_eq!(qs("*", false).unwrap(), Node::MatchAll);
        assert_eq!(qs("*:*", false).unwrap(), Node::MatchAll);
        assert_eq!(qs("title:*", false).unwrap(), Node::Exists("title".into()));
        assert_eq!(qs("_exists_:title", false).unwrap(), Node::Exists("title".into()));
        assert_eq!(
            qs("/joh?n(ath[oa]n)/", false).unwrap(),
            Node::Regex {
                field: None,
                pattern: "joh?n(ath[oa]n)".into()
            }
        );
        assert_eq!(
            qs("quikc~", false).unwrap(),
            Node::Fuzzy {
                field: None,
                term: "quikc".into(),
                edits: None
            }
        );
        assert_eq!(
            qs("quikc~1", false).unwrap(),
            Node::Fuzzy {
                field: None,
                term: "quikc".into(),
                edits: Some(1)
            }
        );
        assert_eq!(qs("fox^2", false).unwrap(), Node::Boost(Box::new(t("fox")), 2.0));
        assert_eq!(qs(r"a\:b c\-d", false).unwrap(), t("a:b c-d"));
        // a boosted word does not join its neighbours
        assert_eq!(
            qs("a^2 b", false).unwrap(),
            Node::Bool(vec![(Should, Node::Boost(Box::new(t("a")), 2.0)), (Should, t("b"))])
        );
    }

    #[test]
    fn ranges() {
        let r = |lo: Option<(&str, bool)>, hi: Option<(&str, bool)>| Node::Range {
            field: Some("n".into()),
            lo: lo.map(|(v, i)| (v.to_string(), i)),
            hi: hi.map(|(v, i)| (v.to_string(), i)),
        };
        assert_eq!(
            qs("n:[1 TO 5]", false).unwrap(),
            r(Some(("1", true)), Some(("5", true)))
        );
        assert_eq!(
            qs("n:{1 TO 5}", false).unwrap(),
            r(Some(("1", false)), Some(("5", false)))
        );
        assert_eq!(
            qs("n:[1 TO 5}", false).unwrap(),
            r(Some(("1", true)), Some(("5", false)))
        );
        assert_eq!(qs("n:[* TO 5]", false).unwrap(), r(None, Some(("5", true))));
        assert_eq!(qs("n:>=10", false).unwrap(), r(Some(("10", true)), None));
        assert_eq!(qs("n:<10", false).unwrap(), r(None, Some(("10", false))));
        assert_eq!(
            qs(r#"d:["2026-01-01 10:00" TO *]"#, false).unwrap(),
            Node::Range {
                field: Some("d".into()),
                lo: Some(("2026-01-01 10:00".into(), true)),
                hi: None
            }
        );
    }

    #[test]
    fn syntax_errors() {
        for bad in [
            "(a", "a)", "a:", "a: ", ": a", r#""open"#, "n:[1 TO", "n:[1 5]", "a AND", "+", "/re", "a^x", "title:(a",
        ] {
            assert!(qs(bad, false).is_err(), "{bad}");
        }
        assert!(qs(&"(".repeat(100), false).is_err());
    }

    fn simple(text: &str, and: bool) -> Node {
        Simple {
            s: text.chars().collect(),
            at: 0,
            and,
            depth: 0,
            too_deep: false,
            clauses: 0,
        }
        .parse()
        .unwrap()
    }

    fn simple_err(text: &str) -> bool {
        Simple {
            s: text.chars().collect(),
            at: 0,
            and: false,
            depth: 0,
            too_deep: false,
            clauses: 0,
        }
        .parse()
        .is_err()
    }

    #[test]
    fn simple_deep_nesting_is_an_error() {
        assert!(simple_err(&"(".repeat(100_000)));
        assert!(simple_err(&"a +b |".repeat(100_000)));
        assert!(!simple_err(&"(a +b | c)".repeat(100)));
    }

    #[test]
    fn simple_syntax() {
        assert_eq!(
            simple("a b", false),
            Node::Bool(vec![(Should, t("a")), (Should, t("b"))])
        );
        assert_eq!(simple("a b", true), Node::Bool(vec![(Must, t("a")), (Must, t("b"))]));
        assert_eq!(simple("a + b", false), Node::Bool(vec![(Must, t("a")), (Must, t("b"))]));
        assert_eq!(
            simple("a | b", true),
            Node::Bool(vec![(Should, t("a")), (Should, t("b"))])
        );
        // an operator change starts a new level
        assert_eq!(
            simple("a + b | c", false),
            Node::Bool(vec![
                (Should, Node::Bool(vec![(Must, t("a")), (Must, t("b"))])),
                (Should, t("c"))
            ])
        );
        assert_eq!(
            simple("a -b", false),
            Node::Bool(vec![
                (Should, t("a")),
                (Should, Node::Bool(vec![(Must, Node::MatchAll), (MustNot, t("b"))]))
            ])
        );
        assert_eq!(
            simple(r#""quick fox"~2"#, false),
            Node::Phrase {
                field: None,
                text: "quick fox".into(),
                slop: Some(2)
            }
        );
        assert_eq!(
            simple("qu*", false),
            Node::Prefix {
                field: None,
                value: "qu".into()
            }
        );
        assert_eq!(
            simple("quikc~1", false),
            Node::Fuzzy {
                field: None,
                term: "quikc".into(),
                edits: Some(1)
            }
        );
        assert_eq!(
            simple("(a | b) + c", false),
            Node::Bool(vec![
                (Must, Node::Bool(vec![(Should, t("a")), (Should, t("b"))])),
                (Must, t("c"))
            ])
        );
        // never an error
        assert_eq!(
            simple(r#""open"#, false),
            Node::Phrase {
                field: None,
                text: "open".into(),
                slop: None
            }
        );
        assert_eq!(simple("(a", false), t("a"));
        assert_eq!(simple(")", false), Node::MatchNone);
        assert_eq!(simple("", false), Node::MatchNone);
    }

    #[test]
    fn url_parameters() {
        let p = |v: &[(&str, &str)]| -> Vec<(String, String)> {
            v.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
        };
        assert_eq!(from_url(&p(&[("size", "1")])), None);
        assert_eq!(
            from_url(&p(&[
                ("q", "a b"),
                ("df", "title"),
                ("default_operator", "AND"),
                ("lenient", "true")
            ])),
            Some(
                json!({"query_string": {"query": "a b", "default_field": "title", "default_operator": "AND", "lenient": true}})
            )
        );
    }
}
