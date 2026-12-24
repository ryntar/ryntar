//! `<target>/_eql/search`: event queries of the Event Query Language, translated into searches.
//!
//! Supported: `<category> where <condition>` and `any where <condition>`, with `==`, `!=`, `<`, `<=`, `>`,
//! `>=`, `:` (case-insensitive wildcard), `in`, `not in`, `and`, `or`, `not`, `true`, `false`, `null`; pipes
//! `| head n` and `| tail n`; request options `size`, `filter`, `timestamp_field`, `event_category_field`.
//! Sequences (`by`, `?optional` keys, `with maxspan`, `until`). The string functions `startsWith`,
//! `endsWith`, `stringContains`, `concat`, `length`, `between` (and their `~` case-insensitive forms) are
//! evaluated on the `_source` of the events a wider query finds. Samples and the other pipes are refused.

use serde_json::{json, Value as J};
use std::borrow::Cow;

use crate::api::Server;
use crate::error::{EsError, EsResult};

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Word(String),
    Str(String),
    Num(String),
    Sym(&'static str),
    End,
}

struct Token {
    tok: Tok,
    line: usize,
    col: usize,
}

/// What `concat` makes at most, as the string functions of Elasticsearch.
const MAX_MADE: usize = 1 << 20;
/// Characters of a query, as many as an ES|QL query may have.
const MAX_TEXT: usize = 1_000_000;

fn lex(text: &str) -> EsResult<Vec<Token>> {
    if text.len() > MAX_TEXT {
        return Err(EsError::illegal(format!(
            "the EQL query is too large [{} bytes > {MAX_TEXT}]",
            text.len()
        )));
    }
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let (mut i, mut line, mut col0) = (0usize, 1usize, 0usize);
    while i < chars.len() {
        let c = chars[i];
        let col = i - col0 + 1;
        if c == '\n' {
            line += 1;
            col0 = i + 1;
            i += 1;
            continue;
        }
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        let tok = if c.is_ascii_alphabetic() || c == '_' || c == '@' {
            let s = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || matches!(chars[i], '_' | '@' | '.')) {
                i += 1;
            }
            Tok::Word(chars[s..i].iter().collect())
        } else if c.is_ascii_digit() {
            let s = i;
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            Tok::Num(chars[s..i].iter().collect())
        } else if c == '"' {
            let mut s = String::new();
            i += 1;
            loop {
                match chars.get(i) {
                    None => {
                        return Err(EsError::parsing(format!(
                            "line {line}:{col}: token recognition error at: '\"{s}'"
                        )))
                    }
                    Some('"') => {
                        i += 1;
                        break;
                    }
                    Some('\\') => {
                        let e = chars.get(i + 1).copied().unwrap_or('\\');
                        s.push(match e {
                            'n' => '\n',
                            't' => '\t',
                            'r' => '\r',
                            other => other,
                        });
                        i += 2;
                    }
                    Some(&x) => {
                        s.push(x);
                        i += 1;
                    }
                }
            }
            Tok::Str(s)
        } else {
            let two: String = chars[i..(i + 2).min(chars.len())].iter().collect();
            let sym = match two.as_str() {
                "==" => Some("=="),
                "!=" => Some("!="),
                "<=" => Some("<="),
                ">=" => Some(">="),
                _ => None,
            };
            if let Some(s) = sym {
                i += 2;
                Tok::Sym(s)
            } else {
                i += 1;
                Tok::Sym(match c {
                    '<' => "<",
                    '>' => ">",
                    ':' => ":",
                    '(' => "(",
                    ')' => ")",
                    ',' => ",",
                    '|' => "|",
                    '[' => "[",
                    ']' => "]",
                    '~' => "~",
                    '-' => "-",
                    '=' => "=",
                    '?' => "?",
                    _ => {
                        return Err(EsError::parsing(format!(
                            "line {line}:{col}: token recognition error at: '{c}'"
                        )))
                    }
                })
            }
        };
        out.push(Token { tok, line, col });
    }
    let col = chars.len() - col0 + 1;
    out.push(Token {
        tok: Tok::End,
        line,
        col,
    });
    Ok(out)
}

/// A condition: queries the index answers, and function expressions evaluated on the events.
#[derive(Clone, Debug)]
enum Cond {
    Q(J),
    F(Ex),
    And(Vec<Cond>),
    Or(Vec<Cond>),
    Not(Box<Cond>),
}

/// An expression of the functions.
#[derive(Clone, Debug)]
enum Ex {
    Field(String),
    Lit(J),
    /// name (lower case), arguments, case-insensitive (`~`)
    Call(String, Vec<Ex>, bool),
    Cmp(&'static str, Box<Ex>, Box<Ex>),
}

type DocKey = (String, String);

impl Cond {
    fn exact(&self) -> bool {
        match self {
            Cond::Q(_) => true,
            Cond::F(_) => false,
            Cond::And(v) | Cond::Or(v) => v.iter().all(Cond::exact),
            Cond::Not(c) => c.exact(),
        }
    }
    /// The query: exact when no function is involved, otherwise one that finds at least the events that
    /// match.
    fn query(&self) -> J {
        match self {
            Cond::Q(q) => q.clone(),
            Cond::F(_) => json!({"match_all": {}}),
            Cond::And(v) => json!({"bool": {"filter": v.iter().map(Cond::query).collect::<Vec<_>>()}}),
            Cond::Or(v) if v.iter().all(Cond::exact) => {
                json!({"bool": {"should": v.iter().map(Cond::query).collect::<Vec<_>>(), "minimum_should_match": 1}})
            }
            Cond::Or(_) => json!({"match_all": {}}),
            Cond::Not(c) if c.exact() => json!({"bool": {"must_not": [c.query()]}}),
            Cond::Not(_) => json!({"match_all": {}}),
        }
    }
    /// The condition as it is checked for one event after another; the query leaves are put into `out`.
    fn check<'a>(&'a self, out: &mut Vec<&'a J>, functions: &mut usize) -> Check<'a> {
        let mut all = |v: &'a [Cond]| v.iter().map(|c| c.check(out, functions)).collect();
        match self {
            Cond::Q(q) => {
                out.push(q);
                Check::Found(out.len() - 1)
            }
            Cond::F(e) => {
                *functions += 1;
                Check::F(e)
            }
            Cond::And(v) => Check::And(all(v)),
            Cond::Or(v) => Check::Or(all(v)),
            Cond::Not(c) => Check::Not(Box::new(c.check(out, functions))),
        }
    }
}

/// See [`Cond::check`].
enum Check<'a> {
    /// a query leaf, by its number
    Found(usize),
    F(&'a Ex),
    And(Vec<Check<'a>>),
    Or(Vec<Check<'a>>),
    Not(Box<Check<'a>>),
}

impl Check<'_> {
    /// Whether an event matches; `sets` are the events each query leaf matches.
    fn holds(&self, src: &J, key: &DocKey, sets: &[std::collections::HashSet<DocKey>]) -> bool {
        match self {
            Check::Found(i) => sets[*i].contains(key),
            Check::F(e) => {
                crate::util::in_time();
                *e.eval(src) == J::Bool(true)
            }
            Check::And(v) => v.iter().all(|c| c.holds(src, key, sets)),
            Check::Or(v) => v.iter().any(|c| c.holds(src, key, sets)),
            Check::Not(c) => !c.holds(src, key, sets),
        }
    }
}

/// A value as EQL makes text of it.
fn eql_text(v: &J) -> Option<Cow<'_, str>> {
    match v {
        J::String(s) => Some(s.as_str().into()),
        J::Number(n) => Some(match n.as_i64() {
            Some(i) => i.to_string().into(),
            None => n.to_string().into(),
        }),
        J::Bool(b) => Some(if *b { "true" } else { "false" }.into()),
        _ => None,
    }
}

impl Ex {
    fn eval<'a>(&'a self, src: &'a J) -> Cow<'a, J> {
        Cow::Owned(match self {
            Ex::Field(f) => {
                return Cow::Borrowed(match value_at(src, f) {
                    // (one value of an array: the first)
                    J::Array(a) => a.first().unwrap_or(&J::Null),
                    v => v,
                });
            }
            Ex::Lit(v) => return Cow::Borrowed(v),
            Ex::Cmp(op, a, b) => {
                let (x, y) = (a.eval(src), b.eval(src));
                if x.is_null() || y.is_null() {
                    return Cow::Owned(J::Null);
                }
                let ord = match (x.as_f64(), y.as_f64()) {
                    (Some(p), Some(q)) => p.partial_cmp(&q),
                    _ => match (&*x, &*y) {
                        (J::Bool(p), J::Bool(q)) => Some(p.cmp(q)),
                        _ => eql_text(&x).zip(eql_text(&y)).map(|(p, q)| p.cmp(&q)),
                    },
                };
                let Some(o) = ord else { return Cow::Owned(J::Null) };
                use std::cmp::Ordering::*;
                J::Bool(match *op {
                    "==" | ":" => o == Equal,
                    "!=" => o != Equal,
                    "<" => o == Less,
                    "<=" => o != Greater,
                    ">" => o == Greater,
                    _ => o != Less,
                })
            }
            Ex::Call(name, args, _) if name == "concat" => {
                // (one argument after another: each may be a copy of a large field)
                let mut out = String::new();
                for a in args {
                    match eql_text(&a.eval(src)) {
                        Some(t) => out.push_str(&t),
                        None => return Cow::Owned(J::Null),
                    }
                    if out.len() > MAX_MADE {
                        crate::memgov::raise(EsError::illegal(format!(
                            "Required result length [{}] exceeds implementation limit [{MAX_MADE}] bytes",
                            out.len()
                        )));
                    }
                }
                J::String(out)
            }
            Ex::Call(name, args, ci) => {
                let vals: Vec<Cow<J>> = args.iter().map(|a| a.eval(src)).collect();
                let text = |i: usize| -> Option<Cow<str>> {
                    let t = eql_text(vals.get(i)?)?;
                    Some(if *ci { t.to_lowercase().into() } else { t })
                };
                match name.as_str() {
                    "startswith" | "endswith" | "stringcontains" => match (text(0), text(1)) {
                        (Some(a), Some(b)) => J::Bool(match name.as_str() {
                            "startswith" => a.starts_with(&*b),
                            "endswith" => a.ends_with(&*b),
                            _ => a.contains(&*b),
                        }),
                        _ => J::Null,
                    },
                    "length" => match vals.first().and_then(|v| eql_text(v)) {
                        Some(t) => json!(t.chars().count()),
                        None => J::Null,
                    },
                    // between(source, left, right[, greedy])
                    _ => {
                        let (Some(src_t), Some(l), Some(r)) = (text(0), text(1), text(2)) else {
                            return Cow::Owned(J::Null);
                        };
                        let greedy = vals.get(3).is_some_and(|v| **v == J::Bool(true));
                        let orig = eql_text(&vals[0]).unwrap_or_default();
                        let Some(i) = src_t.find(&*l) else {
                            return Cow::Owned(J::String(String::new()));
                        };
                        let start = i + l.len();
                        let rest = &src_t[start..];
                        let end = if greedy { rest.rfind(&*r) } else { rest.find(&*r) };
                        match end {
                            Some(e) => J::String(lowered_part(&orig, &src_t, start, start + e)),
                            None => J::String(String::new()),
                        }
                    }
                }
            }
        })
    }
}

/// The function names known (lower case).
const FUNCTIONS: [&str; 6] = [
    "startswith",
    "endswith",
    "stringcontains",
    "concat",
    "length",
    "between",
];

/// Keeps the events (`_index`, `_id`, `_source`) a condition with functions matches.
fn post_filter(srv: &Server, target: &str, cond: &Cond, events: Vec<J>) -> EsResult<Vec<J>> {
    if cond.exact() || events.is_empty() {
        return Ok(events);
    }
    let (mut leaves, mut functions) = (Vec::new(), 0);
    let check = cond.check(&mut leaves, &mut functions);
    // (each is a clause of the query in Elasticsearch)
    crate::query::limits::check_clauses(functions)?;
    let ids: Vec<&J> = events.iter().map(|e| &e["_id"]).collect();
    let mut sets = Vec::with_capacity(leaves.len());
    for q in leaves {
        let req = json!({
            "size": events.len(),
            "_source": false,
            "query": {"bool": {"filter": [{"ids": {"values": ids}}, q]}},
            "track_total_hits": false
        });
        let res = crate::join::whole(srv.dispatch(
            "POST",
            &format!("/{}/_search", crate::util::url_encode(target)),
            vec![],
            &req,
        )?)?;
        sets.push(
            res["hits"]["hits"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|h| {
                    (
                        h["_index"].as_str().unwrap_or_default().to_string(),
                        h["_id"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect::<std::collections::HashSet<_>>(),
        );
    }
    Ok(events
        .into_iter()
        .filter(|e| {
            let key = (
                e["_index"].as_str().unwrap_or_default().to_string(),
                e["_id"].as_str().unwrap_or_default().to_string(),
            );
            check.holds(&e["_source"], &key, &sets)
        })
        .collect())
}

struct Parser<'a> {
    toks: Vec<Token>,
    pos: usize,
    srv: &'a Server,
    fields: crate::btree::BTreeSet<String>,
    /// nesting depth of conditions and function calls
    depth: usize,
}

const MAX_EXPRESSION_DEPTH: usize = 200;

impl Parser<'_> {
    fn peek(&self) -> &Tok {
        &self.toks[self.pos].tok
    }
    fn at(&self) -> (usize, usize) {
        (self.toks[self.pos].line, self.toks[self.pos].col)
    }
    fn bump(&mut self) -> Tok {
        let t = self.toks[self.pos].tok.clone();
        if self.pos + 1 < self.toks.len() {
            self.pos += 1;
        }
        t
    }
    fn word(&self, w: &str) -> bool {
        matches!(self.peek(), Tok::Word(s) if s == w)
    }
    fn shown(&self) -> String {
        match self.peek() {
            Tok::Word(s) | Tok::Num(s) => s.clone(),
            Tok::Str(s) => format!("\"{s}\""),
            Tok::Sym(s) => s.to_string(),
            Tok::End => "<EOF>".into(),
        }
    }
    fn fail(&self, what: &str) -> EsError {
        let (l, c) = self.at();
        EsError::parsing(format!("line {l}:{c}: {what} '{}'", self.shown()))
    }

    fn or(&mut self) -> EsResult<Cond> {
        let mut parts = vec![self.and()?];
        while self.word("or") {
            self.bump();
            parts.push(self.and()?);
        }
        Ok(if parts.len() == 1 {
            parts.pop().unwrap_or(Cond::Q(J::Null))
        } else {
            Cond::Or(parts)
        })
    }
    fn and(&mut self) -> EsResult<Cond> {
        let mut parts = vec![self.not()?];
        while self.word("and") {
            self.bump();
            parts.push(self.not()?);
        }
        Ok(if parts.len() == 1 {
            parts.pop().unwrap_or(Cond::Q(J::Null))
        } else {
            Cond::And(parts)
        })
    }
    fn enter(&mut self) -> EsResult<()> {
        self.depth += 1;
        if self.depth > MAX_EXPRESSION_DEPTH {
            let (l, c) = self.at();
            return Err(EsError::parsing(format!(
                "line {l}:{c}: EQL statement exceeded the maximum expression depth allowed ({MAX_EXPRESSION_DEPTH})"
            )));
        }
        Ok(())
    }
    fn not(&mut self) -> EsResult<Cond> {
        self.enter()?;
        let r = self.not_inner();
        self.depth -= 1;
        r
    }
    fn not_inner(&mut self) -> EsResult<Cond> {
        if self.word("not") {
            self.bump();
            let q = self.not()?;
            return Ok(Cond::Not(Box::new(q)));
        }
        self.predicate()
    }
    /// An operand of a function: a literal, a field or another call.
    fn operand(&mut self) -> EsResult<Ex> {
        self.enter()?;
        let r = self.operand_inner();
        self.depth -= 1;
        r
    }
    fn operand_inner(&mut self) -> EsResult<Ex> {
        let at = self.at();
        match self.peek().clone() {
            Tok::Word(w) if !matches!(w.as_str(), "true" | "false" | "null") => {
                self.bump();
                if self.peek() == &Tok::Sym("(") || self.peek() == &Tok::Sym("~") {
                    return self.call(w);
                }
                if !self.fields.contains(&w) {
                    return Err(crate::sql::verification(vec![(at, format!("Unknown column [{w}]"))]));
                }
                Ok(Ex::Field(w))
            }
            _ => Ok(Ex::Lit(self.value()?)),
        }
    }
    /// `name[~](args...)`, the name already read.
    fn call(&mut self, name: String) -> EsResult<Ex> {
        let ci = if self.peek() == &Tok::Sym("~") {
            self.bump();
            true
        } else {
            false
        };
        let lower = name.to_lowercase();
        if !FUNCTIONS.contains(&lower.as_str()) {
            return Err(EsError::unsupported(format!("EQL function [{name}]")));
        }
        if self.bump() != Tok::Sym("(") {
            self.pos -= 1;
            return Err(self.fail("mismatched input"));
        }
        let mut args = Vec::new();
        if self.peek() != &Tok::Sym(")") {
            args.push(self.operand()?);
            while self.peek() == &Tok::Sym(",") {
                self.bump();
                args.push(self.operand()?);
            }
        }
        if self.bump() != Tok::Sym(")") {
            self.pos -= 1;
            return Err(self.fail("mismatched input"));
        }
        let (lo, hi) = match lower.as_str() {
            "concat" => (1, usize::MAX),
            "length" => (1, 1),
            "between" => (3, 4),
            _ => (2, 2),
        };
        if args.len() < lo || args.len() > hi {
            return Err(EsError::parsing(format!(
                "error building [{lower}]: expects {} arguments",
                if lo == hi {
                    lo.to_string()
                } else {
                    format!("at least {lo}")
                }
            )));
        }
        Ok(Ex::Call(lower, args, ci))
    }
    fn value(&mut self) -> EsResult<J> {
        let neg = if self.peek() == &Tok::Sym("-") {
            self.bump();
            true
        } else {
            false
        };
        match self.bump() {
            Tok::Str(s) if !neg => Ok(J::String(s)),
            Tok::Num(n) => {
                let v: f64 = n.parse().map_err(|_| self.fail("mismatched input"))?;
                let v = if neg { -v } else { v };
                Ok(if n.contains('.') { json!(v) } else { json!(v as i64) })
            }
            Tok::Word(w) if w == "true" || w == "false" => Ok(J::Bool(w == "true")),
            Tok::Word(w) if w == "null" => Ok(J::Null),
            _ => {
                self.pos -= 1;
                Err(EsError::unsupported(
                    "EQL comparisons other than of a field and a literal",
                ))
            }
        }
    }
    fn predicate(&mut self) -> EsResult<Cond> {
        if self.peek() == &Tok::Sym("(") {
            self.bump();
            let q = self.or()?;
            if self.bump() != Tok::Sym(")") {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
            return Ok(q);
        }
        if let Tok::Word(w) = self.peek().clone() {
            let next = self.toks.get(self.pos + 1).map(|t| &t.tok);
            if matches!(next, Some(Tok::Sym("(" | "~"))) {
                self.bump();
                let call = self.call(w)?;
                if let Tok::Sym(op @ ("==" | "!=" | "<" | "<=" | ">" | ">=" | ":")) = self.peek().clone() {
                    self.bump();
                    let rhs = self.operand()?;
                    return Ok(Cond::F(Ex::Cmp(op, Box::new(call), Box::new(rhs))));
                }
                return Ok(Cond::F(call));
            }
        }
        if self.word("true") || self.word("false") {
            let t = self.word("true");
            self.bump();
            return Ok(Cond::Q(if t {
                json!({"match_all": {}})
            } else {
                json!({"match_none": {}})
            }));
        }
        let at = self.at();
        let field = match self.bump() {
            Tok::Word(w) => w,
            _ => {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
        };
        if !self.fields.contains(&field) {
            return Err(crate::sql::verification(vec![(
                at,
                format!("Unknown column [{field}]"),
            )]));
        }
        let _ = self.srv;
        let neg_in = if self.word("not") {
            self.bump();
            true
        } else {
            false
        };
        if self.word("in") || self.word("like") || self.word("regex") {
            let Tok::Word(op) = self.bump() else { unreachable!() };
            if self.peek() == &Tok::Sym("~") {
                return Err(EsError::unsupported(format!("EQL [{op}~]")));
            }
            if op != "in" {
                return Err(EsError::unsupported(format!("EQL [{op}]")));
            }
            if self.bump() != Tok::Sym("(") {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
            let mut list = vec![self.value()?];
            while self.peek() == &Tok::Sym(",") {
                self.bump();
                list.push(self.value()?);
            }
            if self.bump() != Tok::Sym(")") {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
            let q = json!({"terms": {field: list}});
            return Ok(Cond::Q(if neg_in { json!({"bool": {"must_not": [q]}}) } else { q }));
        }
        if neg_in {
            return Err(self.fail("mismatched input"));
        }
        let op = match self.bump() {
            Tok::Sym(op @ ("==" | "!=" | "<" | "<=" | ">" | ">=" | ":")) => op,
            _ => {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
        };
        if self.peek() == &Tok::Sym("(") {
            return Err(EsError::unsupported("EQL lists after an operator"));
        }
        let v = self.value()?;
        Ok(Cond::Q(match (op, &v) {
            ("==", J::Null) => json!({"bool": {"must_not": [{"exists": {"field": field}}]}}),
            ("!=", J::Null) => json!({"exists": {"field": field}}),
            (_, J::Null) => json!({"match_none": {}}),
            ("==", _) => json!({"term": {field: {"value": v}}}),
            ("!=", _) => json!({"bool": {"must_not": [{"term": {field: {"value": v}}}]}}),
            (":", J::String(s)) => json!({"wildcard": {field: {"value": s, "case_insensitive": true}}}),
            (":", _) => json!({"term": {field: {"value": v}}}),
            _ => {
                let k = match op {
                    "<" => "lt",
                    "<=" => "lte",
                    ">" => "gt",
                    _ => "gte",
                };
                json!({"range": {field: {k: v}}})
            }
        }))
    }
}

/// [`search`], whose functions may take some time over the events, but not any.
pub fn in_time(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    /// As long as the default `request_timeout` of `_sql`.
    const MOST: std::time::Duration = std::time::Duration::from_secs(90);
    crate::util::finished_by(std::time::Instant::now() + MOST, || search(srv, target, body)).unwrap_or_else(|| {
        let reason = format!("the functions of the query took longer than [{}s]", MOST.as_secs());
        Err(EsError::new(429, "timeout_exception", reason))
    })
}

/// `GET|POST <target>/_eql/search`.
pub fn search(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    let started = std::time::Instant::now();
    let obj = body.as_object().cloned().unwrap_or_default();
    for k in obj.keys() {
        match k.as_str() {
            "query" | "size" | "filter" | "timestamp_field" | "event_category_field" | "fetch_size" => {}
            "wait_for_completion_timeout" | "keep_alive" | "keep_on_completion" => {}
            _ => return Err(EsError::unsupported(format!("_eql/search [{k}]"))),
        }
    }
    let text = obj.get("query").and_then(|q| q.as_str()).ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: query is null or empty;",
        )
    })?;
    let size = obj.get("size").and_then(|s| s.as_u64()).unwrap_or(10) as usize;
    let ts = obj
        .get("timestamp_field")
        .and_then(|s| s.as_str())
        .unwrap_or("@timestamp");
    let cat_field = obj
        .get("event_category_field")
        .and_then(|s| s.as_str())
        .unwrap_or("event.category");

    let indices = srv.cat().resolve(target, false)?;
    let mut fields = crate::btree::BTreeSet::new();
    for i in &indices {
        fields.extend(i.mapping().fields.keys().cloned());
    }
    if text.len() > crate::sql::MAX_QUERY_BYTES {
        return Err(EsError::parsing(format!(
            "EQL statement is too large: [{}] bytes, the limit is [{}]",
            text.len(),
            crate::sql::MAX_QUERY_BYTES
        )));
    }
    let mut p = Parser {
        toks: lex(text)?,
        pos: 0,
        srv,
        fields,
        depth: 0,
    };
    if p.word("sample") || p.word("join") {
        return Err(EsError::unsupported("EQL samples and joins"));
    }
    if p.word("sequence") {
        p.bump();
        return sequence(srv, target, &obj, &mut p, size, ts, cat_field, started);
    }
    let category = match p.bump() {
        Tok::Word(w) => w,
        Tok::Str(s) => s,
        _ => {
            p.pos = p.pos.saturating_sub(1);
            return Err(p.fail("mismatched input"));
        }
    };
    if !p.word("where") {
        return Err(p.fail("missing 'where' at"));
    }
    p.bump();
    let cond = p.or()?;
    let mut limit = size;
    let mut tail = false;
    while p.peek() == &Tok::Sym("|") {
        p.bump();
        let pipe = match p.bump() {
            Tok::Word(w) => w,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        if pipe != "head" && pipe != "tail" {
            return Err(EsError::unsupported(format!("EQL pipe [{pipe}]")));
        }
        let n = match p.bump() {
            Tok::Num(n) => n.parse::<usize>().map_err(|_| p.fail("mismatched input"))?,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        limit = limit.min(n);
        tail = pipe == "tail";
    }
    if p.peek() != &Tok::End {
        return Err(p.fail("extraneous input"));
    }
    let mut filter = vec![cond.query()];
    if category != "any" {
        filter.push(json!({"term": {cat_field: {"value": category}}}));
    }
    if let Some(f) = obj.get("filter") {
        filter.push(f.clone());
    }
    // with functions: the events of a wider query, filtered here
    let exact = cond.exact();
    // (as Elasticsearch does: `tail` takes the latest events; otherwise the first ones in index order are
    // taken and then put in time order)
    let sort = if tail {
        json!([{ts: {"order": "desc"}}])
    } else {
        json!(["_doc"])
    };
    let req = json!({
        "size": if exact { limit } else { MAX_STAGE_EVENTS },
        "query": {"bool": {"filter": filter}},
        "sort": sort,
        "track_total_hits": if exact { J::Bool(false) } else { json!(MAX_STAGE_EVENTS + 1) }
    });
    let res = crate::join::whole(srv.dispatch(
        "POST",
        &format!("/{}/_search", crate::util::url_encode(target)),
        vec![],
        &req,
    )?)?;
    if !exact && res["hits"]["total"]["value"].as_u64().unwrap_or(0) > MAX_STAGE_EVENTS as u64 {
        return Err(EsError::unsupported(format!(
            "EQL functions over more than {MAX_STAGE_EVENTS} candidate events"
        )));
    }
    let events: Vec<J> = res["hits"]["hits"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|h| {
            let src = match &h["_source"] {
                J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                    serde_json::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                }
                v => v.clone(),
            };
            json!({"_index": h["_index"], "_id": h["_id"], "_source": src})
        })
        .collect();
    let mut events = post_filter(srv, target, &cond, events)?;
    events.truncate(limit);
    if tail {
        events.reverse();
    } else {
        let time = |e: &J| crate::index::parse_date(value_at(&e["_source"], ts)).unwrap_or(i64::MIN);
        events.sort_by_key(time);
    }
    Ok(json!({
        "is_partial": false,
        "is_running": false,
        "took": started.elapsed().as_millis() as u64,
        "timed_out": false,
        "hits": {"total": {"value": events.len(), "relation": "eq"}, "events": events}
    }))
}

/// `by f1, ?f2, ...`: the fields (they must be known unless optional) and whether each is optional (an
/// event without it joins as null; without a required key an event takes no part).
fn keys(p: &mut Parser) -> EsResult<Vec<(String, bool)>> {
    let mut out = Vec::new();
    if !p.word("by") {
        return Ok(out);
    }
    p.bump();
    loop {
        let optional = if p.peek() == &Tok::Sym("?") {
            p.bump();
            true
        } else {
            false
        };
        let at = p.at();
        match p.bump() {
            Tok::Word(w) => {
                if !optional && !p.fields.contains(&w) {
                    return Err(crate::sql::verification(vec![(at, format!("Unknown column [{w}]"))]));
                }
                out.push((w, optional));
            }
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        }
        if p.peek() != &Tok::Sym(",") {
            return Ok(out);
        }
        p.bump();
    }
}

/// `[ <category> where <condition> ]` → its query (wider than the condition when it has functions) and
/// the condition.
fn stage(p: &mut Parser, cat_field: &str) -> EsResult<(J, Cond)> {
    if p.bump() != Tok::Sym("[") {
        p.pos -= 1;
        return Err(p.fail("mismatched input"));
    }
    let category = match p.bump() {
        Tok::Word(w) => w,
        Tok::Str(s) => s,
        _ => {
            p.pos -= 1;
            return Err(p.fail("mismatched input"));
        }
    };
    if !p.word("where") {
        return Err(p.fail("missing 'where' at"));
    }
    p.bump();
    let cond = p.or()?;
    if p.bump() != Tok::Sym("]") {
        p.pos -= 1;
        return Err(p.fail("mismatched input"));
    }
    let mut filter = vec![cond.query()];
    if category != "any" {
        filter.push(json!({"term": {cat_field: {"value": category}}}));
    }
    Ok((json!({"bool": {"filter": filter}}), cond))
}

/// The most events of one stage a sequence query reads.
const MAX_STAGE_EVENTS: usize = 10_000;

/// The most events of a sequence.
const MAX_STAGES: usize = 256;

/// `sequence [by k] [with maxspan=t] [..] [by k] [..] ... [until [..]]`: per join key, the latest event of
/// each stage waits for the next stage; a completed sequence is reported (in the order they complete),
/// an `until` event drops the pending ones of its key, `maxspan` bounds first to last event.
#[allow(clippy::too_many_arguments)]
fn sequence(
    srv: &Server,
    target: &str,
    obj: &serde_json::Map<String, J>,
    p: &mut Parser,
    size: usize,
    ts: &str,
    cat_field: &str,
    started: std::time::Instant,
) -> EsResult<J> {
    let common = keys(p)?;
    let mut maxspan: Option<i64> = None;
    if p.word("with") {
        p.bump();
        if !p.word("maxspan") {
            return Err(p.fail("mismatched input"));
        }
        p.bump();
        if p.bump() != Tok::Sym("=") {
            p.pos -= 1;
            return Err(p.fail("mismatched input"));
        }
        let n: i64 = match p.bump() {
            Tok::Num(n) => n.parse().map_err(|_| p.fail("mismatched input"))?,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        let unit = match p.peek() {
            Tok::Word(w) => w.clone(),
            _ => String::new(),
        };
        let ms = match unit.as_str() {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            _ => return Err(p.fail("mismatched input")),
        };
        p.bump();
        maxspan = Some(
            n.checked_mul(ms)
                .ok_or_else(|| EsError::parsing(format!("maxspan [{n}] is out of range")))?,
        );
    }
    type Stage = ((J, Cond), Vec<(String, bool)>);
    let mut stages: Vec<Stage> = Vec::new();
    let mut until: Option<Stage> = None;
    while p.peek() == &Tok::Sym("[") || p.word("until") {
        let is_until = p.word("until");
        if is_until {
            p.bump();
        }
        let q = stage(p, cat_field)?;
        let mut k = common.clone();
        k.extend(keys(p)?);
        if is_until {
            until = Some((q, k));
            break;
        }
        stages.push((q, k));
    }
    if stages.len() > MAX_STAGES {
        return Err(EsError::parsing(format!(
            "a sequence of [{}] events: the most is [{MAX_STAGES}]",
            stages.len()
        )));
    }
    if stages.len() < 2 {
        return Err(p.fail("mismatched input"));
    }
    let width = stages[0].1.len();
    if stages.iter().chain(until.iter()).any(|s| s.1.len() != width) {
        return Err(EsError::unsupported(
            "EQL sequences whose stages have different numbers of join keys",
        ));
    }
    // pipes
    let (mut head, mut tail) = (None, None);
    while p.peek() == &Tok::Sym("|") {
        p.bump();
        let pipe = match p.bump() {
            Tok::Word(w) => w,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        let n = match p.bump() {
            Tok::Num(n) => n.parse::<usize>().map_err(|_| p.fail("mismatched input"))?,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        match pipe.as_str() {
            "head" => head = Some(n),
            "tail" => tail = Some(n),
            _ => return Err(EsError::unsupported(format!("EQL pipe [{pipe}]"))),
        }
    }
    if p.peek() != &Tok::End {
        return Err(p.fail("extraneous input"));
    }
    // the events of every stage, in time order (then index order)
    let mut events: indexmap::IndexMap<(String, String), (i64, usize, J)> = Default::default();
    let mut matches: Vec<std::collections::HashSet<(String, String)>> = Vec::new();
    let all: Vec<&Stage> = stages.iter().chain(until.iter()).collect();
    for ((q, cond), _) in &all {
        crate::memgov::check_search("<eql>")?;
        let mut filter = vec![q.clone()];
        if let Some(f) = obj.get("filter") {
            filter.push(f.clone());
        }
        let req = json!({
            "size": MAX_STAGE_EVENTS,
            "query": {"bool": {"filter": filter}},
            "sort": ["_doc"],
            "track_total_hits": MAX_STAGE_EVENTS + 1
        });
        let res = crate::join::whole(srv.dispatch(
            "POST",
            &format!("/{}/_search", crate::util::url_encode(target)),
            vec![],
            &req,
        )?)?;
        let hits = res["hits"]["hits"].as_array().cloned().unwrap_or_default();
        if res["hits"]["total"]["value"].as_u64().unwrap_or(0) > MAX_STAGE_EVENTS as u64 {
            return Err(EsError::unsupported(format!(
                "EQL sequences with more than {MAX_STAGE_EVENTS} events in a stage"
            )));
        }
        let hits: Vec<J> = if cond.exact() {
            hits
        } else {
            let evs: Vec<J> = hits
                .into_iter()
                .map(|h| {
                    let src = match &h["_source"] {
                        J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                            serde_json::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                        }
                        v => v.clone(),
                    };
                    json!({"_index": h["_index"], "_id": h["_id"], "_source": src})
                })
                .collect();
            post_filter(srv, target, cond, evs)?
        };
        let mut set = std::collections::HashSet::new();
        for (order, h) in hits.into_iter().enumerate() {
            let key = (
                h["_index"].as_str().unwrap_or_default().to_string(),
                h["_id"].as_str().unwrap_or_default().to_string(),
            );
            set.insert(key.clone());
            events.entry(key).or_insert_with(|| {
                let src = match &h["_source"] {
                    J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                        serde_json::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                    }
                    v => v.clone(),
                };
                let t = crate::index::parse_date(value_at(&src, ts)).unwrap_or(i64::MIN);
                (
                    t,
                    order,
                    json!({"_index": h["_index"], "_id": h["_id"], "_source": src}),
                )
            });
        }
        matches.push(set);
    }
    let mut order: Vec<((String, String), (i64, usize, J))> = events.into_iter().collect();
    order.sort_by(|a, b| (a.1 .0, &a.0 .0, a.1 .1).cmp(&(b.1 .0, &b.0 .0, b.1 .1)));
    let n = stages.len();
    // (None: a required key is missing, the event takes no part)
    let key_of = |src: &J, fields: &[(String, bool)]| -> Option<Vec<J>> {
        fields
            .iter()
            .map(|(f, optional)| {
                let v = value_at(src, f);
                (!v.is_null() || *optional).then(|| v.clone())
            })
            .collect()
    };
    // pending[stage][join key] = the events so far (indices into `order`)
    let mut pending: Vec<std::collections::HashMap<String, Vec<usize>>> = vec![Default::default(); n];
    let mut done: Vec<(Vec<J>, Vec<usize>)> = Vec::new();
    for (i, (id, (t, _, ev))) in order.iter().enumerate() {
        crate::memgov::check_search("<eql>")?;
        if let Some((_, uk)) = &until {
            if matches[n].contains(id) {
                let Some(kv) = key_of(&ev["_source"], uk) else { continue };
                let k = serde_json::to_string(&kv).unwrap_or_default();
                for st in pending.iter_mut() {
                    st.remove(&k);
                }
                continue;
            }
        }
        for s in (0..n).rev() {
            if !matches[s].contains(id) {
                continue;
            }
            let Some(kv) = key_of(&ev["_source"], &stages[s].1) else {
                continue;
            };
            let k = serde_json::to_string(&kv).unwrap_or_default();
            if s == 0 {
                pending[0].insert(k, vec![i]);
                continue;
            }
            let Some(mut seq) = pending[s - 1].remove(&k) else {
                continue;
            };
            if let Some(span) = maxspan {
                if t.saturating_sub(order[seq[0]].1 .0) > span {
                    continue;
                }
            }
            seq.push(i);
            if s == n - 1 {
                done.push((kv, seq));
            } else {
                pending[s].insert(k, seq);
            }
        }
    }
    if let Some(h) = head {
        done.truncate(h);
    }
    // (`tail` and the request's `size` keep the last ones)
    for keep in [tail, Some(size)].into_iter().flatten() {
        if done.len() > keep {
            done.drain(..done.len() - keep);
        }
    }
    let sequences: Vec<J> = done
        .into_iter()
        .map(|(kv, seq)| {
            crate::memgov::tick("<eql>");
            let mut o = serde_json::Map::new();
            if width > 0 {
                o.insert("join_keys".into(), J::Array(kv));
            }
            o.insert(
                "events".into(),
                J::Array(seq.iter().map(|&i| order[i].1 .2.clone()).collect()),
            );
            J::Object(o)
        })
        .collect();
    Ok(json!({
        "is_partial": false,
        "is_running": false,
        "took": started.elapsed().as_millis() as u64,
        "timed_out": false,
        "hits": {"total": {"value": sequences.len(), "relation": "eq"}, "sequences": sequences}
    }))
}

/// The value at a dotted path of a document.
fn value_at<'a>(src: &'a J, path: &str) -> &'a J {
    if let Some(v) = src.get(path) {
        return v;
    }
    let mut cur = src;
    for part in path.split('.') {
        match cur.get(part) {
            Some(v) => cur = v,
            None => return &J::Null,
        }
    }
    cur
}

/// The part of `orig` that `low[from..to]` was made of; `low`: `orig`, or its lower case, whose letters may take
/// more or fewer bytes.
fn lowered_part(orig: &str, low: &str, from: usize, to: usize) -> String {
    if low == orig {
        return orig.get(from..to).unwrap_or_default().to_string();
    }
    let (mut at, mut out) = (0, String::new());
    for c in orig.chars() {
        if at >= from && at < to {
            out.push(c);
        }
        at += c.to_lowercase().map(char::len_utf8).sum::<usize>();
    }
    out
}

#[test]
fn parts_of_a_text_whose_lower_case_is_longer() {
    let o = "İİ[Ab]ß";
    let l = o.to_lowercase();
    let i = l.find('[').map_or(0, |i| i + 1);
    assert_eq!(lowered_part(o, &l, i, i + 2), "Ab");
    assert_eq!(lowered_part("aBc", "aBc", 1, 2), "B");
}
