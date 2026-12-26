//! `POST /_query`: a small ES|QL front end.
//!
//! Supported: source commands `FROM <index>[, ...]` and `ROW`; processing commands `WHERE`, `EVAL`,
//! `STATS ... [BY ...]`, `SORT`, `LIMIT`, `KEEP`, `DROP`. Expressions: literals, columns, `AND` / `OR` / `NOT`,
//! comparisons, arithmetic, `IS [NOT] NULL`, `::type` casts. Functions: `COUNT`, `MIN`, `MAX`, `SUM`, `AVG`,
//! `ST_CENTROID_AGG` (aggregates); `TO_GEOPOINT`, `TO_GEOSHAPE`, `TO_STRING`, `TO_GEOHASH`, `TO_GEOTILE`,
//! `TO_GEOHEX`, `ST_DISTANCE`, `ST_INTERSECTS`, `ST_DISJOINT`, `ST_WITHIN`, `ST_CONTAINS`, `ST_GEOHASH`,
//! `ST_GEOTILE`, `ST_X`, `ST_Y`. `ST_GEOHEX` needs a paid licence and is refused as Elasticsearch refuses it
//! under the basic licence. Anything else is refused with the error Elasticsearch gives, or an explicit
//! "not supported" error.
//!
//! Execution: the conditions of `WHERE` that a search can express (spatial relations, distance bounds, grid
//! cells) are sent to the index as a filter that may match more documents than needed, and every condition
//! is then evaluated on each row, so the result never depends on how much was pushed down. Documents are
//! read in pages; `LIMIT` stops the read early, `STATS` aggregates as rows arrive and `SORT ... LIMIT n`
//! keeps only the best `n` rows. Spatial values follow ES|QL: distances are Lucene's `haversinMeters` over
//! the coordinates as doc values hold them (quantized to 32 bits), as are centroids and grid cells.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;

/// The `LIMIT` Elasticsearch adds to a query without one, and the largest it accepts.
const DEFAULT_LIMIT: usize = 1000;
const MAX_LIMIT: usize = 10_000;
/// Documents per page read from the index.
const PAGE: usize = 1000;

type Rings = Vec<Vec<(f64, f64)>>;

#[path = "esql_exec.rs"]
mod native;

// ---------------------------------------------------------------- errors

fn line_col(src: &str, at: usize) -> (usize, usize) {
    let before = &src[..at.min(src.len())];
    let line = before.matches('\n').count() + 1;
    let col = before.rsplit('\n').next().map(|l| l.chars().count()).unwrap_or(0) + 1;
    (line, col)
}

fn parsing(src: &str, at: usize, msg: impl std::fmt::Display) -> EsError {
    let (l, c) = line_col(src, at);
    EsError::new(400, "parsing_exception", format!("line {l}:{c}: {msg}"))
}

fn verification(src: &str, at: usize, msg: impl std::fmt::Display) -> EsError {
    let (l, c) = line_col(src, at);
    EsError::new(
        400,
        "verification_exception",
        format!("Found 1 problem\nline {l}:{c}: {msg}"),
    )
}

fn unsupported(what: impl std::fmt::Display) -> EsError {
    EsError::unsupported(format!("ES|QL {what}"))
}

// ---------------------------------------------------------------- lexer

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Ident(String),
    Quoted(String),
    Str(String),
    Int(String),
    Dec(String),
    Sym(&'static str),
    End,
}

#[derive(Clone, Debug)]
struct Lx {
    t: Tok,
    at: usize,
    end: usize,
}

const SYMS: [&str; 19] = [
    "::", "==", "!=", "<=", ">=", "|", ",", "(", ")", "=", "<", ">", "+", "-", "*", "/", "%", ".", "[",
];

/// Characters of a query.
const MAX_TEXT: usize = 1_000_000;

fn lex(src: &str) -> EsResult<Vec<Lx>> {
    if src.len() > MAX_TEXT {
        let n = src.chars().count();
        if n > MAX_TEXT {
            return Err(EsError::new(
                400,
                "parsing_exception",
                format!("line -1:-1: ESQL statement is too large [{n} characters > {MAX_TEXT}]"),
            ));
        }
    }
    let b = src.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if c == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if c == b'/' && b.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                i += 1;
            }
            i += 2;
            continue;
        }
        let start = i;
        if c == b'"' {
            if src[i..].starts_with("\"\"\"") {
                let rest = &src[i + 3..];
                let end = rest
                    .find("\"\"\"")
                    .ok_or_else(|| parsing(src, start, "token recognition error at: '\"\"\"'"))?;
                out.push(Lx {
                    t: Tok::Str(rest[..end].to_string()),
                    at: start,
                    end: i + 6 + end,
                });
                i += 6 + end;
                continue;
            }
            let mut s = String::new();
            i += 1;
            loop {
                let Some(&ch) = b.get(i) else {
                    return Err(parsing(
                        src,
                        start,
                        format!("token recognition error at: '{}'", &src[start..]),
                    ));
                };
                match ch {
                    b'"' => {
                        i += 1;
                        break;
                    }
                    b'\\' => {
                        let e = b.get(i + 1).copied().unwrap_or(b'\\');
                        s.push(match e {
                            b'n' => '\n',
                            b't' => '\t',
                            b'r' => '\r',
                            b'"' => '"',
                            b'\\' => '\\',
                            other => {
                                return Err(parsing(
                                    src,
                                    i,
                                    format!("token recognition error at: '\\{}'", other as char),
                                ))
                            }
                        });
                        i += 2;
                    }
                    _ => {
                        let ch_len = src[i..].chars().next().map(char::len_utf8).unwrap_or(1);
                        s.push_str(&src[i..i + ch_len]);
                        i += ch_len;
                    }
                }
            }
            out.push(Lx {
                t: Tok::Str(s),
                at: start,
                end: i,
            });
            continue;
        }
        if c == b'`' {
            let rest = &src[i + 1..];
            let end = rest
                .find('`')
                .ok_or_else(|| parsing(src, start, "token recognition error at: '`'"))?;
            out.push(Lx {
                t: Tok::Quoted(rest[..end].to_string()),
                at: start,
                end: i + 2 + end,
            });
            i += 2 + end;
            continue;
        }
        if c.is_ascii_digit() || (c == b'.' && b.get(i + 1).is_some_and(|d| d.is_ascii_digit())) {
            let mut dec = false;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            if i < b.len()
                && b[i] == b'.'
                && b.get(i + 1)
                    .is_none_or(|d| d.is_ascii_digit() || !d.is_ascii_alphabetic())
            {
                dec = true;
                i += 1;
                while i < b.len() && b[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
                let mut j = i + 1;
                if j < b.len() && (b[j] == b'+' || b[j] == b'-') {
                    j += 1;
                }
                if j < b.len() && b[j].is_ascii_digit() {
                    dec = true;
                    i = j;
                    while i < b.len() && b[i].is_ascii_digit() {
                        i += 1;
                    }
                }
            }
            let text = src[start..i].to_string();
            out.push(Lx {
                t: if dec { Tok::Dec(text) } else { Tok::Int(text) },
                at: start,
                end: i,
            });
            continue;
        }
        if c.is_ascii_alphabetic() || c == b'_' || c == b'@' {
            while i < b.len() && (b[i].is_ascii_alphanumeric() || matches!(b[i], b'_' | b'@' | b'.' | b'*')) {
                i += 1;
            }
            out.push(Lx {
                t: Tok::Ident(src[start..i].to_string()),
                at: start,
                end: i,
            });
            continue;
        }
        if let Some(s) = SYMS.iter().find(|s| src[i..].starts_with(**s)) {
            i += s.len();
            out.push(Lx {
                t: Tok::Sym(s),
                at: start,
                end: i,
            });
            continue;
        }
        let ch = src[i..].chars().next().unwrap_or('?');
        return Err(parsing(src, start, format!("token recognition error at: '{ch}'")));
    }
    out.push(Lx {
        t: Tok::End,
        at: src.len(),
        end: src.len(),
    });
    Ok(out)
}

// ---------------------------------------------------------------- syntax tree

#[derive(Clone, Debug)]
enum Ast {
    Null,
    Bool(bool),
    Int(i64),
    Dec(f64),
    Str(String),
    Col(String),
    /// a function call; `*` as the only argument is `Star`
    Call(String, Vec<Node>),
    Star,
    Bin(&'static str, Box<Node>, Box<Node>),
    Not(Box<Node>),
    Neg(Box<Node>),
    IsNull(Box<Node>, bool),
    Cast(Box<Node>, String),
}

#[derive(Clone, Debug)]
struct Node {
    ast: Ast,
    at: usize,
    end: usize,
}

#[derive(Clone, Debug)]
struct Field {
    name: Option<String>,
    expr: Node,
}

#[derive(Clone, Debug)]
struct Order {
    expr: Node,
    desc: bool,
    nulls_first: bool,
}

#[derive(Clone, Debug)]
enum Cmd {
    From(Vec<String>),
    Row(Vec<Field>),
    Where(Node),
    Eval(Vec<Field>),
    Stats(Vec<Field>, Vec<Field>),
    Sort(Vec<Order>),
    Limit(usize),
    /// `LIMIT n BY key, ...`: the first `n` rows of every group
    LimitBy(usize, Vec<Node>),
    Keep(Vec<(String, usize)>),
    Drop(Vec<(String, usize)>),
}

const COMMANDS_EXPECTED: &str = "{'change_point', 'enrich', 'completion', 'dissect', 'eval', 'grok', 'limit', 'rerank', 'sample', 'sort', STATS, 'where', 'uri_parts', 'metrics_info', 'registered_domain', 'ts_info', 'user_agent', 'ts_collapse', 'ip_location', 'fork', 'fuse', 'inline', 'inlinestats', 'lookup', 'mmr', 'mv_expand', 'drop', 'keep', 'rename'}";

struct Parser<'a> {
    src: &'a str,
    toks: Vec<Lx>,
    i: usize,
    /// expression nesting depth, bounded like ES's MAX_EXPRESSION_DEPTH
    depth: usize,
    /// operators of chains in the expression so far
    chained: usize,
}

const MAX_EXPRESSION_DEPTH: usize = 400;
const MAX_CHAINED: usize = 1_000;
/// The most columns the `EVAL` commands of a query may make: each is looked up among all others.
const MAX_EVALS: usize = 5_000;
/// The longest query, in characters (as in Elasticsearch).
const MAX_QUERY_LENGTH: usize = 1_000_000;

fn tok_text(src: &str, l: &Lx) -> String {
    match l.t {
        Tok::End => "<EOF>".into(),
        _ => src[l.at..l.end].to_string(),
    }
}

impl<'a> Parser<'a> {
    fn peek(&self) -> &Lx {
        &self.toks[self.i]
    }
    /// Back to the token that starts at `at`, which `next` gave (and stayed there when it was the end).
    fn back(&mut self, at: usize) {
        if self.toks[self.i].at != at {
            self.i -= 1;
        }
    }
    fn next(&mut self) -> Lx {
        let l = self.toks[self.i].clone();
        if self.i + 1 < self.toks.len() {
            self.i += 1;
        }
        l
    }
    fn is_sym(&self, s: &str) -> bool {
        matches!(&self.peek().t, Tok::Sym(x) if *x == s)
    }
    fn is_kw(&self, k: &str) -> bool {
        matches!(&self.peek().t, Tok::Ident(x) if x.eq_ignore_ascii_case(k))
    }
    fn eat_sym(&mut self, s: &str) -> bool {
        if self.is_sym(s) {
            self.next();
            true
        } else {
            false
        }
    }
    fn eat_kw(&mut self, k: &str) -> bool {
        if self.is_kw(k) {
            self.next();
            true
        } else {
            false
        }
    }
    /// `LIMIT -1 BY ...` and `LIMIT 1.5 BY ...`: refused with a message of their own. `n`: what follows `LIMIT`,
    /// already taken.
    fn bad_group_limit(&self, n: &Lx) -> Option<EsError> {
        let (value, by) = match (&n.t, &self.toks.get(self.i)?.t) {
            (Tok::Sym("-"), Tok::Int(v)) => (format!("-{v}"), self.i + 1),
            (Tok::Dec(v), _) => (v.clone(), self.i),
            _ => return None,
        };
        if !matches!(&self.toks.get(by)?.t, Tok::Ident(w) if w.eq_ignore_ascii_case("by")) {
            return None;
        }
        let start = self.toks.get(self.i.checked_sub(2)?)?.at;
        let last = self.toks[by..]
            .iter()
            .take_while(|l| !matches!(l.t, Tok::Sym("|") | Tok::End));
        let end = last.last()?.end;
        let kind = if value.starts_with('-') { "integer" } else { "double" };
        let whole = self.src.get(start..end)?;
        Some(parsing(
            self.src,
            start,
            format!("value of [{whole}] must be a non negative integer, found value [{value}] type [{kind}]"),
        ))
    }
    fn unexpected(&self, expecting: &str) -> EsError {
        let l = self.peek();
        let text = tok_text(self.src, l);
        let what = if matches!(l.t, Tok::End) {
            "<EOF>".to_string()
        } else {
            format!("'{text}'")
        };
        let mut e = parsing(self.src, l.at, format!("mismatched input {what} expecting {expecting}"));
        e.extra.push((
            "caused_by".into(),
            json!({"type": "input_mismatch_exception", "reason": null}),
        ));
        e
    }
    fn expect_sym(&mut self, s: &str) -> EsResult<()> {
        if self.eat_sym(s) {
            Ok(())
        } else {
            Err(self.unexpected(&format!("'{s}'")))
        }
    }

    fn query(&mut self) -> EsResult<Vec<Cmd>> {
        let mut cmds = vec![self.source()?];
        while self.eat_sym("|") {
            cmds.push(self.command()?);
        }
        if !matches!(self.peek().t, Tok::End) {
            return Err(self.unexpected("{<EOF>, '|'}"));
        }
        Ok(cmds)
    }

    fn source(&mut self) -> EsResult<Cmd> {
        if self.eat_kw("from") {
            let mut names = Vec::new();
            loop {
                let l = self.next();
                match l.t {
                    Tok::Ident(s) | Tok::Quoted(s) | Tok::Str(s) => {
                        // `-` joins words of an index name (`logs-2024`)
                        let mut name = s;
                        while self.is_sym("-") && self.peek().at == self.toks[self.i - 1].end {
                            self.next();
                            let n = self.next();
                            name.push('-');
                            name.push_str(&tok_text(self.src, &n));
                        }
                        names.push(name);
                    }
                    _ => {
                        self.back(l.at);
                        return Err(self.unexpected("{QUOTED_STRING, UNQUOTED_SOURCE}"));
                    }
                }
                if !self.eat_sym(",") {
                    break;
                }
            }
            if self.is_kw("metadata") {
                return Err(unsupported("FROM ... METADATA is not supported by this server"));
            }
            return Ok(Cmd::From(names));
        }
        if self.eat_kw("row") {
            return Ok(Cmd::Row(self.fields()?));
        }
        Err(self.unexpected("{'row', 'from', 'ts', 'show', 'explain', 'promql'}"))
    }

    fn command(&mut self) -> EsResult<Cmd> {
        let l = self.peek().clone();
        let Tok::Ident(word) = &l.t else {
            return Err(self.unexpected(COMMANDS_EXPECTED));
        };
        match word.to_ascii_lowercase().as_str() {
            "where" => {
                self.next();
                Ok(Cmd::Where(self.expr()?))
            }
            "eval" => {
                self.next();
                Ok(Cmd::Eval(self.fields()?))
            }
            "stats" => {
                self.next();
                let aggs = if self.is_kw("by") || matches!(self.peek().t, Tok::End) || self.is_sym("|") {
                    vec![]
                } else {
                    self.fields()?
                };
                let by = if self.eat_kw("by") { self.fields()? } else { vec![] };
                if aggs.is_empty() && by.is_empty() {
                    return Err(self.unexpected("{QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, 'false', 'not', 'null', '?', 'true', '+', '-', NAMED_OR_POSITIONAL_PARAM, '(', UNQUOTED_IDENTIFIER, QUOTED_IDENTIFIER}"));
                }
                Ok(Cmd::Stats(aggs, by))
            }
            "sort" => {
                self.next();
                let mut orders = Vec::new();
                loop {
                    let expr = self.expr()?;
                    let desc = if self.eat_kw("desc") {
                        true
                    } else {
                        self.eat_kw("asc");
                        false
                    };
                    let nulls_first = if self.eat_kw("nulls") {
                        if self.eat_kw("first") {
                            true
                        } else if self.eat_kw("last") {
                            false
                        } else {
                            return Err(self.unexpected("{'first', 'last'}"));
                        }
                    } else {
                        desc
                    };
                    orders.push(Order {
                        expr,
                        desc,
                        nulls_first,
                    });
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                Ok(Cmd::Sort(orders))
            }
            "limit" => {
                self.next();
                let n = self.next();
                if let Some(e) = self.bad_group_limit(&n) {
                    return Err(e);
                }
                match &n.t {
                    Tok::Int(s) => {
                        let v: usize = s.parse().map_err(|_| {
                            parsing(
                                self.src,
                                n.at,
                                format!("Invalid value for LIMIT [{s}], expecting a non negative integer"),
                            )
                        })?;
                        if !self.eat_kw("by") {
                            return Ok(Cmd::Limit(v));
                        }
                        let mut keys = vec![self.expr()?];
                        while self.eat_sym(",") {
                            keys.push(self.expr()?);
                        }
                        Ok(Cmd::LimitBy(v, keys))
                    }
                    _ => {
                        self.back(n.at);
                        Err(self.unexpected("{QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, 'false', 'null', '?', 'true', '+', '-', NAMED_OR_POSITIONAL_PARAM}"))
                    }
                }
            }
            "keep" | "drop" => {
                let keep = word.eq_ignore_ascii_case("keep");
                self.next();
                let mut names = Vec::new();
                loop {
                    let l = self.next();
                    match l.t {
                        Tok::Ident(s) | Tok::Quoted(s) => names.push((s, l.at)),
                        Tok::Sym("*") => names.push(("*".into(), l.at)),
                        _ => {
                            self.back(l.at);
                            return Err(self.unexpected("{ID_PATTERN}"));
                        }
                    }
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                Ok(if keep { Cmd::Keep(names) } else { Cmd::Drop(names) })
            }
            other
                if [
                    "change_point",
                    "enrich",
                    "completion",
                    "dissect",
                    "grok",
                    "rerank",
                    "sample",
                    "uri_parts",
                    "metrics_info",
                    "registered_domain",
                    "ts_info",
                    "user_agent",
                    "ts_collapse",
                    "ip_location",
                    "fork",
                    "fuse",
                    "inline",
                    "inlinestats",
                    "lookup",
                    "mmr",
                    "mv_expand",
                    "rename",
                ]
                .contains(&other) =>
            {
                Err(unsupported(format!(
                    "command [{}] is not supported by this server",
                    other.to_ascii_uppercase()
                )))
            }
            _ => Err(self.unexpected(COMMANDS_EXPECTED)),
        }
    }

    fn fields(&mut self) -> EsResult<Vec<Field>> {
        let mut out = Vec::new();
        loop {
            // `name = expr` or a bare expression
            let save = self.i;
            let name = match (&self.peek().t, self.toks.get(self.i + 1).map(|l| &l.t)) {
                (Tok::Ident(n) | Tok::Quoted(n), Some(Tok::Sym("="))) => {
                    let n = n.clone();
                    self.i += 2;
                    Some(n)
                }
                _ => None,
            };
            let _ = save;
            let expr = self.expr()?;
            out.push(Field { name, expr });
            if !self.eat_sym(",") {
                break;
            }
        }
        Ok(out)
    }

    fn node(&self, ast: Ast, at: usize) -> Node {
        let end = self.toks[self.i.saturating_sub(1)].end;
        Node { ast, at, end }
    }

    /// One more operator in a chain (`a + b + c`): every one makes the tree a level taller, and chains in
    /// parentheses one in another add up. Counted for the whole of an expression.
    fn chain(&mut self) -> EsResult<()> {
        self.chained += 1;
        if self.chained > MAX_CHAINED {
            return Err(self.too_deep(MAX_CHAINED));
        }
        Ok(())
    }
    fn too_deep(&self, limit: usize) -> EsError {
        parsing(
            self.src,
            self.peek().at,
            format!("ESQL statement exceeded the maximum expression depth allowed ({limit})"),
        )
    }

    fn expr(&mut self) -> EsResult<Node> {
        if self.depth == 0 {
            self.chained = 0;
        }
        let mut l = self.and()?;
        while self.eat_kw("or") {
            self.chain()?;
            let r = self.and()?;
            let at = l.at;
            l = self.node(Ast::Bin("or", Box::new(l), Box::new(r)), at);
        }
        Ok(l)
    }
    fn and(&mut self) -> EsResult<Node> {
        let mut l = self.not()?;
        while self.eat_kw("and") {
            self.chain()?;
            let r = self.not()?;
            let at = l.at;
            l = self.node(Ast::Bin("and", Box::new(l), Box::new(r)), at);
        }
        Ok(l)
    }
    fn enter(&mut self) -> EsResult<()> {
        self.depth += 1;
        if self.depth > MAX_EXPRESSION_DEPTH {
            return Err(self.too_deep(MAX_EXPRESSION_DEPTH));
        }
        Ok(())
    }
    fn not(&mut self) -> EsResult<Node> {
        self.enter()?;
        let r = self.not_inner();
        self.depth -= 1;
        r
    }
    fn not_inner(&mut self) -> EsResult<Node> {
        let at = self.peek().at;
        if self.eat_kw("not") {
            let e = self.not()?;
            return Ok(self.node(Ast::Not(Box::new(e)), at));
        }
        self.cmp()
    }
    fn cmp(&mut self) -> EsResult<Node> {
        let l = self.add()?;
        for op in ["==", "!=", "<=", ">=", "<", ">"] {
            if self.eat_sym(op) {
                let r = self.add()?;
                let at = l.at;
                return Ok(self.node(Ast::Bin(op, Box::new(l), Box::new(r)), at));
            }
        }
        if self.is_kw("is") {
            self.next();
            let neg = self.eat_kw("not");
            if !self.eat_kw("null") {
                return Err(self.unexpected("{'not', 'null'}"));
            }
            let at = l.at;
            return Ok(self.node(Ast::IsNull(Box::new(l), neg), at));
        }
        for kw in ["like", "rlike", "in"] {
            if self.is_kw(kw)
                || (self.is_kw("not")
                    && matches!(&self.toks[self.i + 1].t, Tok::Ident(x) if x.eq_ignore_ascii_case(kw)))
            {
                return Err(unsupported(format!(
                    "[{}] is not supported by this server",
                    kw.to_ascii_uppercase()
                )));
            }
        }
        Ok(l)
    }
    fn add(&mut self) -> EsResult<Node> {
        let mut l = self.mul()?;
        loop {
            let op = if self.eat_sym("+") {
                "+"
            } else if self.eat_sym("-") {
                "-"
            } else {
                break;
            };
            self.chain()?;
            let r = self.mul()?;
            let at = l.at;
            l = self.node(Ast::Bin(op, Box::new(l), Box::new(r)), at);
        }
        Ok(l)
    }
    fn mul(&mut self) -> EsResult<Node> {
        let mut l = self.unary()?;
        loop {
            let op = if self.eat_sym("*") {
                "*"
            } else if self.eat_sym("/") {
                "/"
            } else if self.eat_sym("%") {
                "%"
            } else {
                break;
            };
            self.chain()?;
            let r = self.unary()?;
            let at = l.at;
            l = self.node(Ast::Bin(op, Box::new(l), Box::new(r)), at);
        }
        Ok(l)
    }
    fn unary(&mut self) -> EsResult<Node> {
        self.enter()?;
        let r = self.unary_inner();
        self.depth -= 1;
        r
    }
    fn unary_inner(&mut self) -> EsResult<Node> {
        let at = self.peek().at;
        if self.eat_sym("-") {
            let e = self.unary()?;
            return Ok(self.node(Ast::Neg(Box::new(e)), at));
        }
        if self.eat_sym("+") {
            return self.unary();
        }
        self.cast()
    }
    fn cast(&mut self) -> EsResult<Node> {
        let mut e = self.primary()?;
        while self.eat_sym("::") {
            self.chain()?;
            let l = self.next();
            let Tok::Ident(t) = l.t else {
                self.back(l.at);
                return Err(self.unexpected("{UNQUOTED_IDENTIFIER, QUOTED_IDENTIFIER}"));
            };
            let at = e.at;
            e = self.node(Ast::Cast(Box::new(e), t.to_ascii_lowercase()), at);
        }
        Ok(e)
    }
    fn primary(&mut self) -> EsResult<Node> {
        let l = self.next();
        let at = l.at;
        let ast = match l.t {
            Tok::Int(s) => match s.parse::<i64>() {
                Ok(v) => Ast::Int(v),
                Err(_) => Ast::Dec(s.parse().unwrap_or(f64::INFINITY)),
            },
            Tok::Dec(s) => Ast::Dec(s.parse().unwrap_or(f64::NAN)),
            Tok::Str(s) => Ast::Str(s),
            Tok::Quoted(s) => Ast::Col(s),
            Tok::Sym("(") => {
                let e = self.expr()?;
                self.expect_sym(")")?;
                return Ok(Node {
                    ast: e.ast,
                    at,
                    end: self.toks[self.i - 1].end,
                });
            }
            Tok::Ident(s) => {
                let lower = s.to_ascii_lowercase();
                if self.eat_sym("(") {
                    let mut args = Vec::new();
                    if self.is_sym("*") {
                        let a = self.next();
                        args.push(Node {
                            ast: Ast::Star,
                            at: a.at,
                            end: a.end,
                        });
                    } else if !self.is_sym(")") {
                        loop {
                            args.push(self.expr()?);
                            if !self.eat_sym(",") {
                                break;
                            }
                        }
                    }
                    self.expect_sym(")")?;
                    Ast::Call(s, args)
                } else {
                    match lower.as_str() {
                        "null" => Ast::Null,
                        "true" => Ast::Bool(true),
                        "false" => Ast::Bool(false),
                        _ => Ast::Col(s),
                    }
                }
            }
            _ => {
                self.back(at);
                return Err(self.unexpected("{QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, 'false', 'not', 'null', '?', 'true', '+', '-', NAMED_OR_POSITIONAL_PARAM, '(', UNQUOTED_IDENTIFIER, QUOTED_IDENTIFIER}"));
            }
        };
        Ok(self.node(ast, at))
    }
}

// ---------------------------------------------------------------- types and values

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ty {
    Null,
    Boolean,
    Integer,
    Long,
    Double,
    /// the value of a constant of a query too, and of what functions make
    Keyword,
    Text,
    /// milliseconds; a `date_nanos` has no more digits here
    Datetime,
    DateNanos,
    /// by its key ([`crate::ip::key`]), which sorts as the addresses do
    Ip,
    /// by its key ([`crate::version::key`])
    Version,
    UnsignedLong,
    GeoPoint,
    GeoShape,
    Geohash,
    Geotile,
    Geohex,
    /// a type ES|QL has no values of, or one this server does not read (see `Lacks`)
    Unsupported,
}

impl Ty {
    fn name(self) -> &'static str {
        match self {
            Ty::Null => "null",
            Ty::Boolean => "boolean",
            Ty::Integer => "integer",
            Ty::Long => "long",
            Ty::Double => "double",
            Ty::Keyword => "keyword",
            Ty::Text => "text",
            Ty::Datetime => "datetime",
            Ty::DateNanos => "date_nanos",
            Ty::Ip => "ip",
            Ty::Version => "version",
            Ty::UnsignedLong => "unsigned_long",
            Ty::GeoPoint => "geo_point",
            Ty::GeoShape => "geo_shape",
            Ty::Geohash => "geohash",
            Ty::Geotile => "geotile",
            Ty::Geohex => "geohex",
            Ty::Unsupported => "unsupported",
        }
    }
    /// The name of the type of a column.
    fn column(self) -> &'static str {
        match self {
            Ty::Datetime => "date",
            t => t.name(),
        }
    }
    fn string(self) -> bool {
        matches!(self, Ty::Keyword | Ty::Text)
    }
    fn instant(self) -> bool {
        matches!(self, Ty::Datetime | Ty::DateNanos)
    }
    /// Without `unsigned_long`, which goes with its like only.
    fn numeric(self) -> bool {
        matches!(self, Ty::Integer | Ty::Long | Ty::Double)
    }
    fn spatial(self) -> bool {
        matches!(self, Ty::GeoPoint | Ty::GeoShape)
    }
    fn of_mapping(t: &str) -> Ty {
        match t {
            "keyword" | "constant_keyword" | "wildcard" => Ty::Keyword,
            "long" => Ty::Long,
            "integer" | "short" | "byte" | "token_count" => Ty::Integer,
            "text" | "match_only_text" => Ty::Text,
            "date" => Ty::Datetime,
            "date_nanos" => Ty::DateNanos,
            "ip" => Ty::Ip,
            "version" => Ty::Version,
            "unsigned_long" => Ty::UnsignedLong,
            "double" | "float" | "half_float" | "scaled_float" => Ty::Double,
            "boolean" => Ty::Boolean,
            "geo_point" => Ty::GeoPoint,
            "geo_shape" => Ty::GeoShape,
            _ => Ty::Unsupported,
        }
    }
}

/// Whether the parts of a shape are lines: one ring each, not closed.
fn is_lines(polys: &[Rings]) -> bool {
    !polys.is_empty() && polys.iter().all(crate::geo::is_line)
}

#[derive(Clone, Debug)]
enum Shape {
    Point(f64, f64),
    Polys(Vec<Rings>),
    /// `BBOX(minX, maxX, maxY, minY)`
    BBox(f64, f64, f64, f64),
}

impl Shape {
    fn rings(&self) -> Vec<Rings> {
        match *self {
            Shape::Point(lat, lon) => vec![vec![vec![(lon, lat)]]],
            Shape::Polys(ref r) => r
                .iter()
                .flat_map(|p| match crate::geo::is_line(p) {
                    true => vec![p.clone()],
                    false => crate::geo::polygon(p.clone(), false),
                })
                .collect(),
            Shape::BBox(minx, maxx, maxy, miny) => vec![vec![vec![
                (minx, maxy),
                (maxx, maxy),
                (maxx, miny),
                (minx, miny),
                (minx, maxy),
            ]]],
        }
    }
    fn geojson(&self) -> J {
        match *self {
            Shape::Point(lat, lon) => json!({"type": "point", "coordinates": [lon, lat]}),
            Shape::BBox(minx, maxx, maxy, miny) => {
                json!({"type": "envelope", "coordinates": [[minx, maxy], [maxx, miny]]})
            }
            Shape::Polys(ref polys) if is_lines(polys) => {
                let l = |r: &Vec<Vec<(f64, f64)>>| J::Array(r[0].iter().map(|&(x, y)| json!([x, y])).collect());
                if polys.len() == 1 {
                    json!({"type": "linestring", "coordinates": l(&polys[0])})
                } else {
                    json!({"type": "multilinestring", "coordinates": J::Array(polys.iter().map(l).collect())})
                }
            }
            Shape::Polys(ref polys) => {
                let p = |r: &Vec<Vec<(f64, f64)>>| -> J {
                    J::Array(
                        r.iter()
                            .map(|ring| J::Array(ring.iter().map(|&(x, y)| json!([x, y])).collect()))
                            .collect(),
                    )
                };
                if polys.len() == 1 {
                    json!({"type": "polygon", "coordinates": p(&polys[0])})
                } else {
                    json!({"type": "multipolygon", "coordinates": J::Array(polys.iter().map(p).collect())})
                }
            }
        }
    }
    fn wkt(&self) -> String {
        match *self {
            Shape::Point(lat, lon) => format!("POINT ({} {})", jd(lon), jd(lat)),
            Shape::BBox(a, b, c, d) => format!("BBOX ({}, {}, {}, {})", jd(a), jd(b), jd(c), jd(d)),
            Shape::Polys(ref polys) if is_lines(polys) => {
                let l = |r: &Vec<Vec<(f64, f64)>>| {
                    let pts: Vec<String> = r[0].iter().map(|&(x, y)| format!("{} {}", jd(x), jd(y))).collect();
                    format!("({})", pts.join(", "))
                };
                if polys.len() == 1 {
                    format!("LINESTRING {}", l(&polys[0]))
                } else {
                    let ls: Vec<String> = polys.iter().map(l).collect();
                    format!("MULTILINESTRING ({})", ls.join(", "))
                }
            }
            Shape::Polys(ref polys) => {
                let poly = |r: &Vec<Vec<(f64, f64)>>| {
                    let rings: Vec<String> = r
                        .iter()
                        .map(|ring| {
                            let pts: Vec<String> = ring.iter().map(|&(x, y)| format!("{} {}", jd(x), jd(y))).collect();
                            format!("({})", pts.join(", "))
                        })
                        .collect();
                    format!("({})", rings.join(", "))
                };
                if polys.len() == 1 {
                    format!("POLYGON {}", poly(&polys[0]))
                } else {
                    let ps: Vec<String> = polys.iter().map(poly).collect();
                    format!("MULTIPOLYGON ({})", ps.join(", "))
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
enum V {
    Null,
    B(bool),
    I(i64),
    D(f64),
    S(String),
    /// a geo point as written: (lat, lon)
    P(f64, f64),
    Shape(Box<Shape>),
    /// a grid cell: geohash `(cell << 4) | length`, geotile `zoom << 58 | x << 29 | y`, geohex the H3 index
    Cell(u64),
}

impl V {
    /// The bytes of the value in a row.
    fn heap(&self) -> usize {
        std::mem::size_of::<V>()
            + match self {
                V::S(s) => s.len(),
                V::Shape(s) => match &**s {
                    Shape::Polys(p) => p.iter().flatten().map(|r| 24 + 16 * r.len()).sum::<usize>() + 64,
                    _ => 64,
                },
                _ => 0,
            }
    }

    /// A copy that is counted before it is made: a wide value may go into any number of columns and keys.
    fn copy(&self) -> V {
        crate::memgov::made(self.heap(), "esql");
        self.clone()
    }

    fn is_null(&self) -> bool {
        matches!(self, V::Null)
    }
    fn f64(&self) -> Option<f64> {
        match *self {
            V::I(i) => Some(i as f64),
            V::D(d) => Some(d),
            _ => None,
        }
    }
}

/// Java's `Double.toString`.
pub fn jd(d: f64) -> String {
    let mut s = String::with_capacity(24);
    crate::util_fmt::java_double(d, &mut s);
    s
}

fn quantized(lat: f64, lon: f64) -> (f64, f64) {
    crate::geo::quantize(lat, lon)
}

fn geohash_value(lat: f64, lon: f64, len: u32) -> u64 {
    crate::geo::geohash_cell(lat, lon, len) << 4 | len as u64
}

fn geotile_value(lat: f64, lon: f64, zoom: u32) -> u64 {
    let (qlat, qlon) = quantized(lat, lon);
    let tiles = 1u32 << zoom;
    let x = crate::geo::tile_x(qlon, tiles) as u64;
    let y = crate::geo::tile_y(qlat, tiles) as u64;
    (zoom as u64) << 58 | x << 29 | y
}

fn cell_text(ty: Ty, c: u64) -> String {
    match ty {
        Ty::Geohash => crate::geo::geohash_text(c >> 4, (c & 15) as u32),
        Ty::Geotile => format!("{}/{}/{}", c >> 58, (c >> 29) & ((1 << 29) - 1), c & ((1 << 29) - 1)),
        _ => format!("{c:x}"),
    }
}

/// (min_lat, max_lat, min_lon, max_lon) of a cell.
fn cell_rect(ty: Ty, c: u64) -> Option<(f64, f64, f64, f64)> {
    match ty {
        Ty::Geohash => Some(crate::geo::geohash_rect(c >> 4, (c & 15) as u32)),
        Ty::Geotile => {
            let (n, w, s, e) = crate::geo::tile_rect(
                (c >> 58) as u32,
                ((c >> 29) & ((1 << 29) - 1)) as u32,
                (c & ((1 << 29) - 1)) as u32,
            );
            Some((s, n, w, e))
        }
        _ => None,
    }
}

/// A WKT `POINT`, `POLYGON`, `MULTIPOLYGON` or `BBOX` as GeoJSON (`envelope` for a box).
pub fn wkt_geojson(s: &str) -> Option<J> {
    parse_wkt(s).map(|sh| sh.geojson())
}

fn parse_wkt(s: &str) -> Option<Shape> {
    let t = s.trim();
    let upper = t.to_ascii_uppercase();
    let nums = |inner: &str| -> Option<Vec<f64>> { inner.split(',').map(|x| x.trim().parse::<f64>().ok()).collect() };
    let ring = |inner: &str| -> Option<Vec<(f64, f64)>> {
        inner
            .split(',')
            .map(|p| {
                let mut it = p.split_whitespace();
                let x: f64 = it.next()?.parse().ok()?;
                let y: f64 = it.next()?.parse().ok()?;
                if it.next().is_some_and(|z| z.parse::<f64>().is_err()) {
                    return None;
                }
                Some((x, y))
            })
            .collect()
    };
    let strip = |p: &str| -> Option<String> {
        let p = p.trim();
        Some(p.strip_prefix('(')?.strip_suffix(')')?.trim().to_string())
    };
    if let Some(rest) = upper.strip_prefix("POINT") {
        let inner = strip(&t[t.len() - rest.len()..])?;
        let mut it = inner.split_whitespace();
        let x: f64 = it.next()?.parse().ok()?;
        let y: f64 = it.next()?.parse().ok()?;
        return Some(Shape::Point(y, x));
    }
    if let Some(rest) = upper.strip_prefix("BBOX") {
        let inner = strip(&t[t.len() - rest.len()..])?;
        let v = nums(&inner)?;
        if v.len() != 4 {
            return None;
        }
        return Some(Shape::BBox(v[0], v[1], v[2], v[3]));
    }
    let poly = |body: &str| -> Option<Vec<Vec<(f64, f64)>>> {
        // "(x y, ...), (x y, ...)"
        let mut rings = Vec::new();
        let mut rest = body.trim();
        while !rest.is_empty() {
            let open = rest.strip_prefix('(')?;
            let close = open.find(')')?;
            let r = ring(&open[..close])?;
            if r.len() < 4 || r.first() != r.last() {
                return None;
            }
            rings.push(r);
            rest = open[close + 1..].trim_start();
            rest = rest.strip_prefix(',').unwrap_or(rest).trim_start();
        }
        (!rings.is_empty()).then_some(rings)
    };
    if let Some(rest) = upper.strip_prefix("MULTIPOLYGON") {
        let inner = strip(&t[t.len() - rest.len()..])?;
        let mut polys = Vec::new();
        let mut depth = 0;
        let mut start = 0;
        for (i, c) in inner.char_indices() {
            match c {
                '(' => {
                    if depth == 0 {
                        start = i;
                    }
                    depth += 1
                }
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        polys.push(poly(&strip(&inner[start..=i])?)?);
                    }
                }
                _ => {}
            }
        }
        return (!polys.is_empty()).then_some(Shape::Polys(polys));
    }
    if let Some(rest) = upper.strip_prefix("POLYGON") {
        let inner = strip(&t[t.len() - rest.len()..])?;
        return Some(Shape::Polys(vec![poly(&inner)?]));
    }
    let line = |body: &str| -> Option<Rings> {
        let r = ring(body)?;
        (r.len() >= 2).then(|| crate::geo::line_part(r))
    };
    if let Some(rest) = upper.strip_prefix("MULTILINESTRING") {
        let inner = strip(&t[t.len() - rest.len()..])?;
        let mut lines = Vec::new();
        let mut rest = inner.trim();
        while !rest.is_empty() {
            let open = rest.strip_prefix('(')?;
            let close = open.find(')')?;
            lines.push(line(&open[..close])?);
            rest = open[close + 1..].trim_start();
            rest = rest.strip_prefix(',').unwrap_or(rest).trim_start();
        }
        return (!lines.is_empty()).then_some(Shape::Polys(lines));
    }
    if let Some(rest) = upper.strip_prefix("LINESTRING") {
        let inner = strip(&t[t.len() - rest.len()..])?;
        return Some(Shape::Polys(vec![line(&inner)?]));
    }
    None
}

/// Lucene's `LevenshteinDistance.getDistance`: 1 - edits / longer length, in `f32`.
fn levenshtein(target: &str, other: &str) -> f32 {
    let sa: Vec<char> = target.chars().collect();
    let ob: Vec<char> = other.chars().collect();
    let (n, m) = (sa.len(), ob.len());
    if n == 0 || m == 0 {
        return if n == m { 1.0 } else { 0.0 };
    }
    let mut p: Vec<usize> = (0..=n).collect();
    let mut d = vec![0usize; n + 1];
    for (j, &tj) in ob.iter().enumerate() {
        d[0] = j + 1;
        for i in 1..=n {
            let cost = usize::from(sa[i - 1] != tj);
            d[i] = (d[i - 1] + 1).min(p[i] + 1).min(p[i - 1] + cost);
        }
        std::mem::swap(&mut p, &mut d);
    }
    1.0 - p[n] as f32 / n.max(m) as f32
}

/// "Unknown function [x]" with Elasticsearch's suggestions: the known names at least half similar, the most
/// similar first, ties in the order Elasticsearch considers them.
fn es_knows(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    include_str!("../data/esql/functions.txt").lines().any(|l| l == lower)
}

/// The error for a function this server does not run: Elasticsearch's "Unknown function" for a name it does
/// not know either, an explicit refusal for one it knows.
fn function_error(src: &str, at: usize, name: &str) -> EsError {
    if es_knows(name) {
        unsupported(format!(
            "function [{}] is not supported by this server",
            name.to_ascii_uppercase()
        ))
    } else {
        verification(src, at, unknown_function(name))
    }
}

fn unknown_function(name: &str) -> String {
    if name.len() > 100 {
        return format!("Unknown function [{name}]");
    }
    let lower = name.to_ascii_lowercase();
    let mut scored: Vec<(f32, &str)> = include_str!("../data/esql/functions.txt")
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|f| (levenshtein(&lower, f), f))
        .filter(|(d, _)| *d >= 0.5)
        .collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0));
    let names: Vec<&str> = scored.into_iter().map(|(_, f)| f).collect();
    match names.len() {
        0 => format!("Unknown function [{name}]"),
        1 => format!("Unknown function [{name}], did you mean [{}]?", names[0]),
        _ => format!("Unknown function [{name}], did you mean any of [{}]?", names.join(", ")),
    }
}

// ---------------------------------------------------------------- typed expressions

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fun {
    ToGeopoint,
    ToGeoshape,
    ToString,
    ToGeohash,
    ToGeotile,
    ToGeohex,
    ToDouble,
    ToLong,
    ToInteger,
    ToBoolean,
    StDistance,
    StRel(Rel),
    StGeohash,
    StGeotile,
    StGeohex,
    StX,
    StEnvelope,
    StSimplify,
    StY,
    /// TO_STRING of a grid cell of the given type
    /// the text of a value whose type says how it is written
    CellString(Ty),
    ToDatetime,
    ToIp,
    ToVersion,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Rel {
    Intersects,
    Disjoint,
    Within,
    Contains,
}

/// The place of an expression in the text of the query: where it begins and ends.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Site(u32, u32);

impl Site {
    fn of(n: &Node) -> Site {
        Site(n.at as u32, n.end as u32)
    }
}

#[derive(Clone, Debug)]
enum E {
    Lit(V),
    Col(usize),
    Fun(Fun, Vec<E>, Site),
    Cmp(&'static str, Box<E>, Box<E>),
    And(Box<E>, Box<E>),
    Or(Box<E>, Box<E>),
    Not(Box<E>),
    Arith(&'static str, Box<E>, Box<E>, Ty, Site),
    Neg(Box<E>, Site),
    IsNull(Box<E>, bool),
}

#[derive(Clone, Debug)]
struct Col {
    name: String,
    ty: Ty,
}

/// Warnings ES|QL adds as `Warning` headers when an expression fails and yields null.
#[derive(Default)]
struct Warnings {
    /// the failures by the expression they are of
    told: Vec<(Site, String)>,
    /// the expression a function is called for
    at: Site,
}

const ILLEGAL: &str = "java.lang.IllegalArgumentException";
const ARITHMETIC: &str = "java.lang.ArithmeticException";
const INVALID: &str = "org.elasticsearch.xpack.esql.core.InvalidArgumentException";

impl Warnings {
    /// The failures of an expression that are told of; one more is not kept, whatever number of rows fails.
    const MOST: usize = 20;
    /// The characters of a value a warning shows.
    const SHOWN: usize = 1_000;
    /// The bytes of all the headers: clients and proxies refuse an answer with much more than that.
    const HEADERS: usize = 32 << 10;

    fn add(&mut self, before: &str, value: &str, after: &str) {
        self.of(ILLEGAL, before, value, after)
    }

    fn of(&mut self, class: &str, before: &str, value: &str, after: &str) {
        if self.told.iter().filter(|t| t.0 == self.at).count() < Self::MOST {
            let cut = value
                .char_indices()
                .nth(Self::SHOWN)
                .map_or(value, |(i, _)| &value[..i]);
            self.told.push((self.at, format!("{class}: {before}{cut}{after}")));
        }
    }

    /// An operator fails: its value is null.
    fn fails(&mut self, at: Site, class: &str, why: &str) -> V {
        self.at = at;
        self.of(class, "", why, "");
        V::Null
    }

    /// Those of another part of the query.
    fn take(&mut self, more: Warnings) {
        for (at, m) in more.told {
            if self.told.iter().filter(|t| t.0 == at).count() < Self::MOST {
                self.told.push((at, m));
            }
        }
    }

    /// The `Warning` headers of an answer: for every expression that failed that it did, and each reason once.
    fn headers(&self, src: &str) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        let mut sites: Vec<Site> = Vec::new();
        self.told.iter().for_each(|t| {
            if !sites.contains(&t.0) {
                sites.push(t.0)
            }
        });
        let mut size = 0;
        for site in sites {
            let (l, c) = line_col(src, site.0 as usize);
            let of = src.get(site.0 as usize..site.1 as usize).unwrap_or_default();
            let first =
                format!("evaluation of [{of}] failed, treating result as null. Only first 20 failures recorded.");
            let why = self.told.iter().filter(|t| t.0 == site).map(|t| &t.1);
            for m in std::iter::once(&first).chain(why) {
                let m = warning_text(&format!("Line {l}:{c}: {m}"));
                let m = format!("299 Elasticsearch-9.5.7 \"{m}\"");
                if out.contains(&m) {
                    continue;
                }
                size += m.len();
                if size > Self::HEADERS {
                    return out;
                }
                out.push(m);
            }
        }
        out
    }
}

/// `Math.round` of Java: a half goes up.
fn java_round(d: f64) -> f64 {
    let f = d.floor();
    f + f64::from(d - f >= 0.5)
}

/// Why a field has no values in ES|QL.
#[derive(Clone)]
enum Lacks {
    /// Elasticsearch has none for its type either
    Type(String),
    /// the indices map it so
    Ambiguous(String),
    /// Elasticsearch reads it, this server does not
    Here(String),
}

/// The fields without values, by name.
type Missing = HashMap<String, Lacks>;

struct Ctx<'a> {
    src: &'a str,
    missing: &'a Missing,
}

const KNOWN_AGGS: [&str; 7] = ["count", "min", "max", "sum", "avg", "st_centroid_agg", "st_extent_agg"];
const KNOWN_FUNS: [&str; 26] = [
    "to_datetime",
    "to_ip",
    "to_version",
    "to_geopoint",
    "to_geoshape",
    "to_string",
    "to_geohash",
    "to_geotile",
    "to_geohex",
    "to_double",
    "to_long",
    "to_integer",
    "to_boolean",
    "st_distance",
    "st_intersects",
    "st_disjoint",
    "st_within",
    "st_contains",
    "st_geohash",
    "st_geotile",
    "st_geohex",
    "st_x",
    "st_y",
    "st_envelope",
    "st_simplify",
    "to_str",
];

impl<'a> Ctx<'a> {
    fn text(&self, n: &Node) -> &'a str {
        &self.src[n.at..n.end]
    }
    fn err(&self, n: &Node, msg: impl std::fmt::Display) -> EsError {
        verification(self.src, n.at, msg)
    }

    fn compile(&self, n: &Node, cols: &[Col]) -> EsResult<(E, Ty)> {
        Ok(match &n.ast {
            Ast::Null => (E::Lit(V::Null), Ty::Null),
            Ast::Bool(b) => (E::Lit(V::B(*b)), Ty::Boolean),
            Ast::Int(i) => {
                if *i >= i32::MIN as i64 && *i <= i32::MAX as i64 {
                    (E::Lit(V::I(*i)), Ty::Integer)
                } else {
                    (E::Lit(V::I(*i)), Ty::Long)
                }
            }
            Ast::Dec(d) => (E::Lit(V::D(*d)), Ty::Double),
            Ast::Str(s) => {
                // (there is no limit on the expressions of a query that name it: one per key, one per column)
                crate::memgov::made(s.len() + 32, "esql");
                (E::Lit(V::S(s.clone())), Ty::Keyword)
            }
            Ast::Star => return Err(self.err(n, "Using wildcards [*] in COUNT is the only supported use")),
            Ast::Col(name) => {
                let i = cols
                    .iter()
                    .rposition(|c| &c.name == name)
                    .ok_or_else(|| self.err(n, format!("Unknown column [{name}]")))?;
                if cols[i].ty == Ty::Unsupported {
                    return Err(match self.missing.get(name) {
                        Some(Lacks::Here(t)) => not_read(name, t),
                        Some(Lacks::Type(t)) => {
                            self.err(n, format!("Cannot use field [{name}] with unsupported type [{t}]"))
                        }
                        Some(Lacks::Ambiguous(how)) => {
                            self.err(n, format!("Cannot use field [{name}] due to ambiguities being {how}"))
                        }
                        None => self.err(n, format!("Cannot use field [{name}] with unsupported type")),
                    });
                }
                (E::Col(i), cols[i].ty)
            }
            Ast::Not(e) => {
                let (x, t) = self.compile(e, cols)?;
                self.want_bool(e, t, "NOT")?;
                (E::Not(Box::new(x)), Ty::Boolean)
            }
            Ast::IsNull(e, neg) => {
                let (x, _) = self.compile(e, cols)?;
                (E::IsNull(Box::new(x), *neg), Ty::Boolean)
            }
            Ast::Neg(e) => {
                let (x, t) = self.compile(e, cols)?;
                if !t.numeric() && t != Ty::Null {
                    return Err(self.err(n, format!("argument of [{}] must be [numeric, date_period or time_duration], found value [{}] type [{}]", self.text(n), self.text(e), t.name())));
                }
                (E::Neg(Box::new(x), Site::of(n)), t)
            }
            Ast::Cast(e, to) => {
                let f = match to.as_str() {
                    "string" | "keyword" | "text" => Fun::ToString,
                    "geo_point" => Fun::ToGeopoint,
                    "geo_shape" => Fun::ToGeoshape,
                    "double" => Fun::ToDouble,
                    "long" => Fun::ToLong,
                    "integer" | "int" => Fun::ToInteger,
                    "boolean" | "bool" => Fun::ToBoolean,
                    "datetime" | "date" => Fun::ToDatetime,
                    "ip" => Fun::ToIp,
                    "version" => Fun::ToVersion,
                    other => {
                        return Err(unsupported(format!(
                            "cast to [{other}] is not supported by this server"
                        )))
                    }
                };
                let (x, t) = self.compile(e, cols)?;
                self.convert(n, f, vec![(x, t, (**e).clone())])?
            }
            Ast::Bin(op, l, r) => {
                let (a, ta) = self.compile(l, cols)?;
                let (b, tb) = self.compile(r, cols)?;
                match *op {
                    "and" | "or" => {
                        self.want_bool(l, ta, &op.to_ascii_uppercase())?;
                        self.want_bool(r, tb, &op.to_ascii_uppercase())?;
                        let e = if *op == "and" {
                            E::And(Box::new(a), Box::new(b))
                        } else {
                            E::Or(Box::new(a), Box::new(b))
                        };
                        (e, Ty::Boolean)
                    }
                    "==" | "!=" | "<" | "<=" | ">" | ">=" => {
                        let ((a, ta), (b, tb)) = (self.literal(l, (a, ta), tb)?, self.literal(r, (b, tb), ta)?);
                        if (ta == Ty::UnsignedLong || tb == Ty::UnsignedLong)
                            && ta != tb
                            && (ta.numeric() || tb.numeric())
                        {
                            return Err(self.err(
                                n,
                                format!(
                                    "first argument of [{}] is [{}] and second is [{}]. [unsigned_long] can only be operated on together with another [unsigned_long]",
                                    self.text(n),
                                    ta.name(),
                                    tb.name()
                                ),
                            ));
                        }
                        let ok = ta == Ty::Null
                            || tb == Ty::Null
                            || (ta.numeric() && tb.numeric())
                            || (ta.string() && tb.string())
                            || (ta.instant() && tb.instant())
                            || (ta == tb && !matches!(ta, Ty::GeoShape | Ty::Unsupported));
                        let ordered = !matches!(*op, "==" | "!=");
                        if !ok || (ordered && matches!(ta, Ty::GeoPoint | Ty::Geohash | Ty::Geotile | Ty::Geohex)) {
                            if ordered && ta.spatial() {
                                return Err(self.err(n, format!("first argument of [{}] must be [date_nanos, datetime, double, integer, ip, keyword, long, text, unsigned_long or version], found value [{}] type [{}]", self.text(n), self.text(l), ta.name())));
                            }
                            return Err(self.err(
                                n,
                                format!(
                                    "first argument of [{}] is [{}] so second argument must also be [{}] but was [{}]",
                                    self.text(n),
                                    self.kind(ta),
                                    self.kind(ta),
                                    tb.name()
                                ),
                            ));
                        }
                        (E::Cmp(op, Box::new(a), Box::new(b)), Ty::Boolean)
                    }
                    _ if ta == Ty::UnsignedLong && matches!(tb, Ty::UnsignedLong | Ty::Null)
                        || tb == Ty::UnsignedLong && ta == Ty::Null =>
                    {
                        let t = Ty::UnsignedLong;
                        (E::Arith(op, Box::new(a), Box::new(b), t, Site::of(n)), t)
                    }
                    _ => {
                        if !(ta.numeric() || ta == Ty::Null) || !(tb.numeric() || tb == Ty::Null) {
                            return Err(self.err(
                                n,
                                format!(
                                    "[{}] has arguments with incompatible types [{}] and [{}]",
                                    op,
                                    ta.name(),
                                    tb.name()
                                ),
                            ));
                        }
                        let t = if ta == Ty::Double || tb == Ty::Double {
                            Ty::Double
                        } else if ta == Ty::Long || tb == Ty::Long {
                            Ty::Long
                        } else if ta == Ty::Null && tb == Ty::Null {
                            Ty::Null
                        } else {
                            Ty::Integer
                        };
                        (E::Arith(op, Box::new(a), Box::new(b), t, Site::of(n)), t)
                    }
                }
            }
            Ast::Call(name, args) => {
                let lower = name.to_ascii_lowercase();
                if KNOWN_AGGS.contains(&lower.as_str()) {
                    return Err(self.err(
                        n,
                        format!(
                            "aggregate function [{}] not allowed outside STATS command",
                            self.text(n)
                        ),
                    ));
                }
                if !KNOWN_FUNS.contains(&lower.as_str()) {
                    return Err(function_error(self.src, n.at, name));
                }
                let mut typed = Vec::new();
                for a in args {
                    if matches!(a.ast, Ast::Star) {
                        return Err(self.err(a, "Using wildcards [*] in COUNT is the only supported use"));
                    }
                    let (x, t) = self.compile(a, cols)?;
                    typed.push((x, t, a.clone()));
                }
                self.call(n, &lower, typed)?
            }
        })
    }

    /// A text of the query compared with a value of the type `other`: read as one of these.
    fn literal(&self, n: &Node, (e, t): (E, Ty), other: Ty) -> EsResult<(E, Ty)> {
        let E::Lit(V::S(s)) = &e else { return Ok((e, t)) };
        if !matches!(n.ast, Ast::Str(_)) {
            return Ok((e, t));
        }
        if other.instant() {
            without_zone("a date as a text")?;
        }
        let (v, name) = match other {
            Ty::Datetime | Ty::DateNanos => (
                instant_of(s).map(V::I),
                if other == Ty::Datetime {
                    "DATETIME"
                } else {
                    "DATE_NANOS"
                },
            ),
            Ty::Ip => (ip_of(s).map(V::S), "IP"),
            Ty::Version => (Ok(V::S(crate::version::key(s))), "VERSION"),
            Ty::Boolean => match s.to_ascii_lowercase().as_str() {
                "true" => (Ok(V::B(true)), "BOOLEAN"),
                "false" => (Ok(V::B(false)), "BOOLEAN"),
                _ => (
                    Err(format!(
                        "Failed to parse value [{s}] as only [true] or [false] are allowed."
                    )),
                    "BOOLEAN",
                ),
            },
            _ => return Ok((e, t)),
        };
        match v {
            Ok(v) => Ok((E::Lit(v), other)),
            Err(why) => Err(self.err(n, format!("Cannot convert string [{s}] to [{name}], error [{why}]"))),
        }
    }

    fn kind(&self, t: Ty) -> &'static str {
        if t.numeric() {
            "numeric"
        } else {
            t.name()
        }
    }

    fn want_bool(&self, n: &Node, t: Ty, op: &str) -> EsResult<()> {
        if t == Ty::Boolean || t == Ty::Null {
            Ok(())
        } else {
            Err(self.err(
                n,
                format!(
                    "argument of [{op}] must be [boolean], found value [{}] type [{}]",
                    self.text(n),
                    t.name()
                ),
            ))
        }
    }

    fn arity(&self, n: &Node, args: &[(E, Ty, Node)], min: usize, max: usize) -> EsResult<()> {
        if args.len() < min || args.len() > max {
            let expected = if min == max {
                format!("{min}")
            } else {
                format!("{min} to {max}")
            };
            return Err(self.err(
                n,
                format!(
                    "error building [{}]: expects {} argument{}",
                    self.text(n).split('(').next().unwrap_or("").to_ascii_lowercase(),
                    expected,
                    if max == 1 { "" } else { "s" }
                ),
            ));
        }
        Ok(())
    }

    fn type_err(&self, n: &Node, which: &str, arg: &Node, t: Ty, wanted: &str) -> EsError {
        self.err(
            n,
            format!(
                "{which}argument of [{}] must be [{wanted}], found value [{}] type [{}]",
                self.text(n),
                self.text(arg),
                t.name()
            ),
        )
    }

    fn convert(&self, n: &Node, f: Fun, args: Vec<(E, Ty, Node)>) -> EsResult<(E, Ty)> {
        let (x, t, a) = args.into_iter().next().ok_or_else(|| self.err(n, "missing argument"))?;
        let out = match f {
            Fun::ToGeopoint => {
                if !matches!(t, Ty::GeoPoint | Ty::Keyword | Ty::Text | Ty::Null) {
                    return Err(self.type_err(n, "", &a, t, "geo_point or string"));
                }
                Ty::GeoPoint
            }
            Fun::ToGeoshape => {
                if !matches!(t, Ty::GeoPoint | Ty::GeoShape | Ty::Keyword | Ty::Text | Ty::Null) {
                    return Err(self.type_err(n, "", &a, t, "geo_point, geo_shape or string"));
                }
                Ty::GeoShape
            }
            Fun::ToString => Ty::Keyword,
            Fun::ToGeohash | Fun::ToGeotile | Fun::ToGeohex => {
                let want = match f {
                    Fun::ToGeohash => Ty::Geohash,
                    Fun::ToGeotile => Ty::Geotile,
                    _ => Ty::Geohex,
                };
                if !matches!(t, Ty::Keyword | Ty::Text | Ty::Long | Ty::Null) && t != want {
                    return Err(self.type_err(n, "", &a, t, &format!("{}, keyword, long or text", want.name())));
                }
                want
            }
            Fun::ToDouble => Ty::Double,
            Fun::ToLong => Ty::Long,
            Fun::ToInteger => Ty::Integer,
            Fun::ToBoolean => Ty::Boolean,
            Fun::ToDatetime => {
                if !(t.string() || t.numeric() || matches!(t, Ty::Datetime | Ty::DateNanos | Ty::Null)) {
                    return Err(self.type_err(n, "", &a, t, "date_nanos or datetime or numeric or string"));
                }
                if t.string() {
                    without_zone("[to_datetime] of a text")?;
                }
                Ty::Datetime
            }
            Fun::ToIp => {
                if !(t.string() || matches!(t, Ty::Ip | Ty::Null)) {
                    return Err(self.type_err(n, "", &a, t, "ip or string"));
                }
                Ty::Ip
            }
            Fun::ToVersion => {
                if !(t.string() || matches!(t, Ty::Version | Ty::Null)) {
                    return Err(self.type_err(n, "", &a, t, "version or string"));
                }
                Ty::Version
            }
            _ => unreachable!(),
        };
        // (their values are keys, not texts)
        if t == out && matches!(t, Ty::Ip | Ty::Version) {
            return Ok((x, out));
        }
        if t == Ty::DateNanos && f == Fun::ToLong {
            return Err(unsupported("a [date_nanos] as nanoseconds"));
        }
        let of_date = t == Ty::Datetime && matches!(f, Fun::ToDouble | Fun::ToLong | Fun::ToInteger);
        if !(of_date || t == Ty::UnsignedLong)
            && matches!(f, Fun::ToDouble | Fun::ToLong | Fun::ToInteger | Fun::ToBoolean)
            && !(t.numeric() || matches!(t, Ty::Keyword | Ty::Text | Ty::Boolean | Ty::Null))
        {
            let wanted = match f {
                Fun::ToBoolean => "boolean or numeric or string",
                _ => "boolean or counter_integer or counter_long or date_nanos or datetime or geohash or geohex or geotile or numeric or string",
            };
            return Err(self.type_err(n, "", &a, t, wanted));
        }
        if f == Fun::ToString
            && matches!(
                t,
                Ty::Geohash | Ty::Geotile | Ty::Geohex | Ty::Datetime | Ty::DateNanos | Ty::Ip | Ty::Version
            )
        {
            if t.instant() {
                without_zone("[to_string] of a date")?;
            }
            return Ok((E::Fun(Fun::CellString(t), vec![x], Site::of(n)), out));
        }
        Ok((E::Fun(f, vec![x], Site::of(n)), out))
    }

    fn call(&self, n: &Node, name: &str, args: Vec<(E, Ty, Node)>) -> EsResult<(E, Ty)> {
        let simple = |f| -> Option<Fun> { Some(f) };
        let conv = match name {
            "to_geopoint" => simple(Fun::ToGeopoint),
            "to_geoshape" => simple(Fun::ToGeoshape),
            "to_string" | "to_str" => simple(Fun::ToString),
            "to_geohash" => simple(Fun::ToGeohash),
            "to_geotile" => simple(Fun::ToGeotile),
            "to_geohex" => simple(Fun::ToGeohex),
            "to_double" => simple(Fun::ToDouble),
            "to_long" => simple(Fun::ToLong),
            "to_integer" => simple(Fun::ToInteger),
            "to_boolean" => simple(Fun::ToBoolean),
            "to_datetime" => simple(Fun::ToDatetime),
            "to_ip" => simple(Fun::ToIp),
            "to_version" => simple(Fun::ToVersion),
            _ => None,
        };
        if let Some(f) = conv {
            self.arity(n, &args, 1, 1)?;
            return self.convert(n, f, args);
        }
        match name {
            "st_distance" => {
                self.arity(n, &args, 2, 2)?;
                for (i, (_, t, a)) in args.iter().enumerate() {
                    if !matches!(t, Ty::GeoPoint | Ty::Null) {
                        // after a geo point the second argument is described as Elasticsearch describes it
                        let wanted = if i == 1 && args[0].1 == Ty::GeoPoint {
                            "geo_point or geo_shape"
                        } else {
                            "geo_point or cartesian_point"
                        };
                        return Err(self.type_err(n, if i == 0 { "first " } else { "second " }, a, *t, wanted));
                    }
                }
                Ok((
                    E::Fun(Fun::StDistance, args.into_iter().map(|a| a.0).collect(), Site::of(n)),
                    Ty::Double,
                ))
            }
            "st_intersects" | "st_disjoint" | "st_within" | "st_contains" => {
                self.arity(n, &args, 2, 2)?;
                for (i, (_, t, a)) in args.iter().enumerate() {
                    if !matches!(t, Ty::GeoPoint | Ty::GeoShape | Ty::Null) {
                        return Err(self.type_err(
                            n,
                            if i == 0 { "first " } else { "second " },
                            a,
                            *t,
                            "geo_point, cartesian_point, geo_shape or cartesian_shape",
                        ));
                    }
                }
                let rel = match name {
                    "st_intersects" => Rel::Intersects,
                    "st_disjoint" => Rel::Disjoint,
                    "st_within" => Rel::Within,
                    _ => Rel::Contains,
                };
                Ok((
                    E::Fun(Fun::StRel(rel), args.into_iter().map(|a| a.0).collect(), Site::of(n)),
                    Ty::Boolean,
                ))
            }
            "st_geohash" | "st_geotile" | "st_geohex" => {
                self.arity(n, &args, 2, 3)?;
                let (_, t0, a0) = &args[0];
                if !matches!(t0, Ty::GeoPoint | Ty::Null) {
                    return Err(self.type_err(n, "first ", a0, *t0, "geo_point"));
                }
                let (_, t1, a1) = &args[1];
                if !matches!(t1, Ty::Integer | Ty::Null) {
                    return Err(self.type_err(n, "second ", a1, *t1, "integer"));
                }
                if let Some((_, t2, a2)) = args.get(2) {
                    if !matches!(t2, Ty::GeoShape | Ty::Null) {
                        return Err(self.type_err(n, "third ", a2, *t2, "geo_shape"));
                    }
                }
                let (f, t) = if name == "st_geohash" {
                    (Fun::StGeohash, Ty::Geohash)
                } else if name == "st_geohex" {
                    (Fun::StGeohex, Ty::Geohex)
                } else {
                    (Fun::StGeotile, Ty::Geotile)
                };
                Ok((E::Fun(f, args.into_iter().map(|a| a.0).collect(), Site::of(n)), t))
            }
            "st_envelope" => {
                self.arity(n, &args, 1, 1)?;
                let (_, t, a) = &args[0];
                if !matches!(t, Ty::GeoPoint | Ty::GeoShape | Ty::Null) {
                    return Err(self.type_err(
                        n,
                        "",
                        a,
                        *t,
                        "geo_point, geo_shape, cartesian_point or cartesian_shape",
                    ));
                }
                Ok((
                    E::Fun(Fun::StEnvelope, args.into_iter().map(|a| a.0).collect(), Site::of(n)),
                    Ty::GeoShape,
                ))
            }
            "st_simplify" => {
                self.arity(n, &args, 2, 2)?;
                let (_, t, a) = &args[0];
                if !matches!(t, Ty::GeoPoint | Ty::GeoShape | Ty::Null) {
                    return Err(self.type_err(
                        n,
                        "first ",
                        a,
                        *t,
                        "geo_point, geo_shape, cartesian_point or cartesian_shape",
                    ));
                }
                let (_, t1, a1) = &args[1];
                if !(t1.numeric() || *t1 == Ty::Null) {
                    return Err(self.type_err(n, "second ", a1, *t1, "numeric"));
                }
                let ty = *t;
                Ok((
                    E::Fun(Fun::StSimplify, args.into_iter().map(|a| a.0).collect(), Site::of(n)),
                    ty,
                ))
            }
            "st_x" | "st_y" => {
                self.arity(n, &args, 1, 1)?;
                let (_, t, a) = &args[0];
                if !matches!(t, Ty::GeoPoint | Ty::Null) {
                    return Err(self.type_err(n, "", a, *t, "cartesian_point or geo_point"));
                }
                let f = if name == "st_x" { Fun::StX } else { Fun::StY };
                Ok((
                    E::Fun(f, args.into_iter().map(|a| a.0).collect(), Site::of(n)),
                    Ty::Double,
                ))
            }
            _ => Err(function_error(
                self.src,
                n.at,
                self.text(n).split('(').next().unwrap_or(name),
            )),
        }
    }
}

// ---------------------------------------------------------------- evaluation

/// The value of an expression. Every value of a query is made here, and counted here, whichever step asks for it.
fn eval(e: &E, row: &[V], w: &mut Warnings) -> V {
    match e {
        E::Lit(v) => v.copy(),
        E::Col(i) => row[*i].copy(),
        e => {
            let v = eval_in(e, row, w);
            crate::memgov::made(v.heap(), "esql");
            v
        }
    }
}

fn eval_in(e: &E, row: &[V], w: &mut Warnings) -> V {
    match e {
        E::Lit(_) | E::Col(_) => eval(e, row, w),
        E::IsNull(x, neg) => V::B(eval(x, row, w).is_null() != *neg),
        E::Not(x) => match eval(x, row, w) {
            V::B(b) => V::B(!b),
            _ => V::Null,
        },
        E::And(a, b) => match (eval(a, row, w), eval(b, row, w)) {
            (V::B(false), _) | (_, V::B(false)) => V::B(false),
            (V::B(true), V::B(true)) => V::B(true),
            _ => V::Null,
        },
        E::Or(a, b) => match (eval(a, row, w), eval(b, row, w)) {
            (V::B(true), _) | (_, V::B(true)) => V::B(true),
            (V::B(false), V::B(false)) => V::B(false),
            _ => V::Null,
        },
        E::Neg(x, at) => match eval(x, row, w) {
            V::I(i) => match i.checked_neg() {
                Some(i) => V::I(i),
                None => w.fails(*at, ARITHMETIC, "long overflow"),
            },
            V::D(d) => V::D(-d),
            _ => V::Null,
        },
        E::Arith(op, a, b, t, at) => {
            let (x, y) = (eval(a, row, w), eval(b, row, w));
            if x.is_null() || y.is_null() {
                return V::Null;
            }
            if *t == Ty::Double {
                let (x, y) = (x.f64().unwrap_or(f64::NAN), y.f64().unwrap_or(f64::NAN));
                let r = match *op {
                    "+" => x + y,
                    "-" => x - y,
                    "*" => x * y,
                    "/" => x / y,
                    _ => x % y,
                };
                if r.is_finite() {
                    V::D(r)
                } else if y == 0.0 && matches!(*op, "/" | "%") {
                    w.fails(*at, ARITHMETIC, "/ by zero")
                } else {
                    let r = crate::util_fmt::java_double_string(r);
                    w.fails(*at, ARITHMETIC, &format!("not a finite double number: {r}"))
                }
            } else {
                let (V::I(x), V::I(y)) = (x, y) else { return V::Null };
                if y == 0 && matches!(*op, "/" | "%") {
                    return w.fails(*at, ARITHMETIC, "/ by zero");
                }
                let r = match *op {
                    "+" => x.checked_add(y),
                    "-" => x.checked_sub(y),
                    "*" => x.checked_mul(y),
                    "/" => x.checked_div(y),
                    _ => x.checked_rem(y),
                };
                match r {
                    Some(r)
                        if match t {
                            Ty::Long => true,
                            Ty::UnsignedLong => r >= 0,
                            _ => i32::try_from(r).is_ok(),
                        } =>
                    {
                        V::I(r)
                    }
                    _ => {
                        let what = match t {
                            Ty::Long => "long overflow",
                            Ty::UnsignedLong => "unsigned_long overflow",
                            _ => "integer overflow",
                        };
                        w.fails(*at, ARITHMETIC, what)
                    }
                }
            }
        }
        E::Cmp(op, a, b) => {
            let (x, y) = (eval(a, row, w), eval(b, row, w));
            let ord = match (&x, &y) {
                (V::Null, _) | (_, V::Null) => return V::Null,
                (V::S(p), V::S(q)) => p.cmp(q),
                (V::B(p), V::B(q)) => p.cmp(q),
                (V::I(p), V::I(q)) => p.cmp(q),
                (V::Cell(p), V::Cell(q)) => p.cmp(q),
                (V::P(a1, o1), V::P(a2, o2)) => {
                    let eq = quantized(*a1, *o1) == quantized(*a2, *o2);
                    return V::B((*op == "==") == eq);
                }
                _ => match (x.f64(), y.f64()) {
                    (Some(p), Some(q)) => match p.partial_cmp(&q) {
                        Some(o) => o,
                        None => return V::Null,
                    },
                    _ => return V::Null,
                },
            };
            use std::cmp::Ordering::*;
            V::B(match *op {
                "==" => ord == Equal,
                "!=" => ord != Equal,
                "<" => ord == Less,
                "<=" => ord != Greater,
                ">" => ord == Greater,
                _ => ord != Less,
            })
        }
        E::Fun(f, args, at) => {
            let vals: Vec<V> = args.iter().map(|a| eval(a, row, w)).collect();
            w.at = *at;
            call(*f, &vals, w)
        }
    }
}

fn call(f: Fun, a: &[V], w: &mut Warnings) -> V {
    if a.first().is_some_and(V::is_null) && !matches!(f, Fun::StGeohash | Fun::StGeotile | Fun::StGeohex) {
        return V::Null;
    }
    match f {
        Fun::ToGeopoint => match &a[0] {
            V::P(..) => a[0].clone(),
            V::S(s) => match parse_wkt(s) {
                Some(Shape::Point(lat, lon)) => V::P(lat, lon),
                _ => {
                    w.add("Failed to parse WKT: ", s, "");
                    V::Null
                }
            },
            _ => V::Null,
        },
        Fun::ToGeoshape => match &a[0] {
            V::Shape(_) => a[0].clone(),
            V::P(lat, lon) => V::Shape(Box::new(Shape::Point(*lat, *lon))),
            V::S(s) => match parse_wkt(s) {
                Some(sh) => V::Shape(Box::new(sh)),
                None => {
                    w.add("Failed to parse WKT: ", s, "");
                    V::Null
                }
            },
            _ => V::Null,
        },
        Fun::ToDatetime => match &a[0] {
            V::S(s) => match instant_of(s) {
                Ok(ms) => V::I(ms),
                Err(why) => {
                    w.add("", &why, "");
                    V::Null
                }
            },
            V::D(d) => V::I(*d as i64),
            v => v.clone(),
        },
        Fun::ToIp => match &a[0] {
            V::S(s) => match ip_of(s) {
                Ok(k) => V::S(k),
                Err(why) => {
                    w.add("", &why, "");
                    V::Null
                }
            },
            _ => V::Null,
        },
        Fun::ToVersion => match &a[0] {
            V::S(s) => V::S(crate::version::key(s)),
            _ => V::Null,
        },
        Fun::ToString => V::S(match &a[0] {
            V::S(s) => s.clone(),
            V::B(b) => b.to_string(),
            V::I(i) => i.to_string(),
            V::D(d) => jd(*d),
            V::P(lat, lon) => format!("POINT ({} {})", jd(*lon), jd(*lat)),
            V::Shape(s) => s.wkt(),
            V::Cell(c) => format!("{c}"),
            V::Null => return V::Null,
        }),
        Fun::ToGeohash => match &a[0] {
            V::S(s) => match crate::geo::geohash_parse(s) {
                Ok((cell, len)) => V::Cell(cell << 4 | len as u64),
                Err(e) => {
                    w.add("", &e.to_string(), "");
                    V::Null
                }
            },
            V::I(i) => V::Cell(*i as u64),
            v => v.clone(),
        },
        Fun::ToGeotile => match &a[0] {
            V::S(s) => match crate::geo::GridCell::tile(s) {
                Ok(crate::geo::GridCell::Tile(z, x, y))
                    if (0..=29).contains(&z) && x >= 0 && y >= 0 && x < 1 << z && y < 1 << z =>
                {
                    V::Cell((z as u64) << 58 | (x as u64) << 29 | y as u64)
                }
                _ => {
                    w.add(
                        "Invalid geotile_grid hash string of ",
                        s,
                        ". Must be three integers in a form \"zoom/x/y\".",
                    );
                    V::Null
                }
            },
            V::I(i) => V::Cell(*i as u64),
            v => v.clone(),
        },
        Fun::ToGeohex => match &a[0] {
            V::S(s) => match u64::from_str_radix(s, 16)
                .ok()
                .and_then(|v| h3o::CellIndex::try_from(v).ok())
            {
                Some(c) => V::Cell(u64::from(c)),
                None => {
                    w.add("Invalid h3 address: ", s, "");
                    V::Null
                }
            },
            V::I(i) => V::Cell(*i as u64),
            v => v.clone(),
        },
        Fun::ToDouble => match &a[0] {
            V::I(i) => V::D(*i as f64),
            V::D(d) => V::D(*d),
            V::B(b) => V::D(if *b { 1.0 } else { 0.0 }),
            V::S(s) => match s.trim().parse() {
                Ok(d) => V::D(d),
                Err(_) => {
                    w.of(INVALID, "Cannot parse number [", s, "]");
                    V::Null
                }
            },
            _ => V::Null,
        },
        Fun::ToLong | Fun::ToInteger => {
            let long = f == Fun::ToLong;
            let within = |d: f64| match long {
                // (2^63 itself is out of it)
                true => (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&d),
                false => (i32::MIN as f64..=i32::MAX as f64).contains(&d),
            };
            let number = |d: f64| {
                let r = java_round(d);
                (within(d) && within(r)).then_some(r as i64)
            };
            let v = match &a[0] {
                V::I(i) => Some(*i),
                V::D(d) => number(*d),
                V::B(b) => Some(*b as i64),
                V::S(s) => match s.trim().parse::<i64>() {
                    Ok(i) => Some(i),
                    Err(_) => s.trim().parse::<f64>().ok().and_then(number),
                },
                _ => return V::Null,
            };
            match v {
                Some(i) if long || i32::try_from(i).is_ok() => V::I(i),
                _ => {
                    let given = match &a[0] {
                        V::S(s) => {
                            w.of(INVALID, "Cannot parse number [", s, "]");
                            return V::Null;
                        }
                        V::D(d) => crate::util_fmt::java_double_string(*d),
                        V::I(i) => i.to_string(),
                        _ => String::new(),
                    };
                    let of = if long { "long" } else { "integer" };
                    w.of(INVALID, "[", &given, &format!("] out of [{of}] range"));
                    V::Null
                }
            }
        }
        Fun::ToBoolean => match &a[0] {
            V::B(b) => V::B(*b),
            V::I(i) => V::B(*i != 0),
            V::D(d) => V::B(*d != 0.0),
            V::S(s) => V::B(s.eq_ignore_ascii_case("true")),
            _ => V::Null,
        },
        Fun::StDistance => match (&a[0], &a[1]) {
            (V::P(la1, lo1), V::P(la2, lo2)) => {
                let (p, q) = (quantized(*la1, *lo1), quantized(*la2, *lo2));
                V::D(crate::sloppy::haversin_meters(p.0, p.1, q.0, q.1))
            }
            _ => V::Null,
        },
        Fun::StRel(rel) => match (&a[0], &a[1]) {
            (V::Null, _) | (_, V::Null) => V::Null,
            (x, y) => match relate(rel, x, y) {
                Some(b) => V::B(b),
                None => V::Null,
            },
        },
        Fun::StGeohash | Fun::StGeotile | Fun::StGeohex => {
            let (V::P(lat, lon), V::I(p)) = (&a[0], &a[1]) else {
                return V::Null;
            };
            let p = *p;
            let (cell, ty) = if f == Fun::StGeohex {
                if !(0..=15).contains(&p) {
                    w.add(
                        "Invalid geohex_grid precision of ",
                        &p.to_string(),
                        ". Must be between 0 and 15.",
                    );
                    return V::Null;
                }
                let (Ok(res), Ok(ll)) = (h3o::Resolution::try_from(p as u8), h3o::LatLng::new(*lat, *lon)) else {
                    return V::Null;
                };
                (u64::from(ll.to_cell(res)), Ty::Geohex)
            } else if f == Fun::StGeohash {
                if !(1..=12).contains(&p) {
                    w.add(
                        "Invalid geohash_grid precision of ",
                        &p.to_string(),
                        ". Must be between 1 and 12.",
                    );
                    return V::Null;
                }
                (geohash_value(*lat, *lon, p as u32), Ty::Geohash)
            } else {
                if !(0..=29).contains(&p) {
                    w.add(
                        "Invalid geotile_grid precision of ",
                        &p.to_string(),
                        ". Must be between 0 and 29.",
                    );
                    return V::Null;
                }
                (geotile_value(*lat, *lon, p as u32), Ty::Geotile)
            };
            if let Some(b) = a.get(2) {
                let V::Shape(s) = b else { return V::Null };
                let cell_box = if ty == Ty::Geohex {
                    let Ok(c) = h3o::CellIndex::try_from(cell) else {
                        return V::Null;
                    };
                    let mut ring: Vec<(f64, f64)> = c.boundary().iter().map(|p| (p.lng(), p.lat())).collect();
                    ring.push(ring[0]);
                    vec![vec![ring]]
                } else {
                    let (minlat, maxlat, minlon, maxlon) = cell_rect(ty, cell).unwrap_or_default();
                    vec![vec![vec![
                        (minlon, maxlat),
                        (maxlon, maxlat),
                        (maxlon, minlat),
                        (minlon, minlat),
                        (minlon, maxlat),
                    ]]]
                };
                let r = s.rings();
                let qb = crate::geo::bbox(&r);
                if !crate::geo::shapes_intersect(&cell_box, &r, qb) {
                    return V::Null;
                }
            }
            V::Cell(cell)
        }
        Fun::CellString(ty) => match &a[0] {
            V::Cell(c) => V::S(cell_text(ty, *c)),
            v => written(ty).map_or(V::Null, |f| V::S(f(v))),
        },
        Fun::StEnvelope => match &a[0] {
            V::P(lat, lon) => V::Shape(Box::new(Shape::BBox(*lon, *lon, *lat, *lat))),
            V::Shape(s) => {
                let (miny, maxy, minx, maxx) = crate::geo::bbox(&s.rings());
                V::Shape(Box::new(Shape::BBox(minx, maxx, maxy, miny)))
            }
            _ => V::Null,
        },
        Fun::StSimplify => match (&a[0], a[1].f64()) {
            (V::P(..), Some(_)) => a[0].clone(),
            (V::Shape(s), Some(tol)) => match &**s {
                Shape::Polys(polys) => {
                    let lines = is_lines(polys);
                    let out: Vec<Rings> = polys
                        .iter()
                        .filter_map(|p| {
                            let rings: Rings = p.iter().map(|r| douglas_peucker(r, tol)).collect();
                            // a polygon whose outer ring collapses is dropped
                            let keep = if lines {
                                rings.first().is_some_and(|r| r.len() >= 2)
                            } else {
                                rings.first().is_some_and(|r| r.len() >= 4)
                            };
                            keep.then(|| {
                                if lines {
                                    rings
                                } else {
                                    rings.into_iter().filter(|r| r.len() >= 4).collect()
                                }
                            })
                        })
                        .collect();
                    if out.is_empty() {
                        V::Null
                    } else {
                        V::Shape(Box::new(Shape::Polys(out)))
                    }
                }
                other => V::Shape(Box::new(other.clone())),
            },
            _ => V::Null,
        },
        Fun::StX => match &a[0] {
            V::P(lat, lon) => V::D(quantized(*lat, *lon).1),
            _ => V::Null,
        },
        Fun::StY => match &a[0] {
            V::P(lat, lon) => V::D(quantized(*lat, *lon).0),
            _ => V::Null,
        },
    }
}

/// Douglas–Peucker simplification of a line or a ring, its ends kept.
fn douglas_peucker(pts: &[(f64, f64)], tol: f64) -> Vec<(f64, f64)> {
    if pts.len() < 3 {
        return pts.to_vec();
    }
    let mut keep = vec![false; pts.len()];
    keep[0] = true;
    keep[pts.len() - 1] = true;
    let mut stack = vec![(0, pts.len() - 1)];
    while let Some((i, j)) = stack.pop() {
        crate::util::paced(j - i);
        let ((x0, y0), (x1, y1)) = (pts[i], pts[j]);
        let (dx, dy) = (x1 - x0, y1 - y0);
        let len2 = dx * dx + dy * dy;
        let mut best = (0.0, i);
        for (k, &(x, y)) in pts.iter().enumerate().take(j).skip(i + 1) {
            let d = if len2 == 0.0 {
                ((x - x0).powi(2) + (y - y0).powi(2)).sqrt()
            } else {
                let t = (((x - x0) * dx + (y - y0) * dy) / len2).clamp(0.0, 1.0);
                ((x - x0 - t * dx).powi(2) + (y - y0 - t * dy).powi(2)).sqrt()
            };
            if d > best.0 {
                best = (d, k);
            }
        }
        if best.0 > tol {
            keep[best.1] = true;
            stack.push((i, best.1));
            stack.push((best.1, j));
        }
    }
    pts.iter().zip(keep).filter(|(_, k)| *k).map(|(p, _)| *p).collect()
}

/// A spatial relation between two geometries, as the `geo_shape` query evaluates it for points.
fn relate(rel: Rel, a: &V, b: &V) -> Option<bool> {
    let shape_of = |v: &V| -> Option<Shape> {
        match v {
            V::P(lat, lon) => Some(Shape::Point(*lat, *lon)),
            V::Shape(s) => Some((**s).clone()),
            _ => None,
        }
    };
    let (sa, sb) = (shape_of(a)?, shape_of(b)?);
    let point_in = |lat: f64, lon: f64, s: &Shape| -> bool {
        match s {
            Shape::Point(la, lo) => quantized(lat, lon) == quantized(*la, *lo),
            Shape::BBox(minx, maxx, maxy, miny) => crate::geo::point_in_box(lat, lon, *maxy, *minx, *miny, *maxx),
            Shape::Polys(r) => {
                let (a, b, c, d) = crate::geo::bbox(r);
                lat >= a && lat <= b && lon >= c && lon <= d && crate::geo::point_in_shape(lat, lon, r)
            }
        }
    };
    let intersects = |x: &Shape, y: &Shape| -> bool {
        match (x, y) {
            (Shape::Point(lat, lon), s) | (s, Shape::Point(lat, lon)) => point_in(*lat, *lon, s),
            _ => {
                let (rx, ry) = (x.rings(), y.rings());
                crate::geo::shapes_intersect(&rx, &ry, crate::geo::bbox(&ry))
            }
        }
    };
    Some(match rel {
        Rel::Intersects => intersects(&sa, &sb),
        Rel::Disjoint => !intersects(&sa, &sb),
        Rel::Within => match (&sa, &sb) {
            (Shape::Point(lat, lon), s) => point_in(*lat, *lon, s),
            (x, Shape::Point(..)) => {
                // a shape lies within a point only if it is that point
                let r = x.rings();
                r.iter()
                    .flatten()
                    .flatten()
                    .all(|&(lo, la)| intersects(&Shape::Point(la, lo), &sb))
            }
            (x, y) => crate::geo::shape_within(&x.rings(), &y.rings(), true),
        },
        Rel::Contains => match (&sa, &sb) {
            (s, Shape::Point(lat, lon)) => point_in(*lat, *lon, s),
            (Shape::Point(..), y) => {
                let r = y.rings();
                r.iter()
                    .flatten()
                    .flatten()
                    .all(|&(lo, la)| intersects(&sa, &Shape::Point(la, lo)))
            }
            (x, y) => crate::geo::shape_within(&y.rings(), &x.rings(), false),
        },
    })
}

// ---------------------------------------------------------------- pushdown

/// Constant folding: a function or operator whose arguments are all literals is evaluated once, and `w` told why it failed
/// if it did: it is null then, and no row evaluates it again.
fn fold(e: E, w: &mut Warnings) -> E {
    let lit = |e: &E| matches!(e, E::Lit(_));
    match e {
        E::Fun(f, args, at) => {
            let args: Vec<E> = args.into_iter().map(|a| fold(a, w)).collect();
            let all = args.iter().all(lit);
            let e = E::Fun(f, args, at);
            if all {
                E::Lit(eval(&e, &[], w))
            } else {
                e
            }
        }
        E::Cmp(op, a, b) => match (fold(*a, w), fold(*b, w)) {
            // (whatever the other side is)
            (E::Lit(V::Null), _) | (_, E::Lit(V::Null)) => E::Lit(V::Null),
            (a, b) => E::Cmp(op, Box::new(a), Box::new(b)),
        },
        E::And(a, b) => E::And(Box::new(fold(*a, w)), Box::new(fold(*b, w))),
        E::Or(a, b) => E::Or(Box::new(fold(*a, w)), Box::new(fold(*b, w))),
        E::Not(a) => E::Not(Box::new(fold(*a, w))),
        E::Neg(a, at) => {
            let e = E::Neg(Box::new(fold(*a, w)), at);
            match &e {
                E::Neg(a, _) if lit(a) => E::Lit(eval(&e, &[], w)),
                _ => e,
            }
        }
        E::Arith(op, a, b, t, at) => {
            let e = E::Arith(op, Box::new(fold(*a, w)), Box::new(fold(*b, w)), t, at);
            match &e {
                E::Arith(_, a, b, ..) if lit(a) && lit(b) => E::Lit(eval(&e, &[], w)),
                _ => e,
            }
        }
        E::IsNull(a, n) => E::IsNull(Box::new(fold(*a, w)), n),
        other => other,
    }
}

/// Where a column comes from while the plan is still row-for-row over the index: a field of the index, or
/// an expression of earlier columns.
#[derive(Clone)]
enum Origin {
    Field(String),
    Expr(E),
}

/// The most nodes of an expression whose columns were replaced by what they are made of: columns that use one another
/// (`EVAL b = a + a, c = b + b, ...`) double it each time.
const MAX_INLINED: usize = 4_000;

/// The columns the plan has had so far: they keep their places here when `KEEP`, `DROP` and `EVAL` move them.
#[derive(Default)]
struct Origins {
    /// what each of them is made of, in terms of these places
    all: Vec<Origin>,
    /// the places of the columns there are now
    now: Vec<usize>,
}

impl Origins {
    /// An expression over the columns of now, over the places here.
    fn placed(&self, e: &E) -> E {
        let one = |x: &E| Box::new(self.placed(x));
        crate::memgov::made(std::mem::size_of::<E>() + 16, "esql");
        match e {
            E::Lit(v) => E::Lit(v.copy()),
            E::Col(i) => E::Col(self.now[*i]),
            E::Fun(f, a, at) => E::Fun(*f, a.iter().map(|x| self.placed(x)).collect(), *at),
            E::Cmp(op, a, b) => E::Cmp(op, one(a), one(b)),
            E::And(a, b) => E::And(one(a), one(b)),
            E::Or(a, b) => E::Or(one(a), one(b)),
            E::Not(a) => E::Not(one(a)),
            E::Neg(a, at) => E::Neg(one(a), *at),
            E::Arith(op, a, b, t, at) => E::Arith(op, one(a), one(b), *t, *at),
            E::IsNull(a, n) => E::IsNull(one(a), *n),
        }
    }
    fn add(&mut self, e: &E) {
        let e = self.placed(e);
        self.now.push(self.all.len());
        self.all.push(Origin::Expr(e));
    }
    fn keep(&mut self, keep: &[usize]) {
        self.now = keep.iter().map(|&i| self.now[i]).collect();
    }
}

/// Replaces columns defined by `EVAL` with their expressions, so that a condition on them can be pushed. `None`: the
/// result would be too large.
fn inline(e: &E, origins: &Origins) -> Option<E> {
    inline_in(
        &origins.placed(e),
        &origins.all,
        &|i| Some(E::Col(i)),
        &Cell::new(MAX_INLINED),
    )
}

/// `field`: what the column of a field becomes.
fn inline_in(e: &E, origins: &[Origin], field: &dyn Fn(usize) -> Option<E>, left: &Cell<usize>) -> Option<E> {
    left.set(left.get().checked_sub(1)?);
    // (the limit is that of one expression, a plan keeps any number of them)
    let own = if let E::Lit(v) = e { v.heap() } else { 0 };
    crate::memgov::made(std::mem::size_of::<E>() + 16 + own, "esql");
    let all = |a: &[E]| {
        a.iter()
            .map(|x| inline_in(x, origins, field, left))
            .collect::<Option<Vec<E>>>()
    };
    let one = |a: &E| inline_in(a, origins, field, left).map(Box::new);
    Some(match e {
        E::Col(i) => match &origins[*i] {
            Origin::Expr(x) => inline_in(x, origins, field, left)?,
            Origin::Field(_) => field(*i)?,
        },
        E::Fun(f, a, at) => E::Fun(*f, all(a)?, *at),
        E::Cmp(op, a, b) => E::Cmp(op, one(a)?, one(b)?),
        E::And(a, b) => E::And(one(a)?, one(b)?),
        E::Or(a, b) => E::Or(one(a)?, one(b)?),
        E::Not(a) => E::Not(one(a)?),
        E::Neg(a, at) => E::Neg(one(a)?, *at),
        E::Arith(op, a, b, t, at) => E::Arith(op, one(a)?, one(b)?, *t, *at),
        E::IsNull(a, n) => E::IsNull(one(a)?, *n),
        E::Lit(v) => E::Lit(v.clone()),
    })
}

/// [`inline`] for the native executor: also columns that are fields become the field's position among the
/// source's fields (`src`), so that the expression evaluates on a row as the source produces it. `None` also when a
/// column is a field the source does not read.
fn inline_src(e: &E, origins: &Origins, src: &[(String, Ty)]) -> Option<E> {
    let field = |i: usize| match &origins.all[i] {
        Origin::Field(f) => src.iter().position(|(n, _)| n == f).map(E::Col),
        Origin::Expr(_) => None,
    };
    inline_in(&origins.placed(e), &origins.all, &field, &Cell::new(MAX_INLINED))
}

fn conjuncts(e: E, out: &mut Vec<E>) {
    match e {
        E::And(a, b) => {
            conjuncts(*a, out);
            conjuncts(*b, out);
        }
        other => out.push(other),
    }
}

/// A search filter that matches at least every document for which `e` is true; `None` if there is none.
fn push(e: &E, origins: &[Origin]) -> Option<J> {
    let field = |e: &E| -> Option<String> {
        match e {
            E::Col(i) => match &origins[*i] {
                Origin::Field(f) => Some(f.clone()),
                Origin::Expr(_) => None,
            },
            _ => None,
        }
    };
    match e {
        E::Fun(Fun::StRel(rel), a, _) => {
            let (f, shape) = match (&a[0], &a[1]) {
                (x, E::Lit(v)) if field(x).is_some() => (field(x)?, v.clone()),
                (E::Lit(v), y) if field(y).is_some() && matches!(rel, Rel::Intersects | Rel::Disjoint) => {
                    (field(y)?, v.clone())
                }
                _ => return None,
            };
            let s = match shape {
                V::Shape(s) => *s,
                V::P(lat, lon) => Shape::Point(lat, lon),
                // a null shape: the relation is null, no row matches
                V::Null => return Some(json!({"match_none": {}})),
                _ => return None,
            };
            if *rel == Rel::Contains {
                // a point contains a shape only when every vertex of the shape is that point
                return native::never_contained(&s).then(|| json!({"match_none": {}}));
            }
            let q = json!({"geo_shape": {f.clone(): {"shape": s.geojson(), "relation": "intersects"}}});
            match rel {
                Rel::Intersects | Rel::Within => Some(q),
                Rel::Disjoint => Some(json!({"bool": {"filter": [{"exists": {"field": f}}], "must_not": [q]}})),
                Rel::Contains => None,
            }
        }
        E::Cmp(op, l, r) => {
            // ST_DISTANCE(field, point) <op> number, either way round
            let (d, num, op) = match (&**l, &**r) {
                (E::Fun(Fun::StDistance, a, _), E::Lit(v)) => (a, v.f64()?, *op),
                (E::Lit(v), E::Fun(Fun::StDistance, a, _)) => (
                    a,
                    v.f64()?,
                    match *op {
                        "<" => ">",
                        "<=" => ">=",
                        ">" => "<",
                        ">=" => "<=",
                        o => o,
                    },
                ),
                (E::Fun(g @ (Fun::StGeohash | Fun::StGeotile), a, _), E::Lit(V::Cell(c)))
                | (E::Lit(V::Cell(c)), E::Fun(g @ (Fun::StGeohash | Fun::StGeotile), a, _))
                    if *op == "==" && a.len() == 2 =>
                {
                    let f = field(&a[0])?;
                    let E::Lit(V::I(p)) = a[1] else { return None };
                    return Some(if *g == Fun::StGeohash {
                        if (c & 15) as i64 != p {
                            json!({"match_none": {}})
                        } else {
                            json!({"geo_grid": {f: {"geohash": cell_text(Ty::Geohash, *c)}}})
                        }
                    } else if (c >> 58) as i64 != p {
                        json!({"match_none": {}})
                    } else {
                        json!({"geo_grid": {f: {"geotile": cell_text(Ty::Geotile, *c)}}})
                    });
                }
                _ => return None,
            };
            let (f, (lat, lon)) = match (&d[0], &d[1]) {
                (x, E::Lit(V::P(la, lo))) if field(x).is_some() => (field(x)?, (*la, *lo)),
                (E::Lit(V::P(la, lo)), y) if field(y).is_some() => (field(y)?, (*la, *lo)),
                _ => return None,
            };
            // the search's distance is not computed exactly as ES|QL computes it: widen the bound by a margin
            // and let the rows decide
            let margin = num.abs() * 1e-6 + 1.0;
            let within =
                |m: f64| json!({"geo_distance": {"distance": format!("{m}m"), f.clone(): {"lat": lat, "lon": lon}}});
            match op {
                "<" | "<=" | "==" => Some(if num < 0.0 {
                    json!({"match_none": {}})
                } else {
                    within(num + margin)
                }),
                ">" | ">=" => {
                    let inner = num - margin;
                    Some(if inner > 0.0 {
                        json!({"bool": {"filter": [{"exists": {"field": f}}], "must_not": [within(inner)]}})
                    } else {
                        json!({"exists": {"field": f}})
                    })
                }
                _ => None,
            }
        }
        E::IsNull(x, true) => field(x).map(|f| json!({"exists": {"field": f}})),
        E::Lit(V::B(false)) | E::Lit(V::Null) => Some(json!({"match_none": {}})),
        _ => None,
    }
}

// ---------------------------------------------------------------- plan and execution

#[derive(Clone)]
enum AggKind {
    Count,
    CountStar,
    Min,
    Max,
    Sum,
    Avg,
    Centroid,
    Extent,
}

#[derive(Clone)]
struct Agg {
    kind: AggKind,
    arg: Option<E>,
    ty: Ty,
}

#[derive(Clone, Default)]
struct AggState {
    n: i64,
    sum: f64,
    comp: f64,
    isum: i128,
    best: Option<V>,
    x: (f64, f64),
    y: (f64, f64),
    /// `ST_CENTROID_AGG` over shapes: the dimension summed and the sum of the weights
    dim: Option<u8>,
    weight: f64,
    /// `ST_EXTENT_AGG`: min x, max x, min y, max y
    ext: Option<(f64, f64, f64, f64)>,
}

fn kahan(s: &mut (f64, f64), v: f64) {
    // Elasticsearch's CompensatedSum
    if !v.is_finite() {
        s.0 += v;
        return;
    }
    let corrected = v - s.1;
    let t = s.0 + corrected;
    s.1 = (t - s.0) - corrected;
    s.0 = t;
}

impl Agg {
    fn add(&self, st: &mut AggState, row: &[V], w: &mut Warnings) {
        let v = match &self.arg {
            Some(e) => eval(e, row, w),
            None => V::B(true),
        };
        if v.is_null() {
            return;
        }
        match self.kind {
            AggKind::Count | AggKind::CountStar => st.n += 1,
            AggKind::Sum | AggKind::Avg => {
                st.n += 1;
                match v {
                    V::I(i) if self.ty != Ty::Double && matches!(self.kind, AggKind::Sum) => st.isum += i as i128,
                    _ => {
                        let mut s = (st.sum, st.comp);
                        kahan(&mut s, v.f64().unwrap_or(0.0));
                        st.sum = s.0;
                        st.comp = s.1;
                    }
                }
            }
            AggKind::Min | AggKind::Max => {
                let better = match (&st.best, &v) {
                    (None, _) => true,
                    (Some(b), _) => {
                        let o = cmp_v(&v, b);
                        if matches!(self.kind, AggKind::Min) {
                            o == std::cmp::Ordering::Less
                        } else {
                            o == std::cmp::Ordering::Greater
                        }
                    }
                };
                if better {
                    st.best = Some(v);
                }
            }
            AggKind::Centroid => match v {
                V::P(lat, lon) => {
                    let (qlat, qlon) = quantized(lat, lon);
                    kahan(&mut st.x, qlon);
                    kahan(&mut st.y, qlat);
                    st.n += 1;
                    st.weight += 1.0;
                }
                V::Shape(s) => {
                    if let Some((dim, wt, lat, lon)) = crate::geo::shape_centroid(&s.rings()) {
                        if st.dim.is_none_or(|d| dim > d) {
                            (st.x, st.y, st.weight, st.dim) = ((0.0, 0.0), (0.0, 0.0), 0.0, Some(dim));
                        }
                        if st.dim == Some(dim) {
                            kahan(&mut st.x, lon);
                            kahan(&mut st.y, lat);
                            st.weight += wt;
                        }
                        st.n += 1;
                    }
                }
                _ => {}
            },
            AggKind::Extent => {
                let (miny, maxy, minx, maxx) = match &v {
                    V::P(lat, lon) => (*lat, *lat, *lon, *lon),
                    V::Shape(s) => crate::geo::bbox(&s.rings()),
                    _ => return,
                };
                st.ext = Some(match st.ext {
                    None => (minx, maxx, miny, maxy),
                    Some((a, b, c, d)) => (a.min(minx), b.max(maxx), c.min(miny), d.max(maxy)),
                });
            }
        }
    }
    fn result(&self, st: &AggState) -> V {
        match self.kind {
            AggKind::Count | AggKind::CountStar => V::I(st.n),
            AggKind::Sum => {
                if st.n == 0 {
                    V::Null
                } else if self.ty == Ty::Double {
                    V::D(st.sum)
                } else {
                    i64::try_from(st.isum).map(V::I).unwrap_or(V::Null)
                }
            }
            AggKind::Avg => {
                if st.n == 0 {
                    V::Null
                } else {
                    V::D((st.sum + st.isum as f64) / st.n as f64)
                }
            }
            AggKind::Min | AggKind::Max => st.best.clone().unwrap_or(V::Null),
            AggKind::Centroid => {
                if st.n == 0 || st.weight == 0.0 {
                    V::Null
                } else {
                    V::P(st.y.0 / st.weight, st.x.0 / st.weight)
                }
            }
            AggKind::Extent => match st.ext {
                Some((minx, maxx, miny, maxy)) => V::Shape(Box::new(Shape::BBox(minx, maxx, maxy, miny))),
                None => V::Null,
            },
        }
    }
}

fn cmp_v(a: &V, b: &V) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (a, b) {
        (V::Null, V::Null) => Equal,
        (V::S(x), V::S(y)) => x.cmp(y),
        (V::B(x), V::B(y)) => x.cmp(y),
        (V::I(x), V::I(y)) => x.cmp(y),
        (V::Cell(x), V::Cell(y)) => x.cmp(y),
        (V::P(a1, o1), V::P(a2, o2)) => {
            let (p, q) = (quantized(*a1, *o1), quantized(*a2, *o2));
            (p.1, p.0).partial_cmp(&(q.1, q.0)).unwrap_or(Equal)
        }
        _ => match (a.f64(), b.f64()) {
            (Some(x), Some(y)) => x.total_cmp(&y),
            _ => Equal,
        },
    }
}

/// A key a value can be grouped by.
fn group_key(v: &V) -> String {
    match v {
        V::Null => "\u{0}".into(),
        V::B(b) => format!("b{b}"),
        V::I(i) => format!("i{i}"),
        V::D(d) => format!("d{}", d.to_bits()),
        V::S(s) => format!("s{s}"),
        V::P(lat, lon) => {
            let q = quantized(*lat, *lon);
            format!("p{}:{}", q.0.to_bits(), q.1.to_bits())
        }
        V::Shape(s) => format!("g{}", s.wkt()),
        V::Cell(c) => format!("c{c}"),
    }
}

/// The key of a group: of all its values, which have no limit in number or length. (Kept twice, by the map and as the
/// order of the groups, and it grows by being copied.)
fn group_keys(values: &[V]) -> String {
    let bytes: usize = values.iter().map(V::heap).sum();
    crate::memgov::made(4 * bytes, "esql");
    let mut out = String::with_capacity(bytes);
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push('\u{1}');
        }
        match v {
            V::S(s) => {
                // (with its length: a text may hold the separator)
                out.push_str(&format!("s{}:", s.len()));
                out.push_str(s);
            }
            v => out.push_str(&group_key(v)),
        }
    }
    out
}

enum Step {
    Eval(Vec<E>),
    Where(E),
    /// the columns kept, by position
    Project(Vec<usize>),
    Stats(Vec<Agg>, Vec<E>),
    Sort(Vec<(E, bool, bool)>),
    Limit(usize),
    LimitBy(usize, Vec<E>),
}

struct Plan {
    /// the index to read and the fields to load, or none for `ROW`
    source: Option<(String, Vec<(String, Ty)>)>,
    row: Vec<V>,
    /// what failed in the making of the row
    warned: Warnings,
    filter: Vec<J>,
    steps: Vec<Step>,
    cols: Vec<Col>,
    /// the steps up to the first blocking one, as the native executor reads them
    native: native::Steps,
    /// the fields of the source without values
    missing: Missing,
}

impl Plan {
    /// Which columns of the source anything of the plan looks at.
    fn used(&self) -> Vec<bool> {
        fn mark(e: &E, used: &mut [bool]) {
            match e {
                E::Lit(_) => {}
                E::Col(i) => used[*i] = true,
                E::Fun(_, a, _) => a.iter().for_each(|x| mark(x, used)),
                E::Cmp(_, a, b) | E::And(a, b) | E::Or(a, b) | E::Arith(_, a, b, ..) => {
                    mark(a, used);
                    mark(b, used);
                }
                E::Not(a) | E::Neg(a, _) | E::IsNull(a, _) => mark(a, used),
            }
        }
        // the columns that go into each step
        let mut width = self.source.as_ref().map_or(self.row.len(), |(_, fields)| fields.len());
        let mut widths = Vec::with_capacity(self.steps.len());
        for step in &self.steps {
            widths.push(width);
            width = match step {
                Step::Eval(es) => width + es.len(),
                Step::Project(keep) => keep.len(),
                Step::Stats(aggs, groups) => aggs.len() + groups.len(),
                _ => width,
            };
        }
        // from the last step to the first: what comes out of a step tells what has to go into it
        let mut used = vec![true; width];
        for (step, width) in self.steps.iter().zip(widths).rev() {
            match step {
                Step::Project(keep) => {
                    let mut before = vec![false; width];
                    for (from, u) in keep.iter().zip(&used) {
                        before[*from] |= *u;
                    }
                    used = before;
                }
                Step::Eval(es) => {
                    let made = used.split_off(width);
                    for (e, _) in es.iter().zip(made).filter(|(_, u)| *u) {
                        mark(e, &mut used);
                    }
                }
                Step::Where(e) => mark(e, &mut used),
                Step::Limit(_) => {}
                Step::LimitBy(_, keys) => keys.iter().for_each(|k| mark(k, &mut used)),
                Step::Sort(keys) => keys.iter().for_each(|k| mark(&k.0, &mut used)),
                Step::Stats(aggs, groups) => {
                    used = vec![false; width];
                    groups.iter().for_each(|g| mark(g, &mut used));
                    aggs.iter()
                        .filter_map(|a| a.arg.as_ref())
                        .for_each(|a| mark(a, &mut used));
                }
            }
        }
        used
    }
}

fn field_cols(srv: &Server, names: &[String]) -> EsResult<(String, Vec<Col>, Missing)> {
    let expr = names.join(",");
    let named = match crate::scope::narrow(srv, "POST", "_query", Some(&expr)) {
        // (nothing but names the caller may not read: they do not exist for it)
        Err(e) if e.status == 403 && names.iter().all(|n| crate::scope::denies(srv, n)) => {
            return Err(EsError::new(
                400,
                "verification_exception",
                format!("Unknown index [{expr}]"),
            ));
        }
        n => n?,
    };
    let expr = named.map_or_else(String::new, |n| n.into_owned());
    if crate::scope::is_limited() && crate::scope::is_nothing(&expr) {
        let none = Col {
            name: "<no-fields>".into(),
            ty: Ty::Null,
        };
        return Ok((expr, vec![none], Missing::new()));
    }
    let indices = srv.cat().resolve(&expr, true).map_err(|e| {
        if e.typ == "index_not_found_exception" {
            EsError::new(400, "verification_exception", format!("Unknown index [{expr}]"))
        } else {
            e
        }
    })?;
    if indices.is_empty() {
        return Err(EsError::new(
            400,
            "verification_exception",
            format!("Unknown index [{expr}]"),
        ));
    }
    // name → its types and the indices that have it so
    let mut types: crate::btree::BTreeMap<String, Vec<(Ty, String, Vec<&str>)>> = Default::default();
    for i in indices.iter() {
        let m = i.mapping();
        let below = |path: &str, mut objects: Box<dyn Iterator<Item = &String> + '_>| {
            objects.any(|o| path.strip_prefix(o.as_str()).is_some_and(|r| r.starts_with('.')))
        };
        let mut had = |path: &str, ty: Ty, name: &str| {
            if below(path, Box::new(m.nested.keys())) || below(path, Box::new(m.flattened.iter())) {
                return;
            }
            let of = types.entry(path.to_string()).or_default();
            // (types that are read as one are one, but for those without values)
            match of
                .iter_mut()
                .find(|(t, n, _)| *t == ty && (ty != Ty::Unsupported || n == name))
            {
                Some((_, _, names)) => names.push(&i.name),
                None => of.push((ty, name.to_string(), vec![&i.name])),
            }
        };
        for (path, f) in m.fields.iter() {
            let name = f.type_name();
            if !f.hidden && !path.contains('#') {
                let ty = if f.shingle != 0 {
                    Ty::Unsupported
                } else {
                    Ty::of_mapping(name)
                };
                had(path, ty, name);
            }
        }
        for (path, d) in m.declared.iter().filter(|(p, _)| !m.fields.contains_key(*p)) {
            let name = d.get("type").and_then(|t| t.as_str());
            if let Some(name) = name.filter(|n| !matches!(*n, "object" | "nested" | "alias")) {
                had(path, Ty::Unsupported, name);
            }
        }
    }
    let mut missing = Missing::new();
    let mut cols = Vec::with_capacity(types.len());
    for (name, mut of) in types {
        let ty = match &of[..] {
            [(ty, declared, _)] => {
                if *ty == Ty::Unsupported {
                    let lacks = match READ_ELSEWHERE.contains(&declared.as_str()) {
                        true => Lacks::Here(declared.clone()),
                        false => Lacks::Type(declared.clone()),
                    };
                    missing.insert(name.clone(), lacks);
                }
                *ty
            }
            _ => {
                of.sort_by(|a, b| a.1.cmp(&b.1));
                let each: Vec<String> = of
                    .iter()
                    .map(|(_, t, i)| format!("[{t}] in [{}]", i.join(", ")))
                    .collect();
                let how = format!("mapped as [{}] incompatible types: {}", of.len(), each.join(", "));
                missing.insert(name.clone(), Lacks::Ambiguous(how));
                Ty::Unsupported
            }
        };
        cols.push(Col { name, ty });
    }
    Ok((expr, cols, missing))
}

/// The types Elasticsearch has values of in ES|QL and this server has not.
const READ_ELSEWHERE: [&str; 6] = [
    "aggregate_metric_double",
    "date_range",
    "dense_vector",
    "flattened",
    "histogram",
    "shape",
];

fn has_values(srv: &Server, index: &str, field: &str) -> EsResult<bool> {
    let q = json!({"query": {"exists": {"field": field}}, "size": 0, "terminate_after": 1, "track_total_hits": 1});
    let (status, r) = srv.call(
        "POST",
        &format!("/{}/_search", crate::util::url_encode(index)),
        vec![],
        &q,
    );
    Ok(status >= 400 || crate::join::whole(r)?["hits"]["total"]["value"] != 0)
}

fn not_read(name: &str, declared: &str) -> EsError {
    unsupported(format!("field [{name}] of type [{declared}]"))
}

fn plan(srv: &Server, src: &str, cmds: Vec<Cmd>, extra_filter: Option<J>) -> EsResult<Plan> {
    // what failed in the constants of the query
    let failed = std::cell::RefCell::new(Warnings::default());
    let fold = |e: E| fold(e, &mut failed.borrow_mut());
    let mut missing = Missing::new();
    let mut it = cmds.into_iter();
    let mut cols: Vec<Col>;
    let mut origins = Origins::default();
    let mut p = Plan {
        source: None,
        row: vec![],
        warned: Warnings::default(),
        filter: extra_filter.into_iter().collect(),
        steps: vec![],
        cols: vec![],
        native: native::Steps::default(),
        missing: Missing::new(),
    };
    p.native.extra_filter = !p.filter.is_empty();
    match it.next() {
        Some(Cmd::From(names)) => {
            let (expr, fc, without) = field_cols(srv, &names)?;
            missing = without;
            origins.now = (0..fc.len()).collect();
            origins.all = fc.iter().map(|c| Origin::Field(c.name.clone())).collect();
            p.source = Some((expr, fc.iter().map(|c| (c.name.clone(), c.ty)).collect()));
            cols = fc;
        }
        Some(Cmd::Row(fields)) => {
            cols = vec![];
            let cx = Ctx { src, missing: &missing };
            for f in fields {
                let (e, t) = cx.compile(&f.expr, &cols)?;
                let v = eval(&fold(e), &p.row, &mut p.warned);
                let name = f.name.unwrap_or_else(|| cx.text(&f.expr).to_string());
                if let Some(i) = cols.iter().position(|c| c.name == name) {
                    cols.remove(i);
                    p.row.remove(i);
                }
                cols.push(Col { name, ty: t });
                p.row.push(v);
            }
        }
        _ => return Err(unsupported("query without a source command")),
    }
    let cx = Ctx { src, missing: &missing };
    // whether the query limits its rows itself
    let mut limited = false;
    // while the plan reads the index row for row, conditions may still go into the search
    let mut pushable = p.source.is_some();
    // columns made by EVAL
    let mut evals = 0;
    for cmd in it {
        crate::memgov::check_search("esql")?;
        match cmd {
            Cmd::Where(n) => {
                let (e, t) = cx.compile(&n, &cols)?;
                if t != Ty::Boolean && t != Ty::Null {
                    return Err(cx.err(
                        &n,
                        format!("Condition expression needs to be boolean, found [{}]", t.name()),
                    ));
                }
                let e = fold(e);
                if pushable {
                    let mut cs = Vec::new();
                    // (what cannot be pushed is looked at row by row)
                    if let Some(x) = inline(&e, &origins) {
                        conjuncts(x, &mut cs);
                    }
                    // (a LIMIT counts the rows before a condition after it: it must get them all)
                    for c in cs.iter().filter(|_| !p.native.limit_first) {
                        if let Some(q) = push(&fold(c.clone()), &origins.all) {
                            p.filter.push(q);
                        }
                    }
                    let mut cs = Vec::new();
                    if p.native.limit_first {
                        // (a condition after a LIMIT must not take rows away before it counts them)
                        p.native.opaque = true;
                    }
                    match inline_src(&e, &origins, p.source.as_ref().map_or(&[][..], |s| &s.1)) {
                        Some(x) => conjuncts(x, &mut cs),
                        None => p.native.opaque = true,
                    }
                    p.native.wheres.extend(cs.into_iter().map(fold));
                }
                p.steps.push(Step::Where(e));
            }
            Cmd::Eval(fields) => {
                let mut exprs = Vec::new();
                for f in fields {
                    evals += 1;
                    if evals > MAX_EVALS {
                        return Err(unsupported(format!("more than [{MAX_EVALS}] fields in EVAL")));
                    }
                    let (e, t) = cx.compile(&f.expr, &cols)?;
                    let e = fold(e);
                    // (kept as a step and as what the column is made of)
                    crate::memgov::made(3 * held(&e), "esql");
                    let name = f.name.unwrap_or_else(|| cx.text(&f.expr).to_string());
                    // a new column with an existing name replaces it at the end
                    exprs.push(e.clone());
                    cols.push(Col {
                        name: name.clone(),
                        ty: t,
                    });
                    if pushable {
                        match inline_src(&e, &origins, p.source.as_ref().map_or(&[][..], |s| &s.1)) {
                            Some(x) => p.native.evals.push(fold(x)),
                            None => p.native.opaque = true,
                        }
                        origins.add(&e);
                    }
                    p.steps.push(Step::Eval(std::mem::take(&mut exprs)));
                    if let Some(old) = cols[..cols.len() - 1].iter().position(|c| c.name == name) {
                        let keep: Vec<usize> = (0..cols.len()).filter(|&i| i != old).collect();
                        cols.remove(old);
                        if pushable {
                            origins.now.remove(old);
                        }
                        p.steps.push(Step::Project(keep));
                    }
                }
            }
            Cmd::Stats(aggs, by) => {
                let first_blocking = std::mem::replace(&mut pushable, false);
                let mut groups = Vec::new();
                let mut group_cols = Vec::new();
                for g in &by {
                    let (e, t) = cx.compile(&g.expr, &cols)?;
                    if matches!(t, Ty::GeoShape) {
                        return Err(cx.err(
                            &g.expr,
                            format!("cannot group by [{}] of type [{}]", cx.text(&g.expr), t.name()),
                        ));
                    }
                    groups.push(fold(e));
                    let name = g.name.clone().unwrap_or_else(|| cx.text(&g.expr).to_string());
                    group_cols.push(Col { name, ty: t });
                }
                let mut out_aggs = Vec::new();
                let mut agg_cols = Vec::new();
                for a in &aggs {
                    let Ast::Call(fname, args) = &a.expr.ast else {
                        return Err(cx.err(
                            &a.expr,
                            format!("expected an aggregate function but found [{}]", cx.text(&a.expr)),
                        ));
                    };
                    let lower = fname.to_ascii_lowercase();
                    if !KNOWN_AGGS.contains(&lower.as_str()) {
                        if KNOWN_FUNS.contains(&lower.as_str()) {
                            return Err(cx.err(
                                &a.expr,
                                format!("expected an aggregate function but found [{}]", cx.text(&a.expr)),
                            ));
                        }
                        return Err(function_error(src, a.expr.at, fname));
                    }
                    if args.len() != 1 {
                        return Err(cx.err(
                            &a.expr,
                            format!("error building [{lower}]: expects exactly one argument"),
                        ));
                    }
                    let (kind, arg, ty) = if matches!(args[0].ast, Ast::Star) {
                        if lower != "count" {
                            return Err(cx.err(&args[0], "Using wildcards [*] in COUNT is the only supported use"));
                        }
                        (AggKind::CountStar, None, Ty::Long)
                    } else {
                        let (e, t) = cx.compile(&args[0], &cols)?;
                        let e = Some(fold(e));
                        match lower.as_str() {
                            "count" => (AggKind::Count, e, Ty::Long),
                            "st_centroid_agg" => {
                                if !matches!(t, Ty::GeoPoint | Ty::GeoShape) {
                                    return Err(cx.err(&a.expr, format!("argument of [{}] must be [geo_point, cartesian_point, geo_shape or cartesian_shape], found value [{}] type [{}]", cx.text(&a.expr), cx.text(&args[0]), t.name())));
                                }
                                (AggKind::Centroid, e, Ty::GeoPoint)
                            }
                            "st_extent_agg" => {
                                if !matches!(t, Ty::GeoPoint | Ty::GeoShape) {
                                    return Err(cx.err(&a.expr, format!("argument of [{}] must be [geo_point, cartesian_point, geo_shape or cartesian_shape], found value [{}] type [{}]", cx.text(&a.expr), cx.text(&args[0]), t.name())));
                                }
                                (AggKind::Extent, e, Ty::GeoShape)
                            }
                            "sum" | "avg" => {
                                if !t.numeric() {
                                    return Err(cx.err(&a.expr, format!("argument of [{}] must be [aggregate_metric_double, exponential_histogram, tdigest or numeric except unsigned_long or counter types], found value [{}] type [{}]", cx.text(&a.expr), cx.text(&args[0]), t.name())));
                                }
                                if lower == "sum" {
                                    (AggKind::Sum, e, if t == Ty::Double { Ty::Double } else { Ty::Long })
                                } else {
                                    (AggKind::Avg, e, Ty::Double)
                                }
                            }
                            _ => {
                                if t.spatial() || matches!(t, Ty::Geohash | Ty::Geotile | Ty::Geohex) {
                                    return Err(cx.err(&a.expr, format!("argument of [{}] must be [representable except unsigned_long and spatial types], found value [{}] type [{}]", cx.text(&a.expr), cx.text(&args[0]), t.name())));
                                }
                                let t = if t == Ty::Text { Ty::Keyword } else { t };
                                (if lower == "min" { AggKind::Min } else { AggKind::Max }, e, t)
                            }
                        }
                    };
                    out_aggs.push(Agg { kind, arg, ty });
                    let name = a.name.clone().unwrap_or_else(|| cx.text(&a.expr).to_string());
                    agg_cols.push(Col { name, ty });
                }
                // columns: aggregates, then groups; a later column hides an earlier one of the same name
                let mut all: Vec<Col> = agg_cols.into_iter().chain(group_cols).collect();
                let mut seen = std::collections::HashSet::new();
                let mut keep = vec![true; all.len()];
                for i in (0..all.len()).rev() {
                    if !seen.insert(all[i].name.clone()) {
                        keep[i] = false;
                    }
                }
                let mut i = 0;
                all.retain(|_| {
                    i += 1;
                    keep[i - 1]
                });
                if first_blocking {
                    let src = p.source.as_ref().map_or(&[][..], |s| &s.1);
                    let args: Option<Vec<(AggKind, Option<E>)>> = out_aggs
                        .iter()
                        .map(|a| match &a.arg {
                            Some(e) => inline_src(e, &origins, src).map(|x| (a.kind.clone(), Some(fold(x)))),
                            None => Some((a.kind.clone(), None)),
                        })
                        .collect();
                    let keys: Option<Vec<E>> = groups.iter().map(|g| inline_src(g, &origins, src).map(fold)).collect();
                    match (args, keys) {
                        (Some(a), Some(k)) => p.native.stats = Some((a, k)),
                        _ => p.native.opaque = true,
                    }
                }
                p.steps.push(Step::Stats(out_aggs, groups));
                if keep.iter().any(|k| !k) {
                    p.steps.push(Step::Project(
                        keep.iter().enumerate().filter(|(_, k)| **k).map(|(i, _)| i).collect(),
                    ));
                }
                cols = all;
            }
            Cmd::Sort(orders) => {
                let first_blocking = std::mem::replace(&mut pushable, false);
                let mut keys = Vec::new();
                for o in orders {
                    let (e, t) = cx.compile(&o.expr, &cols)?;
                    if matches!(t, Ty::GeoPoint | Ty::GeoShape | Ty::Geohash | Ty::Geotile | Ty::Geohex) {
                        return Err(cx.err(&o.expr, format!("cannot sort on {}", t.name())));
                    }
                    keys.push((fold(e), o.desc, o.nulls_first));
                }
                if first_blocking {
                    let src = p.source.as_ref().map_or(&[][..], |s| &s.1);
                    let inl: Option<Vec<(E, bool, bool)>> = keys
                        .iter()
                        .map(|(e, d, n)| inline_src(e, &origins, src).map(|x| (fold(x), *d, *n)))
                        .collect();
                    match inl {
                        Some(k) => p.native.sort = Some(k),
                        None => p.native.opaque = true,
                    }
                }
                p.steps.push(Step::Sort(keys));
            }
            Cmd::Limit(n) => {
                if pushable {
                    p.native.limit_first = true;
                }
                limited = true;
                p.steps.push(Step::Limit(n));
            }
            Cmd::LimitBy(n, exprs) => {
                // (rows are counted per group in their order: nothing after it can be pushed below it)
                if std::mem::replace(&mut pushable, false) {
                    p.native.opaque = true;
                }
                let keys = exprs
                    .iter()
                    .map(|e| cx.compile(e, &cols).map(|(e, _)| fold(e)))
                    .collect::<EsResult<_>>()?;
                p.steps.push(Step::LimitBy(n, keys));
            }
            Cmd::Keep(names) => {
                // (a column stands where the last name that matches it puts it)
                let mut place: Vec<Option<usize>> = vec![None; cols.len()];
                let by_name = Names::of(&cols);
                // (the first one that is not there is told of)
                if let Some((n, at)) = names.iter().find(|(n, _)| !n.contains('*') && !by_name.has(n)) {
                    return Err(verification(src, *at, format!("Unknown column [{n}]")));
                }
                let last: HashMap<&str, usize> = names.iter().enumerate().map(|(k, (n, _))| (n.as_str(), k)).collect();
                for (k, (n, _)) in names.iter().enumerate() {
                    if last.get(n.as_str()) != Some(&k) {
                        continue;
                    }
                    by_name.each(n, |i| place[i] = Some(k))?;
                }
                let mut keep: Vec<usize> = (0..cols.len()).filter(|&i| place[i].is_some()).collect();
                keep.sort_by_key(|&i| place[i]);
                cols = keep.iter().map(|&i| cols[i].clone()).collect();
                if pushable {
                    origins.keep(&keep);
                }
                p.steps.push(Step::Project(keep));
            }
            Cmd::Drop(names) => {
                let mut dropped = vec![false; cols.len()];
                let by_name = Names::of(&cols);
                let mut had = std::collections::HashSet::new();
                for (n, at) in &names {
                    if !had.insert(n.as_str()) {
                        continue;
                    }
                    if !by_name.each(n, |i| dropped[i] = true)? && !n.contains('*') {
                        return Err(verification(src, *at, format!("Unknown column [{n}]")));
                    }
                }
                let keep: Vec<usize> = (0..cols.len()).filter(|&i| !dropped[i]).collect();
                cols = keep.iter().map(|&i| cols[i].clone()).collect();
                if pushable {
                    origins.keep(&keep);
                }
                p.steps.push(Step::Project(keep));
            }
            Cmd::From(_) | Cmd::Row(_) => return Err(unsupported("a source command after the first")),
        }
    }
    // the limit of a query without one, or the most any query gives
    p.steps
        .push(Step::Limit(if limited { MAX_LIMIT } else { DEFAULT_LIMIT }));
    p.cols = cols;
    p.missing = missing;
    p.warned.take(failed.into_inner());
    Ok(p)
}

/// The columns by name, for `KEEP` and `DROP` with many names.
struct Names {
    by: crate::btree::BTreeMap<String, Vec<usize>>,
    /// The bytes of names that were compared with patterns.
    seen: std::cell::Cell<usize>,
}

impl Names {
    fn of(cols: &[Col]) -> Names {
        let mut by: crate::btree::BTreeMap<String, Vec<usize>> = Default::default();
        for (i, c) in cols.iter().enumerate() {
            by.entry(c.name.clone()).or_default().push(i);
        }
        Names {
            by,
            seen: Default::default(),
        }
    }

    fn has(&self, name: &str) -> bool {
        self.by.contains_key(name)
    }

    /// Gives `f` the columns that `pattern` matches; whether there are any.
    fn each(&self, pattern: &str, mut f: impl FnMut(usize)) -> EsResult<bool> {
        /// About a second of comparing.
        const MOST: usize = 1 << 30;
        let Some(star) = pattern.find('*') else {
            let found = self.by.get(pattern);
            found.into_iter().flatten().for_each(|&i| f(i));
            return Ok(found.is_some());
        };
        let start = &pattern[..star];
        let from = (std::ops::Bound::Included(start), std::ops::Bound::Unbounded);
        let mut any = false;
        for (name, at) in self.by.range::<str, _>(from).take_while(|(n, _)| n.starts_with(start)) {
            let seen = self.seen.get() + name.len() + pattern.len() + 32;
            self.seen.set(seen);
            if seen > MOST {
                return Err(EsError::illegal(
                    "too many patterns of column names for this many columns",
                ));
            }
            if wildcard(pattern, name) {
                at.iter().for_each(|&i| f(i));
                any = true;
            }
        }
        Ok(any)
    }
}

fn wildcard(pattern: &str, name: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == name;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    let mut rest = name;
    for (i, part) in parts.iter().enumerate() {
        if i == 0 {
            match rest.strip_prefix(part) {
                Some(r) => rest = r,
                None => return false,
            }
        } else if i == parts.len() - 1 {
            return rest.ends_with(part);
        } else {
            match rest.find(part) {
                Some(at) => rest = &rest[at + part.len()..],
                None => return false,
            }
        }
    }
    true
}

/// Rows flowing through the streaming steps; the first blocking step (`STATS`, `SORT`) collects them.
struct Exec<'a> {
    steps: &'a [Step],
    /// rows passed by each `LIMIT` step so far
    taken: Vec<usize>,
    /// rows passed by each `LIMIT .. BY` step, per group
    grouped: HashMap<usize, HashMap<String, usize>>,
    stats: Option<(HashMap<String, (Vec<V>, Vec<AggState>)>, Vec<String>)>,
    /// rows collected by the first blocking step; `None` while streaming
    sort_buf: Vec<Vec<V>>,
    out: Vec<Vec<V>>,
    done: bool,
    w: Warnings,
    emitted: u64,
    /// rows pushed, and why no more are taken (the memory of the server)
    pushed: usize,
    refused: Option<EsError>,
}

/// The rows of a query, the warnings, and how many rows its steps gave.
type Finished = (Vec<Vec<V>>, Warnings, u64);

impl<'a> Exec<'a> {
    fn new(steps: &'a [Step]) -> Self {
        Exec {
            steps,
            taken: vec![0; steps.len()],
            grouped: HashMap::new(),
            stats: None,
            sort_buf: vec![],
            out: vec![],
            done: false,
            w: Warnings::default(),
            emitted: 0,
            pushed: 0,
            refused: None,
        }
    }

    /// The index of the first blocking step.
    fn blocking(&self) -> usize {
        self.steps
            .iter()
            .position(|s| matches!(s, Step::Stats(..) | Step::Sort(..)))
            .unwrap_or(self.steps.len())
    }

    /// Pushes one row through the streaming steps.
    fn push(&mut self, mut row: Vec<V>) {
        if self.done {
            return;
        }
        self.pushed += 1;
        if self.pushed.is_multiple_of(16) {
            if let Err(e) = crate::memgov::check_search("esql") {
                (self.done, self.refused) = (true, Some(e));
                return;
            }
        }
        // (nobody waits for the answer any more; it is a question to the system)
        if self.pushed.is_multiple_of(4096) && rdb_common::holders::is_over() {
            let e = EsError::new(400, crate::memgov::CANCELLED, "the client of the query is gone");
            (self.done, self.refused) = (true, Some(e));
            return;
        }
        let stop = self.blocking();
        for i in 0..stop {
            match &self.steps[i] {
                Step::Eval(es) => {
                    for e in es {
                        let v = eval(e, &row, &mut self.w);
                        row.push(v);
                    }
                }
                Step::Where(e) => {
                    if !matches!(eval(e, &row, &mut self.w), V::B(true)) {
                        return;
                    }
                }
                Step::Project(keep) => row = project(row, keep),
                Step::Limit(n) => {
                    if self.taken[i] >= *n {
                        self.done = true;
                        return;
                    }
                    self.taken[i] += 1;
                    if self.taken[i] >= *n && i + 1 == self.steps.len() {
                        // the final limit is full after this row
                        self.out.push(row);
                        self.emitted += 1;
                        self.done = true;
                        return;
                    }
                }
                Step::LimitBy(n, keys) => {
                    if !within_group(self.grouped.entry(i).or_default(), *n, keys, &row, &mut self.w) {
                        return;
                    }
                }
                Step::Stats(..) | Step::Sort(..) => unreachable!(),
            }
        }
        self.emitted += 1;
        if stop == self.steps.len() {
            self.out.push(row);
            return;
        }
        match &self.steps[stop] {
            Step::Stats(aggs, groups) => {
                let (map, order) = self.stats.get_or_insert_with(|| (HashMap::new(), Vec::new()));
                let gv: Vec<V> = groups.iter().map(|g| eval(g, &row, &mut self.w)).collect();
                let key = group_keys(&gv);
                let entry = map.entry(key.clone()).or_insert_with(|| {
                    order.push(key);
                    (gv, vec![AggState::default(); aggs.len()])
                });
                for (a, st) in aggs.iter().zip(entry.1.iter_mut()) {
                    a.add(st, &row, &mut self.w);
                }
            }
            Step::Sort(keys) => {
                self.sort_buf.push(row);
                // a sort followed by a limit keeps only the best rows
                let next = self.steps[stop + 1..].iter().find(|s| !matches!(s, Step::Project(_)));
                if let Some(Step::Limit(n)) = next {
                    if self.sort_buf.len() > 2 * n.max(&1) + 1024 {
                        sort_rows(&mut self.sort_buf, keys, &mut self.w);
                        self.sort_buf.truncate(*n);
                    }
                }
            }
            _ => unreachable!(),
        }
    }

    /// Ends the input: runs the blocking step and everything after it on the collected rows.
    fn finish(mut self) -> EsResult<Finished> {
        // (rows were left out: what there is would pass for the whole answer)
        if let Some(e) = self.refused {
            return Err(e);
        }
        let stop = self.blocking();
        if stop == self.steps.len() {
            return Ok((self.out, self.w, self.emitted));
        }
        let rows = match &self.steps[stop] {
            Step::Stats(aggs, groups) => {
                let (map, order) = self.stats.take().unwrap_or_default();
                let mut map = map;
                let mut rows = Vec::new();
                if groups.is_empty() && map.is_empty() {
                    let st = vec![AggState::default(); aggs.len()];
                    rows.push(aggs.iter().zip(&st).map(|(a, s)| a.result(s)).collect());
                }
                for k in order {
                    if let Some((gv, st)) = map.remove(&k) {
                        let mut r: Vec<V> = aggs.iter().zip(&st).map(|(a, s)| a.result(s)).collect();
                        r.extend(gv);
                        rows.push(r);
                    }
                }
                rows
            }
            Step::Sort(keys) => {
                let mut rows = std::mem::take(&mut self.sort_buf);
                sort_rows(&mut rows, keys, &mut self.w);
                rows
            }
            _ => unreachable!(),
        };
        self.rest(stop, rows)
    }

    /// Ends the input with the rows the first blocking step gives, computed elsewhere (the native executor's
    /// `STATS`): runs everything after that step on them.
    fn finish_with(mut self, rows: Vec<Vec<V>>) -> EsResult<Finished> {
        let stop = self.blocking();
        self.emitted += rows.len() as u64;
        self.rest(stop, rows)
    }

    /// The steps after the blocking step `stop`, on the whole set of its rows.
    fn rest(mut self, stop: usize, mut rows: Vec<Vec<V>>) -> EsResult<Finished> {
        for step in &self.steps[stop + 1..] {
            match step {
                Step::Eval(es) => {
                    for (n, r) in rows.iter_mut().enumerate() {
                        if n % 1024 == 1023 {
                            crate::memgov::check_search("esql")?;
                        }
                        for e in es {
                            let v = eval(e, r, &mut self.w);
                            r.push(v);
                        }
                    }
                }
                Step::Where(e) => rows.retain(|r| matches!(eval(e, r, &mut self.w), V::B(true))),
                Step::Project(keep) => rows = rows.into_iter().map(|r| project(r, keep)).collect(),
                Step::Limit(n) => rows.truncate(*n),
                Step::LimitBy(n, keys) => {
                    let mut groups = HashMap::new();
                    rows.retain(|r| within_group(&mut groups, *n, keys, r, &mut self.w));
                }
                Step::Sort(keys) => sort_rows(&mut rows, keys, &mut self.w),
                Step::Stats(aggs, groups) => {
                    let mut ex = Exec::new(std::slice::from_ref(step));
                    for r in rows {
                        ex.push(r);
                    }
                    let (r, w, _) = ex.finish()?;
                    self.w.take(w);
                    let _ = (aggs, groups);
                    rows = r;
                }
            }
            self.emitted += rows.len() as u64;
        }
        Ok((rows, self.w, self.emitted))
    }
}

/// The columns `keep` of a row, in that order: moved, each is there once.
fn project(mut row: Vec<V>, keep: &[usize]) -> Vec<V> {
    keep.iter().map(|&k| std::mem::replace(&mut row[k], V::Null)).collect()
}

/// The bytes of an expression.
fn held(e: &E) -> usize {
    std::mem::size_of::<E>()
        + match e {
            E::Lit(v) => v.heap(),
            E::Col(_) => 0,
            E::Fun(_, a, _) => a.iter().map(held).sum(),
            E::Cmp(_, a, b) | E::And(a, b) | E::Or(a, b) | E::Arith(_, a, b, ..) => held(a) + held(b),
            E::Not(a) | E::Neg(a, _) | E::IsNull(a, _) => held(a),
        }
}

/// Counts the row in its group; `false`: the group already has its `n` rows.
fn within_group(groups: &mut HashMap<String, usize>, n: usize, keys: &[E], row: &[V], w: &mut Warnings) -> bool {
    let values: Vec<V> = keys.iter().map(|k| eval(k, row, w)).collect();
    let key = group_keys(&values);
    let seen = groups.entry(key).or_default();
    *seen += 1;
    *seen <= n
}

fn sort_rows(rows: &mut [Vec<V>], keys: &[(E, bool, bool)], w: &mut Warnings) {
    let mut keyed: Vec<(Vec<V>, usize)> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| (keys.iter().map(|(e, _, _)| eval(e, r, w)).collect(), i))
        .collect();
    keyed.sort_by(|a, b| {
        for (k, (_, desc, nulls_first)) in keys.iter().enumerate() {
            let (x, y) = (&a.0[k], &b.0[k]);
            let o = match (x.is_null(), y.is_null()) {
                (true, true) => std::cmp::Ordering::Equal,
                (true, false) => {
                    if *nulls_first {
                        std::cmp::Ordering::Less
                    } else {
                        std::cmp::Ordering::Greater
                    }
                }
                (false, true) => {
                    if *nulls_first {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                }
                _ => {
                    let o = cmp_v(x, y);
                    if *desc {
                        o.reverse()
                    } else {
                        o
                    }
                }
            };
            if o != std::cmp::Ordering::Equal {
                return o;
            }
        }
        a.1.cmp(&b.1)
    });
    let order: Vec<usize> = keyed.into_iter().map(|(_, i)| i).collect();
    let copy: Vec<Vec<V>> = order.iter().map(|&i| std::mem::take(&mut rows[i])).collect();
    for (slot, r) in rows.iter_mut().zip(copy) {
        *slot = r;
    }
}

/// A date of a query, in milliseconds.
fn instant_of(s: &str) -> Result<i64, String> {
    const FORMAT: &str = "strict_date_optional_time";
    crate::index::parse_date_as(&J::String(s.to_string()), FORMAT)
        .ok_or_else(|| format!("failed to parse date field [{s}] with format [{FORMAT}]"))
}

/// The key of an address of a query.
fn ip_of(s: &str) -> Result<String, String> {
    crate::ip::parse(s)
        .map(|a| crate::ip::key(&a))
        .ok_or_else(|| format!("'{s}' is not an IP string literal."))
}

/// The value of a field in a document as the index has it: with `null_value`, `copy_to` and the parent of a
/// multi-field, after the normalizer, in the precision of its type.
fn field_value(r: &crate::present::Reader<'_>, name: &str, ty: Ty, src: &J) -> EsResult<V> {
    let Some(f) = r.mapping.get(name) else {
        return Ok(V::Null);
    };
    let multi = || unsupported(format!("multi-valued field [{name}] is not supported by this server"));
    if ty.spatial() {
        let mut raw = Vec::new();
        for path in crate::present::paths(r.mapping, f) {
            crate::hitfields::source_holders(src, path, &mut raw);
        }
        raw.retain(|v| !v.is_null());
        return match raw[..] {
            [] => match &f.null_value {
                Some(v) => source_value(&json!({"x": v}), name, ty),
                None => Ok(V::Null),
            },
            [v] => source_value(&json!({"x": v}), name, ty),
            _ => Err(multi()),
        };
    }
    let format = ty.instant().then_some("epoch_millis");
    // (a text has no doc values: the words as they were written)
    let mut vals = crate::present::values(r, f, src, format, ty != Ty::Text);
    if vals.len() > 1 {
        return Err(multi());
    }
    let whole = |v: &J| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()));
    Ok(match (ty, vals.pop()) {
        (_, None | Some(J::Null)) => V::Null,
        (Ty::Boolean, Some(v)) => V::B(v == J::Bool(true) || v == 1 || v == "true"),
        (Ty::Double, Some(v)) => v.as_f64().map_or(V::Null, V::D),
        (Ty::Ip, Some(J::String(s))) => ip_of(&s).map_or(V::Null, V::S),
        (Ty::Version, Some(J::String(s))) => V::S(crate::version::key(&s)),
        (Ty::Keyword | Ty::Text, Some(J::String(s))) => V::S(s),
        (Ty::Keyword | Ty::Text, Some(v)) => V::S(v.to_string()),
        (_, Some(v)) => whole(&v).map_or(V::Null, V::I),
    })
}

/// A point or a shape as `_source` has it.
fn source_value(src: &J, name: &str, ty: Ty) -> EsResult<V> {
    let v = &src["x"];
    let multi = || unsupported(format!("multi-valued field [{name}] is not supported by this server"));
    if ty == Ty::GeoPoint {
        return Ok(match v {
            J::Array(a) if a.first().is_some_and(|x| !x.is_number()) => match &a[..] {
                [one] => return source_value(&json!({"x": one}), name, ty),
                _ => return Err(multi()),
            },
            v => crate::geo::parse_point(v).map_or(V::Null, |(lat, lon)| V::P(lat, lon)),
        });
    }
    Ok(match v {
        J::Null => V::Null,
        J::Array(a) if a.len() == 1 => return source_value(&json!({"x": a[0]}), name, ty),
        J::Array(a) if a.is_empty() => V::Null,
        J::Array(_) => return Err(multi()),
        _ => match shape_of_source(v) {
            Some(sh) => V::Shape(Box::new(sh)),
            None => {
                return Err(unsupported(format!(
                    "the geo_shape value of [{name}] is not supported in ES|QL by this server (only points, polygons, multipolygons and envelopes)"
                )))
            }
        },
    })
}

/// A `geo_shape` source value (WKT or GeoJSON) as a shape.
fn shape_of_source(v: &J) -> Option<Shape> {
    if let J::String(t) = v {
        return parse_wkt(t);
    }
    let ty = v.get("type")?.as_str()?.to_ascii_lowercase();
    let c = v.get("coordinates")?;
    let pt = |x: &J| -> Option<(f64, f64)> { Some((x.get(0)?.as_f64()?, x.get(1)?.as_f64()?)) };
    let ring = |x: &J| -> Option<Vec<(f64, f64)>> { x.as_array()?.iter().map(pt).collect() };
    let poly = |x: &J| -> Option<Rings> { x.as_array()?.iter().map(ring).collect() };
    Some(match ty.as_str() {
        "point" => {
            let (lon, lat) = pt(c)?;
            Shape::Point(lat, lon)
        }
        "polygon" => Shape::Polys(vec![poly(c)?]),
        "linestring" => Shape::Polys(vec![crate::geo::line_part(ring(c)?)]),
        "multilinestring" => Shape::Polys(
            c.as_array()?
                .iter()
                .map(|l| ring(l).map(crate::geo::line_part))
                .collect::<Option<_>>()?,
        ),
        "multipolygon" => Shape::Polys(c.as_array()?.iter().map(poly).collect::<Option<_>>()?),
        "envelope" => {
            let ((minx, maxy), (maxx, miny)) = (pt(c.get(0)?)?, pt(c.get(1)?)?);
            Shape::BBox(minx, maxx, maxy, miny)
        }
        _ => return None,
    })
}

thread_local! {
    /// The time zone of the query, when it is not that of UTC.
    static ZONE: std::cell::RefCell<Option<crate::tz::Zone>> = const { std::cell::RefCell::new(None) };
}

/// An error where a text is read as a date or a date made a text: which zone holds there is not known here.
fn without_zone(what: &str) -> EsResult<()> {
    match ZONE.with_borrow(|z| z.is_some()) {
        true => Err(unsupported(format!("{what} with a [time_zone] other than UTC"))),
        false => Ok(()),
    }
}

/// How the values of a type that keeps them in another form are written.
fn written(ty: Ty) -> Option<fn(&V) -> String> {
    fn date(v: &V, format: &str) -> String {
        let V::I(ms) = v else { return String::new() };
        ZONE.with_borrow(|z| {
            crate::datemath::format_date(Some(format), *ms, z.as_ref().unwrap_or(&crate::tz::Zone::UTC))
        })
    }
    fn text(v: &V, of: fn(&str) -> String) -> String {
        let V::S(k) = v else { return String::new() };
        of(k)
    }
    Some(match ty {
        Ty::Datetime => |v| date(v, "strict_date_optional_time"),
        Ty::DateNanos => |v| date(v, "strict_date_optional_time_nanos"),
        Ty::Ip => |v| text(v, crate::ip::key_text),
        Ty::Version => |v| text(v, crate::version::text),
        _ => return None,
    })
}

fn render(v: &V, ty: Ty) -> J {
    // (a point of a shape is written with some 40 characters)
    crate::memgov::made(v.heap() * if matches!(v, V::Shape(_)) { 3 } else { 1 }, "esql");
    match v {
        V::S(_) | V::I(_) if written(ty).is_some() => written(ty).map_or(J::Null, |f| J::String(f(v))),
        V::Null => J::Null,
        V::B(b) => J::Bool(*b),
        V::I(i) => json!(i),
        V::D(d) => {
            if d.is_finite() {
                json!(d)
            } else {
                J::Null
            }
        }
        V::S(s) => J::String(s.clone()),
        V::P(lat, lon) => J::String(format!("POINT ({} {})", jd(*lon), jd(*lat))),
        V::Shape(s) => J::String(s.wkt()),
        V::Cell(c) => J::String(cell_text(ty, *c)),
    }
}

/// serde_json's text of an answer.
fn json_bytes(v: &J) -> Vec<u8> {
    let mut out = crate::util::Counted::default();
    let _ = serde_json::to_writer(&mut out, v);
    out.into_vec()
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn handle(srv: &Server, req: &crate::http::Request) -> EsResult<crate::http::Response> {
    /// What looks at the clock is work on a few values that may be very large (shapes of many points), not on many rows.
    const MOST: std::time::Duration = std::time::Duration::from_secs(600);
    crate::util::finished_by(std::time::Instant::now() + MOST, || answer(srv, req)).unwrap_or_else(|| {
        let reason = format!("the query took longer than [{}s]", MOST.as_secs());
        Err(EsError::new(429, "timeout_exception", reason))
    })
}

fn answer(srv: &Server, req: &crate::http::Request) -> EsResult<crate::http::Response> {
    if let Some(f) = req.param("format") {
        if f != "json" {
            return Err(unsupported(format!(
                "response format [{f}] is not supported by this server"
            )));
        }
    }
    // stages (obs): parse — the body and the query text; plan; execute — up to the response tree; serialize
    let trace = crate::obs::current();
    let c = crate::obs::clock(&trace);
    let body: J = if req.body.is_empty() {
        J::Null
    } else {
        crate::jsonin::from_slice(&req.body)
            .map_err(|e| EsError::x_content(format!("Failed to parse request body: {e}")))?
    };
    let o = body.as_object().cloned().unwrap_or_default();
    let mut zone = None;
    for (k, v) in &o {
        match k.as_str() {
            "query" | "columnar" | "filter" | "locale" | "include_ccs_metadata" | "include_execution_metadata" => {}
            "profile" if v == &J::Bool(false) => {}
            "params" if v.as_array().is_some_and(|a| a.is_empty()) => {}
            "time_zone" => {
                let name = v.as_str().unwrap_or_default();
                zone = Some(
                    crate::tz::Zone::parse(name)
                        .ok_or_else(|| EsError::illegal(format!("Invalid time zone [{name}]")))?,
                );
            }
            "settings" if v.is_object() => {
                for (name, v) in v.as_object().into_iter().flatten() {
                    match name.as_str() {
                        // (says of the columns of BUCKET how wide it is)
                        "column_metadata" if v.is_boolean() => {}
                        _ => return Err(EsError::x_content(format!("Unknown setting [{name}] under [settings]"))),
                    }
                }
            }
            "profile" | "params" | "tables" => {
                return Err(unsupported(format!(
                    "request option [{k}] is not supported by this server"
                )))
            }
            other => {
                return Err(EsError::x_content(format!(
                    "[1:2] [esql/query] unknown field [{other}]"
                )))
            }
        }
    }
    let query = o.get("query").and_then(|q| q.as_str()).ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: [query] is required;",
        )
    })?;
    if query.len() > MAX_QUERY_LENGTH && query.chars().count() > MAX_QUERY_LENGTH {
        return Err(EsError::parsing(format!(
            "ESQL statement is too large [{} characters > {MAX_QUERY_LENGTH}]",
            query.chars().count()
        )));
    }
    let columnar = o.get("columnar").and_then(|c| c.as_bool()).unwrap_or(false);
    let _zone = crate::util::lend(&ZONE, zone.filter(|z| *z != crate::tz::Zone::UTC));
    let start = now_ms();
    let t0 = std::time::Instant::now();
    let cmds = Parser {
        src: query,
        toks: lex(query)?,
        i: 0,
        depth: 0,
        chained: 0,
    }
    .query()?;
    crate::obs::stage(&trace, 0, "parse", c, || json!({"part": "esql"}));
    let c = crate::obs::clock(&trace);
    let mut p = plan(srv, query, cmds, o.get("filter").cloned())?;
    crate::obs::stage(&trace, 0, "plan", c, || J::Null);
    let c_exec = crate::obs::clock(&trace);
    // the fields nothing looks at are not read: neither what they have nor how many values matters
    let used = p.used();
    if let Some((index, fields)) = &mut p.source {
        for (i, (name, ty)) in fields.iter_mut().enumerate() {
            if !used.get(i).copied().unwrap_or(false) {
                *ty = Ty::Unsupported;
            } else if let Some(Lacks::Here(t)) = p.missing.get(name) {
                // (a field that no document has a value of is read all the same)
                if has_values(srv, index, name)? {
                    return Err(not_read(name, t));
                }
                *ty = Ty::Unsupported;
            }
        }
    }
    let warned = std::mem::take(&mut p.warned);
    let p = p;
    let mut ex = Exec::new(&p.steps);
    ex.w.take(warned);
    let mut documents = 0u64;
    let mut values = 0u64;
    let mut blocked = None;
    let native_src = match &p.source {
        Some((index, fields)) if native::enabled() => native::prepare(srv, &p, index, fields),
        _ => None,
    };
    match (&p.source, native_src) {
        (None, _) => ex.push(p.row.iter().map(V::copy).collect()),
        (Some(_), Some(src)) => {
            let out = native::run(&src, &p, &mut ex)?;
            documents = out.documents;
            values = out.values;
            blocked = out.rows;
        }
        (Some((index, fields)), None) => {
            let query = if p.filter.is_empty() {
                json!({"match_all": {}})
            } else {
                json!({"bool": {"filter": p.filter}})
            };
            // the indices by name, and what of a document the fields are read from
            let indices: HashMap<String, (Arc<Index>, Arc<crate::mapping::Mapping>)> = srv
                .cat()
                .resolve(index, true)?
                .into_iter()
                .map(|i| {
                    let m = i.mapping();
                    (i.name.clone(), (i, m))
                })
                .collect();
            let mut names = std::collections::HashSet::new();
            for (_, m) in indices.values() {
                let read = fields.iter().filter(|(_, t)| *t != Ty::Unsupported);
                for f in read.filter_map(|(n, _)| m.get(n)) {
                    names.extend(crate::present::paths(m, f));
                }
            }
            let source = if names.is_empty() { J::Bool(false) } else { json!(names) };
            let search = json!({"query": query, "_source": source});
            let mut err = None;
            crate::byquery::scan(
                srv,
                index,
                &[],
                search,
                PAGE,
                |_| true,
                |hits| {
                    for h in hits {
                        let src = match &h["_source"] {
                            J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                                crate::jsonin::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                            }
                            v => v.clone(),
                        };
                        // (an index made since then has nothing the plan knows of)
                        let Some((index, mapping)) = h["_index"].as_str().and_then(|n| indices.get(n)) else {
                            continue;
                        };
                        let reader = crate::present::Reader {
                            mapping,
                            analyzers: &index.analyzers,
                            index: &index.name,
                        };
                        let mut row = Vec::with_capacity(fields.len());
                        for (name, ty) in fields {
                            if *ty == Ty::Unsupported {
                                row.push(V::Null);
                                continue;
                            }
                            match field_value(&reader, name, *ty, &src) {
                                Ok(v) => {
                                    if !v.is_null() {
                                        values += 1;
                                    }
                                    row.push(v)
                                }
                                Err(e) => {
                                    err = Some(e);
                                    return Ok(false);
                                }
                            }
                        }
                        documents += 1;
                        ex.push(row);
                        if ex.done {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                },
            )?;
            if let Some(e) = err {
                return Err(e);
            }
        }
    }
    if let Some(e) = ex.refused.take() {
        return Err(e);
    }
    let (rows, warnings, emitted) = match blocked {
        Some(rows) => ex.finish_with(rows)?,
        None => ex.finish()?,
    };
    let took = t0.elapsed();
    let column = |c: &Col| {
        let ty = match p.missing.get(&c.name) {
            Some(Lacks::Here(t)) if c.ty == Ty::Unsupported => t,
            _ => c.ty.column(),
        };
        json!({"name": c.name, "type": ty})
    };
    let drop_null = req.flag("drop_null_columns");
    let shown: Vec<usize> = (0..p.cols.len())
        .filter(|&i| !drop_null || rows.iter().any(|r| !r[i].is_null()))
        .collect();
    let columns: Vec<J> = shown.iter().map(|&i| column(&p.cols[i])).collect();
    let values_json: Vec<J> = if columnar {
        shown
            .iter()
            .map(|&i| J::Array(rows.iter().map(|r| render(&r[i], p.cols[i].ty)).collect()))
            .collect()
    } else {
        rows.iter()
            .map(|r| J::Array(shown.iter().map(|&i| render(&r[i], p.cols[i].ty)).collect()))
            .collect()
    };
    let took_ms = took.as_millis() as i64;
    let mut out = Map::new();
    out.insert("took".into(), json!(took_ms));
    out.insert("is_partial".into(), json!(false));
    out.insert("completion_time_in_millis".into(), json!(start + took_ms));
    out.insert("documents_found".into(), json!(documents));
    out.insert("values_loaded".into(), json!(values));
    out.insert("rows_emitted".into(), json!(emitted));
    out.insert("bytes_read".into(), json!(0));
    out.insert("read_nanos".into(), json!(0));
    out.insert("cpu_nanos".into(), json!(took.as_nanos() as u64));
    out.insert("start_time_in_millis".into(), json!(start));
    out.insert("expiration_time_in_millis".into(), json!(start + 432_000_000));
    if drop_null {
        out.insert("all_columns".into(), p.cols.iter().map(column).collect());
    }
    out.insert("columns".into(), J::Array(columns));
    out.insert("values".into(), J::Array(values_json));
    let told = |k: &str| o.get(k) == Some(&J::Bool(true));
    if let Some((index, _)) = p.source.as_ref().filter(|_| told("include_execution_metadata")) {
        let shards: usize = srv.cat().resolve(index, true)?.iter().map(|i| i.shards.len()).sum();
        let here = json!({
            "status": "successful", "indices": index, "took": took_ms,
            "_shards": {"total": shards, "successful": shards, "skipped": 0, "failed": 0},
        });
        out.insert(
            "_clusters".into(),
            json!({
                "total": 1, "successful": 1, "running": 0, "skipped": 0, "partial": 0, "failed": 0,
                "details": {"(local)": here},
            }),
        );
    }
    crate::obs::stage(&trace, 0, "execute", c_exec, || json!({"documents": documents}));
    let c = crate::obs::clock(&trace);
    let mut resp = crate::http::Response::json(200, json_bytes(&J::Object(out)));
    crate::obs::stage(&trace, 0, "serialize", c, || json!({"bytes": resp.body.len()}));
    let headers = warnings.headers(query).into_iter();
    resp.headers.extend(headers.map(|h| ("Warning".into(), h)));
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suggestions() {
        assert_eq!(
            unknown_function("NOPE"),
            "Unknown function [NOPE], did you mean any of [top, now]?"
        );
        assert_eq!(
            unknown_function("ST_GEOHX"),
            "Unknown function [ST_GEOHX], did you mean any of [st_geohex, st_geohash, to_geohex, st_geotile, st_x, st_xmax, st_ymax, to_geohash]?"
        );
        assert_eq!(
            unknown_function("COUNTT"),
            "Unknown function [COUNTT], did you mean any of [count, round, round_to, chunk, concat, to_counter, mv_count]?"
        );
        assert_eq!(
            unknown_function("COUN"),
            "Unknown function [COUN], did you mean any of [count, round, chunk, cos, cosh, mv_count]?"
        );
        assert_eq!(unknown_function("XQ"), "Unknown function [XQ]");
    }

    #[test]
    fn java_doubles() {
        assert_eq!(jd(12345678.5), "1.23456785E7");
        assert_eq!(jd(1e-5), "1.0E-5");
        assert_eq!(jd(1e8), "1.0E8");
        assert_eq!(jd(0.001), "0.001");
        assert_eq!(jd(49.0), "49.0");
        assert_eq!(jd(-0.029515), "-0.029515");
    }

    #[test]
    fn wkt() {
        assert!(parse_wkt("BBOX((-0.1, 15.0, 61.0, 48.0))").is_none());
        assert_eq!(
            parse_wkt("BBOX(2.20, 2.40, 48.95, 48.75)").unwrap().wkt(),
            "BBOX (2.2, 2.4, 48.95, 48.75)"
        );
        assert_eq!(
            parse_wkt("POLYGON((-0.1 49.0, 5.0 48.0, 15.0 49.0, -0.1 49.0))")
                .unwrap()
                .wkt(),
            "POLYGON ((-0.1 49.0, 5.0 48.0, 15.0 49.0, -0.1 49.0))"
        );
        assert!(matches!(parse_wkt("POINT(7.0 55.0)"), Some(Shape::Point(55.0, 7.0))));
    }

    #[test]
    fn deep_nesting_is_a_parse_error() {
        let q = format!("ROW x = {}1{}", "(".repeat(5000), ")".repeat(5000));
        let e = Parser {
            src: &q,
            toks: lex(&q).unwrap(),
            i: 0,
            depth: 0,
            chained: 0,
        }
        .query()
        .unwrap_err();
        assert_eq!(e.status, 400);
        let q = format!("ROW x = {}1", "- ".repeat(5000));
        assert!(Parser {
            src: &q,
            toks: lex(&q).unwrap(),
            i: 0,
            depth: 0,
            chained: 0,
        }
        .query()
        .is_err());
    }

    #[test]
    fn parse_errors() {
        let q = "FROM osmgeopoints | FOO x";
        let e = Parser {
            src: q,
            toks: lex(q).unwrap(),
            i: 0,
            depth: 0,
            chained: 0,
        }
        .query()
        .unwrap_err();
        assert!(
            e.reason
                .starts_with("line 1:21: mismatched input 'FOO' expecting {'change_point'"),
            "{}",
            e.reason
        );
    }
}

/// The text of a `Warning` header as Elasticsearch writes it (`HeaderWarning`): quotes and backslashes escaped, what a
/// header cannot hold percent-encoded.
fn warning_text(m: &str) -> String {
    let mut out = String::with_capacity(m.len());
    for c in m.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            '\t' | ' '..='$' | '&'..='~' | '\u{80}'..='\u{ff}' => out.push(c),
            c => {
                for b in c.encode_utf8(&mut [0; 4]).bytes() {
                    out.push_str(&format!("%{b:02X}"));
                }
            }
        }
    }
    out
}

#[test]
fn warnings_stay_in_their_header() {
    assert_eq!(warning_text("a \"b\" \\ 5%\r\nX: 1"), "a \\\"b\\\" \\\\ 5%25%0D%0AX: 1");
}
