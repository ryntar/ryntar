//! `POST _sql`: a subset of Elasticsearch SQL, translated into searches.
//!
//! Supported: `SELECT <columns | * | aggregates> FROM <index> [WHERE ...] [GROUP BY <columns>] [HAVING ...]
//! [ORDER BY ...] [LIMIT n]`. Conditions: comparisons, `AND`/`OR`/`NOT`, `IS [NOT] NULL`, `[NOT] LIKE`,
//! `[NOT] IN (...)`, `[NOT] BETWEEN`, `MATCH(field, 'text')`, `QUERY('query string')`. Aggregates:
//! `COUNT(*)`, `COUNT(f)`, `COUNT(DISTINCT f)`, `SUM`, `AVG`, `MIN`, `MAX`. Formats: `json`, `txt`, `csv`, `tsv`.
//!
//! Expressions of columns and aggregates: arithmetic, `CASE`, `CAST` and the functions of `scalar_type`.
//!
//! A result larger than `fetch_size` comes in pages ([`page`]); `_sql/translate` tells the search of a statement
//! ([`translate`]). Anything else (joins, subqueries, `SHOW`, `DESCRIBE`, ...) is refused.

use std::cmp::Ordering;

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::mapping::FieldDef;

mod ask;
mod page;
mod translate;

use ask::Ask;
pub(crate) use page::{async_page, close, handle, page_of, translated};

// ---------------------------------------------------------------- lexer

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Ident(String),
    /// a double-quoted identifier: never a keyword
    Quoted(String),
    Str(String),
    Num(String),
    Sym(&'static str),
    End,
}

#[derive(Clone, Debug)]
struct Token {
    tok: Tok,
    line: usize,
    col: usize,
    /// where it stands in the text, in bytes
    at: (usize, usize),
}

/// Characters of a query, as many as an ES|QL query may have.
const MAX_TEXT: usize = 1_000_000;

/// Where the comments of a text end, which may stand in one another. Looked for from the end of the text to its
/// beginning, once: a text may begin any number of them.
struct Comments {
    /// the place of the first entry
    from: usize,
    /// for what follows each place: the end of the comment around it, and of the first one that ends; 0: there is none
    ends: Vec<(u32, u32)>,
}

impl Comments {
    fn of(s: &[char], from: usize) -> Comments {
        crate::memgov::made((s.len() - from) * std::mem::size_of::<(u32, u32)>(), "<sql>");
        let mut ends = vec![(0, 0); s.len() - from + 2];
        for i in (from..s.len().saturating_sub(1)).rev() {
            crate::util::paced(1);
            let k = i - from;
            ends[k] = match (s[i], s[i + 1]) {
                ('*', '/') => (i as u32 + 2, i as u32 + 2),
                // (the end of the one that begins here, and what follows that)
                ('/', '*') => match ends[k + 2] {
                    (0, first) => (0, first),
                    (end, first) => (ends[end as usize - from].0, first),
                },
                _ => ends[k + 1],
            };
        }
        Comments { from, ends }
    }

    /// The end of the comment that begins with `/*` at `i`. None: it has none.
    fn end(&self, i: usize) -> Option<usize> {
        // (one in it that has no end is a text)
        let (end, first) = self.ends[i + 2 - self.from];
        [end, first].into_iter().find(|e| *e > 0).map(|e| e as usize)
    }
}

fn lex(text: &str) -> EsResult<Vec<Token>> {
    if text.len() > MAX_TEXT {
        return Err(EsError::illegal(format!(
            "the SQL query is too large [{} bytes > {MAX_TEXT}]",
            text.len()
        )));
    }
    let chars: Vec<char> = text.chars().collect();
    let bytes: Vec<usize> = text.char_indices().map(|(at, _)| at).chain([text.len()]).collect();
    let mut out = Vec::new();
    let mut comments = None;
    let (mut i, mut line, mut col0) = (0usize, 1usize, 0usize);
    while i < chars.len() {
        let c = chars[i];
        let (start, here, col) = (i, line, i - col0 + 1);
        let push = |out: &mut Vec<Token>, tok, end: usize| {
            out.push(Token {
                tok,
                line: here,
                col,
                at: (bytes[start], bytes[end]),
            })
        };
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
        let skipped = match (c, chars.get(i + 1)) {
            ('-', Some('-')) => chars[i..]
                .iter()
                .position(|c| matches!(c, '\n' | '\r'))
                .or(Some(chars.len() - i)),
            // (without an end these are signs like others)
            ('/', Some('*')) => {
                let all = comments.get_or_insert_with(|| Comments::of(&chars, i));
                all.end(i).map(|end| end - i)
            }
            _ => None,
        };
        if let Some(n) = skipped {
            for (k, _) in chars[i..i + n].iter().enumerate().filter(|(_, c)| **c == '\n') {
                line += 1;
                col0 = i + k + 1;
            }
            i += n;
            continue;
        }
        if c.is_ascii_alphabetic() || c == '_' || c == '@' {
            let s = i;
            // (`-` and `*` belong to index patterns such as `logs-*`; in an expression they are signs)
            let table = matches!(out.last().map(|t: &Token| &t.tok), Some(Tok::Ident(w)) if ["from", "describe", "desc", "in"].iter().any(|k| w.eq_ignore_ascii_case(k)));
            while i < chars.len()
                && (chars[i].is_ascii_alphanumeric()
                    || matches!(chars[i], '_' | '@' | '.')
                    || table && matches!(chars[i], '-' | '*'))
            {
                if matches!(chars[i], '-' | '*') && !(i + 1 < chars.len() && chars[i + 1].is_ascii_alphanumeric()) {
                    if chars[i] == '*' && chars[i - 1] == '-' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            push(&mut out, Tok::Ident(chars[s..i].iter().collect()), i);
            continue;
        }
        if c.is_ascii_digit() || (c == '.' && chars.get(i + 1).is_some_and(|d| d.is_ascii_digit())) {
            let s = i;
            while i < chars.len()
                && (chars[i].is_ascii_digit() || chars[i] == '.' || chars[i] == 'e' || chars[i] == 'E')
            {
                let signed = matches!(chars[i], 'e' | 'E')
                    && matches!(chars.get(i + 1), Some('+' | '-'))
                    && chars.get(i + 2).is_some_and(|d| d.is_ascii_digit());
                i += if signed { 2 } else { 1 };
            }
            push(&mut out, Tok::Num(chars[s..i].iter().collect()), i);
            continue;
        }
        if c == '\'' || c == '"' {
            let mut s = String::new();
            i += 1;
            loop {
                match chars.get(i) {
                    None => {
                        return Err(EsError::parsing(format!(
                            "line {here}:{col}: token recognition error at: '{}'",
                            chars[start..].iter().collect::<String>()
                        )))
                    }
                    Some(&q) if q == c => {
                        if chars.get(i + 1) == Some(&c) {
                            s.push(c);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    Some(&x) => {
                        s.push(x);
                        i += 1;
                        if x == '\n' {
                            line += 1;
                            col0 = i;
                        }
                    }
                }
            }
            push(&mut out, if c == '\'' { Tok::Str(s) } else { Tok::Quoted(s) }, i);
            continue;
        }
        let two: String = chars[i..(i + 2).min(chars.len())].iter().collect();
        let sym = match two.as_str() {
            "<=" => Some("<="),
            ">=" => Some(">="),
            "!=" => Some("!="),
            "<>" => Some("<>"),
            "::" => Some("::"),
            _ => None,
        };
        if let Some(s) = sym {
            push(&mut out, Tok::Sym(s), i + 2);
            i += 2;
            continue;
        }
        let sym = match c {
            '(' => "(",
            ')' => ")",
            ',' => ",",
            '*' => "*",
            '=' => "=",
            '<' => "<",
            '>' => ">",
            ';' => ";",
            '+' => "+",
            '-' => "-",
            '/' => "/",
            '%' => "%",
            _ => {
                return Err(EsError::parsing(format!(
                    "line {line}:{col}: token recognition error at: '{c}'"
                )));
            }
        };
        push(&mut out, Tok::Sym(sym), i + 1);
        i += 1;
    }
    let col = chars.len() - col0 + 1;
    out.push(Token {
        tok: Tok::End,
        line,
        col,
        at: (text.len(), text.len()),
    });
    Ok(out)
}

// ---------------------------------------------------------------- parser

#[derive(Clone, Debug, PartialEq)]
enum Expr {
    Col(String, (usize, usize)),
    Num(f64),
    /// a whole number as written; one of `long` or `unsigned_long`
    Int(i128),
    Str(String),
    Bool(bool),
    Null,
    Star,
    /// name (upper case), `DISTINCT`, arguments
    Func(String, bool, Vec<Expr>),
    Cmp(&'static str, Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    IsNull(Box<Expr>, bool),
    Like(Box<Expr>, String, bool),
    In(Box<Expr>, Vec<Expr>, bool),
    Between(Box<Expr>, Box<Expr>, Box<Expr>, bool),
    /// `+ - * / %`
    Arith(char, Box<Expr>, Box<Expr>),
    Neg(Box<Expr>),
    /// `CAST(x AS t)` / `CONVERT(x, t)` / `x::t`: the target type (upper case); `true` — named after `x`
    Cast(Box<Expr>, String, bool),
    /// `CASE [operand] WHEN .. THEN .. [ELSE ..] END`
    Case(Option<Box<Expr>>, Vec<(Expr, Expr)>, Option<Box<Expr>>),
}

struct Item {
    expr: Expr,
    /// where the item starts
    at: (usize, usize),
    /// where its text is, with the alias (in bytes)
    at_text: (usize, usize),
    alias: Option<String>,
    /// the text of the item, its column name when there is no alias
    text: String,
}

struct Select {
    items: Vec<Item>,
    from: String,
    from_at: (usize, usize),
    filter: Option<Expr>,
    group: Vec<Expr>,
    group_at: Clause,
    having: Option<Expr>,
    order: Vec<(Expr, bool)>,
    order_at: Clause,
    limit: Option<usize>,
}

/// Where a list of expressions stands: each of them, and all of it with its keywords (in bytes).
#[derive(Default)]
struct Clause {
    items: Vec<(usize, usize)>,
    text: (usize, usize),
}

struct Parser<'a> {
    toks: Vec<Token>,
    pos: usize,
    text: &'a str,
    /// expression nesting depth, bounded like ES SQL's parser
    depth: usize,
    /// operators of chains in the expression so far
    chained: usize,
}

const MAX_EXPRESSION_DEPTH: usize = 200;
const MAX_CHAINED: usize = 1_000;
/// The longest statement of SQL and EQL (Elasticsearch limits those of ES|QL to a million characters).
pub(crate) const MAX_QUERY_BYTES: usize = 1_000_000;

fn too_large(limit: usize) -> EsError {
    EsError::parsing(format!(
        "SQL statement is too large, causing stack overflow when generating the parsing tree: [{limit}]"
    ))
}

const RESERVED: [&str; 26] = [
    "SELECT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT", "AND", "OR", "NOT", "IS", "NULL", "LIKE",
    "IN", "BETWEEN", "AS", "ASC", "DESC", "DISTINCT", "TRUE", "FALSE", "WHEN", "THEN", "ELSE", "END",
];

fn number_too_large(t: &Token, n: &str) -> EsError {
    EsError::parsing(format!("line {}:{}: Number [{n}] is too large", t.line, t.col + 1))
}

/// A minus (at `t`) before an expression.
fn negated(t: &Token, e: Expr) -> EsResult<Expr> {
    Ok(match e {
        Expr::Num(n) => Expr::Num(-n),
        Expr::Int(n) if -n < i64::MIN as i128 => return Err(number_too_large(t, &format!("-{n}"))),
        Expr::Int(n) => Expr::Int(-n),
        e => Expr::Neg(Box::new(e)),
    })
}

impl Parser<'_> {
    fn peek(&self) -> &Token {
        &self.toks[self.pos]
    }
    fn next(&mut self) -> Token {
        let t = self.toks[self.pos].clone();
        if self.pos + 1 < self.toks.len() {
            self.pos += 1;
        }
        t
    }
    fn is_kw(&self, kw: &str) -> bool {
        matches!(&self.peek().tok, Tok::Ident(s) if s.eq_ignore_ascii_case(kw))
    }
    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.is_kw(kw) {
            self.next();
            true
        } else {
            false
        }
    }
    fn is_sym(&self, s: &str) -> bool {
        self.peek().tok
            == Tok::Sym(match s {
                "(" => "(",
                ")" => ")",
                "," => ",",
                "*" => "*",
                _ => return false,
            })
    }
    fn err(&self, t: &Token, what: &str) -> EsError {
        let shown = match &t.tok {
            Tok::Ident(s) | Tok::Num(s) => s.clone(),
            Tok::Quoted(s) => format!("\"{s}\""),
            Tok::Str(s) => format!("'{s}'"),
            Tok::Sym(s) => s.to_string(),
            Tok::End => "<EOF>".into(),
        };
        EsError::parsing(format!("line {}:{}: {what} '{shown}'", t.line, t.col))
    }
    fn expect_sym(&mut self, s: &'static str) -> EsResult<()> {
        let t = self.next();
        if t.tok == Tok::Sym(s) {
            Ok(())
        } else {
            Err(self.err(&t, &format!("expecting '{s}', found")))
        }
    }

    fn select(&mut self) -> EsResult<Select> {
        let t = self.peek().clone();
        if !self.eat_kw("SELECT") {
            let mut e = EsError::parsing(format!(
                "line {}:{}: mismatched input '{}' expecting {{'DEBUG', 'DESC', 'DESCRIBE', 'EXPLAIN', 'SELECT', 'SHOW', 'SYS', 'WITH', '('}}",
                t.line,
                t.col,
                match &t.tok {
                    Tok::Ident(s) | Tok::Num(s) => s.clone(),
                    Tok::End => "<EOF>".into(),
                    other => format!("{other:?}"),
                }
            ));
            if matches!(&t.tok, Tok::Ident(s) if ["SHOW", "DESCRIBE", "DESC", "SYS", "EXPLAIN", "DEBUG", "WITH"].iter().any(|k| s.eq_ignore_ascii_case(k)))
            {
                e = EsError::unsupported("SQL commands other than SELECT");
            } else {
                e.extra.push((
                    "caused_by".into(),
                    json!({"type": "input_mismatch_exception", "reason": null}),
                ));
            }
            return Err(e);
        }
        if self.is_kw("DISTINCT") || self.is_kw("ALL") {
            return Err(EsError::unsupported("SELECT DISTINCT / ALL"));
        }
        let mut items = Vec::new();
        loop {
            let start = self.peek().clone();
            let expr = self.expr()?;
            let end = self.pos;
            let text = self.text[start.at.0..self.toks[end - 1].at.1].to_string();
            let bare = matches!(&self.peek().tok, Tok::Ident(s) if !RESERVED.iter().any(|k| s.eq_ignore_ascii_case(k)))
                || matches!(&self.peek().tok, Tok::Quoted(_));
            let alias = if self.eat_kw("AS") || bare {
                Some(self.ident()?.0)
            } else {
                None
            };
            items.push(Item {
                expr,
                alias,
                text,
                at: (start.line, start.col),
                at_text: (start.at.0, self.toks[self.pos - 1].at.1),
            });
            if self.peek().tok == Tok::Sym(",") {
                self.next();
                continue;
            }
            break;
        }
        let t = self.next();
        if !matches!(&t.tok, Tok::Ident(s) if s.eq_ignore_ascii_case("FROM")) {
            if t.tok == Tok::End {
                return Err(EsError::unsupported("SELECT without FROM"));
            }
            return Err(self.err(&t, "extraneous input"));
        }
        if self.is_sym("(") {
            return Err(EsError::unsupported("subqueries"));
        }
        let (from, from_at) = self.ident()?;
        if self.peek().tok == Tok::Sym(",") || self.is_kw("JOIN") {
            return Err(EsError::unsupported("joins"));
        }
        if matches!(&self.peek().tok, Tok::Ident(s) if !RESERVED.iter().any(|k| s.eq_ignore_ascii_case(k))) {
            return Err(EsError::unsupported("table aliases"));
        }
        let filter = if self.eat_kw("WHERE") { Some(self.expr()?) } else { None };
        let (mut group, mut group_at) = (Vec::new(), Clause::default());
        group_at.text.0 = self.peek().at.0;
        if self.eat_kw("GROUP") {
            if !self.eat_kw("BY") {
                let t = self.peek().clone();
                return Err(self.err(&t, "missing 'BY' at"));
            }
            loop {
                group_at.items.push((self.peek().line, self.peek().col));
                group.push(self.expr()?);
                if self.peek().tok == Tok::Sym(",") {
                    self.next();
                    continue;
                }
                break;
            }
            group_at.text.1 = self.toks[self.pos - 1].at.1;
        }
        let having = if self.eat_kw("HAVING") {
            Some(self.expr()?)
        } else {
            None
        };
        let (mut order, mut order_at) = (Vec::new(), Clause::default());
        order_at.text.0 = self.peek().at.0;
        if self.eat_kw("ORDER") {
            if !self.eat_kw("BY") {
                let t = self.peek().clone();
                return Err(self.err(&t, "missing 'BY' at"));
            }
            loop {
                order_at.items.push((self.peek().line, self.peek().col));
                let e = self.expr()?;
                let desc = if self.eat_kw("DESC") {
                    true
                } else {
                    self.eat_kw("ASC");
                    false
                };
                if self.is_kw("NULLS") {
                    return Err(EsError::unsupported("NULLS FIRST / LAST"));
                }
                order.push((e, desc));
                if self.peek().tok == Tok::Sym(",") {
                    self.next();
                    continue;
                }
                break;
            }
            order_at.text.1 = self.toks[self.pos - 1].at.1;
        }
        let mut limit = None;
        if self.eat_kw("LIMIT") {
            let t = self.next();
            match &t.tok {
                Tok::Num(n) => limit = Some(n.parse().map_err(|_| self.err(&t, "mismatched input"))?),
                Tok::Ident(s) if s.eq_ignore_ascii_case("ALL") => {}
                _ => return Err(self.err(&t, "mismatched input")),
            }
        }
        if self.peek().tok == Tok::Sym(";") {
            self.next();
        }
        let t = self.peek().clone();
        if t.tok != Tok::End {
            return Err(self.err(&t, "extraneous input"));
        }
        Ok(Select {
            items,
            from,
            from_at,
            filter,
            group,
            group_at,
            having,
            order,
            order_at,
            limit,
        })
    }

    fn ident(&mut self) -> EsResult<(String, (usize, usize))> {
        let t = self.next();
        match t.tok {
            Tok::Ident(s) | Tok::Quoted(s) => Ok((s, (t.line, t.col))),
            Tok::Str(s) => Ok((s, (t.line, t.col))),
            _ => Err(self.err(&t, "mismatched input")),
        }
    }

    /// One more operator in a chain (`a OR b OR c`): every one makes the tree a level taller.
    fn chain(&mut self) -> EsResult<()> {
        self.chained += 1;
        if self.chained > MAX_CHAINED {
            return Err(too_large(MAX_CHAINED));
        }
        Ok(())
    }

    fn expr(&mut self) -> EsResult<Expr> {
        if self.depth == 0 {
            self.chained = 0;
        }
        let mut l = self.and()?;
        while self.eat_kw("OR") {
            self.chain()?;
            let r = self.and()?;
            l = Expr::Or(Box::new(l), Box::new(r));
        }
        Ok(l)
    }
    fn and(&mut self) -> EsResult<Expr> {
        let mut l = self.not()?;
        while self.eat_kw("AND") {
            self.chain()?;
            let r = self.not()?;
            l = Expr::And(Box::new(l), Box::new(r));
        }
        Ok(l)
    }
    /// Counts one level of nesting for the duration of `f`.
    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> EsResult<T>) -> EsResult<T> {
        self.depth += 1;
        if self.depth > MAX_EXPRESSION_DEPTH {
            self.depth -= 1;
            return Err(too_large(MAX_EXPRESSION_DEPTH));
        }
        let r = f(self);
        self.depth -= 1;
        r
    }
    fn not(&mut self) -> EsResult<Expr> {
        self.nested(Self::not_inner)
    }
    fn not_inner(&mut self) -> EsResult<Expr> {
        if self.eat_kw("NOT") {
            return Ok(Expr::Not(Box::new(self.not()?)));
        }
        self.predicate()
    }
    fn additive(&mut self) -> EsResult<Expr> {
        let mut l = self.multiplicative()?;
        while let Tok::Sym(op @ ("+" | "-")) = self.peek().tok {
            self.next();
            self.chain()?;
            let r = self.multiplicative()?;
            l = Expr::Arith(op.chars().next().unwrap_or('+'), Box::new(l), Box::new(r));
        }
        Ok(l)
    }
    fn multiplicative(&mut self) -> EsResult<Expr> {
        let mut l = self.unary()?;
        while let Tok::Sym(op @ ("*" | "/" | "%")) = self.peek().tok {
            self.next();
            self.chain()?;
            let r = self.unary()?;
            l = Expr::Arith(op.chars().next().unwrap_or('*'), Box::new(l), Box::new(r));
        }
        Ok(l)
    }
    fn unary(&mut self) -> EsResult<Expr> {
        self.nested(Self::unary_inner)
    }
    fn unary_inner(&mut self) -> EsResult<Expr> {
        if self.peek().tok == Tok::Sym("-") {
            let t = self.next();
            let e = self.unary()?;
            return negated(&t, e);
        }
        if self.peek().tok == Tok::Sym("+") {
            self.next();
            return self.unary();
        }
        let mut e = self.primary()?;
        while self.peek().tok == Tok::Sym("::") {
            self.next();
            self.chain()?;
            let (t, _) = self.ident()?;
            e = Expr::Cast(Box::new(e), t.to_ascii_uppercase(), true);
        }
        Ok(e)
    }
    fn predicate(&mut self) -> EsResult<Expr> {
        let l = self.additive()?;
        if let Tok::Sym(op @ ("=" | "!=" | "<>" | "<" | ">" | "<=" | ">=")) = self.peek().tok {
            self.next();
            let r = self.additive()?;
            let op = if op == "<>" { "!=" } else { op };
            return Ok(Expr::Cmp(op, Box::new(l), Box::new(r)));
        }
        if self.eat_kw("IS") {
            let neg = self.eat_kw("NOT");
            if !self.eat_kw("NULL") {
                let t = self.peek().clone();
                return Err(self.err(&t, "mismatched input"));
            }
            return Ok(Expr::IsNull(Box::new(l), neg));
        }
        let neg = self.eat_kw("NOT");
        if self.eat_kw("LIKE") {
            let t = self.next();
            let Tok::Str(p) = t.tok else {
                return Err(self.err(&t, "mismatched input"));
            };
            if self.is_kw("ESCAPE") {
                return Err(EsError::unsupported("LIKE ... ESCAPE"));
            }
            return Ok(Expr::Like(Box::new(l), p, neg));
        }
        if self.is_kw("RLIKE") {
            return Err(EsError::unsupported("RLIKE"));
        }
        if self.eat_kw("IN") {
            self.expect_sym("(")?;
            let mut list = vec![self.additive()?];
            while self.peek().tok == Tok::Sym(",") {
                self.next();
                list.push(self.additive()?);
            }
            self.expect_sym(")")?;
            return Ok(Expr::In(Box::new(l), list, neg));
        }
        if self.eat_kw("BETWEEN") {
            let a = self.additive()?;
            if !self.eat_kw("AND") {
                let t = self.peek().clone();
                return Err(self.err(&t, "mismatched input"));
            }
            let b = self.additive()?;
            return Ok(Expr::Between(Box::new(l), Box::new(a), Box::new(b), neg));
        }
        if neg {
            let t = self.peek().clone();
            return Err(self.err(&t, "mismatched input"));
        }
        Ok(l)
    }
    fn primary(&mut self) -> EsResult<Expr> {
        self.nested(Self::primary_inner)
    }
    fn primary_inner(&mut self) -> EsResult<Expr> {
        let t = self.next();
        match t.tok.clone() {
            Tok::Num(n) if n.contains(['.', 'e', 'E']) => {
                if n.parse::<f64>().is_ok_and(f64::is_infinite) {
                    return Err(number_too_large(&t, &n));
                }
                Ok(Expr::Num(n.parse().map_err(|_| self.err(&t, "mismatched input"))?))
            }
            Tok::Num(n) => match n.parse::<i128>() {
                Ok(x) if x <= u64::MAX as i128 => Ok(Expr::Int(x)),
                _ => Err(number_too_large(&t, &n)),
            },
            Tok::Str(s) => Ok(Expr::Str(s)),
            Tok::Sym("*") => Ok(Expr::Star),
            Tok::Sym("-") => {
                let e = self.primary()?;
                negated(&t, e)
            }
            Tok::Sym("(") => {
                if self.is_kw("SELECT") {
                    return Err(EsError::unsupported("subqueries"));
                }
                let e = self.expr()?;
                self.expect_sym(")")?;
                Ok(e)
            }
            Tok::Quoted(s) => Ok(Expr::Col(s, (t.line, t.col))),
            Tok::Ident(s) => {
                let up = s.to_ascii_uppercase();
                match up.as_str() {
                    "NULL" => return Ok(Expr::Null),
                    "TRUE" => return Ok(Expr::Bool(true)),
                    "FALSE" => return Ok(Expr::Bool(false)),
                    "CAST" if self.peek().tok == Tok::Sym("(") => {
                        self.next();
                        let e = self.expr()?;
                        if !self.eat_kw("AS") {
                            let t = self.peek().clone();
                            return Err(self.err(&t, "mismatched input"));
                        }
                        let (ty, _) = self.ident()?;
                        self.expect_sym(")")?;
                        return Ok(Expr::Cast(Box::new(e), ty.to_ascii_uppercase(), false));
                    }
                    "CONVERT" if self.peek().tok == Tok::Sym("(") => {
                        self.next();
                        let e = self.expr()?;
                        self.expect_sym(",")?;
                        let (ty, _) = self.ident()?;
                        self.expect_sym(")")?;
                        let ty = ty.to_ascii_uppercase();
                        let ty = ty.strip_prefix("SQL_").unwrap_or(&ty).to_string();
                        return Ok(Expr::Cast(Box::new(e), ty, true));
                    }
                    "CASE" => {
                        let operand = if self.is_kw("WHEN") {
                            None
                        } else {
                            Some(Box::new(self.expr()?))
                        };
                        let mut arms = Vec::new();
                        while self.eat_kw("WHEN") {
                            let w = self.expr()?;
                            if !self.eat_kw("THEN") {
                                let t = self.peek().clone();
                                return Err(self.err(&t, "mismatched input"));
                            }
                            arms.push((w, self.expr()?));
                        }
                        let other = if self.eat_kw("ELSE") {
                            Some(Box::new(self.expr()?))
                        } else {
                            None
                        };
                        if !self.eat_kw("END") {
                            let t = self.peek().clone();
                            return Err(self.err(&t, "mismatched input"));
                        }
                        return Ok(Expr::Case(operand, arms, other));
                    }
                    "EXTRACT" | "INTERVAL" => {
                        return Err(EsError::unsupported(format!("SQL [{up}]")));
                    }
                    _ => {}
                }
                if self.peek().tok == Tok::Sym("(") {
                    self.next();
                    let distinct = self.eat_kw("DISTINCT");
                    let mut args = Vec::new();
                    if self.peek().tok != Tok::Sym(")") {
                        loop {
                            args.push(self.expr()?);
                            if self.peek().tok == Tok::Sym(",") {
                                self.next();
                                continue;
                            }
                            break;
                        }
                    }
                    self.expect_sym(")")?;
                    if matches!(up.as_str(), "RANDOM" | "RAND") && args.len() != 1 {
                        return Err(EsError::new(
                            400,
                            "parsing_exception",
                            format!(
                                "line {}:{}: error building [RANDOM]: expects exactly one argument",
                                t.line,
                                t.col + 1
                            ),
                        ));
                    }
                    return Ok(Expr::Func(up, distinct, args));
                }
                if RESERVED.iter().any(|k| *k == up) {
                    return Err(self.err(&t, "mismatched input"));
                }
                Ok(Expr::Col(s, (t.line, t.col)))
            }
            _ => Err(self.err(&t, "mismatched input")),
        }
    }
}

// ---------------------------------------------------------------- columns

/// The SQL type of a field.
fn sql_type(f: &FieldDef) -> Option<&'static str> {
    Some(match f.type_name() {
        "long" => "long",
        "integer" => "integer",
        "short" => "short",
        "byte" => "byte",
        "double" => "double",
        "float" => "float",
        "half_float" => "half_float",
        "scaled_float" => "scaled_float",
        "unsigned_long" => "unsigned_long",
        "keyword" | "wildcard" | "constant_keyword" => "keyword",
        "text" | "match_only_text" => "text",
        "boolean" => "boolean",
        "date" | "date_nanos" => "datetime",
        "ip" => "ip",
        "version" => "version",
        "geo_point" => "geo_point",
        "geo_shape" => "geo_shape",
        _ => return None,
    })
}

fn is_integer(t: &str) -> bool {
    matches!(t, "long" | "integer" | "short" | "byte" | "unsigned_long")
}

/// The fields of the target, with their SQL types: path → (type, field).
struct Schema {
    fields: crate::btree::BTreeMap<String, (&'static str, FieldDef)>,
    /// those that are of different types in the indices, with two of them
    mixed: crate::btree::BTreeMap<String, (&'static str, &'static str)>,
    /// the indices
    names: Vec<String>,
}

impl Schema {
    fn load(srv: &Server, from: &str, at: (usize, usize)) -> EsResult<Schema> {
        let cat = srv.cat();
        let indices = cat.resolve(from, true).unwrap_or_default();
        if indices.is_empty() {
            return Err(verification(vec![(at, format!("Unknown index [{from}]"))]));
        }
        Ok(Schema::of(&indices))
    }
    fn of(indices: &[rdb_common::sync::Arc<crate::index::Index>]) -> Schema {
        let mut fields: crate::btree::BTreeMap<String, (&'static str, FieldDef)> = Default::default();
        let mut mixed = crate::btree::BTreeMap::new();
        for i in indices {
            for (p, f) in &i.mapping().fields {
                if f.hidden {
                    continue;
                }
                if let Some(t) = sql_type(f) {
                    match fields.get(p) {
                        Some((of, _)) if *of != t => {
                            mixed.entry(p.clone()).or_insert((*of, t));
                        }
                        Some(_) => {}
                        None => {
                            fields.insert(p.clone(), (t, f.clone()));
                        }
                    }
                }
            }
        }
        fields.retain(|p, _| !mixed.contains_key(p));
        let names = indices.iter().map(|i| i.name.clone()).collect();
        Schema { fields, mixed, names }
    }
    fn col(&self, name: &str, at: (usize, usize)) -> EsResult<(&'static str, &FieldDef)> {
        if let Some((a, b)) = self.mixed.get(name) {
            let why = format!(
                "Cannot use field [{name}] due to ambiguities being mapped as [2] incompatible types: [{a}] and [{b}]"
            );
            return Err(verification(vec![(at, why)]));
        }
        match self.fields.get(name) {
            Some((t, f)) => Ok((t, f)),
            None => {
                let mut scored: Vec<(f64, &String)> = self
                    .fields
                    .keys()
                    // (a name that long is no slip of the pen)
                    .filter(|k| name.len() <= 100 && k.len() <= 200)
                    .take(10_000)
                    .map(|k| (similarity(name, k), k))
                    .filter(|(d, _)| *d >= 0.5)
                    .collect();
                scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(Ordering::Equal));
                let similar: Vec<&String> = scored.into_iter().map(|(_, k)| k).collect();
                // (the names, as a list and in the texts made of it)
                crate::memgov::made(4 * similar.iter().map(|k| k.len() + 2).sum::<usize>(), "<sql>");
                let hint = match similar.as_slice() {
                    [] => String::new(),
                    [one] => format!(", did you mean [{one}]?"),
                    many => format!(
                        ", did you mean any of [{}]?",
                        many.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")
                    ),
                };
                Err(verification(vec![(at, format!("Unknown column [{name}]{hint}"))]))
            }
        }
    }
    /// The keyword multi-field of a text field, or why there is not the one.
    fn exact(&self, c: &str) -> Result<String, String> {
        let of = self.fields.get(c).and_then(|(_, f)| f.alias_of.as_deref()).unwrap_or(c);
        let mut all = (self.fields.iter())
            .filter(|(p, (t, f))| f.source_path == of && *p != of && *t == "keyword" && f.alias_of.is_none());
        match (all.next(), all.next()) {
            (None, _) => Err(no_exact(c)),
            (Some((k, _)), None) => Ok(k.clone()),
            _ => Err(format!(
                "Multiple exact keyword candidates available for [{c}]; specify which one to use"
            )),
        }
    }

    /// The columns of `*`: the top fields in name order (multi-fields are left out).
    fn star(&self) -> Vec<String> {
        self.fields
            .iter()
            .filter(|(p, (_, f))| f.source_path == **p || f.alias_of.is_some())
            .map(|(p, _)| p.clone())
            .collect()
    }
}

/// Lucene's Levenshtein similarity (`1 - distance / longer length`), which Elasticsearch uses to suggest names.
fn similarity(a: &str, b: &str) -> f64 {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.iter().enumerate() {
        let mut cur = vec![i + 1; b.len() + 1];
        for (j, cb) in b.iter().enumerate() {
            cur[j + 1] = (prev[j] + usize::from(ca != cb)).min(prev[j + 1] + 1).min(cur[j] + 1);
        }
        prev = cur;
    }
    let longer = a.len().max(b.len()).max(1);
    1.0 - prev[b.len()] as f64 / longer as f64
}

/// More problems of a statement than this are not looked for: each may name every field of the index.
const MAX_PROBLEMS: usize = 1_000;

pub(crate) fn verification(problems: Vec<((usize, usize), String)>) -> EsError {
    crate::memgov::made(2 * problems.iter().map(|p| p.1.len() + 32).sum::<usize>(), "<sql>");
    let n = problems.len();
    let mut reason = format!("Found {n} problem{}", if n == 1 { "" } else { "s" });
    for ((l, c), p) in problems {
        reason.push_str(&format!("\nline {l}:{c}: {p}"));
    }
    EsError::new(400, "verification_exception", reason)
}

// ---------------------------------------------------------------- translation

/// A whole number of `long` or `unsigned_long`.
fn int_json(n: i128) -> J {
    match u64::try_from(n) {
        Ok(n) => json!(n),
        Err(_) => json!(n as i64),
    }
}

/// The number as a float of Java prints it: 1.1, not 1.10000002384185791015625.
fn float_json(x: f32) -> J {
    if !x.is_finite() {
        return real(x.into());
    }
    json!(crate::util_fmt::float_digits(x))
}

fn literal(e: &Expr) -> Option<J> {
    match e {
        Expr::Num(n) => Some(json!(n)),
        Expr::Int(n) => Some(int_json(*n)),
        Expr::Str(s) => Some(json!(s)),
        Expr::Bool(b) => Some(json!(b)),
        _ => None,
    }
}

/// The value of an expression of literals alone.
fn constant(e: &Expr) -> EsResult<Option<J>> {
    fn is(e: &Expr) -> bool {
        match e {
            Expr::Arith(_, a, b) | Expr::Cmp(_, a, b) => is(a) && is(b),
            Expr::Neg(a) | Expr::Cast(a, ..) => is(a),
            e => literal(e).is_some(),
        }
    }
    if literal(e).is_some() || !is(e) {
        return Ok(literal(e));
    }
    let seen = Types::default();
    let ty = |x: &Expr| expr_type(x, &|_, _| Err(String::new()), &|_| None, &written(e), Some(&seen));
    ty(e).map_err(|why| verification(vec![((1, 1), why)]))?;
    eval_scalar(e, &|_| J::Null, &|x| ty(x).unwrap_or("null")).map(Some)
}

fn not(q: J) -> J {
    json!({"bool": {"must_not": [q]}})
}

/// The operands of a chain of one operator (`a OR b OR c`), which the parser makes a tree as tall as the chain is long.
fn operands(e: &Expr) -> Vec<&Expr> {
    let or = matches!(e, Expr::Or(..));
    let (mut e, mut out) = (e, vec![]);
    while let (Expr::Or(a, b), true) | (Expr::And(a, b), false) = (e, or) {
        out.push(&**b);
        e = a;
    }
    out.push(e);
    out.reverse();
    out
}

/// Where the first column of an expression stands.
fn place(e: &Expr) -> Option<(usize, usize)> {
    match e {
        Expr::Col(_, at) => Some(*at),
        Expr::Cmp(_, a, b) => place(a).or_else(|| place(b)),
        Expr::Like(a, ..) | Expr::In(a, ..) => place(a),
        _ => None,
    }
}

/// A WHERE condition as a query.
fn condition(e: &Expr, schema: &Schema) -> EsResult<J> {
    // (apart from the conditions on columns: what those need would stand on the stack for every level)
    match e {
        Expr::And(..) | Expr::Or(..) => {
            let of = |e: &&Expr| condition(e, schema);
            let all = operands(e).iter().map(of).collect::<EsResult<Vec<J>>>()?;
            Ok(match e {
                Expr::And(..) => json!({"bool": {"filter": all}}),
                _ => json!({"bool": {"should": all, "minimum_should_match": 1}}),
            })
        }
        Expr::Not(a) => match &**a {
            // (a missing value is neither true nor false)
            Expr::Col(c, at) => {
                schema.col(c, *at)?;
                Ok(json!({"term": {c: {"value": false}}}))
            }
            Expr::Not(b) if !matches!(**b, Expr::Col(..)) => condition(b, schema),
            Expr::And(..) | Expr::Or(..) => {
                let of = |e: &&Expr| condition(&Expr::Not(Box::new((*e).clone())), schema);
                let all = operands(a).iter().map(of).collect::<EsResult<Vec<J>>>()?;
                Ok(match &**a {
                    Expr::Or(..) => json!({"bool": {"filter": all}}),
                    _ => json!({"bool": {"should": all, "minimum_should_match": 1}}),
                })
            }
            a => match opposite(a) {
                Some(e) => condition(&e, schema),
                None => condition(a, schema).map(not),
            },
        },
        e => single_condition(e, schema),
    }
}

/// The condition that is true where `e` is false: neither is where a value is missing.
fn opposite(e: &Expr) -> Option<Expr> {
    Some(match e {
        Expr::Cmp(op, a, b) => {
            let op = match *op {
                "=" => "!=",
                "!=" => "=",
                "<" => ">=",
                ">=" => "<",
                ">" => "<=",
                "<=" => ">",
                _ => return None,
            };
            Expr::Cmp(op, a.clone(), b.clone())
        }
        Expr::IsNull(a, no) => Expr::IsNull(a.clone(), !no),
        Expr::In(a, l, no) => Expr::In(a.clone(), l.clone(), !no),
        Expr::Between(a, b, c, no) => Expr::Between(a.clone(), b.clone(), c.clone(), !no),
        _ => return None,
    })
}

fn single_condition(e: &Expr, schema: &Schema) -> EsResult<J> {
    let column = |e: &Expr| -> EsResult<String> {
        match e {
            Expr::Col(c, at) => schema.col(c, *at).map(|_| c.clone()),
            _ => Err(EsError::unsupported("conditions other than on a column and a literal")),
        }
    };
    let exact = |c: &str| -> EsResult<String> {
        // (text is compared through its keyword multi-field, as Elasticsearch does)
        match schema.fields.get(c) {
            Some(("text", _)) => schema.exact(c).map_err(|why| {
                let of = match e {
                    Expr::Cmp(..) => "first argument field",
                    _ => "field",
                };
                let what = format!("[{}] cannot operate on {of} of data type [text]: {why}", written(e));
                verification(vec![(place(e).unwrap_or((1, 1)), what)])
            }),
            _ => Ok(c.to_string()),
        }
    };
    Ok(match e {
        Expr::Bool(true) => json!({"match_all": {}}),
        Expr::Bool(false) => json!({"match_none": {}}),
        Expr::Cmp(op, l, r) => {
            let (col, lit, op) = match (constant(l)?, constant(r)?) {
                (None, Some(v)) => (column(l)?, v, *op),
                (Some(v), None) => {
                    let flipped = match *op {
                        "<" => ">",
                        ">" => "<",
                        "<=" => ">=",
                        ">=" => "<=",
                        o => o,
                    };
                    (column(r)?, v, flipped)
                }
                _ => return Err(EsError::unsupported("conditions other than on a column and a literal")),
            };
            match op {
                "=" => json!({"term": {exact(&col)?: {"value": lit}}}),
                "!=" => not(json!({"term": {exact(&col)?: {"value": lit}}})),
                // (a range looks at the terms of a text field, as Elasticsearch does)
                _ => {
                    let k = match op {
                        "<" => "lt",
                        ">" => "gt",
                        "<=" => "lte",
                        _ => "gte",
                    };
                    json!({"range": {col: {k: lit}}})
                }
            }
        }
        Expr::IsNull(a, neg) => {
            let q = json!({"exists": {"field": column(a)?}});
            if *neg {
                q
            } else {
                not(q)
            }
        }
        Expr::Like(a, p, neg) => {
            let col = exact(&column(a)?)?;
            let mut w = String::new();
            for ch in p.chars() {
                match ch {
                    '%' => w.push('*'),
                    '_' => w.push('?'),
                    '*' | '?' | '\\' => {
                        w.push('\\');
                        w.push(ch);
                    }
                    c => w.push(c),
                }
            }
            let q = json!({"wildcard": {col: {"value": w}}});
            if *neg {
                not(q)
            } else {
                q
            }
        }
        Expr::In(a, list, neg) => {
            let col = exact(&column(a)?)?;
            let values = list
                .iter()
                .map(|x| constant(x)?.ok_or_else(|| EsError::unsupported("IN with values other than literals")))
                .collect::<EsResult<Vec<_>>>()?;
            let q = json!({"terms": {col: values}});
            if *neg {
                not(q)
            } else {
                q
            }
        }
        Expr::Between(a, lo, hi, neg) => {
            let (Some(lo), Some(hi)) = (constant(lo)?, constant(hi)?) else {
                return Err(EsError::unsupported("BETWEEN with values other than literals"));
            };
            let q = json!({"range": {column(a)?: {"gte": lo, "lte": hi}}});
            if *neg {
                not(q)
            } else {
                q
            }
        }
        Expr::Func(f, false, args) if f == "MATCH" => match args.as_slice() {
            [c @ Expr::Col(..), Expr::Str(text)] => json!({"match": {column(c)?: {"query": text}}}),
            [Expr::Str(fields), Expr::Str(text)] => {
                let fs: Vec<&str> = fields.split(',').map(str::trim).collect();
                json!({"multi_match": {"query": text, "fields": fs}})
            }
            _ => return Err(EsError::unsupported("MATCH with options")),
        },
        Expr::Func(f, false, args) if f == "QUERY" => match args.as_slice() {
            [Expr::Str(text)] => json!({"query_string": {"query": text}}),
            _ => return Err(EsError::unsupported("QUERY with options")),
        },
        Expr::Col(..) => {
            // a boolean column on its own
            json!({"term": {column(e)?: {"value": true}}})
        }
        _ => return Err(EsError::unsupported("this SQL condition")),
    })
}

// ---------------------------------------------------------------- execution

/// A column of the result.
struct Column {
    name: String,
    typ: &'static str,
    kind: Kind,
}

enum Kind {
    Field(String),
    Group(usize),
    /// aggregate: function, field (None for `COUNT(*)`)
    Agg(String, Option<String>),
    /// a scalar expression (of columns, or in grouped queries of group keys and aggregates)
    Expr(Expr),
}

/// An aggregate call → (function, field, type) of the aggregation computing it.
fn agg_spec(
    schema: &Schema,
    f: &str,
    distinct: bool,
    args: &[Expr],
    text: &str,
) -> Result<(String, Option<String>, &'static str), (Option<(usize, usize)>, String)> {
    match (f, args) {
        ("COUNT", [Expr::Star]) if !distinct => Ok(("COUNT".into(), None, "long")),
        (_, [Expr::Col(c, at)]) => {
            let t = schema
                .col(c, *at)
                .map(|(t, _)| t)
                .map_err(|e| (Some(*at), problem_text(&e)))?;
            let numeric = numeric(t);
            let mut field = c.clone();
            if t == "text" && f == "COUNT" {
                field = schema.exact(c).map_err(|why| {
                    let what = format!("[{text}] cannot operate on field of data type [text]: {why}");
                    (None, what)
                })?;
            }
            let (func, typ) = match (f, distinct) {
                ("COUNT", false) => ("COUNT_FIELD", "long"),
                ("COUNT", true) => ("COUNT_DISTINCT", "long"),
                (_, true) => return Err((None, format!("\u{0}{f}(DISTINCT ...)"))),
                ("SUM", _) if numeric => (
                    "SUM",
                    if is_integer(t) && t != "unsigned_long" {
                        "long"
                    } else {
                        "double"
                    },
                ),
                ("AVG", _) if numeric => ("AVG", "double"),
                ("MIN", _) if numeric || t == "datetime" => ("MIN", t),
                ("MAX", _) if numeric || t == "datetime" => ("MAX", t),
                ("MIN" | "MAX", _) if matches!(t, "keyword" | "text") => {
                    return Err((None, format!("\u{0}{f} of a column of type [{t}]")))
                }
                _ => {
                    return Err((
                        None,
                        format!("argument of [{text}] must be [numeric], found value [{c}] type [{t}]"),
                    ))
                }
            };
            Ok((func.into(), Some(field), typ))
        }
        _ => Err((None, format!("\u{0}this use of {f}"))),
    }
}

/// Why a text field cannot be sorted by, grouped by or counted.
pub fn no_exact(c: &str) -> String {
    format!("No keyword/multi-field defined exact matches for [{c}]; define one or use MATCH/QUERY instead")
}

/// The aggregation of a function over a field.
fn agg_body(func: &str, field: &str) -> J {
    let name = match func {
        "COUNT_FIELD" => "value_count",
        "COUNT_DISTINCT" => "cardinality",
        // (the sum of no values is null)
        "SUM" => "stats",
        "AVG" => "avg",
        "MIN" => "min",
        _ => "max",
    };
    json!({name: {"field": field}})
}

/// The value of an aggregate of type `typ` in a bucket; `key`: the name of its aggregation.
fn agg_result(bucket: &J, key: &str, func: &str, typ: &str) -> J {
    if func == "COUNT" {
        return bucket["doc_count"].clone();
    }
    let a = &bucket[key];
    let v = match func {
        "SUM" if a["count"] == json!(0) => &J::Null,
        "SUM" => &a["sum"],
        _ => &a["value"],
    };
    match typ {
        _ if v.is_null() => J::Null,
        "datetime" => date_text(v),
        // (2^63 is the double nearest to the largest `long`)
        "unsigned_long" => v.as_f64().map_or(J::Null, |f| match f <= i64::MAX as f64 {
            true => json!(f as i64),
            false => json!(f as u64),
        }),
        t if is_integer(t) => v.as_f64().map_or(J::Null, |f| json!(f as i64)),
        _ => v.clone(),
    }
}

/// The message of a column problem without its place.
fn problem_text(e: &EsError) -> String {
    match e.reason.split_once('\n').map(|(_, p)| p.to_string()) {
        Some(p) => p.split_once(": ").map(|(_, r)| r.to_string()).unwrap_or(p),
        None => e.reason.clone(),
    }
}

fn has_agg(e: &Expr) -> bool {
    match e {
        Expr::Func(f, _, args) => AGGREGATES.contains(&f.as_str()) || args.iter().any(has_agg),
        Expr::Arith(_, a, b) | Expr::Cmp(_, a, b) | Expr::And(a, b) | Expr::Or(a, b) => has_agg(a) || has_agg(b),
        Expr::Neg(a) | Expr::Not(a) | Expr::IsNull(a, _) | Expr::Cast(a, _, _) => has_agg(a),
        Expr::Case(o, arms, other) => {
            o.as_deref().is_some_and(has_agg)
                || arms.iter().any(|(w, v)| has_agg(w) || has_agg(v))
                || other.as_deref().is_some_and(has_agg)
        }
        _ => false,
    }
}

/// The columns an expression reads.
fn columns_in<'a>(e: &'a Expr, out: &mut Vec<&'a str>) {
    match e {
        Expr::Col(c, _) => out.push(c),
        Expr::Func(_, _, args) => args.iter().for_each(|a| columns_in(a, out)),
        Expr::Arith(_, a, b) | Expr::Cmp(_, a, b) | Expr::And(a, b) | Expr::Or(a, b) => {
            columns_in(a, out);
            columns_in(b, out);
        }
        Expr::Neg(a) | Expr::Not(a) | Expr::IsNull(a, _) | Expr::Cast(a, _, _) => columns_in(a, out),
        Expr::Case(o, arms, other) => {
            for (w, v) in arms {
                columns_in(w, out);
                columns_in(v, out);
            }
            o.iter().chain(other).for_each(|a| columns_in(a, out));
        }
        _ => {}
    }
}

/// A value of a row: a column may stand in the statement any number of times, each has a copy.
fn counted(v: J) -> J {
    crate::memgov::made(std::mem::size_of::<J>() + crate::util::json_heap(&v), "<sql>");
    v
}

fn date_text(v: &J) -> J {
    match crate::index::parse_date(v) {
        Some(ms) => J::String(crate::util_fmt::date_string(ms)),
        None => v.clone(),
    }
}

/// A value as the column type gives it.
fn shape(v: J, typ: &str, name: &str, lenient: bool) -> EsResult<J> {
    let v = match v {
        J::Array(mut a) if a.len() <= 1 => a.pop().unwrap_or(J::Null),
        J::Array(a) if lenient => a.into_iter().next().unwrap_or(J::Null),
        J::Array(_) => {
            return Err(EsError::new(
                400,
                "invalid_argument_exception",
                format!("Arrays (returned by [{name}]) are not supported"),
            ))
        }
        v => v,
    };
    Ok(match (typ, &v) {
        (_, J::Null) => J::Null,
        // (asked for in the format it is printed in)
        ("datetime", J::String(_)) => v,
        ("datetime", _) => date_text(&v),
        // (the key of a group)
        ("boolean", J::Number(n)) => J::Bool(n.as_i64() != Some(0)),
        (t, J::String(s)) if is_integer(t) => s.parse::<i64>().map(J::from).unwrap_or(v),
        (t, J::Number(n)) if is_integer(t) => match n.as_f64() {
            Some(f) if n.is_f64() => json!(f as i64),
            _ => v,
        },
        ("double" | "float" | "half_float" | "scaled_float", J::String(s)) => {
            s.parse::<f64>().map(|f| json!(f)).unwrap_or(v)
        }
        ("double" | "float" | "half_float" | "scaled_float", J::Number(n)) => json!(n.as_f64().unwrap_or(0.0)),
        _ => v,
    })
}

/// The order of two doubles as Java has it: what is no number is above all others.
fn order(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
}

/// The order of two values where there is one. A text beside a number is the number it says, as in Elasticsearch.
fn compare(a: &J, b: &J) -> Option<Ordering> {
    match (a, b) {
        (J::String(s), J::Number(_)) => Some(order(crate::esql::java_f64(s)?, num(b)?)),
        (J::Number(_), J::String(s)) => Some(order(num(a)?, crate::esql::java_f64(s)?)),
        (J::String(_), J::String(_))
        | (J::Number(_), J::Number(_))
        | (J::Bool(_), J::Bool(_))
        | (J::Null, _)
        | (_, J::Null) => Some(cmp_values(a, b)),
        _ => None,
    }
}

fn cmp_values(a: &J, b: &J) -> Ordering {
    match (a, b) {
        (J::Null, J::Null) => Ordering::Equal,
        (J::Null, _) => Ordering::Less,
        (_, J::Null) => Ordering::Greater,
        (J::Number(x), J::Number(y)) if !x.is_f64() && !y.is_f64() => match (x.as_i64(), y.as_i64()) {
            (Some(x), Some(y)) => x.cmp(&y),
            (None, None) => x.as_u64().cmp(&y.as_u64()),
            // (the one above the range of `long`)
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
        },
        (J::String(x), J::String(y)) => x.cmp(y),
        (J::Bool(x), J::Bool(y)) => x.cmp(y),
        // (an infinity has a text for a value, see [`real`])
        _ => match (num(a), num(b)) {
            (Some(x), Some(y)) => order(x, y),
            _ => Ordering::Equal,
        },
    }
}

/// The body of a request in the messages of its errors.
const NAME: &str = "sql/query";

/// What a statement gives.
enum Given {
    Page(Page),
    /// the search it is, for `_sql/translate`
    Search(J),
}

/// A part of a result.
struct Page {
    columns: Vec<Column>,
    rows: Vec<Vec<J>>,
    next: Option<Next>,
    /// the indices that were read
    names: Vec<String>,
}

/// Where the next part of a result comes from.
enum Next {
    /// a point in time, whose searches go on after these values
    Search(After),
    /// the rows themselves, which had to be sorted here
    Rows(Vec<Vec<J>>),
}

/// Where a statement goes on.
#[derive(Clone)]
struct After {
    pit: String,
    values: J,
    /// the rows that `LIMIT` leaves
    left: Option<usize>,
    /// the columns that `*` stood for
    star: Vec<String>,
}

/// A point in time over what a statement reads: closed at the end, unless a client goes on with it.
struct Held<'a> {
    srv: &'a Server,
    id: String,
    close: bool,
}

impl<'a> Held<'a> {
    fn open(srv: &'a Server, from: &str, keep: &str) -> EsResult<Held<'a>> {
        let path = format!("/{}/_pit", crate::util::url_encode(from));
        let r = srv.dispatch("POST", &path, vec![("keep_alive".into(), keep.into())], &J::Null)?;
        let id = r["id"].as_str().unwrap_or_default().to_string();
        Ok(Held { srv, id, close: true })
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        if self.close {
            let _firm = rdb_common::sync::Firm::new();
            self.srv.drop_pit(&self.id);
        }
    }
}

/// A search of a statement: in its point in time, if it has one.
fn search(srv: &Server, from: &str, held: Option<&Held>, keep: &str, mut body: J) -> EsResult<J> {
    let path = match held {
        Some(h) => {
            body["pit"] = json!({"id": h.id, "keep_alive": keep});
            "/_search".to_string()
        }
        None => format!("/{}/_search", crate::util::url_encode(from)),
    };
    crate::join::whole(srv.dispatch("POST", &path, vec![], &body)?)
}

/// The column that a whole number of literals says in `ORDER BY` or `GROUP BY`, from 0.
fn ordinal_of(e: &Expr, columns: usize, clause: &Clause, i: usize, text: &str) -> EsResult<Option<usize>> {
    let n = match constant(e)?.as_ref().and_then(whole) {
        Some(n) => n,
        None => return Ok(None),
    };
    match usize::try_from(n) {
        Ok(n) if (1..=columns).contains(&n) => Ok(Some(n - 1)),
        _ => {
            let why = format!(
                "Invalid ordinal [{n}] specified in [{}] (valid range is [1, {columns}])",
                &text[clause.text.0..clause.text.1]
            );
            Err(verification(vec![(clause.items[i], why)]))
        }
    }
}

/// Runs a statement, or goes on with one.
fn run(srv: &Server, ask: &Ask, at: Option<After>) -> EsResult<Given> {
    let text = ask.query.as_str();
    if text.len() > MAX_QUERY_BYTES {
        return Err(EsError::parsing(format!(
            "SQL statement is too large: [{}] bytes, the limit is [{MAX_QUERY_BYTES}]",
            text.len()
        )));
    }
    let (fetch, lenient) = (ask.fetch, ask.lenient);
    let mut p = Parser {
        toks: lex(text)?,
        pos: 0,
        text,
        depth: 0,
        chained: 0,
    };
    let mut sel = p.select()?;
    let mut schema = match &at {
        Some(a) => {
            let indices = srv.pit_indices(&a.pit)?;
            if indices.is_empty() {
                return Err(page::no_context(&a.pit));
            }
            crate::scope::still_read(srv, indices.iter().map(|i| i.name.as_str()))?;
            Schema::of(&indices)
        }
        None => {
            let named = crate::scope::narrow(srv, "POST", "_sql", Some(&sel.from)).map_err(|e| match e.status {
                // (what the caller may not read does not exist for it)
                403 => verification(vec![(sel.from_at, format!("Unknown index [{}]", sel.from))]),
                _ => e,
            })?;
            if let Some(named) = named {
                let named = named.into_owned();
                sel.from = named;
            }
            Schema::load(srv, &sel.from, sel.from_at)?
        }
    };
    let names = std::mem::take(&mut schema.names);
    let schema = schema;
    let star = match &at {
        // (a field may have come since)
        Some(a) => a.star.clone(),
        None if sel.items.iter().any(|i| i.expr == Expr::Star) => schema.star(),
        None => vec![],
    };

    let is_agg =
        |e: &Expr| matches!(e, Expr::Func(f, _, _) if matches!(f.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX"));
    let grouped = !sel.group.is_empty() || sel.items.iter().any(|i| has_agg(&i.expr));

    // group keys
    let mut groups = Vec::new();
    for (n, g) in sel.group.iter().enumerate() {
        let g = match ordinal_of(g, sel.items.len(), &sel.group_at, n, text)? {
            Some(i) if has_agg(&sel.items[i].expr) => {
                let (i, item) = (i + 1, &sel.items[i]);
                let why = format!(
                    "Ordinal [{i}] in [{}] refers to an invalid argument, aggregate function [{}]",
                    &text[sel.group_at.text.0..sel.group_at.text.1],
                    &text[item.at_text.0..item.at_text.1]
                );
                return Err(verification(vec![(sel.group_at.items[n], why)]));
            }
            Some(i) => &sel.items[i].expr,
            None => g,
        };
        // (a column of the index comes before a name that the result gives to one)
        let named = match g {
            Expr::Col(c, _) if !schema.fields.contains_key(c) && !schema.mixed.contains_key(c) => {
                sel.items.iter().find(|i| i.alias.as_ref() == Some(c))
            }
            _ => None,
        };
        let g = match named {
            Some(i) if is_agg(&i.expr) => {
                let what = written(&i.expr);
                let name = what.split('(').next().unwrap_or_default();
                let why = format!("Cannot use an aggregate [{name}] for grouping");
                return Err(verification(vec![(i.at, why)]));
            }
            Some(i) => &i.expr,
            None => g,
        };
        match g {
            Expr::Col(c, at) => {
                let (t, _) = schema.col(c, *at)?;
                let mut field = c.clone();
                if t == "text" {
                    // (grouped by its keyword multi-field)
                    field = schema.exact(c).map_err(|why| {
                        let what = format!("Field [{c}] of data type [text] cannot be used for grouping; {why}");
                        verification(vec![(*at, what)])
                    })?;
                }
                groups.push((c.clone(), t, field));
            }
            _ => return Err(EsError::unsupported("GROUP BY other than columns")),
        }
    }

    if groups.len() > crate::aggs::MOST_SOURCES {
        return Err(EsError::illegal(format!(
            "GROUP BY has [{}] columns, more than the limit of [{}]",
            groups.len(),
            crate::aggs::MOST_SOURCES
        )));
    }
    let not_grouped = |c: &str| {
        crate::memgov::made(3 * groups.iter().map(|g| g.0.len() + 32).sum::<usize>(), "<sql>");
        let names: Vec<&str> = groups.iter().map(|g| g.0.as_str()).collect();
        format!("Cannot use non-grouped column [{c}], expected [{}]", names.join(", "))
    };

    // typing of scalar expressions: aggregates inside them become hidden aggregations `x{j}`
    let hidden: std::cell::RefCell<Vec<(Expr, String, Option<String>, &'static str)>> = Default::default();
    let bad_at: std::cell::Cell<Option<(usize, usize)>> = Default::default();
    let col_ty = |c: &str, at: (usize, usize)| -> Result<&'static str, String> {
        let t = schema.col(c, at).map(|(t, _)| t).map_err(|e| {
            bad_at.set(Some(at));
            problem_text(&e)
        })?;
        if grouped && !groups.iter().any(|(g, _, _)| g == c) {
            bad_at.set(Some(at));
            return Err(not_grouped(c));
        }
        Ok(t)
    };
    let agg_ty = |e: &Expr| -> Option<Result<&'static str, String>> {
        let Expr::Func(f, distinct, args) = e else { return None };
        if !grouped {
            return None;
        }
        let plain = unplaced(e);
        crate::util::paced(1 + hidden.borrow().len());
        if let Some(h) = hidden.borrow().iter().find(|h| h.0 == plain) {
            return Some(Ok(h.3));
        }
        Some(match agg_spec(&schema, f, *distinct, args, &written(e)) {
            Ok((func, field, t)) => {
                hidden.borrow_mut().push((plain, func, field, t));
                Ok(t)
            }
            Err((at, m)) => {
                bad_at.set(at);
                Err(m)
            }
        })
    };
    // columns
    let mut columns = Vec::new();
    let mut problems = Vec::new();
    for item in &sel.items {
        if problems.len() >= MAX_PROBLEMS {
            break;
        }
        crate::memgov::made(std::mem::size_of::<Column>() + 2 * item.text.len() + 64, "<sql>");
        crate::memgov::grow(&columns, 1, "<sql>");
        crate::util::paced(1 + groups.len());
        match &item.expr {
            Expr::Star if !grouped => {
                for c in star.iter().cloned() {
                    crate::memgov::made(std::mem::size_of::<Column>() + 3 * c.len() + 64, "<sql>");
                    let t = schema.col(&c, item.at)?.0;
                    crate::memgov::grow(&columns, 1, "<sql>");
                    columns.push(Column {
                        name: c.clone(),
                        typ: t,
                        kind: Kind::Field(c),
                    });
                }
            }
            Expr::Col(c, at) => match schema.col(c, *at) {
                Ok((t, _)) => {
                    let kind = if grouped {
                        match groups.iter().position(|(g, _, _)| g == c) {
                            Some(i) => Kind::Group(i),
                            None => {
                                problems.push((*at, not_grouped(c)));
                                continue;
                            }
                        }
                    } else {
                        Kind::Field(c.clone())
                    };
                    columns.push(Column {
                        name: item.alias.clone().unwrap_or(c.clone()),
                        typ: t,
                        kind,
                    });
                }
                Err(e) => {
                    if let Some(p) = e.reason.split_once('\n').map(|(_, p)| p.to_string()) {
                        let rest = p.split_once(": ").map(|(_, r)| r.to_string()).unwrap_or(p);
                        problems.push((*at, rest));
                    }
                }
            },
            Expr::Func(f, distinct, args) if is_agg(&item.expr) => {
                let name = item.alias.clone().unwrap_or_else(|| item.text.clone());
                match agg_spec(&schema, f, *distinct, args, &item.text) {
                    Ok((func, field, typ)) => columns.push(Column {
                        name,
                        typ,
                        kind: Kind::Agg(func, field),
                    }),
                    Err((_, m)) if m.starts_with('\u{0}') => return Err(EsError::unsupported(&m[1..])),
                    Err((at, m)) => problems.push((at.unwrap_or(item.at), m)),
                }
            }
            Expr::Star => return Err(EsError::unsupported("* in an aggregate query")),
            e => {
                bad_at.set(None);
                match expr_type(e, &col_ty, &agg_ty, &item.text, None) {
                    Ok(typ) => {
                        let name = match (&item.alias, e) {
                            (Some(a), _) => a.clone(),
                            (None, Expr::Cast(inner, _, true)) => written(inner),
                            _ => item.text.clone(),
                        };
                        columns.push(Column {
                            name,
                            typ: if typ == "null" { "null" } else { typ },
                            kind: Kind::Expr(e.clone()),
                        });
                    }
                    Err(m) if m.starts_with('\u{0}') => return Err(EsError::unsupported(&m[1..])),
                    Err(m) => problems.push((bad_at.get().unwrap_or(item.at), m)),
                }
            }
        }
    }
    if !problems.is_empty() {
        return Err(verification(problems));
    }
    let mut query = match &sel.filter {
        Some(f) => condition(f, &schema)?,
        None => json!({"match_all": {}}),
    };
    if let Some(f) = &ask.filter {
        query = json!({"bool": {"must": [query], "filter": [f]}});
    }
    let mut left = match &at {
        Some(a) => a.left,
        None => sel.limit,
    };
    let keep = ask.keep_page.as_str();
    let going_on = at.is_some();
    let mut after = at.as_ref().map(|a| a.values.clone());
    let mut held = at.map(|a| Held {
        srv,
        id: a.pit,
        // (the client may try again)
        close: false,
    });
    // (the searches of a part are made again if another one follows: all of them are of one point in time then)
    let followed = |held: &mut Option<Held>, values: J, left: Option<usize>, star: Vec<String>| {
        held.as_mut().map(|h| {
            h.close = false;
            Next::Search(After {
                pit: h.id.clone(),
                values,
                left,
                star,
            })
        })
    };

    let mut rows: Vec<Vec<J>> = Vec::new();
    if !grouped {
        if sel.having.is_some() {
            return Err(EsError::unsupported("HAVING without grouping"));
        }
        let mut sort = Vec::new();
        // (by a column a second time changes nothing)
        let mut sorted_by = std::collections::HashSet::new();
        for (n, (e, desc)) in sel.order.iter().enumerate() {
            crate::util::paced(1 + columns.len());
            let ordinal = ordinal_of(e, columns.len(), &sel.order_at, n, text)?;
            match e {
                e if ordinal.is_some() || matches!(e, Expr::Col(..)) => {
                    let at = &sel.order_at.items[n];
                    // (the names of the result come first)
                    let column = match (e, ordinal) {
                        (Expr::Col(c, _), None) => columns.iter().find(|x| &x.name == c),
                        (_, i) => i.map(|i| &columns[i]),
                    };
                    let mut name = match (column.map(|x| (&x.kind, &x.name)), e) {
                        (Some((Kind::Field(f), _)), _) => f.clone(),
                        (Some((_, c)), _) => {
                            return Err(EsError::unsupported(format!(
                                "ORDER BY of the column [{c}], which is computed"
                            )))
                        }
                        (None, Expr::Col(c, at)) => schema.col(c, *at).map(|_| c.clone())?,
                        (None, _) => continue,
                    };
                    if schema.fields.get(&name).is_some_and(|f| f.0 == "text") {
                        name = schema.exact(&name).map_err(|why| {
                            let what = format!("ORDER BY cannot be applied to field of data type [text]: {why}");
                            verification(vec![(*at, what)])
                        })?;
                    }
                    if !sorted_by.insert(name.clone()) {
                        continue;
                    }
                    let order = if *desc { "desc" } else { "asc" };
                    let missing = if *desc { "_first" } else { "_last" };
                    let mut by = json!({"order": order, "missing": missing});
                    // (an index without the field has rows, too)
                    if let Some(f) = schema.fields.get(&name) {
                        by["unmapped_type"] = if f.0 == "datetime" { "date" } else { f.0 }.into();
                    }
                    sort.push(json!({name: by}));
                }
                Expr::Func(f, ..) if f == "SCORE" && !sorted_by.insert("_score".into()) => {}
                Expr::Func(f, ..) if f == "SCORE" => {
                    sort.push(json!({"_score": {"order": if *desc {"desc"} else {"asc"}}}))
                }
                // (the same for every row)
                Expr::Null => {}
                e if constant(e)?.is_some() => {}
                _ => return Err(EsError::unsupported("ORDER BY other than columns")),
            }
        }
        let size = left.map_or(fetch, |l| l.min(fetch));
        let mut read = Vec::new();
        for c in &columns {
            match &c.kind {
                Kind::Field(f) => read.push(f.as_str()),
                Kind::Expr(e) => columns_in(e, &mut read),
                _ => {}
            }
        }
        let mut seen = std::collections::HashSet::new();
        read.retain(|f| seen.insert(*f));
        let read: Vec<J> = read
            .into_iter()
            .map(|f| match schema.fields.get(f).map_or("", |f| f.0) {
                "datetime" => json!({"field": f, "format": "strict_date_optional_time_nanos"}),
                "geo_point" | "geo_shape" => json!({"field": f, "format": "wkt"}),
                _ => json!({"field": f}),
            })
            .collect();
        if ask.translate {
            let found = translate::Found::new(ask, &sel, &schema)?;
            return found.rows(size, read, sort).map(Given::Search);
        }
        let (hits, more) = loop {
            let mut req = json!({
                "size": size, "query": query, "track_total_hits": false, "_source": false, "fields": read,
            });
            req["sort"] = match (sort.is_empty(), &held) {
                (true, Some(_)) => json!(["_shard_doc"]),
                (true, None) => json!(["_doc"]),
                _ => J::Array(sort.clone()),
            };
            if let Some(a) = &after {
                req["search_after"] = a.clone();
            }
            let mut res = search(srv, &sel.from, held.as_ref(), keep, req)?;
            let hits = match res["hits"]["hits"].take() {
                J::Array(h) => h,
                _ => vec![],
            };
            // (a full page may be the last one: then an empty one follows, as in Elasticsearch)
            let more = size > 0 && hits.len() == size && left.is_none_or(|l| l > size);
            if !more || held.is_some() {
                break (hits, more);
            }
            held = Some(Held::open(srv, &sel.from, keep)?);
        };
        // (nothing of the expressions moves from here on)
        let seen = Types::default();
        let types = |x: &Expr| expr_type(x, &col_ty, &agg_ty, "", Some(&seen)).unwrap_or("null");
        for h in &hits {
            crate::util::in_time();
            let mut row = Vec::with_capacity(columns.len());
            let field = |f: &str, typ: &str| -> EsResult<J> {
                shape(h["fields"].get(f).cloned().unwrap_or(J::Null), typ, f, lenient)
            };
            for c in &columns {
                match &c.kind {
                    Kind::Field(f) => row.push(counted(field(f, c.typ)?)),
                    Kind::Expr(e) => {
                        let unfit = std::cell::Cell::new(None);
                        let get = |x: &Expr| match x {
                            Expr::Col(f, _) => field(f, types(x)).unwrap_or_else(|e| {
                                unfit.set(Some(e));
                                J::Null
                            }),
                            _ => J::Null,
                        };
                        let v = eval_scalar(e, &get, &types)?;
                        if let Some(e) = unfit.take() {
                            return Err(e);
                        }
                        row.push(counted(v));
                    }
                    _ => {}
                }
            }
            rows.push(row);
        }
        let next = match hits.last().filter(|_| more) {
            Some(h) => followed(&mut held, h["sort"].clone(), left.map(|l| l - size), star),
            None => None,
        };
        if let Some(h) = held.as_mut().filter(|_| next.is_none()) {
            h.close = true;
        }
        return Ok(Given::Page(Page {
            columns,
            rows,
            next,
            names,
        }));
    }

    // what HAVING and ORDER BY look at: columns of the result, or others after them, which are not shown
    let shown = columns.len();
    let mut items: Vec<Expr> = match sel.having.is_some() || !sel.order.is_empty() {
        true => sel.items.iter().map(|i| unplaced(&i.expr)).collect(),
        false => vec![],
    };
    let mut find = |e: &Expr, sorts: bool| -> EsResult<(usize, &'static str)> {
        if let Some(i) = column_index(e, &columns, &items, &groups) {
            return Ok((i, columns[i].typ));
        }
        let text = written(e);
        let at = place(e).unwrap_or((1, 1));
        let problem = |at, m: String| match m.strip_prefix('\u{0}') {
            Some(what) => EsError::unsupported(what),
            None => verification(vec![(at, m)]),
        };
        let keys = || {
            let names: Vec<&str> = groups.iter().map(|g| g.0.as_str()).collect();
            crate::memgov::made(names.iter().map(|n| n.len() + 2).sum(), "<sql>");
            names.join(", ")
        };
        let (typ, kind) = match e {
            Expr::Col(c, at) => {
                let (t, _) = schema.col(c, *at)?;
                let why = match groups.iter().position(|g| g.0 == *c) {
                    Some(g) => return_place(&mut columns, &mut items, e, t, Kind::Group(g)),
                    None if sorts => Err(format!(
                        "Cannot order by non-grouped column [{c}], expected [{}]",
                        keys()
                    )),
                    None => Err(format!(
                        "Cannot use HAVING filter on non-aggregate [{c}]; use WHERE instead"
                    )),
                };
                return why.map_err(|why| problem(*at, why));
            }
            Expr::Func(f, distinct, args) if is_agg(e) => {
                let (func, field, t) =
                    agg_spec(&schema, f, *distinct, args, &text).map_err(|(p, m)| problem(p.unwrap_or(at), m))?;
                (t, Kind::Agg(func, field))
            }
            _ if sorts => {
                let why = format!(
                    "Cannot order by non-grouped column [{text}], expected [{}] or an aggregate function",
                    keys()
                );
                return Err(problem(at, why));
            }
            e => {
                bad_at.set(None);
                let t = expr_type(e, &col_ty, &agg_ty, &text, None);
                (
                    t.map_err(|m| problem(bad_at.get().unwrap_or(at), m))?,
                    Kind::Expr(e.clone()),
                )
            }
        };
        return_place(&mut columns, &mut items, e, typ, kind).map_err(EsError::illegal)
    };
    let having = match &sel.having {
        Some(h) => Some(Having::new(h, &mut |e| find(e, false))?),
        None => None,
    };
    let mut keys = Vec::new();
    let mut known = std::collections::HashSet::new();
    for (n, (e, desc)) in sel.order.iter().enumerate() {
        let i = match ordinal_of(e, shown, &sel.order_at, n, text)? {
            Some(i) => i,
            None if constant(e)?.is_some() || *e == Expr::Null => {
                let all: Vec<&str> = groups.iter().map(|g| g.0.as_str()).collect();
                crate::memgov::made(all.iter().map(|n| n.len() + 2).sum(), "<sql>");
                let why = format!(
                    "Cannot order by non-grouped column [{}], expected [{}] or an aggregate function",
                    match e {
                        Expr::Bool(_) => written(e).to_ascii_uppercase(),
                        e => written(e),
                    },
                    all.join(", ")
                );
                return Err(verification(vec![(sel.order_at.items[n], why)]));
            }
            None => find(e, true)?.0,
        };
        // (a column a second time decides nothing)
        if known.insert(i) {
            keys.push((i, *desc));
        }
    }

    // aggregations
    let mut aggs = Map::new();
    for (i, c) in columns.iter().enumerate() {
        if let Kind::Agg(func, Some(f)) = &c.kind {
            aggs.insert(format!("a{i}"), agg_body(func, f));
        }
    }
    for (j, (_, func, field, _)) in hidden.borrow().iter().enumerate() {
        if let Some(f) = field {
            aggs.insert(format!("x{j}"), agg_body(func, f));
        }
    }
    // the groups in the order of the result as far as they decide it, the others after them
    let mut by: Vec<(usize, bool)> = Vec::new();
    for (i, desc) in &keys {
        match columns[*i].kind {
            Kind::Group(g) if !by.iter().any(|(had, _)| *had == g) => by.push((g, *desc)),
            _ => {}
        }
    }
    // (then they come sorted, and a part at a time is enough)
    let sorted = keys.iter().all(|(i, _)| matches!(columns[*i].kind, Kind::Group(_)));
    by.extend(
        (0..groups.len())
            .filter(|g| {
                !keys
                    .iter()
                    .any(|(i, _)| matches!(columns[*i].kind, Kind::Group(k) if k == *g))
            })
            .map(|g| (g, false))
            .collect::<Vec<_>>(),
    );
    if ask.translate {
        let found = translate::Found::new(ask, &sel, &schema)?;
        let hidden = hidden.borrow();
        let hidden = hidden
            .iter()
            .map(|(_, func, field, t)| (func.as_str(), field.as_deref(), *t));
        let grouped = translate::Grouped {
            groups: &groups,
            by: &by,
            columns: &columns,
            having: having.as_ref(),
            size: left.filter(|_| sorted).map_or(fetch, |l| l.min(fetch)),
        };
        return found.groups(grouped, hidden.collect()).map(Given::Search);
    }
    // (nothing of the expressions moves from here on)
    let seen = Types::default();
    let types = |x: &Expr| expr_type(x, &col_ty, &agg_ty, "", Some(&seen)).unwrap_or("null");
    let row_of = |b: &J| -> EsResult<Vec<J>> {
        crate::util::in_time();
        let mut row = Vec::with_capacity(columns.len());
        for (i, c) in columns.iter().enumerate() {
            row.push(counted(match &c.kind {
                Kind::Group(g) => shape(b["key"][format!("g{g}")].clone(), c.typ, &c.name, false)?,
                Kind::Expr(e) => {
                    let get = |x: &Expr| -> J {
                        match x {
                            Expr::Col(c, _) => match groups.iter().position(|(g, _, _)| g == c) {
                                Some(g) => {
                                    shape(b["key"][format!("g{g}")].clone(), types(x), c, false).unwrap_or(J::Null)
                                }
                                None => J::Null,
                            },
                            _ => {
                                let plain = unplaced(x);
                                let hid = hidden.borrow();
                                crate::util::paced(1 + hid.len());
                                let Some(j) = hid.iter().position(|h| h.0 == plain) else {
                                    return J::Null;
                                };
                                let (_, func, _, t) = &hid[j];
                                agg_result(b, &format!("x{j}"), func, t)
                            }
                        }
                    };
                    eval_scalar(e, &get, &types)?
                }
                Kind::Agg(func, _) => agg_result(b, &format!("a{i}"), func, c.typ),
                Kind::Field(_) => J::Null,
            }));
        }
        Ok(row)
    };
    let holds = |r: &Vec<J>| having.as_ref().is_none_or(|h| h.holds(r) == Some(true));
    let mut next = None;
    if groups.is_empty() {
        let req = json!({"size": 0, "query": query, "track_total_hits": true, "aggs": aggs});
        let res = search(srv, &sel.from, None, keep, req)?;
        let mut b = res["aggregations"].clone();
        if !b.is_object() {
            b = json!({});
        }
        b["doc_count"] = res["hits"]["total"]["value"].clone();
        rows.push(row_of(&b)?);
        rows.retain(holds);
        rows.truncate(left.unwrap_or(1));
    } else {
        let sources: Vec<J> = (by.iter())
            .map(|(g, desc)| {
                let order = if *desc { "desc" } else { "asc" };
                json!({format!("g{g}"): {"terms": {"field": groups[*g].2, "missing_bucket": true, "order": order}}})
            })
            .collect();
        // at most `most` of the groups after `after`, which goes on; whether there may be others
        let some = |held: Option<&Held>, after: &mut Option<J>, most: usize| -> EsResult<(Vec<J>, bool)> {
            let mut comp = json!({"size": most, "sources": sources});
            if let Some(a) = after.as_ref() {
                comp["after"] = a.clone();
            }
            let req = json!({"size": 0, "query": query, "aggs": {"g": {"composite": comp, "aggs": aggs}}});
            let mut res = search(srv, &sel.from, held, keep, req)?;
            let found = match res["aggregations"]["g"]["buckets"].take() {
                J::Array(b) => b,
                _ => vec![],
            };
            let last = res["aggregations"]["g"].get("after_key").cloned();
            let more = found.len() == most && last.is_some();
            if last.is_some() {
                *after = last;
            }
            Ok((found, more))
        };
        const AT_ONCE: usize = 1000;
        if left == Some(0) {
            // (nothing is asked for)
        } else if sorted {
            let first = (after.clone(), left);
            // (so many groups at a time; those HAVING leaves out may be most of them)
            let size = left.map_or(fetch, |l| l.min(fetch));
            loop {
                (after, left) = first.clone();
                rows.clear();
                let mut more = true;
                while more && rows.is_empty() {
                    let mut got = 0;
                    while more && got < size {
                        let found;
                        (found, more) = some(held.as_ref(), &mut after, (size - got).min(AT_ONCE))?;
                        got += found.len();
                        for b in &found {
                            let row = row_of(b)?;
                            if holds(&row) {
                                rows.push(row);
                            }
                        }
                    }
                }
                if let Some(l) = &mut left {
                    rows.truncate(*l);
                    *l -= rows.len();
                }
                if !more || left == Some(0) {
                    break;
                }
                if held.is_some() {
                    let values = after.take().unwrap_or(J::Null);
                    next = followed(&mut held, values, left, star);
                    break;
                }
                held = Some(Held::open(srv, &sel.from, keep)?);
            }
        } else {
            let (mut more, mut groups) = (true, 0);
            while more {
                let found;
                (found, more) = some(None, &mut after, AT_ONCE)?;
                groups += found.len();
                let max = crate::query::limits::max_buckets();
                if groups > max {
                    return Err(EsError::new(
                        400,
                        "too_many_buckets_exception",
                        format!(
                            "Trying to create too many buckets. Must be less than or equal to: [{max}] but was [{groups}]. This limit can be set by changing the [search.max_buckets] cluster level setting."
                        ),
                    ));
                }
                for b in &found {
                    let row = row_of(b)?;
                    if holds(&row) {
                        rows.push(row);
                    }
                }
            }
            rows.sort_by(|a, b| {
                for (i, desc) in &keys {
                    crate::util::paced(1);
                    let (a, b) = (&a[*i], &b[*i]);
                    // (a group without a key sorts before the others, one without a value of the aggregate always last)
                    let last = !matches!(columns[*i].kind, Kind::Group(_)) && a.is_null() != b.is_null();
                    let o = match cmp_values(a, b) {
                        o if last || *desc => o.reverse(),
                        o => o,
                    };
                    if o != Ordering::Equal {
                        return o;
                    }
                }
                Ordering::Equal
            });
            if let Some(l) = left {
                rows.truncate(l);
            }
            if rows.len() > fetch {
                let mut rest = rows.split_off(fetch);
                rest.iter_mut().for_each(|r| r.truncate(shown));
                next = Some(Next::Rows(rest));
            }
        }
    }
    if let Some(h) = held.as_mut().filter(|_| going_on && next.is_none()) {
        h.close = true;
    }
    rows.iter_mut().for_each(|r| r.truncate(shown));
    drop(having);
    columns.truncate(shown);
    Ok(Given::Page(Page {
        columns,
        rows,
        next,
        names,
    }))
}

/// One more column that is not shown: its place and type.
fn return_place(
    columns: &mut Vec<Column>,
    items: &mut Vec<Expr>,
    e: &Expr,
    typ: &'static str,
    kind: Kind,
) -> Result<(usize, &'static str), String> {
    crate::memgov::made(std::mem::size_of::<Column>() + 256, "<sql>");
    items.push(unplaced(e));
    columns.push(Column {
        name: String::new(),
        typ,
        kind,
    });
    Ok((columns.len() - 1, typ))
}

/// An expression without the places of its columns, to compare two that are written the same.
fn unplaced(e: &Expr) -> Expr {
    let of = |e: &Expr| Box::new(unplaced(e));
    match e {
        Expr::Col(c, _) => Expr::Col(c.clone(), (0, 0)),
        Expr::Func(f, d, args) => Expr::Func(f.clone(), *d, args.iter().map(unplaced).collect()),
        Expr::Arith(op, a, b) => Expr::Arith(*op, of(a), of(b)),
        Expr::Cmp(op, a, b) => Expr::Cmp(op, of(a), of(b)),
        Expr::And(a, b) => Expr::And(of(a), of(b)),
        Expr::Or(a, b) => Expr::Or(of(a), of(b)),
        Expr::Not(a) => Expr::Not(of(a)),
        Expr::IsNull(a, no) => Expr::IsNull(of(a), *no),
        Expr::Like(a, p, no) => Expr::Like(of(a), p.clone(), *no),
        Expr::In(a, all, no) => Expr::In(of(a), all.iter().map(unplaced).collect(), *no),
        Expr::Between(a, lo, hi, no) => Expr::Between(of(a), of(lo), of(hi), *no),
        Expr::Neg(a) => Expr::Neg(of(a)),
        Expr::Cast(a, t, n) => Expr::Cast(of(a), t.clone(), *n),
        Expr::Case(on, arms, other) => Expr::Case(
            on.as_deref().map(of),
            arms.iter().map(|(w, v)| (unplaced(w), unplaced(v))).collect(),
            other.as_deref().map(of),
        ),
        Expr::Num(_) | Expr::Int(_) | Expr::Str(_) | Expr::Bool(_) | Expr::Null | Expr::Star => e.clone(),
    }
}

/// The column an expression of ORDER BY / HAVING stands for; `items`: what makes each of them, [`unplaced`].
fn column_index(
    e: &Expr,
    columns: &[Column],
    items: &[Expr],
    groups: &[(String, &'static str, String)],
) -> Option<usize> {
    crate::util::paced(1 + columns.len());
    if let Expr::Col(c, _) = e {
        // (the names of the result come first)
        return columns.iter().position(|x| &x.name == c).or_else(|| {
            (columns.iter())
                .position(|x| matches!(&x.kind, Kind::Group(g) if groups.get(*g).is_some_and(|g| &g.0 == c)))
        });
    }
    // the same aggregate as a select item
    let plain = unplaced(e);
    items.iter().position(|w| *w == plain).filter(|i| *i < columns.len())
}

/// A HAVING condition whose values are places in the row: they are looked up once, before there are any.
enum Having<'a> {
    And(Box<Having<'a>>, Box<Having<'a>>),
    Or(Box<Having<'a>>, Box<Having<'a>>),
    Not(Box<Having<'a>>),
    Cmp(&'a str, Side, Side),
    IsNull(Side, bool),
    In(Side, Vec<Side>),
    /// one that is a column
    Is(usize),
}

enum Side {
    Is(J),
    /// a column, and whether it has dates
    At(usize, bool),
}

impl Side {
    fn of<'r>(&'r self, row: &'r [J]) -> &'r J {
        match self {
            Side::Is(v) => v,
            Side::At(i, _) => &row[*i],
        }
    }
    /// What is compared with a date is written as they are.
    fn beside(self, other: &Side) -> Side {
        match (self, other) {
            (Side::Is(v @ J::String(_)), Side::At(_, true)) => Side::Is(date_text(&v)),
            (x, _) => x,
        }
    }
}

impl<'a> Having<'a> {
    /// `find`: the column of an expression, and its type.
    fn new(e: &'a Expr, find: &mut dyn FnMut(&Expr) -> EsResult<(usize, &'static str)>) -> EsResult<Having<'a>> {
        let mut side = |x: &Expr| {
            Ok::<Side, EsError>(match (x, constant(x)?) {
                (_, Some(v)) => Side::Is(v),
                (Expr::Null, _) => Side::Is(J::Null),
                _ => {
                    let (i, t) = find(x)?;
                    Side::At(i, t == "datetime")
                }
            })
        };
        let mut cmp = |op: &'a str, l: &Expr, r: &Expr| {
            let (l, r) = (side(l)?, side(r)?);
            let l = l.beside(&r);
            let r = r.beside(&l);
            Ok::<Having, EsError>(Having::Cmp(op, l, r))
        };
        let maybe_not = |of, not: bool| match not {
            true => Having::Not(Box::new(of)),
            false => of,
        };
        Ok(match e {
            Expr::And(a, b) => Having::And(Box::new(Having::new(a, find)?), Box::new(Having::new(b, find)?)),
            Expr::Or(a, b) => Having::Or(Box::new(Having::new(a, find)?), Box::new(Having::new(b, find)?)),
            Expr::Not(a) => Having::Not(Box::new(Having::new(a, find)?)),
            Expr::Cmp(op, l, r) => cmp(op, l, r)?,
            Expr::IsNull(a, not) => Having::IsNull(side(a)?, *not),
            Expr::In(a, list, not) => {
                let a = side(a)?;
                let list = list.iter().map(|x| Ok(side(x)?.beside(&a))).collect::<EsResult<_>>()?;
                maybe_not(Having::In(a, list), *not)
            }
            Expr::Between(a, least, most, not) => {
                let (from, to) = (cmp(">=", a, least)?, cmp("<=", a, most)?);
                maybe_not(Having::And(Box::new(from), Box::new(to)), *not)
            }
            e => match find(e)? {
                (i, "boolean" | "null") => Having::Is(i),
                (_, t) => {
                    let why = format!(
                        "Condition expression needs to be boolean, found [{}]",
                        t.to_ascii_uppercase()
                    );
                    return Err(verification(vec![(place(e).unwrap_or((1, 1)), why)]));
                }
            },
        })
    }

    /// `None`: a comparison with a missing value, which is neither true nor false, and so is its opposite.
    fn holds(&self, row: &[J]) -> Option<bool> {
        crate::util::paced(1);
        // (`least`: the value that decides whatever the other side is)
        let both = |a: &Having, b: &Having, least: bool| -> Option<bool> {
            let a = a.holds(row);
            if a == Some(least) {
                return a;
            }
            match b.holds(row) {
                b if b == Some(least) => b,
                b => a.and(b),
            }
        };
        match self {
            Having::And(a, b) => both(a, b, false),
            Having::Or(a, b) => both(a, b, true),
            Having::Not(a) => a.holds(row).map(|h| !h),
            Having::Is(i) => row[*i].as_bool(),
            Having::IsNull(a, not) => Some(a.of(row).is_null() != *not),
            Having::In(a, list) => {
                let a = a.of(row);
                let mut is = (!a.is_null()).then_some(false);
                for x in list {
                    crate::util::paced(1);
                    match x.of(row) {
                        _ if a.is_null() => {}
                        x if x.is_null() => is = None,
                        x if compare(a, x) == Some(Ordering::Equal) => return Some(true),
                        _ => {}
                    }
                }
                is
            }
            Having::Cmp(op, l, r) => {
                let (a, b) = (l.of(row), r.of(row));
                if a.is_null() || b.is_null() {
                    return None;
                }
                let o = compare(a, b)?;
                Some(match *op {
                    "=" => o == Ordering::Equal,
                    "!=" => o != Ordering::Equal,
                    "<" => o == Ordering::Less,
                    ">" => o == Ordering::Greater,
                    "<=" => o != Ordering::Greater,
                    _ => o != Ordering::Less,
                })
            }
        }
    }
}

// ---------------------------------------------------------------- scalar expressions

const NUMERIC: [&str; 9] = [
    "unsigned_long",
    "byte",
    "short",
    "integer",
    "long",
    "float",
    "half_float",
    "scaled_float",
    "double",
];

fn numeric(t: &str) -> bool {
    NUMERIC.contains(&t) || t == "null"
}

/// The type both types become, or none when a value cannot be of the one or the other (`null` gives way).
fn common(a: &'static str, b: &'static str) -> Option<&'static str> {
    if a == b || b == "null" {
        return Some(a);
    }
    if a == "null" {
        return Some(b);
    }
    if a == "text" && b == "keyword" || a == "keyword" && b == "text" {
        return Some("text");
    }
    if !numeric(a) || !numeric(b) {
        return None;
    }
    let size = |t: &str| match t {
        "unsigned_long" => 9,
        "long" | "double" | "scaled_float" => 8,
        "integer" | "float" => 4,
        "short" | "half_float" => 2,
        _ => 1,
    };
    Some(match (is_integer(a), is_integer(b)) {
        (true, false) => b,
        (false, true) => a,
        _ if size(a) > size(b) => a,
        _ => b,
    })
}

/// 1st, 2nd, 3rd, 4th ...
fn ordinal(n: usize) -> String {
    let end = match (n % 10, n % 100) {
        (_, 11..=13) => "th",
        (1, _) => "st",
        (2, _) => "nd",
        (3, _) => "rd",
        _ => "th",
    };
    format!("{n}{end}")
}

/// A whole number, as what holds all of them.
fn whole(v: &J) -> Option<i128> {
    v.as_i64().map(i128::from).or_else(|| v.as_u64().map(i128::from))
}

/// A double: what is no number for JSON has the name Java gives it.
fn real(x: f64) -> J {
    match x {
        x if x.is_finite() => json!(x),
        x if x.is_nan() => json!("NaN"),
        x => json!(if x > 0.0 { "Infinity" } else { "-Infinity" }),
    }
}

/// The least and the greatest number of a type.
fn bounds(t: &str) -> (i128, i128) {
    match t {
        "byte" => (i8::MIN as i128, i8::MAX as i128),
        "short" => (i16::MIN as i128, i16::MAX as i128),
        "integer" => (i32::MIN as i128, i32::MAX as i128),
        "unsigned_long" => (0, u64::MAX as i128),
        _ => (i64::MIN as i128, i64::MAX as i128),
    }
}

fn out_of_range(n: impl std::fmt::Display, t: &str) -> EsError {
    EsError::new(400, "invalid_argument_exception", format!("[{n}] out of [{t}] range"))
}

/// An arithmetic operation as Java does it for the values' own types: whole numbers stay whole and may overflow.
fn arith(op: char, (x, tx): (&J, &str), (y, ty): (&J, &str)) -> EsResult<J> {
    let either = |t: &str| tx == t || ty == t;
    if let (Some(a), Some(b)) = (whole(x), whole(y)) {
        let fail = |why: &str| Err(EsError::new(500, "arithmetic_exception", why));
        let name = if either("unsigned_long") {
            "unsigned_long"
        } else if [tx, ty].iter().all(|t| matches!(*t, "integer" | "short" | "byte")) {
            "integer"
        } else {
            "long"
        };
        let (least, most) = bounds(name);
        let r = match op {
            '+' => a + b,
            '-' => a - b,
            // (both have at most 64 bits: the product of two unsigned ones may have more than 127)
            '*' => a.saturating_mul(b),
            _ if b == 0 => return fail("/ by zero"),
            // (the smallest number has no opposite: Java gives it itself)
            '/' if a == least && b == -1 => a,
            '/' => a / b,
            _ => a % b,
        };
        return if r < least || r > most {
            fail(&format!("{name} overflow"))
        } else {
            Ok(int_json(r))
        };
    }
    let (a, b) = (num(x).unwrap_or(0.0), num(y).unwrap_or(0.0));
    let single = |t: &str| is_integer(t) || matches!(t, "float" | "half_float");
    Ok(if single(tx) && single(ty) {
        let (a, b) = (a as f32, b as f32);
        float_json(match op {
            '+' => a + b,
            '-' => a - b,
            '*' => a * b,
            '/' => a / b,
            _ => a % b,
        })
    } else {
        real(match op {
            '+' => a + b,
            '-' => a - b,
            '*' => a * b,
            '/' => a / b,
            _ => a % b,
        })
    })
}

/// The SQL type a `CAST` target names.
fn cast_type(t: &str) -> Option<&'static str> {
    Some(match t {
        "INTEGER" | "INT" => "integer",
        "LONG" | "BIGINT" => "long",
        "SHORT" | "SMALLINT" => "short",
        "BYTE" | "TINYINT" => "byte",
        "DOUBLE" | "DOUBLE_PRECISION" | "FLOAT" => "double",
        "REAL" => "float",
        "KEYWORD" | "VARCHAR" | "STRING" | "CHAR" => "keyword",
        "TEXT" => "text",
        "BOOLEAN" | "BOOL" => "boolean",
        "DATETIME" | "TIMESTAMP" => "datetime",
        _ => return None,
    })
}

/// Names of the scalar functions and their result types (`same`: the type of the first argument, `wide`: the wider
/// of the numeric arguments, `any`: the one all arguments become).
fn scalar_type(f: &str) -> Option<&'static str> {
    Some(match f {
        "ABS" | "ROUND" | "TRUNCATE" | "TRUNC" => "same",
        "SIGN" | "SIGNUM" => "integer",
        "FLOOR" | "CEILING" | "CEIL" => "long",
        "SQRT" | "POWER" | "POW" | "EXP" | "EXPM1" | "LOG" | "LN" | "LOG10" | "CBRT" | "SIN" | "COS" | "TAN"
        | "ASIN" | "ACOS" | "ATAN" | "ATAN2" | "SINH" | "COSH" | "COT" | "DEGREES" | "RADIANS" | "PI" | "E"
        | "RANDOM" | "RAND" => "double",
        "MOD" => "wide",
        "UCASE" | "LCASE" | "CONCAT" | "SUBSTRING" | "LEFT" | "RIGHT" | "TRIM" | "LTRIM" | "RTRIM" | "REPLACE"
        | "CHAR" | "SPACE" | "REPEAT" | "INSERT" => "keyword",
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" | "BIT_LENGTH" | "OCTET_LENGTH" | "LOCATE" | "ASCII" => "integer",
        "STARTS_WITH" => "boolean",
        "COALESCE" | "IFNULL" | "ISNULL" | "NVL" | "NULLIF" | "GREATEST" | "LEAST" => "any",
        "IIF" => "iif",
        "YEAR" | "MONTH" | "MONTH_OF_YEAR" | "DAY" | "DAY_OF_MONTH" | "DAYOFMONTH" | "DOM" | "HOUR" | "HOUR_OF_DAY"
        | "MINUTE" | "MINUTE_OF_HOUR" | "SECOND" | "SECOND_OF_MINUTE" | "DAY_OF_WEEK" | "DAYOFWEEK" | "DOW"
        | "DAY_OF_YEAR" | "DAYOFYEAR" | "DOY" | "QUARTER" => "integer",
        "MONTH_NAME" | "MONTHNAME" | "DAY_NAME" | "DAYNAME" => "keyword",
        _ => return None,
    })
}

/// A function of texts: its name in the scripts of a translated query, where the same one answers, and which of its
/// arguments are whole numbers.
fn text_function(f: &str) -> Option<(&'static str, &'static [usize])> {
    Some(match f {
        "UCASE" => ("ucase", &[]),
        "LCASE" => ("lcase", &[]),
        "LENGTH" => ("length", &[]),
        "CHAR_LENGTH" | "CHARACTER_LENGTH" => ("charLength", &[]),
        "BIT_LENGTH" => ("bitLength", &[]),
        "OCTET_LENGTH" => ("octetLength", &[]),
        "ASCII" => ("ascii", &[]),
        "CONCAT" => ("concat", &[]),
        "TRIM" => ("trim", &[]),
        "LTRIM" => ("ltrim", &[]),
        "RTRIM" => ("rtrim", &[]),
        "REPLACE" => ("replace", &[]),
        "CHAR" => ("character", &[0]),
        "SPACE" => ("space", &[0]),
        "LEFT" => ("left", &[1]),
        "RIGHT" => ("right", &[1]),
        "REPEAT" => ("repeat", &[1]),
        "SUBSTRING" => ("substring", &[1, 2]),
        "INSERT" => ("insert", &[1, 2]),
        "LOCATE" => ("locate", &[2]),
        _ => return None,
    })
}

/// How many arguments a function takes, at least and at most; `None`: as many as there are.
fn argument_count(f: &str) -> Option<(usize, usize)> {
    Some(match f {
        "PI" | "E" => (0, 0),
        "RANDOM" | "RAND" | "COALESCE" | "GREATEST" | "LEAST" | "IIF" => return None,
        "ROUND" | "TRUNCATE" | "TRUNC" => (1, 2),
        "POWER" | "POW" | "ATAN2" | "MOD" | "CONCAT" | "LEFT" | "RIGHT" | "REPEAT" | "STARTS_WITH" | "IFNULL"
        | "ISNULL" | "NVL" | "NULLIF" => (2, 2),
        "LOCATE" => (2, 3),
        "SUBSTRING" | "REPLACE" => (3, 3),
        "INSERT" => (4, 4),
        _ => (1, 1),
    })
}

const AGGREGATES: [&str; 5] = ["COUNT", "SUM", "AVG", "MIN", "MAX"];

/// The text an expression was written as, for the messages that quote it.
fn written(e: &Expr) -> String {
    match e {
        Expr::Col(c, _) => c.clone(),
        Expr::Num(n) => json!(n).to_string(),
        Expr::Int(n) => n.to_string(),
        Expr::Bool(b) => b.to_string(),
        Expr::Null => "NULL".into(),
        Expr::Cmp(op, a, b) => format!("{} {op} {}", written(a), written(b)),
        Expr::Like(a, p, neg) => format!("{} {}LIKE '{p}'", written(a), if *neg { "NOT " } else { "" }),
        Expr::In(a, list, neg) => {
            let list: Vec<String> = list.iter().map(written).collect();
            let not = if *neg { "NOT " } else { "" };
            format!("{} {not}IN ({})", written(a), list.join(", "))
        }
        Expr::Str(s) => format!("'{s}'"),
        Expr::Arith(op, a, b) => format!("{} {op} {}", written(a), written(b)),
        Expr::Neg(a) => format!("-{}", written(a)),
        Expr::Star => "*".into(),
        Expr::Func(f, distinct, args) => {
            let args: Vec<String> = args.iter().map(written).collect();
            let distinct = if *distinct { "DISTINCT " } else { "" };
            format!("{f}({distinct}{})", args.join(", "))
        }
        Expr::And(a, b) => format!("{} AND {}", written(a), written(b)),
        Expr::Or(a, b) => format!("{} OR {}", written(a), written(b)),
        Expr::Not(a) => format!("NOT {}", written(a)),
        Expr::IsNull(a, neg) => format!("{} IS {}NULL", written(a), if *neg { "NOT " } else { "" }),
        Expr::Between(a, least, most, neg) => {
            let not = if *neg { "NOT " } else { "" };
            format!("{} {not}BETWEEN {} AND {}", written(a), written(least), written(most))
        }
        Expr::Cast(a, t, _) => format!("CAST({} AS {t})", written(a)),
        Expr::Case(operand, arms, other) => {
            let mut s = "CASE".to_string();
            s.extend(operand.iter().map(|o| format!(" {}", written(o))));
            s.extend(
                arms.iter()
                    .map(|(w, v)| format!(" WHEN {} THEN {}", written(w), written(v))),
            );
            s.extend(other.iter().map(|o| format!(" ELSE {}", written(o))));
            s + " END"
        }
    }
}

/// The types of expressions that stay where they are, by their places: found once, not for each row.
type Types = std::cell::RefCell<std::collections::HashMap<*const Expr, &'static str>>;

/// The type of a scalar expression; `col` gives the type of a column (or a problem), `agg` that of an
/// aggregate call (grouped queries).
fn expr_type(
    e: &Expr,
    col: &dyn Fn(&str, (usize, usize)) -> Result<&'static str, String>,
    agg: &dyn Fn(&Expr) -> Option<Result<&'static str, String>>,
    whole: &str,
    seen: Option<&Types>,
) -> Result<&'static str, String> {
    let known = |e: &Expr| seen.and_then(|s| s.borrow().get(&(e as *const Expr)).copied());
    let keep = |e: &Expr, t| {
        if let Some(s) = seen {
            s.borrow_mut().insert(e, t);
        }
        t
    };
    // (a chain is as tall as it is long: it is typed from its first operand on, not from its last one down)
    let mut chain = Vec::new();
    let mut at = e;
    let mut t = loop {
        if let Some(t) = known(at) {
            break t;
        }
        match first_operand(at) {
            Some(first) => {
                chain.push(at);
                at = first;
            }
            None => break keep(at, type_of(at, col, agg, whole, seen)?),
        }
    };
    let ty = |x: &Expr| expr_type(x, col, agg, whole, seen);
    for e in chain.into_iter().rev() {
        t = keep(
            e,
            match e {
                Expr::Arith(_, a, b) => {
                    let tb = ty(b)?;
                    for (place, x, t) in [("first", a, t), ("second", b, tb)] {
                        if !numeric(t) {
                            let found = written(x);
                            return Err(format!(
                                "{place} argument of [{whole}] must be [numeric], found value [{found}] type [{t}]"
                            ));
                        }
                    }
                    common(t, tb).unwrap_or(t)
                }
                Expr::Cast(_, t, _) => cast_type(t).ok_or_else(|| format!("Invalid data type [{t}] provided"))?,
                Expr::And(_, b) | Expr::Or(_, b) => {
                    ty(b)?;
                    "boolean"
                }
                _ => t,
            },
        );
    }
    Ok(t)
}

/// The operand a chain goes on with: `a + b + c` is `(a + b) + c`, and as tall as it is long.
fn first_operand(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Arith(_, a, _) | Expr::Cast(a, ..) | Expr::And(a, _) | Expr::Or(a, _) => Some(a),
        _ => None,
    }
}

fn type_of(
    e: &Expr,
    col: &dyn Fn(&str, (usize, usize)) -> Result<&'static str, String>,
    agg: &dyn Fn(&Expr) -> Option<Result<&'static str, String>>,
    whole: &str,
    seen: Option<&Types>,
) -> Result<&'static str, String> {
    let ty = |x: &Expr| expr_type(x, col, agg, whole, seen);
    Ok(match e {
        Expr::Col(c, at) => col(c, *at)?,
        Expr::Num(_) => "double",
        Expr::Int(n) if i32::try_from(*n).is_ok() => "integer",
        Expr::Int(n) if i64::try_from(*n).is_ok() => "long",
        Expr::Int(_) => "unsigned_long",
        Expr::Str(_) => "keyword",
        Expr::Bool(_) => "boolean",
        Expr::Null => "null",
        Expr::Neg(a) => {
            let t = ty(a)?;
            if !numeric(t) {
                return Err(format!(
                    "argument of [{whole}] must be [numeric], found value [{}] type [{t}]",
                    written(a)
                ));
            }
            t
        }
        Expr::Case(operand, arms, other) => {
            if let Some(o) = operand {
                ty(o)?;
            }
            for (w, v) in arms {
                let tw = ty(w)?;
                if operand.is_none() && !matches!(tw, "boolean" | "null") {
                    let (w, v) = (written(w), written(v));
                    return Err(format!(
                        "condition of [WHEN {w} THEN {v}] must be [boolean], found value [{w}] type [{tw}]"
                    ));
                }
            }
            // (the first type is expected of all; the type of the result is the one all become)
            let mut results = Vec::with_capacity(arms.len());
            for (w, v) in arms {
                results.push((Some(w), v, ty(v)?));
            }
            if let Some(o) = other {
                results.push((None, &**o, ty(o)?));
            }
            let expected = results.iter().map(|r| r.2).find(|t| *t != "null").unwrap_or("null");
            let mut t = "null";
            for (w, v, tv) in results {
                let found = written(v);
                let what = match w {
                    Some(w) => format!("result of [WHEN {} THEN {found}]", written(w)),
                    None => format!("ELSE clause of [{found}]"),
                };
                t = common(t, tv)
                    .ok_or_else(|| format!("{what} must be [{expected}], found value [{found}] type [{tv}]"))?;
            }
            t
        }
        Expr::Cmp(_, a, b) => {
            ty(a)?;
            ty(b)?;
            "boolean"
        }
        Expr::Not(a) | Expr::IsNull(a, _) => {
            ty(a)?;
            "boolean"
        }
        Expr::Func(f, _, args) if AGGREGATES.contains(&f.as_str()) => match agg(e) {
            Some(r) => r?,
            None => return Err(format!("aggregate [{f}] outside of a grouped query")),
        },
        Expr::Func(f, distinct, args) => {
            let Some(kind) = scalar_type(f) else {
                if ES_FUNCTIONS.contains(&f.as_str()) {
                    return Err(format!("\u{0}the function [{f}]"));
                }
                let mut scored: Vec<(f64, &str)> = ES_FUNCTIONS
                    .iter()
                    .filter(|_| f.len() <= 100)
                    .map(|k| (similarity(f, k), *k))
                    .filter(|(d, _)| *d >= 0.5)
                    .collect();
                scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(Ordering::Equal));
                let names: Vec<&str> = scored.into_iter().map(|(_, k)| k).collect();
                let hint = match names.as_slice() {
                    [] => String::new(),
                    [one] => format!(", did you mean [{one}]?"),
                    many => format!(", did you mean any of [{}]?", many.join(", ")),
                };
                return Err(format!("Unknown function [{f}]{hint}"));
            };
            if *distinct {
                return Err(format!("[DISTINCT] is not supported in [{whole}]"));
            }
            if let Some((least, most)) = argument_count(f).filter(|(a, b)| !(*a..=*b).contains(&args.len())) {
                let takes = match least == most {
                    true => least.to_string(),
                    false => format!("{least} or {most}"),
                };
                return Err(format!(
                    "error building [{f}]: expects {takes} arguments, not {}",
                    args.len()
                ));
            }
            let ts: Vec<&'static str> = args.iter().map(ty).collect::<Result<_, _>>()?;
            let whole_ones: &[usize] = match f.as_str() {
                "ROUND" | "TRUNCATE" | "TRUNC" => &[1],
                f => text_function(f).map_or(&[], |f| f.1),
            };
            for i in whole_ones.iter().copied().filter(|i| *i < ts.len()) {
                if !is_integer(ts[i]) && ts[i] != "null" {
                    let nth = ["first ", "second ", "third "]
                        .get(i)
                        .filter(|_| ts.len() > 1)
                        .unwrap_or(&"");
                    let (found, t) = (written(&args[i]), ts[i]);
                    return Err(format!(
                        "{nth}argument of [{whole}] must be [integer], found value [{found}] type [{t}]"
                    ));
                }
            }
            match kind {
                "same" => ts.iter().copied().find(|t| *t != "null").unwrap_or("null"),
                "wide" => ts.iter().fold("null", |a, b| common(a, b).unwrap_or(a)),
                "any" | "iif" => {
                    let unfit = |place: &str, i: usize, wanted: &str| {
                        let found = written(&args[i]);
                        let t = ts[i];
                        format!("{place} argument of [{whole}] must be [{wanted}], found value [{found}] type [{t}]")
                    };
                    let of = if kind == "iif" { 1 } else { 0 };
                    if kind == "iif" && ts.first().is_some_and(|t| !matches!(*t, "boolean" | "null")) {
                        return Err(unfit("first", 0, "boolean"));
                    }
                    let mut t = "null";
                    for i in of..ts.len() {
                        t = common(t, ts[i]).ok_or_else(|| match kind {
                            "iif" => unfit("third", i, t),
                            _ => unfit(&ordinal(i + 1), i, t),
                        })?;
                    }
                    t
                }
                k => {
                    if matches!(
                        f.as_str(),
                        "SQRT"
                            | "POWER"
                            | "POW"
                            | "EXP"
                            | "EXPM1"
                            | "LOG"
                            | "LN"
                            | "LOG10"
                            | "CBRT"
                            | "SIN"
                            | "COS"
                            | "TAN"
                            | "ASIN"
                            | "ACOS"
                            | "ATAN"
                            | "ATAN2"
                            | "SINH"
                            | "COSH"
                            | "COT"
                            | "DEGREES"
                            | "RADIANS"
                            | "SIGN"
                            | "SIGNUM"
                            | "FLOOR"
                            | "CEILING"
                            | "CEIL"
                            | "TRUNCATE"
                            | "TRUNC"
                            | "ABS"
                            | "ROUND"
                            | "MOD"
                            | "RANDOM"
                            | "RAND"
                    ) {
                        if let Some((a, t)) = args.iter().zip(&ts).find(|(_, t)| !numeric(t)) {
                            return Err(format!(
                                "argument of [{whole}] must be [numeric], found value [{}] type [{t}]",
                                written(a)
                            ));
                        }
                    }
                    match k {
                        "keyword" => "keyword",
                        "integer" => "integer",
                        "long" => "long",
                        "boolean" => "boolean",
                        _ => "double",
                    }
                }
            }
        }
        Expr::Star => return Err("* in an expression".into()),
        _ => return Err("\u{0}this expression in SELECT".into()),
    })
}

/// A number, and what [`real`] made of one.
fn num(v: &J) -> Option<f64> {
    match v {
        J::String(s) => match s.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            _ => None,
        },
        v => v.as_f64(),
    }
}

/// A number as the given type holds it.
fn typed(x: f64, t: &str) -> J {
    match t {
        "float" => float_json(x as f32),
        "double" | "half_float" | "scaled_float" => real(x),
        _ => json!(x as i64),
    }
}

fn text_of(v: &J) -> Option<String> {
    match v {
        J::Null => None,
        J::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// `x` with its digits after the `n`th taken away by `f`; there is nothing to take far to the right, and nothing is left
/// far to the left.
fn at_digit(x: f64, n: i32, f: fn(f64) -> f64) -> f64 {
    let m = 10f64.powi(n);
    let y = match m {
        0.0 => 0.0,
        m if m.is_infinite() || !x.is_finite() => return x,
        m => f(x.abs() * m) / m,
    };
    y.copysign(x)
}

/// Java's `Math.round(x * 10^n) / 10^n` with half up (away from zero for negatives as Elasticsearch rounds).
pub(crate) fn round_to(x: f64, n: i32) -> f64 {
    at_digit(x, n, f64::round)
}

/// `TRUNCATE`: where the power of ten is without end, so is what Elasticsearch makes of it.
pub(crate) fn truncate_to(x: f64, n: i32) -> f64 {
    match 10f64.powi(n.abs()).is_finite() {
        true => at_digit(x, n, f64::trunc),
        false => f64::NAN,
    }
}

/// (year, month, day, hour, minute, second, weekday from Sunday = 1, day of year) of a date value.
fn date_parts(v: &J) -> Option<[i64; 8]> {
    let ms = crate::index::parse_date(v)?;
    let (y, m, d, rest) = crate::datemath::civil_of(ms);
    let days = ms.div_euclid(86_400_000);
    // (1970-01-01 was a Thursday, the 5th day counting from Sunday)
    let dow = (days + 4).rem_euclid(7) + 1;
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let before = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334][(m - 1) as usize];
    let doy = before + d + i64::from(leap && m > 2);
    let secs = rest / 1000;
    Some([y, m, d, secs / 3600, secs / 60 % 60, secs % 60, dow, doy])
}

/// A value of type `of` cast to the type `ty` names.
fn cast(v: J, of: &str, ty: &str) -> EsResult<J> {
    let target = cast_type(ty).unwrap_or("keyword");
    let fail = |v: &J| {
        let shown = text_of(v).unwrap_or_default();
        let mut e = EsError::new(
            400,
            "invalid_argument_exception",
            format!("cannot cast [{shown}] to [{target}]"),
        );
        e.extra.push((
            "caused_by".into(),
            json!({"type": "number_format_exception", "reason": format!("For input string: \"{shown}\"")}),
        ));
        e
    };
    Ok(match (&v, target) {
        (J::Null, _) => J::Null,
        (_, "keyword" | "text") => J::String(text_of(&v).unwrap_or_default()),
        // (a date is its milliseconds)
        (J::String(s), t) if of == "datetime" && t != "datetime" => match crate::index::parse_date_str(s) {
            Some(ms) => return cast(json!(ms), "long", ty),
            None => return Err(fail(&v)),
        },
        // (an infinity)
        (J::String(s), t) if numeric(of) && is_integer(t) => match s.as_str() {
            "NaN" => json!(0),
            s => return Err(out_of_range(s, t)),
        },
        (J::String(_), "boolean") if numeric(of) => J::Bool(true),
        (J::Number(n), t) if is_integer(t) => {
            let (least, most) = bounds(t);
            let whole = whole(&v).unwrap_or_else(|| crate::present::java_round(n.as_f64().unwrap_or(0.0)) as i128);
            if whole < least || whole > most {
                return Err(out_of_range(n, t));
            }
            int_json(whole)
        }
        (J::String(s), t) if is_integer(t) => match s.parse::<i64>() {
            Ok(n) => return cast(json!(n), "long", ty),
            _ => return Err(fail(&v)),
        },
        (J::Bool(b), t) if numeric(t) => typed(if *b { 1.0 } else { 0.0 }, t),
        (J::String(s), t) if numeric(t) => match crate::esql::java_f64(s) {
            Some(x) => typed(x, t),
            _ => return Err(fail(&v)),
        },
        // (a float becomes the double it is: 0.1 is 0.10000000149011612)
        (J::Number(n), "double") if matches!(of, "float" | "half_float") => {
            json!(n.as_f64().unwrap_or(0.0) as f32 as f64)
        }
        (J::Number(_), t) if numeric(t) => typed(num(&v).unwrap_or(0.0), t),
        (J::String(s), "boolean") => match s.to_ascii_lowercase().as_str() {
            "true" => J::Bool(true),
            "false" => J::Bool(false),
            _ => {
                let mut e = fail(&v);
                e.extra.clear();
                return Err(e);
            }
        },
        (J::Number(_), "boolean") => J::Bool(num(&v) != Some(0.0)),
        (J::String(_), "datetime") if of == "datetime" => v,
        (J::String(s), "datetime") => match crate::datemath::parse_sql(s) {
            Some(ms) => J::String(crate::util_fmt::date_string(ms)),
            None => {
                let mut e = fail(&v);
                let why = format!("Text '{s}' could not be parsed");
                e.extra = vec![(
                    "caused_by".into(),
                    json!({"type": "date_time_parse_exception", "reason": why}),
                )];
                return Err(e);
            }
        },
        (J::Bool(b), "datetime") => date_text(&json!(i64::from(*b))),
        (_, "datetime") => date_text(&json!(crate::present::java_round(num(&v).unwrap_or(0.0)) as i64)),
        _ => v,
    })
}

/// [`compare`] of values of these types: a text beside a date is a date.
fn compare_typed(a: &J, b: &J, types: (&str, &str)) -> Option<Ordering> {
    match (types.0 == "datetime", types.1 == "datetime") {
        (false, false) => compare(a, b),
        _ => compare(&date_text(a), &date_text(b)),
    }
}

/// Evaluates a scalar expression; `get` gives the values of columns and aggregates, `types` the types.
fn eval_scalar(e: &Expr, get: &dyn Fn(&Expr) -> J, types: &dyn Fn(&Expr) -> &'static str) -> EsResult<J> {
    // (a chain from its first operand on, see `expr_type`)
    let mut chain = Vec::new();
    let mut at = e;
    while let Some(first) = first_operand(at) {
        chain.push(at);
        at = first;
    }
    let mut v = eval_single(at, get, types)?;
    for e in chain.into_iter().rev() {
        v = match e {
            Expr::Arith(op, a, b) => match (v, eval_scalar(b, get, types)?) {
                (J::Null, _) | (_, J::Null) => J::Null,
                (x, y) => arith(*op, (&x, types(a)), (&y, types(b)))?,
            },
            Expr::Cast(a, ty, _) => cast(v, types(a), ty)?,
            Expr::And(_, b) => match (v, eval_scalar(b, get, types)?) {
                (J::Bool(false), _) | (_, J::Bool(false)) => J::Bool(false),
                (J::Bool(true), J::Bool(true)) => J::Bool(true),
                _ => J::Null,
            },
            Expr::Or(_, b) => match (v, eval_scalar(b, get, types)?) {
                (J::Bool(true), _) | (_, J::Bool(true)) => J::Bool(true),
                (J::Bool(false), J::Bool(false)) => J::Bool(false),
                _ => J::Null,
            },
            _ => v,
        };
    }
    Ok(v)
}

fn eval_single(e: &Expr, get: &dyn Fn(&Expr) -> J, types: &dyn Fn(&Expr) -> &'static str) -> EsResult<J> {
    let ev = |x: &Expr| eval_scalar(x, get, types);
    Ok(match e {
        Expr::Col(..) => get(e),
        Expr::Func(f, ..) if AGGREGATES.contains(&f.as_str()) => get(e),
        Expr::Num(n) => json!(n),
        Expr::Int(n) => int_json(*n),
        Expr::Str(s) => json!(s),
        Expr::Bool(b) => json!(b),
        Expr::Null => J::Null,
        Expr::Neg(a) => match ev(a)? {
            J::Null => J::Null,
            v if v.is_f64() || v.is_string() => real(-num(&v).unwrap_or(0.0)),
            v => arith('-', (&json!(0), "byte"), (&v, types(a)))?,
        },
        Expr::Case(operand, arms, other) => {
            let base = operand.as_ref().map(|o| ev(o)).transpose()?;
            for (w, v) in arms {
                let hit = match &base {
                    Some(b) => {
                        let wv = ev(w)?;
                        !b.is_null()
                            && compare_typed(b, &wv, (operand.as_ref().map_or("null", |o| types(o)), types(w)))
                                == Some(Ordering::Equal)
                    }
                    None => ev(w)? == J::Bool(true),
                };
                if hit {
                    return ev(v);
                }
            }
            match other {
                Some(o) => ev(o)?,
                None => J::Null,
            }
        }
        Expr::Cmp(op, a, b) => {
            let (x, y) = (ev(a)?, ev(b)?);
            if x.is_null() || y.is_null() {
                return Ok(J::Null);
            }
            let Some(o) = compare_typed(&x, &y, (types(a), types(b))) else {
                return Ok(J::Null);
            };
            J::Bool(match *op {
                "=" => o == Ordering::Equal,
                "!=" => o != Ordering::Equal,
                "<" => o == Ordering::Less,
                ">" => o == Ordering::Greater,
                "<=" => o != Ordering::Greater,
                _ => o != Ordering::Less,
            })
        }
        Expr::Not(a) => match ev(a)? {
            J::Bool(b) => J::Bool(!b),
            _ => J::Null,
        },
        Expr::IsNull(a, neg) => J::Bool(ev(a)?.is_null() != *neg),
        Expr::Func(f, _, args) => {
            let vals: Vec<J> = match f.as_str() {
                // (what is not chosen is not computed: it may be an error)
                "IIF" if args.len() > 1 => {
                    let mut all = vec![J::Null; args.len()];
                    all[0] = ev(&args[0])?;
                    let i = if all[0] == J::Bool(true) { 1 } else { 2 };
                    if let Some(a) = args.get(i) {
                        all[i] = ev(a)?;
                    }
                    all
                }
                "COALESCE" | "IFNULL" | "ISNULL" | "NVL" => {
                    let mut all = vec![J::Null; args.len()];
                    for (i, a) in args.iter().enumerate() {
                        all[i] = ev(a)?;
                        if !all[i].is_null() {
                            break;
                        }
                    }
                    all
                }
                _ => args.iter().map(ev).collect::<EsResult<_>>()?,
            };
            let ty = |i: usize| args.get(i).map_or("null", types);
            match vals.as_slice() {
                // (what is computed once is a `long`; from the values of rows it stays a double)
                [x] if matches!(f.as_str(), "FLOOR" | "CEIL" | "CEILING") && !x.is_null() && {
                    let mut read = vec![];
                    columns_in(e, &mut read);
                    read.is_empty()
                } =>
                {
                    let x = num(x).unwrap_or(0.0);
                    cast(real(if f == "FLOOR" { x.floor() } else { x.ceil() }), "double", "LONG")?
                }
                [x, y] if f == "MOD" && !x.is_null() && !y.is_null() => arith('%', (x, ty(0)), (y, ty(1)))?,
                _ => scalar_call(f, &vals, types(e), ty(0))?,
            }
        }
        _ => return Err(EsError::unsupported("this expression in SELECT")),
    })
}

/// Largest string REPEAT/SPACE may build, as Elasticsearch bounds them.
const MAX_REPEAT_BYTES: usize = 1024 * 1024;

/// The repetition count of REPEAT/SPACE for a unit of `unit` bytes, refusing results over
/// [`MAX_REPEAT_BYTES`].
fn repeat_count(unit: usize, k: f64) -> EsResult<usize> {
    let k = if k.is_nan() { 0.0 } else { k.max(0.0) };
    if unit > 0 && k * unit as f64 > MAX_REPEAT_BYTES as f64 {
        return Err(EsError::illegal(format!(
            "Creating strings with more than [{MAX_REPEAT_BYTES}] bytes is not supported"
        )));
    }
    Ok(k as usize)
}

/// Refuses to make a string of `n` bytes when it is over [`MAX_REPEAT_BYTES`].
fn makes(n: usize) -> EsResult<()> {
    repeat_count(1, n as f64).map(|_| ())
}

fn scalar_call(f: &str, a: &[J], t: &str, t0: &str) -> EsResult<J> {
    crate::util::paced(a.iter().map(|x| 1 + x.as_str().map_or(0, str::len) / 8).sum());
    let arg = |i: usize| a.get(i).cloned().unwrap_or(J::Null);
    let n = |i: usize| a.get(i).and_then(num);
    let s = |i: usize| a.get(i).and_then(text_of);
    if let Some((name, numbers)) = text_function(f) {
        // (how long the text will be)
        let long = |i: usize| s(i).map_or(0, |s| s.len());
        match f {
            "SPACE" => drop(repeat_count(1, n(0).unwrap_or(0.0))?),
            "REPEAT" => drop(repeat_count(long(0), n(1).unwrap_or(0.0))?),
            "CONCAT" | "INSERT" => makes(long(0) + long(1) + long(3))?,
            "REPLACE" if long(1) > 0 => {
                let (x, p) = (s(0).unwrap_or_default(), s(1).unwrap_or_default());
                let n = x.matches(p.as_str()).count();
                makes((x.len() - n * p.len()).saturating_add(n.saturating_mul(long(2))))?
            }
            _ => {}
        }
        use crate::script::Val;
        let value = |(i, v): (usize, &J)| match v {
            J::Null => Val::Null,
            v if numbers.contains(&i) => Val::Int(v.as_i64().unwrap_or(i64::MAX)),
            v => Val::Str(text_of(v).unwrap_or_default()),
        };
        let args: Vec<Val> = a.iter().enumerate().map(value).collect();
        return Ok(match crate::painless::sql_value(name, &args)? {
            Val::Int(x) => json!(x),
            Val::Str(s) => json!(s),
            _ => J::Null,
        });
    }
    // functions of one number that are null for a null argument
    let math1 = |g: fn(f64) -> f64| -> J { n(0).map_or(J::Null, |x| real(g(x))) };
    Ok(match f {
        "ABS" => match (whole(&arg(0)), n(0)) {
            (Some(x), _) if x.abs() > bounds(t).1 => {
                return Err(match t {
                    "byte" | "short" => out_of_range(x.abs(), t),
                    _ => {
                        let why = format!("[{x}] cannot be negated since the result is outside the range");
                        EsError::new(400, "invalid_argument_exception", why)
                    }
                })
            }
            (Some(x), _) => int_json(x.abs()),
            (_, x) => x.map_or(J::Null, |x| typed(x.abs(), t)),
        },
        "ROUND" | "TRUNCATE" | "TRUNC" => {
            let digits = n(1).unwrap_or(0.0).clamp(-400.0, 400.0) as i32;
            match (whole(&arg(0)), n(0)) {
                (_, None) => J::Null,
                // (one without a sign is a double by then)
                (Some(x), _) if t0 != "unsigned_long" => match 10i128.checked_pow(digits.min(0).unsigned_abs()) {
                    None => json!(0),
                    Some(ten) => {
                        let half = if f == "ROUND" { ten / 2 } else { 0 };
                        let x = (x.abs() + half) / ten * ten * x.signum();
                        let (least, most) = bounds(t);
                        if x < least || x > most {
                            return Err(EsError::new(500, "arithmetic_exception", format!("{t} overflow")));
                        }
                        int_json(x)
                    }
                },
                (_, Some(x)) if f == "ROUND" => real(round_to(x, digits)),
                (_, Some(x)) => real(truncate_to(x, digits)),
            }
        }
        "FLOOR" => math1(f64::floor),
        "CEILING" | "CEIL" => math1(f64::ceil),
        "SIGN" | "SIGNUM" => n(0).map_or(J::Null, |x| json!(i32::from(x > 0.0) - i32::from(x < 0.0))),
        "SQRT" => math1(f64::sqrt),
        "CBRT" => math1(f64::cbrt),
        "EXP" => math1(f64::exp),
        "EXPM1" => math1(f64::exp_m1),
        "LOG" | "LN" => math1(f64::ln),
        "LOG10" => math1(f64::log10),
        "SIN" => math1(f64::sin),
        "COS" => math1(f64::cos),
        "TAN" => math1(f64::tan),
        "ASIN" => math1(f64::asin),
        "ACOS" => math1(f64::acos),
        "ATAN" => math1(f64::atan),
        "SINH" => math1(f64::sinh),
        "COSH" => math1(f64::cosh),
        "COT" => math1(|x| 1.0 / x.tan()),
        "DEGREES" => math1(f64::to_degrees),
        "RADIANS" => math1(f64::to_radians),
        "ATAN2" => match (n(0), n(1)) {
            (Some(y), Some(x)) => real(y.atan2(x)),
            _ => J::Null,
        },
        "POWER" | "POW" => match (n(0), n(1)) {
            (Some(x), Some(y)) => real(x.powf(y)),
            _ => J::Null,
        },
        // (the first number that `java.util.Random` makes of the seed)
        "RANDOM" | "RAND" => match arg(0) {
            J::Null => J::Null,
            v => {
                const BITS: u64 = (1 << 48) - 1;
                let seed = v.as_i64().unwrap_or_else(|| v.as_f64().unwrap_or(0.0) as i64);
                let next = |s: u64| s.wrapping_mul(0x5_DEEC_E66D).wrapping_add(0xB) & BITS;
                let first = next((seed as u64 ^ 0x5_DEEC_E66D) & BITS);
                let whole = (first >> 22 << 27) + (next(first) >> 21);
                json!(whole as f64 / (1u64 << 53) as f64)
            }
        },
        "PI" => json!(std::f64::consts::PI),
        "E" => json!(std::f64::consts::E),
        "MOD" => J::Null,
        "STARTS_WITH" => match (s(0), s(1)) {
            (Some(x), Some(p)) => json!(x.starts_with(&p)),
            _ => J::Null,
        },
        "COALESCE" => a.iter().find(|v| !v.is_null()).cloned().unwrap_or(J::Null),
        "IFNULL" | "ISNULL" | "NVL" => {
            if arg(0).is_null() {
                arg(1)
            } else {
                arg(0)
            }
        }
        "NULLIF" => {
            if !arg(0).is_null() && cmp_values(&arg(0), &arg(1)) == Ordering::Equal {
                J::Null
            } else {
                arg(0)
            }
        }
        "GREATEST" | "LEAST" => {
            let mut best: Option<J> = None;
            for v in a {
                if v.is_null() {
                    continue;
                }
                best = Some(match best {
                    None => v.clone(),
                    Some(b) => {
                        let o = cmp_values(v, &b);
                        if (f == "GREATEST" && o == Ordering::Greater) || (f == "LEAST" && o == Ordering::Less) {
                            v.clone()
                        } else {
                            b
                        }
                    }
                });
            }
            best.unwrap_or(J::Null)
        }
        "IIF" => {
            if arg(0) == J::Bool(true) {
                arg(1)
            } else {
                arg(2)
            }
        }
        _ => {
            let Some([y, mo, d, h, mi, se, dow, doy]) = a.first().and_then(date_parts) else {
                return Ok(J::Null);
            };
            match f {
                "YEAR" => json!(y),
                "MONTH" | "MONTH_OF_YEAR" => json!(mo),
                "DAY" | "DAY_OF_MONTH" | "DAYOFMONTH" | "DOM" => json!(d),
                "HOUR" | "HOUR_OF_DAY" => json!(h),
                "MINUTE" | "MINUTE_OF_HOUR" => json!(mi),
                "SECOND" | "SECOND_OF_MINUTE" => json!(se),
                "DAY_OF_WEEK" | "DAYOFWEEK" | "DOW" => json!(dow),
                "DAY_OF_YEAR" | "DAYOFYEAR" | "DOY" => json!(doy),
                "QUARTER" => json!((mo - 1) / 3 + 1),
                "MONTH_NAME" | "MONTHNAME" => json!(MONTHS[(mo - 1) as usize]),
                "DAY_NAME" | "DAYNAME" => json!(DAYS[(dow - 1) as usize]),
                _ => return Err(EsError::unsupported(format!("SQL function [{f}]"))),
            }
        }
    })
}

const MONTHS: [&str; 12] = [
    "JANUARY",
    "FEBRUARY",
    "MARCH",
    "APRIL",
    "MAY",
    "JUNE",
    "JULY",
    "AUGUST",
    "SEPTEMBER",
    "OCTOBER",
    "NOVEMBER",
    "DECEMBER",
];
const DAYS: [&str; 7] = [
    "SUNDAY",
    "MONDAY",
    "TUESDAY",
    "WEDNESDAY",
    "THURSDAY",
    "FRIDAY",
    "SATURDAY",
];

/// The function names Elasticsearch SQL knows (for "did you mean" hints).
const ES_FUNCTIONS: &[&str] = &[
    "AVG",
    "COUNT",
    "FIRST",
    "FIRST_VALUE",
    "LAST",
    "LAST_VALUE",
    "MAX",
    "MIN",
    "SUM",
    "KURTOSIS",
    "MAD",
    "PERCENTILE",
    "PERCENTILE_RANK",
    "SKEWNESS",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "SUM_OF_SQUARES",
    "VAR_POP",
    "VAR_SAMP",
    "HISTOGRAM",
    "CASE",
    "COALESCE",
    "GREATEST",
    "IFNULL",
    "IIF",
    "ISNULL",
    "LEAST",
    "NULLIF",
    "NVL",
    "CURDATE",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURTIME",
    "DATEADD",
    "DATEDIFF",
    "DATEPART",
    "DATETIME_FORMAT",
    "DATETIME_PARSE",
    "DATETRUNC",
    "DATE_ADD",
    "DATE_DIFF",
    "DATE_FORMAT",
    "DATE_PARSE",
    "DATE_PART",
    "DATE_TRUNC",
    "DAY",
    "DAYNAME",
    "DAYOFMONTH",
    "DAYOFWEEK",
    "DAYOFYEAR",
    "DAY_NAME",
    "DAY_OF_MONTH",
    "DAY_OF_WEEK",
    "DAY_OF_YEAR",
    "DOM",
    "DOW",
    "DOY",
    "FORMAT",
    "HOUR",
    "HOUR_OF_DAY",
    "IDOW",
    "ISODAYOFWEEK",
    "ISODOW",
    "ISOWEEK",
    "ISOWEEKOFYEAR",
    "ISO_DAY_OF_WEEK",
    "ISO_WEEK_OF_YEAR",
    "IW",
    "IWOY",
    "MINUTE",
    "MINUTE_OF_DAY",
    "MINUTE_OF_HOUR",
    "MONTH",
    "MONTHNAME",
    "MONTH_NAME",
    "MONTH_OF_YEAR",
    "NOW",
    "QUARTER",
    "SECOND",
    "SECOND_OF_MINUTE",
    "TIMESTAMPADD",
    "TIMESTAMPDIFF",
    "TIMESTAMP_ADD",
    "TIMESTAMP_DIFF",
    "TIME_PARSE",
    "TODAY",
    "TO_CHAR",
    "WEEK",
    "WEEK_OF_YEAR",
    "YEAR",
    "ABS",
    "ACOS",
    "ASIN",
    "ATAN",
    "ATAN2",
    "CBRT",
    "CEIL",
    "CEILING",
    "COS",
    "COSH",
    "COT",
    "DEGREES",
    "E",
    "EXP",
    "EXPM1",
    "FLOOR",
    "LOG",
    "LOG10",
    "MOD",
    "PI",
    "POWER",
    "RADIANS",
    "RAND",
    "RANDOM",
    "ROUND",
    "SIGN",
    "SIGNUM",
    "SIN",
    "SINH",
    "SQRT",
    "TAN",
    "TRUNC",
    "TRUNCATE",
    "ASCII",
    "BIT_LENGTH",
    "CHAR",
    "CHARACTER_LENGTH",
    "CHAR_LENGTH",
    "CONCAT",
    "INSERT",
    "LCASE",
    "LEFT",
    "LENGTH",
    "LOCATE",
    "LTRIM",
    "OCTET_LENGTH",
    "POSITION",
    "REPEAT",
    "REPLACE",
    "RIGHT",
    "RTRIM",
    "SPACE",
    "STARTS_WITH",
    "SUBSTRING",
    "TRIM",
    "UCASE",
    "CAST",
    "CONVERT",
    "DATABASE",
    "USER",
    "ST_ASTEXT",
    "ST_ASWKT",
    "ST_DISTANCE",
    "ST_GEOMETRYTYPE",
    "ST_GEOMFROMTEXT",
    "ST_WKTTOSQL",
    "ST_X",
    "ST_Y",
    "ST_Z",
    "SCORE",
];

#[cfg(test)]
mod tests {
    use super::similarity;

    #[test]
    fn deep_nesting_and_huge_repeat_are_errors() {
        use super::{lex, repeat_count, Parser};
        let q = format!("SELECT {}1{} FROM t", "(".repeat(100_000), ")".repeat(100_000));
        let mut p = Parser {
            toks: lex(&q).unwrap(),
            pos: 0,
            text: &q,
            depth: 0,
            chained: 0,
        };
        assert!(p.select().is_err());
        let q = format!("SELECT {}1 FROM t", "NOT ".repeat(100_000));
        let mut p = Parser {
            toks: lex(&q).unwrap(),
            pos: 0,
            text: &q,
            depth: 0,
            chained: 0,
        };
        assert!(p.select().is_err());
        assert!(repeat_count(8, 1e11).is_err());
        assert_eq!(repeat_count(1, 3.0).unwrap(), 3);
    }

    #[test]
    fn suggestions() {
        assert!(similarity("nope", "name") >= 0.5);
        assert!(similarity("nope", "n") < 0.5);
        assert!(similarity("nopex", "name") < 0.5);
    }
}
