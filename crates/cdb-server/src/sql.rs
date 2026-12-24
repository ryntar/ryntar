//! `POST _sql`: a subset of Elasticsearch SQL, translated into searches.
//!
//! Supported: `SELECT <columns | * | aggregates> FROM <index> [WHERE ...] [GROUP BY <columns>] [HAVING ...]
//! [ORDER BY ...] [LIMIT n]`. Conditions: comparisons, `AND`/`OR`/`NOT`, `IS [NOT] NULL`, `[NOT] LIKE`,
//! `[NOT] IN (...)`, `[NOT] BETWEEN`, `MATCH(field, 'text')`, `QUERY('query string')`. Aggregates:
//! `COUNT(*)`, `COUNT(f)`, `COUNT(DISTINCT f)`, `SUM`, `AVG`, `MIN`, `MAX`. Formats: `json`, `txt`, `csv`.
//!
//! Anything else (expressions in the select list, functions, joins, subqueries, cursors, `SHOW`,
//! `DESCRIBE`, ...) is refused, as is a result larger than `fetch_size` (it would need a cursor).

use std::cmp::Ordering;

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::mapping::FieldDef;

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
}

/// Characters of a query, as many as an ES|QL query may have.
const MAX_TEXT: usize = 1_000_000;

fn lex(text: &str) -> EsResult<Vec<Token>> {
    if text.len() > MAX_TEXT {
        return Err(EsError::illegal(format!(
            "the SQL query is too large [{} bytes > {MAX_TEXT}]",
            text.len()
        )));
    }
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let (mut i, mut line, mut col0) = (0usize, 1usize, 0usize);
    while i < chars.len() {
        let c = chars[i];
        let col = i - col0 + 1;
        let push = |out: &mut Vec<Token>, tok| out.push(Token { tok, line, col });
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
        if c.is_ascii_alphabetic() || c == '_' || c == '@' {
            let s = i;
            while i < chars.len()
                && (chars[i].is_ascii_alphanumeric() || matches!(chars[i], '_' | '@' | '.' | '-' | '*'))
            {
                // (`-` and `*` belong to index patterns such as `logs-*`; in an expression they need spaces)
                if matches!(chars[i], '-' | '*') && !(i + 1 < chars.len() && chars[i + 1].is_ascii_alphanumeric()) {
                    if chars[i] == '*' && chars[i - 1] == '-' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            push(&mut out, Tok::Ident(chars[s..i].iter().collect()));
            continue;
        }
        if c.is_ascii_digit() || (c == '.' && chars.get(i + 1).is_some_and(|d| d.is_ascii_digit())) {
            let s = i;
            while i < chars.len()
                && (chars[i].is_ascii_digit() || chars[i] == '.' || chars[i] == 'e' || chars[i] == 'E')
            {
                i += 1;
            }
            push(&mut out, Tok::Num(chars[s..i].iter().collect()));
            continue;
        }
        if c == '\'' || c == '"' {
            let mut s = String::new();
            let start = i;
            i += 1;
            loop {
                match chars.get(i) {
                    None => {
                        return Err(EsError::parsing(format!(
                            "line {line}:{col}: token recognition error at: '{}'",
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
                    }
                }
            }
            push(&mut out, if c == '\'' { Tok::Str(s) } else { Tok::Quoted(s) });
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
            push(&mut out, Tok::Sym(s));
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
        push(&mut out, Tok::Sym(sym));
        i += 1;
    }
    let col = chars.len() - col0 + 1;
    out.push(Token {
        tok: Tok::End,
        line,
        col,
    });
    Ok(out)
}

// ---------------------------------------------------------------- parser

#[derive(Clone, Debug, PartialEq)]
enum Expr {
    Col(String, (usize, usize)),
    Num(f64, bool),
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
    having: Option<Expr>,
    order: Vec<(Expr, bool)>,
    limit: Option<usize>,
}

struct Parser<'a> {
    toks: Vec<Token>,
    pos: usize,
    text: &'a str,
    /// see `source_text`
    places: std::cell::OnceCell<(Vec<usize>, Vec<usize>)>,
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
            let text = self.source_text(&start, end);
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
        let mut group = Vec::new();
        if self.eat_kw("GROUP") {
            if !self.eat_kw("BY") {
                let t = self.peek().clone();
                return Err(self.err(&t, "missing 'BY' at"));
            }
            loop {
                group.push(self.expr()?);
                if self.peek().tok == Tok::Sym(",") {
                    self.next();
                    continue;
                }
                break;
            }
        }
        let having = if self.eat_kw("HAVING") {
            Some(self.expr()?)
        } else {
            None
        };
        let mut order = Vec::new();
        if self.eat_kw("ORDER") {
            if !self.eat_kw("BY") {
                let t = self.peek().clone();
                return Err(self.err(&t, "missing 'BY' at"));
            }
            loop {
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
            having,
            order,
            limit,
        })
    }

    /// The text of the query from `start` up to the token `end` (exclusive), as written.
    fn source_text(&self, start: &Token, end: usize) -> String {
        // (where each character and each line starts: every item of a list of any length asks)
        let (chars, lines) = self.places.get_or_init(|| {
            let mut lines = vec![0];
            let chars: Vec<usize> = self.text.char_indices().map(|(i, _)| i).collect();
            lines.extend(
                self.text
                    .chars()
                    .enumerate()
                    .filter(|(_, c)| *c == '\n')
                    .map(|(i, _)| i + 1),
            );
            (chars, lines)
        });
        let offset = |t: &Token| -> usize {
            let at = lines.get(t.line - 1).map_or(chars.len(), |l| l + t.col - 1);
            chars.get(at).copied().unwrap_or(self.text.len())
        };
        let a = offset(start);
        let b = if end < self.toks.len() && self.toks[end].tok != Tok::End {
            offset(&self.toks[end])
        } else {
            self.text.len()
        };
        let mut s = self.text[a..b.max(a)].trim_end().to_string();
        if s.ends_with(',') {
            s.pop();
        }
        // (an alias written after the item is not part of it)
        s.trim_end().to_string()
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
            self.next();
            return Ok(match self.unary()? {
                Expr::Num(n, i) => Expr::Num(-n, i),
                e => Expr::Neg(Box::new(e)),
            });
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
            let mut list = vec![self.primary()?];
            while self.peek().tok == Tok::Sym(",") {
                self.next();
                list.push(self.primary()?);
            }
            self.expect_sym(")")?;
            return Ok(Expr::In(Box::new(l), list, neg));
        }
        if self.eat_kw("BETWEEN") {
            let a = self.primary()?;
            if !self.eat_kw("AND") {
                let t = self.peek().clone();
                return Err(self.err(&t, "mismatched input"));
            }
            let b = self.primary()?;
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
            Tok::Num(n) => Ok(Expr::Num(
                n.parse().map_err(|_| self.err(&t, "mismatched input"))?,
                !n.contains(['.', 'e', 'E']),
            )),
            Tok::Str(s) => Ok(Expr::Str(s)),
            Tok::Sym("*") => Ok(Expr::Star),
            Tok::Sym("-") => match self.primary()? {
                Expr::Num(n, i) => Ok(Expr::Num(-n, i)),
                e => Ok(Expr::Neg(Box::new(e))),
            },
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
        "keyword" | "wildcard" => "keyword",
        "constant_keyword" => "constant_keyword",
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
}

impl Schema {
    fn load(srv: &Server, from: &str, at: (usize, usize)) -> EsResult<Schema> {
        let cat = srv.cat();
        let indices = cat.resolve(from, true).unwrap_or_default();
        if indices.is_empty() {
            return Err(verification(vec![(at, format!("Unknown index [{from}]"))]));
        }
        let mut fields = crate::btree::BTreeMap::new();
        for i in indices {
            for (p, f) in &i.mapping().fields {
                if f.hidden || f.alias_of.is_some() {
                    continue;
                }
                if let Some(t) = sql_type(f) {
                    fields.entry(p.clone()).or_insert((t, f.clone()));
                }
            }
        }
        Ok(Schema { fields })
    }
    fn col(&self, name: &str, at: (usize, usize)) -> EsResult<(&'static str, &FieldDef)> {
        match self.fields.get(name) {
            Some((t, f)) => Ok((t, f)),
            None => {
                let mut scored: Vec<(f64, &String)> = self
                    .fields
                    .keys()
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
    /// The keyword multi-field of a text field.
    fn keyword_of(&self, c: &str) -> Option<String> {
        self.fields
            .iter()
            .find(|(p, (t, f))| f.source_path == c && *p != c && *t == "keyword")
            .map(|(p, _)| p.clone())
    }

    /// The columns of `*`: the top fields in name order (multi-fields are left out).
    fn star(&self) -> Vec<String> {
        self.fields
            .iter()
            .filter(|(p, (_, f))| f.source_path == **p)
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

fn literal(e: &Expr) -> Option<J> {
    match e {
        Expr::Num(n, true) => Some(json!(*n as i64)),
        Expr::Num(n, false) => Some(json!(n)),
        Expr::Str(s) => Some(json!(s)),
        Expr::Bool(b) => Some(json!(b)),
        _ => None,
    }
}

fn not(q: J) -> J {
    json!({"bool": {"must_not": [q]}})
}

/// A WHERE condition as a query.
fn condition(e: &Expr, schema: &Schema) -> EsResult<J> {
    let column = |e: &Expr| -> EsResult<String> {
        match e {
            Expr::Col(c, at) => schema.col(c, *at).map(|_| c.clone()),
            _ => Err(EsError::unsupported("conditions other than on a column and a literal")),
        }
    };
    let exact = |c: &str| -> EsResult<String> {
        // (text is compared through its keyword multi-field, as Elasticsearch does)
        match schema.fields.get(c) {
            Some(("text", _)) => schema
                .keyword_of(c)
                .ok_or_else(|| EsError::unsupported(format!("exact comparison on the text field [{c}]"))),
            _ => Ok(c.to_string()),
        }
    };
    Ok(match e {
        Expr::And(a, b) => json!({"bool": {"filter": [condition(a, schema)?, condition(b, schema)?]}}),
        Expr::Or(a, b) => {
            json!({"bool": {"should": [condition(a, schema)?, condition(b, schema)?], "minimum_should_match": 1}})
        }
        // (a missing value is neither true nor false)
        Expr::Not(a) if matches!(**a, Expr::Col(..)) => {
            let Expr::Col(c, at) = &**a else { unreachable!() };
            schema.col(c, *at)?;
            json!({"term": {c: {"value": false}}})
        }
        Expr::Not(a) => not(condition(a, schema)?),
        Expr::Bool(true) => json!({"match_all": {}}),
        Expr::Bool(false) => json!({"match_none": {}}),
        Expr::Cmp(op, l, r) => {
            let (col, lit, op) = match (literal(l), literal(r)) {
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
            let col = exact(&col)?;
            match op {
                "=" => json!({"term": {col: {"value": lit}}}),
                "!=" => not(json!({"term": {col: {"value": lit}}})),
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
                .map(|x| literal(x).ok_or_else(|| EsError::unsupported("IN with values other than literals")))
                .collect::<EsResult<Vec<_>>>()?;
            let q = json!({"terms": {col: values}});
            if *neg {
                not(q)
            } else {
                q
            }
        }
        Expr::Between(a, lo, hi, neg) => {
            let (Some(lo), Some(hi)) = (literal(lo), literal(hi)) else {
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
            let numeric = is_integer(t) || matches!(t, "double" | "float" | "half_float" | "scaled_float");
            let (func, typ) = match (f, distinct) {
                ("COUNT", false) => ("COUNT_FIELD", "long"),
                ("COUNT", true) => ("COUNT_DISTINCT", "long"),
                (_, true) => return Err((None, format!("\u{0}{f}(DISTINCT ...)"))),
                ("SUM", _) if numeric => ("SUM", if is_integer(t) { "long" } else { "double" }),
                ("AVG", _) if numeric => ("AVG", "double"),
                ("MIN", _) if numeric || t == "datetime" => ("MIN", t),
                ("MAX", _) if numeric || t == "datetime" => ("MAX", t),
                _ => {
                    return Err((
                        None,
                        format!("argument of [{text}] must be [numeric], found value [{c}] type [{t}]"),
                    ))
                }
            };
            Ok((func.into(), Some(c.clone()), typ))
        }
        _ => Err((None, format!("\u{0}this use of {f}"))),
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

fn value_of(src: &J, path: &str) -> J {
    if let Some(v) = src.get(path) {
        return v.clone();
    }
    // dotted path through objects
    let mut cur = src;
    for part in path.split('.') {
        match cur.get(part) {
            Some(v) => cur = v,
            None => return J::Null,
        }
    }
    cur.clone()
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
fn shape(v: J, typ: &str, name: &str) -> EsResult<J> {
    let v = match v {
        J::Array(mut a) if a.len() <= 1 => a.pop().unwrap_or(J::Null),
        J::Array(_) => {
            return Err(EsError::new(
                400,
                "ql_illegal_argument_exception",
                format!("Arrays (returned by [{name}]) are not supported"),
            ))
        }
        v => v,
    };
    Ok(match (typ, &v) {
        (_, J::Null) => J::Null,
        ("datetime", _) => date_text(&v),
        (t, J::String(s)) if is_integer(t) => s.parse::<i64>().map(J::from).unwrap_or(v),
        (t, J::Number(n)) if is_integer(t) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f as i64))
            .map_or(v.clone(), J::from),
        ("double" | "float" | "half_float" | "scaled_float", J::String(s)) => {
            s.parse::<f64>().map(|f| json!(f)).unwrap_or(v)
        }
        ("double" | "float" | "half_float" | "scaled_float", J::Number(n)) => json!(n.as_f64().unwrap_or(0.0)),
        _ => v,
    })
}

fn cmp_values(a: &J, b: &J) -> Ordering {
    match (a, b) {
        (J::Null, J::Null) => Ordering::Equal,
        (J::Null, _) => Ordering::Less,
        (_, J::Null) => Ordering::Greater,
        (J::Number(x), J::Number(y)) => x.as_f64().partial_cmp(&y.as_f64()).unwrap_or(Ordering::Equal),
        (J::String(x), J::String(y)) => x.cmp(y),
        (J::Bool(x), J::Bool(y)) => x.cmp(y),
        _ => Ordering::Equal,
    }
}

/// `POST _sql` body → result `(columns, rows)`.
fn run(srv: &Server, body: &J) -> EsResult<(Vec<Column>, Vec<Vec<J>>)> {
    let Some(obj) = body.as_object() else {
        return Err(EsError::new(
            400,
            "x_content_parse_exception",
            "request body is required",
        ));
    };
    for (k, v) in obj {
        match k.as_str() {
            "query" | "fetch_size" | "time_zone" | "request_timeout" | "page_timeout" | "client_id" | "mode"
            | "version" | "binary_format" => {}
            "columnar"
            | "field_multi_value_leniency"
            | "index_using_frozen"
            | "keep_on_completion"
            | "keep_alive"
            | "wait_for_completion_timeout"
                if v == &J::Bool(false) || k == "keep_alive" || k == "wait_for_completion_timeout" => {}
            "filter"
            | "params"
            | "runtime_mappings"
            | "cursor"
            | "catalog"
            | "columnar"
            | "field_multi_value_leniency" => return Err(EsError::unsupported(format!("_sql [{k}]"))),
            _ => {
                return Err(EsError::new(
                    400,
                    "x_content_parse_exception",
                    format!("[1:2] [sql/query] unknown field [{k}]"),
                ))
            }
        }
    }
    if obj
        .get("time_zone")
        .and_then(|z| z.as_str())
        .is_some_and(|z| z != "Z" && z != "UTC")
    {
        return Err(EsError::unsupported("_sql [time_zone] other than UTC"));
    }
    let text = obj.get("query").and_then(|q| q.as_str()).ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: one of [query] or [cursor] is required;",
        )
    })?;
    if text.len() > MAX_QUERY_BYTES {
        return Err(EsError::parsing(format!(
            "SQL statement is too large: [{}] bytes, the limit is [{MAX_QUERY_BYTES}]",
            text.len()
        )));
    }
    let fetch = match obj.get("fetch_size").filter(|f| !f.is_null()) {
        None => 1000,
        // (`declareInt`: a string of digits is a number too)
        Some(f) => match f.as_i64().or_else(|| f.as_str()?.trim().parse().ok()) {
            Some(n) if n <= 0 => return Err(EsError::illegal("fetch_size must be more than 0.")),
            Some(n) if n <= i32::MAX as i64 => n as usize,
            _ => return Err(EsError::parsing("[sql/query] failed to parse field [fetch_size]").at_value("fetch_size")),
        },
    };
    let mut p = Parser {
        toks: lex(text)?,
        pos: 0,
        text,
        places: Default::default(),
        depth: 0,
        chained: 0,
    };
    let mut sel = p.select()?;
    let named = crate::scope::narrow(srv, "POST", "_sql", Some(&sel.from)).map_err(|e| match e.status {
        // (what the caller may not read does not exist for it)
        403 => verification(vec![(sel.from_at, format!("Unknown index [{}]", sel.from))]),
        _ => e,
    })?;
    if let Some(named) = named {
        let named = named.into_owned();
        sel.from = named;
    }
    let schema = Schema::load(srv, &sel.from, sel.from_at)?;

    let is_agg =
        |e: &Expr| matches!(e, Expr::Func(f, _, _) if matches!(f.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX"));
    let grouped = !sel.group.is_empty() || sel.items.iter().any(|i| has_agg(&i.expr));

    // group keys
    let mut groups = Vec::new();
    for g in &sel.group {
        match g {
            Expr::Col(c, at) => {
                let (t, _) = schema.col(c, *at)?;
                let mut field = c.clone();
                if t == "text" {
                    // (grouped by its keyword multi-field)
                    match schema.keyword_of(c) {
                        Some(k) => field = k,
                        None => return Err(verification(vec![(*at, format!("Field [{c}] of data type [text] cannot be used for grouping; No keyword/multi-field defined exact matches for [{c}]; define one or use MATCH/QUERY instead"))])),
                    }
                }
                groups.push((c.clone(), t, field));
            }
            _ => return Err(EsError::unsupported("GROUP BY other than columns")),
        }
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
        match &item.expr {
            Expr::Star if !grouped => {
                for c in schema.star() {
                    crate::memgov::made(std::mem::size_of::<Column>() + 3 * c.len() + 64, "<sql>");
                    let t = schema.fields[&c].0;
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
    let query = match &sel.filter {
        Some(f) => condition(f, &schema)?,
        None => json!({"match_all": {}}),
    };

    let mut rows: Vec<Vec<J>> = Vec::new();
    if !grouped {
        if sel.having.is_some() {
            return Err(EsError::unsupported("HAVING without grouping"));
        }
        let mut sort = Vec::new();
        for (e, desc) in &sel.order {
            match e {
                Expr::Col(c, at) => {
                    let name = schema.col(c, *at).map(|_| c.clone()).or_else(|e| {
                        columns
                            .iter()
                            .find(|x| &x.name == c)
                            .and_then(|x| match &x.kind {
                                Kind::Field(f) => Some(f.clone()),
                                _ => None,
                            })
                            .ok_or(e)
                    })?;
                    let order = if *desc { "desc" } else { "asc" };
                    let missing = if *desc { "_first" } else { "_last" };
                    sort.push(json!({name: {"order": order, "missing": missing}}));
                }
                Expr::Func(f, ..) if f == "SCORE" => {
                    sort.push(json!({"_score": {"order": if *desc {"desc"} else {"asc"}}}))
                }
                _ => return Err(EsError::unsupported("ORDER BY other than columns")),
            }
        }
        let size = sel.limit.unwrap_or(fetch + 1).min(fetch + 1);
        let req = json!({"size": size, "query": query, "sort": sort, "track_total_hits": false});
        let res = crate::join::whole(srv.dispatch(
            "POST",
            &format!("/{}/_search", crate::util::url_encode(&sel.from)),
            vec![],
            &req,
        )?)?;
        let hits = res["hits"]["hits"].as_array().cloned().unwrap_or_default();
        if hits.len() > fetch && sel.limit.is_none_or(|l| l > fetch) {
            return Err(EsError::unsupported("SQL results larger than [fetch_size] (cursors)"));
        }
        // (nothing of the expressions moves from here on)
        let seen = Types::default();
        let types = |x: &Expr| expr_type(x, &col_ty, &agg_ty, "", Some(&seen)).unwrap_or("null");
        for h in hits.iter().take(sel.limit.unwrap_or(usize::MAX)) {
            crate::util::in_time();
            let src = match &h["_source"] {
                J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                    serde_json::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                }
                v => v.clone(),
            };
            let mut row = Vec::with_capacity(columns.len());
            let field = |f: &str, typ: &str| -> EsResult<J> {
                let source_path = schema
                    .fields
                    .get(f)
                    .map(|(_, d)| d.source_path.clone())
                    .unwrap_or(f.to_string());
                shape(value_of(&src, &source_path), typ, f)
            };
            for c in &columns {
                match &c.kind {
                    Kind::Field(f) => row.push(counted(field(f, c.typ)?)),
                    Kind::Expr(e) => {
                        let get = |x: &Expr| match x {
                            Expr::Col(f, _) => field(f, types(x)).unwrap_or(J::Null),
                            _ => J::Null,
                        };
                        row.push(counted(eval_scalar(e, &get, &types)?));
                    }
                    _ => {}
                }
            }
            rows.push(row);
        }
        return Ok((columns, rows));
    }

    // aggregations
    let mut aggs = Map::new();
    for (i, c) in columns.iter().enumerate() {
        if let Kind::Agg(func, Some(f)) = &c.kind {
            let a = match func.as_str() {
                "COUNT_FIELD" => json!({"value_count": {"field": f}}),
                "COUNT_DISTINCT" => json!({"cardinality": {"field": f}}),
                "SUM" => json!({"sum": {"field": f}}),
                "AVG" => json!({"avg": {"field": f}}),
                "MIN" => json!({"min": {"field": f}}),
                _ => json!({"max": {"field": f}}),
            };
            aggs.insert(format!("a{i}"), a);
        }
    }
    for (j, (_, func, field, _)) in hidden.borrow().iter().enumerate() {
        if let Some(f) = field {
            let a = match func.as_str() {
                "COUNT_FIELD" => json!({"value_count": {"field": f}}),
                "COUNT_DISTINCT" => json!({"cardinality": {"field": f}}),
                "SUM" => json!({"sum": {"field": f}}),
                "AVG" => json!({"avg": {"field": f}}),
                "MIN" => json!({"min": {"field": f}}),
                _ => json!({"max": {"field": f}}),
            };
            aggs.insert(format!("x{j}"), a);
        }
    }
    // having: aggregates it names that are not columns become extra aggregations
    let agg_value = |b: &J, c: &Column, i: usize| -> J {
        match &c.kind {
            Kind::Agg(f, None) if f == "COUNT" => b["doc_count"].clone(),
            Kind::Agg(_, _) => {
                let a = &b[format!("a{i}")];
                let v = a["value"].clone();
                if c.typ == "datetime" {
                    return if v.is_null() { v } else { date_text(&v) };
                }
                if is_integer(c.typ) {
                    return v.as_f64().map_or(J::Null, |f| json!(f as i64));
                }
                v
            }
            _ => J::Null,
        }
    };
    let mut buckets: Vec<J> = Vec::new();
    if groups.is_empty() {
        let req = json!({"size": 0, "query": query, "track_total_hits": true, "aggs": aggs});
        let res = crate::join::whole(srv.dispatch(
            "POST",
            &format!("/{}/_search", crate::util::url_encode(&sel.from)),
            vec![],
            &req,
        )?)?;
        let mut b = res["aggregations"].clone();
        if !b.is_object() {
            b = json!({});
        }
        b["doc_count"] = res["hits"]["total"]["value"].clone();
        buckets.push(b);
    } else {
        let sources: Vec<J> = groups
            .iter()
            .enumerate()
            .map(|(i, (_, _, field))| json!({format!("g{i}"): {"terms": {"field": field, "missing_bucket": true}}}))
            .collect();
        let mut after: Option<J> = None;
        loop {
            let mut comp = json!({"size": 1000, "sources": sources});
            if let Some(a) = &after {
                comp["after"] = a.clone();
            }
            let req = json!({"size": 0, "query": query, "aggs": {"g": {"composite": comp, "aggs": aggs}}});
            let res = crate::join::whole(srv.dispatch(
                "POST",
                &format!("/{}/_search", crate::util::url_encode(&sel.from)),
                vec![],
                &req,
            )?)?;
            let page = res["aggregations"]["g"]["buckets"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let done = page.len() < 1000;
            buckets.extend(page);
            // without HAVING or ORDER BY the result is the first buckets in key order: past the limit or
            // the fetch size (which is refused below) the rest is not needed
            if sel.having.is_none() && sel.order.is_empty() {
                let cap = match sel.limit {
                    Some(l) if l <= fetch => l,
                    _ => fetch + 1,
                };
                if buckets.len() >= cap {
                    break;
                }
            }
            let max = crate::query::limits::max_buckets();
            if buckets.len() > max {
                return Err(EsError::new(
                    400,
                    "too_many_buckets_exception",
                    format!(
                        "Trying to create too many buckets. Must be less than or equal to: [{max}] but was [{}]. This limit can be set by changing the [search.max_buckets] cluster level setting.",
                        buckets.len()
                    ),
                ));
            }
            match res["aggregations"]["g"].get("after_key") {
                Some(k) if !done => after = Some(k.clone()),
                _ => break,
            }
        }
    }
    // (nothing of the expressions moves from here on)
    let seen = Types::default();
    let types = |x: &Expr| expr_type(x, &col_ty, &agg_ty, "", Some(&seen)).unwrap_or("null");
    for b in &buckets {
        crate::util::in_time();
        let mut row = Vec::with_capacity(columns.len());
        for (i, c) in columns.iter().enumerate() {
            row.push(counted(match &c.kind {
                Kind::Group(g) => shape(b["key"][format!("g{g}")].clone(), c.typ, &c.name)?,
                Kind::Expr(e) => {
                    let get = |x: &Expr| -> J {
                        match x {
                            Expr::Col(c, _) => match groups.iter().position(|(g, _, _)| g == c) {
                                Some(g) => shape(b["key"][format!("g{g}")].clone(), types(x), c).unwrap_or(J::Null),
                                None => J::Null,
                            },
                            _ => {
                                let plain = unplaced(x);
                                let hid = hidden.borrow();
                                let Some(j) = hid.iter().position(|h| h.0 == plain) else {
                                    return J::Null;
                                };
                                let (_, func, _, t) = &hid[j];
                                if func == "COUNT" {
                                    return b["doc_count"].clone();
                                }
                                let v = b[format!("x{j}")]["value"].clone();
                                if *t == "datetime" {
                                    if v.is_null() {
                                        v
                                    } else {
                                        date_text(&v)
                                    }
                                } else if is_integer(t) {
                                    v.as_f64().map_or(J::Null, |f| json!(f as i64))
                                } else {
                                    v
                                }
                            }
                        }
                    };
                    eval_scalar(e, &get, &types)?
                }
                _ => agg_value(b, c, i),
            }));
        }
        rows.push(row);
    }
    let written: Vec<Expr> = match sel.having.is_some() || !sel.order.is_empty() {
        true => sel.items.iter().map(|i| unplaced(&i.expr)).collect(),
        false => vec![],
    };
    if let (Some(h), false) = (&sel.having, rows.is_empty()) {
        let h = Having::new(h, &|e| column_index(e, &columns, &written))?;
        let mut missing = None;
        rows.retain(|r| {
            missing.is_none()
                && h.holds(r).unwrap_or_else(|e| {
                    missing = Some(e);
                    false
                })
        });
        if let Some(e) = missing {
            return Err(e);
        }
    }
    // ordering: by output column (name, alias or the aggregate as written)
    if !sel.order.is_empty() {
        let mut keys = Vec::new();
        for (e, desc) in &sel.order {
            let i = column_index(e, &columns, &written)
                .ok_or_else(|| EsError::unsupported("ORDER BY a value that is not a column of the result"))?;
            keys.push((i, *desc));
        }
        rows.sort_by(|a, b| {
            for (i, desc) in &keys {
                let o = cmp_values(&a[*i], &b[*i]);
                let o = if *desc { o.reverse() } else { o };
                if o != Ordering::Equal {
                    return o;
                }
            }
            Ordering::Equal
        });
    }
    if let Some(l) = sel.limit {
        rows.truncate(l);
    }
    if rows.len() > fetch {
        return Err(EsError::unsupported("SQL results larger than [fetch_size] (cursors)"));
    }
    Ok((columns, rows))
}

/// An expression without the places of its columns, to compare two that are written the same.
fn unplaced(e: &Expr) -> Expr {
    match e {
        Expr::Col(c, _) => Expr::Col(c.to_ascii_lowercase(), (0, 0)),
        Expr::Func(f, d, args) => Expr::Func(f.clone(), *d, args.iter().map(unplaced).collect()),
        Expr::Arith(op, a, b) => Expr::Arith(*op, Box::new(unplaced(a)), Box::new(unplaced(b))),
        Expr::Cmp(op, a, b) => Expr::Cmp(op, Box::new(unplaced(a)), Box::new(unplaced(b))),
        Expr::Neg(a) => Expr::Neg(Box::new(unplaced(a))),
        Expr::Cast(a, t, n) => Expr::Cast(Box::new(unplaced(a)), t.clone(), *n),
        other => other.clone(),
    }
}

/// The result column an expression of ORDER BY / HAVING stands for; `written`: the select items, [`unplaced`].
fn column_index(e: &Expr, columns: &[Column], written: &[Expr]) -> Option<usize> {
    if let Expr::Col(c, _) = e {
        if let Some(i) = columns.iter().position(|x| &x.name == c) {
            return Some(i);
        }
        return columns.iter().position(|x| matches!(&x.kind, Kind::Field(f) if f == c));
    }
    // the same aggregate as a select item
    let plain = unplaced(e);
    written.iter().position(|w| *w == plain).filter(|i| *i < columns.len())
}

/// A HAVING condition whose values are places in the row: they are looked up once, not for every row.
enum Having<'a> {
    And(Box<Having<'a>>, Box<Having<'a>>),
    Or(Box<Having<'a>>, Box<Having<'a>>),
    Not(Box<Having<'a>>),
    Cmp(&'a str, Side, Side),
    /// One this server does not know: an error only where the condition comes to it.
    Unknown,
}

enum Side {
    Is(J),
    At(usize),
    /// Not a column of the result: an error only where the condition comes to it.
    Missing,
}

impl Side {
    fn of<'r>(&'r self, row: &'r [J]) -> EsResult<&'r J> {
        match self {
            Side::Is(v) => Ok(v),
            Side::At(i) => Ok(&row[*i]),
            Side::Missing => Err(EsError::unsupported(
                "HAVING on a value that is not a column of the result",
            )),
        }
    }
}

impl<'a> Having<'a> {
    fn new(e: &'a Expr, column: &dyn Fn(&Expr) -> Option<usize>) -> EsResult<Having<'a>> {
        let of = |e| Having::new(e, column).map(Box::new);
        Ok(match e {
            Expr::And(a, b) => Having::And(of(a)?, of(b)?),
            Expr::Or(a, b) => Having::Or(of(a)?, of(b)?),
            Expr::Not(a) => Having::Not(of(a)?),
            Expr::Cmp(op, l, r) => {
                let side = |x: &Expr| match literal(x) {
                    Some(v) => Side::Is(v),
                    None => column(x).map_or(Side::Missing, Side::At),
                };
                Having::Cmp(op, side(l), side(r))
            }
            _ => Having::Unknown,
        })
    }

    fn holds(&self, row: &[J]) -> EsResult<bool> {
        Ok(match self {
            Having::And(a, b) => a.holds(row)? && b.holds(row)?,
            Having::Or(a, b) => a.holds(row)? || b.holds(row)?,
            Having::Not(a) => !a.holds(row)?,
            Having::Unknown => return Err(EsError::unsupported("this HAVING condition")),
            Having::Cmp(op, l, r) => {
                let (a, b) = (l.of(row)?, r.of(row)?);
                if a.is_null() || b.is_null() {
                    return Ok(false);
                }
                let o = cmp_values(a, b);
                match *op {
                    "=" => o == Ordering::Equal,
                    "!=" => o != Ordering::Equal,
                    "<" => o == Ordering::Less,
                    ">" => o == Ordering::Greater,
                    "<=" => o != Ordering::Greater,
                    _ => o != Ordering::Less,
                }
            }
        })
    }
}

// ---------------------------------------------------------------- output

fn cell_text(v: &J) -> String {
    match v {
        J::Null => "null".into(),
        J::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn txt(columns: &[Column], rows: &[Vec<J>]) -> String {
    let widths: Vec<usize> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            rows.iter()
                .map(|r| cell_text(&r[i]).chars().count())
                .chain([c.name.chars().count(), 15])
                .max()
                .unwrap_or(15)
        })
        .collect();
    // (every row is as wide as the longest value of each column)
    let width = widths.iter().map(|w| w + 1).sum::<usize>();
    crate::memgov::take(width.saturating_mul(rows.len() + 2).saturating_mul(2), "sql");
    let mut out = String::new();
    let head: Vec<String> = columns
        .iter()
        .zip(&widths)
        .map(|(c, w)| {
            let n = c.name.chars().count();
            let left = (w - n) / 2;
            format!("{}{}{}", " ".repeat(left), c.name, " ".repeat(w - n - left))
        })
        .collect();
    out.push_str(&head.join("|"));
    out.push('\n');
    out.push_str(&widths.iter().map(|w| "-".repeat(*w)).collect::<Vec<_>>().join("+"));
    out.push('\n');
    for r in rows {
        let cells: Vec<String> = r
            .iter()
            .zip(&widths)
            .map(|(v, w)| {
                let t = cell_text(v);
                let n = t.chars().count();
                format!("{t}{}", " ".repeat(w - n))
            })
            .collect();
        out.push_str(&cells.join("|"));
        out.push('\n');
    }
    out
}

fn csv(columns: &[Column], rows: &[Vec<J>]) -> String {
    let esc = |s: String| {
        if s.contains([',', '"', '\r', '\n']) {
            format!("\"{}\"", s.replace('"', "\"\""))
        } else {
            s
        }
    };
    let mut out = columns
        .iter()
        .map(|c| esc(c.name.clone()))
        .collect::<Vec<_>>()
        .join(",");
    out.push_str("\r\n");
    for r in rows {
        let line: Vec<String> = r
            .iter()
            .map(|v| esc(if v.is_null() { String::new() } else { cell_text(v) }))
            .collect();
        crate::memgov::made(4 * line.iter().map(|c| c.len() + 32).sum::<usize>(), "<sql>");
        out.push_str(&line.join(","));
        out.push_str("\r\n");
    }
    out
}

/// `POST/GET _sql`.
pub fn handle(srv: &Server, body: &J, format: Option<&str>) -> EsResult<crate::http::Response> {
    let format = format.unwrap_or("json");
    if !matches!(format, "json" | "txt" | "csv") {
        return Err(EsError::unsupported(format!("_sql format [{format}]")));
    }
    // (the default is that of Elasticsearch)
    let given = body.get("request_timeout").and_then(J::as_str);
    let time = given
        .and_then(crate::util::parse_duration)
        .unwrap_or(std::time::Duration::from_secs(90));
    let end = std::time::Instant::now().checked_add(time);
    let done = match end {
        // (its searches end by then, too: with what they have, which is not all)
        Some(end) => crate::util::finished_by(end, || crate::search::until(end, || run(srv, body)))
            .filter(|_| std::time::Instant::now() < end),
        None => Some(run(srv, body)),
    };
    let (columns, rows) = done.unwrap_or_else(|| {
        let reason = format!("the query took longer than [request_timeout] [{}ms]", time.as_millis());
        Err(EsError::new(429, "timeout_exception", reason))
    })?;
    Ok(match format {
        "txt" => crate::http::Response::text(200, txt(&columns, &rows)),
        "csv" => crate::http::Response::text(200, csv(&columns, &rows)),
        _ => {
            // (an object of two names and two texts)
            crate::memgov::made(columns.iter().map(|c| c.name.len() + 512).sum(), "<sql>");
            let cols: Vec<J> = columns.iter().map(|c| json!({"name": c.name, "type": c.typ})).collect();
            let rows: Vec<J> = rows.into_iter().map(J::Array).collect();
            let all = crate::util::object([("columns", cols.into()), ("rows", rows.into())]);
            crate::http::Response::json(200, crate::util::to_json_bytes(&all))
        }
    })
}

// ---------------------------------------------------------------- scalar expressions

const NUMERIC: [&str; 8] = [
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

/// The wider of two numeric types (`null` gives way to the other).
fn wider(a: &'static str, b: &'static str) -> &'static str {
    if a == "null" {
        return b;
    }
    if b == "null" {
        return a;
    }
    let rank = |t: &str| match t {
        "double" | "scaled_float" => 7,
        "float" => 6,
        "half_float" => 5,
        "long" => 4,
        "integer" => 3,
        "short" => 2,
        _ => 1,
    };
    let w = if rank(a) >= rank(b) { a } else { b };
    // (integer arithmetic is done at least in int, as in Java)
    if rank(w) < 3 {
        "integer"
    } else if w == "scaled_float" {
        "double"
    } else {
        w
    }
}

/// The SQL type a `CAST` target names.
fn cast_type(t: &str) -> Option<&'static str> {
    Some(match t {
        "INTEGER" | "INT" => "integer",
        "LONG" | "BIGINT" => "long",
        "SHORT" | "SMALLINT" => "short",
        "BYTE" | "TINYINT" => "byte",
        "DOUBLE" | "DOUBLE_PRECISION" => "double",
        "FLOAT" | "REAL" => "float",
        "KEYWORD" | "VARCHAR" | "STRING" | "CHAR" => "keyword",
        "TEXT" => "text",
        "BOOLEAN" | "BOOL" => "boolean",
        "DATETIME" | "TIMESTAMP" => "datetime",
        _ => return None,
    })
}

/// Names of the scalar functions and their result types (`same` — the type of the first argument, `wide`
/// — the wider of the numeric arguments).
fn scalar_type(f: &str) -> Option<&'static str> {
    Some(match f {
        "ABS" | "ROUND" | "TRUNCATE" | "TRUNC" | "SIGN" | "SIGNUM" => "same",
        "FLOOR" | "CEILING" | "CEIL" => "long",
        "SQRT" | "POWER" | "POW" | "EXP" | "EXPM1" | "LOG" | "LN" | "LOG10" | "CBRT" | "SIN" | "COS" | "TAN"
        | "ASIN" | "ACOS" | "ATAN" | "ATAN2" | "SINH" | "COSH" | "COT" | "DEGREES" | "RADIANS" | "PI" | "E"
        | "RANDOM" | "RAND" => "double",
        "MOD" => "wide",
        "UCASE" | "LCASE" | "CONCAT" | "SUBSTRING" | "LEFT" | "RIGHT" | "TRIM" | "LTRIM" | "RTRIM" | "REPLACE"
        | "CHAR" | "SPACE" | "REPEAT" | "INSERT" => "keyword",
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" | "BIT_LENGTH" | "OCTET_LENGTH" | "LOCATE" | "ASCII" => "integer",
        "STARTS_WITH" => "boolean",
        "COALESCE" | "IFNULL" | "ISNULL" | "NVL" | "NULLIF" => "same",
        "GREATEST" | "LEAST" => "wide",
        "IIF" => "iif",
        "YEAR" | "MONTH" | "MONTH_OF_YEAR" | "DAY" | "DAY_OF_MONTH" | "DAYOFMONTH" | "DOM" | "HOUR" | "HOUR_OF_DAY"
        | "MINUTE" | "MINUTE_OF_HOUR" | "SECOND" | "SECOND_OF_MINUTE" | "DAY_OF_WEEK" | "DAYOFWEEK" | "DOW"
        | "DAY_OF_YEAR" | "DAYOFYEAR" | "DOY" | "QUARTER" => "integer",
        "MONTH_NAME" | "MONTHNAME" | "DAY_NAME" | "DAYNAME" => "keyword",
        _ => return None,
    })
}

const AGGREGATES: [&str; 5] = ["COUNT", "SUM", "AVG", "MIN", "MAX"];

/// The text an expression was written as, for the messages that quote it.
fn written(e: &Expr) -> String {
    match e {
        Expr::Col(c, _) => c.clone(),
        Expr::Num(n, true) => format!("{}", *n as i64),
        Expr::Num(n, false) => format!("{n}"),
        Expr::Str(s) => format!("'{s}'"),
        Expr::Arith(op, a, b) => format!("{} {op} {}", written(a), written(b)),
        Expr::Neg(a) => format!("-{}", written(a)),
        Expr::Func(f, _, args) => format!("{f}({})", args.iter().map(written).collect::<Vec<_>>().join(", ")),
        _ => String::new(),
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
    if let Some(t) = seen.and_then(|s| s.borrow().get(&(e as *const Expr)).copied()) {
        return Ok(t);
    }
    let t = type_of(e, col, agg, whole, seen)?;
    if let Some(s) = seen {
        s.borrow_mut().insert(e, t);
    }
    Ok(t)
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
        Expr::Num(_, true) => "integer",
        Expr::Num(_, false) => "double",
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
        Expr::Arith(_, a, b) => {
            let (ta, tb) = (ty(a)?, ty(b)?);
            if !numeric(ta) {
                return Err(format!(
                    "first argument of [{whole}] must be [numeric], found value [{}] type [{ta}]",
                    written(a)
                ));
            }
            if !numeric(tb) {
                return Err(format!(
                    "second argument of [{whole}] must be [numeric], found value [{}] type [{tb}]",
                    written(b)
                ));
            }
            wider(ta, tb)
        }
        Expr::Cast(a, t, _) => {
            ty(a)?;
            cast_type(t).ok_or_else(|| format!("Invalid data type [{t}] provided"))?
        }
        Expr::Case(_, arms, other) => {
            let mut t = "null";
            for (w, v) in arms {
                ty(w)?;
                let tv = ty(v)?;
                if t == "null" {
                    t = tv;
                }
            }
            if let Some(o) = other {
                let to = ty(o)?;
                if t == "null" {
                    t = to;
                }
            }
            t
        }
        Expr::Cmp(_, a, b) => {
            ty(a)?;
            ty(b)?;
            "boolean"
        }
        Expr::And(a, b) | Expr::Or(a, b) => {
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
        Expr::Func(f, _, args) => {
            let Some(kind) = scalar_type(f) else {
                let mut scored: Vec<(f64, &str)> = ES_FUNCTIONS
                    .iter()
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
            let ts: Vec<&'static str> = args.iter().map(ty).collect::<Result<_, _>>()?;
            match kind {
                "same" => ts.iter().copied().find(|t| *t != "null").unwrap_or("null"),
                "wide" => ts.iter().copied().fold("null", wider),
                "iif" => ts.get(1).copied().unwrap_or("null"),
                k => {
                    if matches!(
                        f.as_str(),
                        "SQRT" | "POWER" | "POW" | "EXP" | "LOG" | "LOG10" | "ABS" | "ROUND" | "MOD"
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
        _ => return Err("this expression in SELECT".into()),
    })
}

fn num(v: &J) -> Option<f64> {
    v.as_f64()
}

fn is_int_value(v: &J) -> bool {
    v.as_i64().is_some() && !v.to_string().contains('.')
}

/// A number as the given type holds it.
fn typed(x: f64, t: &str) -> J {
    match t {
        "double" | "float" | "half_float" | "scaled_float" => json!(x),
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

/// Java's `Math.round(x * 10^n) / 10^n` with half up (away from zero for negatives as Elasticsearch rounds).
fn round_to(x: f64, n: i32) -> f64 {
    let m = 10f64.powi(n);
    let y = (x.abs() * m).round() / m;
    y.copysign(x)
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

/// Evaluates a scalar expression of type `t`; `get` gives the values of columns and aggregates.
fn eval_scalar(e: &Expr, get: &dyn Fn(&Expr) -> J, types: &dyn Fn(&Expr) -> &'static str) -> EsResult<J> {
    let ev = |x: &Expr| eval_scalar(x, get, types);
    Ok(match e {
        Expr::Col(..) => get(e),
        Expr::Func(f, ..) if AGGREGATES.contains(&f.as_str()) => get(e),
        Expr::Num(n, true) => json!(*n as i64),
        Expr::Num(n, false) => json!(n),
        Expr::Str(s) => json!(s),
        Expr::Bool(b) => json!(b),
        Expr::Null => J::Null,
        Expr::Neg(a) => match ev(a)? {
            J::Null => J::Null,
            v if is_int_value(&v) => json!(-v.as_i64().unwrap_or(0)),
            v => json!(-num(&v).unwrap_or(0.0)),
        },
        Expr::Arith(op, a, b) => {
            let (x, y) = (ev(a)?, ev(b)?);
            if x.is_null() || y.is_null() {
                return Ok(J::Null);
            }
            let t = types(e);
            if matches!(t, "double" | "float" | "half_float") {
                let (x, y) = (num(&x).unwrap_or(0.0), num(&y).unwrap_or(0.0));
                json!(match op {
                    '+' => x + y,
                    '-' => x - y,
                    '*' => x * y,
                    '/' => x / y,
                    _ => x % y,
                })
            } else {
                let (x, y) = (x.as_i64().unwrap_or(0), y.as_i64().unwrap_or(0));
                if matches!(op, '/' | '%') && y == 0 {
                    return Err(EsError::new(500, "arithmetic_exception", "/ by zero"));
                }
                let r = match op {
                    '+' => x.wrapping_add(y),
                    '-' => x.wrapping_sub(y),
                    '*' => x.wrapping_mul(y),
                    '/' => x.wrapping_div(y),
                    _ => x.wrapping_rem(y),
                };
                // (int arithmetic wraps at 32 bits)
                json!(if t == "integer" { r as i32 as i64 } else { r })
            }
        }
        Expr::Cast(a, ty, _) => {
            let v = ev(a)?;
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
            match (&v, target) {
                (J::Null, _) => J::Null,
                (_, "keyword" | "text") => J::String(text_of(&v).unwrap_or_default()),
                (J::Bool(b), t) if numeric(t) => typed(if *b { 1.0 } else { 0.0 }, t),
                (J::String(s), t) if numeric(t) => match s.trim().parse::<f64>() {
                    Ok(x) if matches!(t, "double" | "float") || s.trim().parse::<i64>().is_ok() => typed(x, t),
                    _ => return Err(fail(&v)),
                },
                (J::Number(_), t) if numeric(t) => typed(num(&v).unwrap_or(0.0).trunc_if(t), t),
                (J::String(s), "boolean") => J::Bool(s.eq_ignore_ascii_case("true")),
                (J::Number(_), "boolean") => J::Bool(num(&v) != Some(0.0)),
                (_, "datetime") => date_text(&v),
                _ => v,
            }
        }
        Expr::Case(operand, arms, other) => {
            let base = operand.as_ref().map(|o| ev(o)).transpose()?;
            for (w, v) in arms {
                let hit = match &base {
                    Some(b) => {
                        let wv = ev(w)?;
                        !b.is_null() && cmp_values(b, &wv) == Ordering::Equal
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
            let o = cmp_values(&x, &y);
            J::Bool(match *op {
                "=" => o == Ordering::Equal,
                "!=" => o != Ordering::Equal,
                "<" => o == Ordering::Less,
                ">" => o == Ordering::Greater,
                "<=" => o != Ordering::Greater,
                _ => o != Ordering::Less,
            })
        }
        Expr::And(a, b) => match (ev(a)?, ev(b)?) {
            (J::Bool(false), _) | (_, J::Bool(false)) => J::Bool(false),
            (J::Bool(true), J::Bool(true)) => J::Bool(true),
            _ => J::Null,
        },
        Expr::Or(a, b) => match (ev(a)?, ev(b)?) {
            (J::Bool(true), _) | (_, J::Bool(true)) => J::Bool(true),
            (J::Bool(false), J::Bool(false)) => J::Bool(false),
            _ => J::Null,
        },
        Expr::Not(a) => match ev(a)? {
            J::Bool(b) => J::Bool(!b),
            _ => J::Null,
        },
        Expr::IsNull(a, neg) => J::Bool(ev(a)?.is_null() != *neg),
        Expr::Func(f, _, args) => {
            let vals: Vec<J> = args.iter().map(ev).collect::<EsResult<_>>()?;
            scalar_call(f, &vals, types(e), args.first().map(types).unwrap_or("null"))?
        }
        _ => return Err(EsError::unsupported("this expression in SELECT")),
    })
}

trait TruncIf {
    fn trunc_if(self, t: &str) -> f64;
}
impl TruncIf for f64 {
    fn trunc_if(self, t: &str) -> f64 {
        if matches!(t, "double" | "float" | "half_float" | "scaled_float") {
            self
        } else {
            self.trunc()
        }
    }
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
    let arg = |i: usize| a.get(i).cloned().unwrap_or(J::Null);
    let n = |i: usize| a.get(i).and_then(num);
    let s = |i: usize| a.get(i).and_then(text_of);
    let float0 = matches!(t0, "double" | "float" | "half_float" | "scaled_float");
    // functions of one number that are null for a null argument
    let math1 = |g: fn(f64) -> f64| -> J { n(0).map_or(J::Null, |x| json!(g(x))) };
    Ok(match f {
        "ABS" => match arg(0) {
            v if is_int_value(&v) => json!(v.as_i64().unwrap_or(0).abs()),
            v => n(0).map_or(J::Null, |x| typed(x.abs(), t)).or_null(&v),
        },
        "ROUND" | "TRUNCATE" | "TRUNC" => match n(0) {
            None => J::Null,
            Some(x) => {
                let digits = n(1).unwrap_or(0.0) as i32;
                let m = 10f64.powi(digits);
                let y = if f == "ROUND" {
                    round_to(x, digits)
                } else {
                    (x * m).trunc() / m
                };
                if float0 {
                    json!(y)
                } else {
                    json!(y as i64)
                }
            }
        },
        "FLOOR" => n(0).map_or(J::Null, |x| if float0 { json!(x.floor()) } else { json!(x as i64) }),
        "CEILING" | "CEIL" => n(0).map_or(J::Null, |x| if float0 { json!(x.ceil()) } else { json!(x as i64) }),
        "SIGN" | "SIGNUM" => n(0).map_or(J::Null, |x| {
            let v = if x > 0.0 {
                1.0
            } else if x < 0.0 {
                -1.0
            } else {
                0.0
            };
            if float0 {
                json!(v)
            } else {
                json!(v as i64)
            }
        }),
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
            (Some(y), Some(x)) => json!(y.atan2(x)),
            _ => J::Null,
        },
        "POWER" | "POW" => match (n(0), n(1)) {
            (Some(x), Some(y)) => json!(x.powf(y)),
            _ => J::Null,
        },
        "PI" => json!(std::f64::consts::PI),
        "E" => json!(std::f64::consts::E),
        "MOD" => match (arg(0), arg(1)) {
            (J::Null, _) | (_, J::Null) => J::Null,
            (x, y) if matches!(t, "double" | "float" | "half_float") => {
                json!(num(&x).unwrap_or(0.0) % num(&y).unwrap_or(0.0))
            }
            (x, y) => {
                let d = y.as_i64().unwrap_or(0);
                if d == 0 {
                    return Err(EsError::new(500, "arithmetic_exception", "/ by zero"));
                }
                json!(x.as_i64().unwrap_or(0).wrapping_rem(d))
            }
        },
        "UCASE" => s(0).map_or(J::Null, |x| json!(x.to_uppercase())),
        "LCASE" => s(0).map_or(J::Null, |x| json!(x.to_lowercase())),
        "LENGTH" => s(0).map_or(J::Null, |x| json!(x.trim_end().chars().count())),
        "CHAR_LENGTH" | "CHARACTER_LENGTH" => s(0).map_or(J::Null, |x| json!(x.chars().count())),
        "BIT_LENGTH" => s(0).map_or(J::Null, |x| json!(x.len() * 8)),
        "OCTET_LENGTH" => s(0).map_or(J::Null, |x| json!(x.len())),
        "CONCAT" => {
            let (x, y) = (s(0).unwrap_or_default(), s(1).unwrap_or_default());
            makes(x.len() + y.len())?;
            json!(x + &y)
        }
        "SUBSTRING" => match (s(0), n(1), n(2)) {
            (Some(x), Some(start), Some(len)) => {
                let from = (start as i64 - 1).max(0) as usize;
                json!(x.chars().skip(from).take(len.max(0.0) as usize).collect::<String>())
            }
            _ => J::Null,
        },
        "LEFT" => match (s(0), n(1)) {
            (Some(x), Some(k)) => json!(x.chars().take(k.max(0.0) as usize).collect::<String>()),
            _ => J::Null,
        },
        "RIGHT" => match (s(0), n(1)) {
            (Some(x), Some(k)) => {
                let c: Vec<char> = x.chars().collect();
                let k = (k.max(0.0) as usize).min(c.len());
                json!(c[c.len() - k..].iter().collect::<String>())
            }
            _ => J::Null,
        },
        "TRIM" => s(0).map_or(J::Null, |x| json!(x.trim())),
        "LTRIM" => s(0).map_or(J::Null, |x| json!(x.trim_start())),
        "RTRIM" => s(0).map_or(J::Null, |x| json!(x.trim_end())),
        "REPLACE" => match (s(0), s(1), s(2)) {
            (Some(x), Some(p), Some(r)) => {
                let n = x.matches(p.as_str()).count();
                makes((x.len() - n * p.len()).saturating_add(n.saturating_mul(r.len())))?;
                json!(x.replace(&p, &r))
            }
            _ => J::Null,
        },
        "LOCATE" => match (s(0), s(1)) {
            (Some(p), Some(x)) => {
                let from = n(2).map_or(0, |k| (k as i64 - 1).max(0) as usize);
                let hay: String = x.chars().skip(from).collect();
                json!(hay.find(&p).map_or(0, |i| hay[..i].chars().count() + from + 1))
            }
            _ => J::Null,
        },
        "ASCII" => s(0).map_or(J::Null, |x| x.chars().next().map_or(J::Null, |c| json!(c as u32))),
        "CHAR" => n(0).map_or(J::Null, |k| {
            char::from_u32(k as u32).map_or(J::Null, |c| json!(c.to_string()))
        }),
        "SPACE" => match n(0) {
            Some(k) => json!(" ".repeat(repeat_count(1, k)?)),
            None => J::Null,
        },
        "REPEAT" => match (s(0), n(1)) {
            (Some(x), Some(k)) => {
                let k = repeat_count(x.len(), k)?;
                json!(x.repeat(k))
            }
            _ => J::Null,
        },
        "INSERT" => match (s(0), n(1), n(2), s(3)) {
            (Some(x), Some(start), Some(len), Some(r)) => {
                makes(x.len() + r.len())?;
                let c: Vec<char> = x.chars().collect();
                let from = ((start as i64 - 1).max(0) as usize).min(c.len());
                let to = from.saturating_add(len.max(0.0) as usize).min(c.len());
                json!(format!(
                    "{}{r}{}",
                    c[..from].iter().collect::<String>(),
                    c[to..].iter().collect::<String>()
                ))
            }
            _ => J::Null,
        },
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
                    return Ok(J::Null);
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
            best.map_or(J::Null, |v| match num(&v) {
                Some(x) => typed(x, t),
                None => v,
            })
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

trait OrNull {
    fn or_null(self, v: &J) -> J;
}
impl OrNull for J {
    fn or_null(self, v: &J) -> J {
        if v.is_null() {
            J::Null
        } else {
            self
        }
    }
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
            places: Default::default(),
            depth: 0,
            chained: 0,
        };
        assert!(p.select().is_err());
        let q = format!("SELECT {}1 FROM t", "NOT ".repeat(100_000));
        let mut p = Parser {
            toks: lex(&q).unwrap(),
            pos: 0,
            text: &q,
            places: Default::default(),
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
