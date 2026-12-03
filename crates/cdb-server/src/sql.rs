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

fn lex(text: &str) -> EsResult<Vec<Token>> {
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
            i += 1;
            loop {
                match chars.get(i) {
                    None => {
                        return Err(EsError::parsing(format!(
                            "line {line}:{col}: token recognition error at: '{}'",
                            chars[i - s.chars().count() - 1..].iter().collect::<String>()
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
}

const RESERVED: [&str; 22] = [
    "SELECT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT", "AND", "OR", "NOT", "IS", "NULL", "LIKE",
    "IN", "BETWEEN", "AS", "ASC", "DESC", "DISTINCT", "TRUE", "FALSE",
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
        let offset = |t: &Token| -> usize {
            let mut line = 1;
            let mut off = 0;
            for (i, ch) in self.text.char_indices() {
                if line == t.line {
                    off = i;
                    break;
                }
                if ch == '\n' {
                    line += 1;
                }
            }
            off + self.text[off..].char_indices().nth(t.col - 1).map_or(0, |(i, _)| i)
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

    fn expr(&mut self) -> EsResult<Expr> {
        let mut l = self.and()?;
        while self.eat_kw("OR") {
            let r = self.and()?;
            l = Expr::Or(Box::new(l), Box::new(r));
        }
        Ok(l)
    }
    fn and(&mut self) -> EsResult<Expr> {
        let mut l = self.not()?;
        while self.eat_kw("AND") {
            let r = self.not()?;
            l = Expr::And(Box::new(l), Box::new(r));
        }
        Ok(l)
    }
    fn not(&mut self) -> EsResult<Expr> {
        if self.eat_kw("NOT") {
            return Ok(Expr::Not(Box::new(self.not()?)));
        }
        self.predicate()
    }
    fn predicate(&mut self) -> EsResult<Expr> {
        let l = self.primary()?;
        if matches!(self.peek().tok, Tok::Sym("+" | "-" | "/" | "%")) || (self.peek().tok == Tok::Sym("*")) {
            return Err(EsError::unsupported("arithmetic in SQL expressions"));
        }
        if let Tok::Sym(op @ ("=" | "!=" | "<>" | "<" | ">" | "<=" | ">=")) = self.peek().tok {
            self.next();
            let r = self.primary()?;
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
                _ => Err(EsError::unsupported("arithmetic in SQL expressions")),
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
                    "CAST" | "CONVERT" | "CASE" | "EXTRACT" | "INTERVAL" => {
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
    fields: std::collections::BTreeMap<String, (&'static str, FieldDef)>,
}

impl Schema {
    fn load(srv: &Server, from: &str, at: (usize, usize)) -> EsResult<Schema> {
        let cat = srv.cat();
        let indices = cat.resolve(from, true).unwrap_or_default();
        if indices.is_empty() {
            return Err(verification(vec![(at, format!("Unknown index [{from}]"))]));
        }
        let mut fields = std::collections::BTreeMap::new();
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

pub(crate) fn verification(problems: Vec<((usize, usize), String)>) -> EsError {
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
    let fetch = obj.get("fetch_size").and_then(|f| f.as_u64()).unwrap_or(1000) as usize;
    let mut p = Parser {
        toks: lex(text)?,
        pos: 0,
        text,
    };
    let sel = p.select()?;
    let schema = Schema::load(srv, &sel.from, sel.from_at)?;

    let is_agg =
        |e: &Expr| matches!(e, Expr::Func(f, _, _) if matches!(f.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX"));
    let grouped = !sel.group.is_empty() || sel.items.iter().any(|i| is_agg(&i.expr));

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

    // columns
    let mut columns = Vec::new();
    let mut problems = Vec::new();
    for item in &sel.items {
        match &item.expr {
            Expr::Star if !grouped => {
                for c in schema.star() {
                    let t = schema.fields[&c].0;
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
                                problems.push((
                                    *at,
                                    format!(
                                        "Cannot use non-grouped column [{c}], expected [{}]",
                                        groups.iter().map(|g| g.0.clone()).collect::<Vec<_>>().join(", ")
                                    ),
                                ));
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
                match (f.as_str(), args.as_slice()) {
                    ("COUNT", [Expr::Star]) if !distinct => columns.push(Column {
                        name,
                        typ: "long",
                        kind: Kind::Agg("COUNT".into(), None),
                    }),
                    (_, [Expr::Col(c, at)]) => {
                        let (t, _) = schema.col(c, *at)?;
                        let numeric = is_integer(t) || matches!(t, "double" | "float" | "half_float" | "scaled_float");
                        let (func, typ) = match (f.as_str(), *distinct) {
                            ("COUNT", false) => ("COUNT_FIELD", "long"),
                            ("COUNT", true) => ("COUNT_DISTINCT", "long"),
                            (_, true) => return Err(EsError::unsupported(format!("{f}(DISTINCT ...)"))),
                            ("SUM", _) if numeric => ("SUM", if is_integer(t) { "long" } else { "double" }),
                            ("AVG", _) if numeric => ("AVG", "double"),
                            ("MIN", _) if numeric || t == "datetime" => ("MIN", t),
                            ("MAX", _) if numeric || t == "datetime" => ("MAX", t),
                            _ => {
                                problems.push((
                                    item.at,
                                    format!(
                                        "argument of [{}] must be [numeric], found value [{c}] type [{t}]",
                                        item.text
                                    ),
                                ));
                                continue;
                            }
                        };
                        columns.push(Column {
                            name,
                            typ,
                            kind: Kind::Agg(func.into(), Some(c.clone())),
                        });
                    }
                    _ => return Err(EsError::unsupported(format!("this use of {f}"))),
                }
            }
            Expr::Func(f, ..) => return Err(EsError::unsupported(format!("SQL function [{f}]"))),
            Expr::Star => return Err(EsError::unsupported("* in an aggregate query")),
            _ => {
                return Err(EsError::unsupported(
                    "expressions other than columns and aggregates in SELECT",
                ))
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
        let res = srv.dispatch("POST", &format!("/{}/_search", sel.from), vec![], &req)?;
        let hits = res["hits"]["hits"].as_array().cloned().unwrap_or_default();
        if hits.len() > fetch && sel.limit.is_none_or(|l| l > fetch) {
            return Err(EsError::unsupported("SQL results larger than [fetch_size] (cursors)"));
        }
        for h in hits.iter().take(sel.limit.unwrap_or(usize::MAX)) {
            let src = match &h["_source"] {
                J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                    serde_json::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                }
                v => v.clone(),
            };
            let mut row = Vec::with_capacity(columns.len());
            for c in &columns {
                let Kind::Field(f) = &c.kind else { continue };
                let source_path = schema
                    .fields
                    .get(f)
                    .map(|(_, d)| d.source_path.clone())
                    .unwrap_or(f.clone());
                row.push(shape(value_of(&src, &source_path), c.typ, f)?);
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
        let res = srv.dispatch("POST", &format!("/{}/_search", sel.from), vec![], &req)?;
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
            let res = srv.dispatch("POST", &format!("/{}/_search", sel.from), vec![], &req)?;
            let page = res["aggregations"]["g"]["buckets"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let done = page.len() < 1000;
            buckets.extend(page);
            match res["aggregations"]["g"].get("after_key") {
                Some(k) if !done => after = Some(k.clone()),
                _ => break,
            }
        }
    }
    for b in &buckets {
        let mut row = Vec::with_capacity(columns.len());
        for (i, c) in columns.iter().enumerate() {
            row.push(match &c.kind {
                Kind::Group(g) => shape(b["key"][format!("g{g}")].clone(), c.typ, &c.name)?,
                _ => agg_value(b, c, i),
            });
        }
        rows.push(row);
    }
    if let Some(h) = &sel.having {
        let mut kept = Vec::new();
        for r in rows {
            if having(h, &r, &columns, &sel.items)? {
                kept.push(r);
            }
        }
        rows = kept;
    }
    // ordering: by output column (name, alias or the aggregate as written)
    if !sel.order.is_empty() {
        let mut keys = Vec::new();
        for (e, desc) in &sel.order {
            let i = column_index(e, &columns, &sel.items)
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
        other => other.clone(),
    }
}

/// The result column an expression of ORDER BY / HAVING stands for.
fn column_index(e: &Expr, columns: &[Column], items: &[Item]) -> Option<usize> {
    if let Expr::Col(c, _) = e {
        if let Some(i) = columns.iter().position(|x| &x.name == c) {
            return Some(i);
        }
        return columns.iter().position(|x| matches!(&x.kind, Kind::Field(f) if f == c));
    }
    // the same aggregate as a select item
    let plain = unplaced(e);
    items
        .iter()
        .position(|it| unplaced(&it.expr) == plain)
        .filter(|i| *i < columns.len())
}

fn having(e: &Expr, row: &[J], columns: &[Column], items: &[Item]) -> EsResult<bool> {
    Ok(match e {
        Expr::And(a, b) => having(a, row, columns, items)? && having(b, row, columns, items)?,
        Expr::Or(a, b) => having(a, row, columns, items)? || having(b, row, columns, items)?,
        Expr::Not(a) => !having(a, row, columns, items)?,
        Expr::Cmp(op, l, r) => {
            let value = |x: &Expr| -> EsResult<J> {
                match literal(x) {
                    Some(v) => Ok(v),
                    None => column_index(x, columns, items)
                        .map(|i| row[i].clone())
                        .ok_or_else(|| EsError::unsupported("HAVING on a value that is not a column of the result")),
                }
            };
            let (a, b) = (value(l)?, value(r)?);
            if a.is_null() || b.is_null() {
                return Ok(false);
            }
            let o = cmp_values(&a, &b);
            match *op {
                "=" => o == Ordering::Equal,
                "!=" => o != Ordering::Equal,
                "<" => o == Ordering::Less,
                ">" => o == Ordering::Greater,
                "<=" => o != Ordering::Greater,
                _ => o != Ordering::Less,
            }
        }
        _ => return Err(EsError::unsupported("this HAVING condition")),
    })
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
    let (columns, rows) = run(srv, body)?;
    Ok(match format {
        "txt" => crate::http::Response::text(200, txt(&columns, &rows)),
        "csv" => crate::http::Response::text(200, csv(&columns, &rows)),
        _ => {
            let cols: Vec<J> = columns.iter().map(|c| json!({"name": c.name, "type": c.typ})).collect();
            crate::http::Response::json(200, crate::util::to_json_bytes(&json!({"columns": cols, "rows": rows})))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::similarity;

    #[test]
    fn suggestions() {
        assert!(similarity("nope", "name") >= 0.5);
        assert!(similarity("nope", "n") < 0.5);
        assert!(similarity("nopex", "name") < 0.5);
    }
}
