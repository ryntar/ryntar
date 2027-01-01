//! The text of an ES|QL query as commands and expressions, by the grammar of Elasticsearch 9.5.7: a lexer whose tokens
//! depend on the command (the names of indices, patterns of columns and expressions are written differently) and a
//! recursive descent parser. Parameters of the request (`?`, `?1`, `?name`, `??name`) become what they stand for here.

use super::*;

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Tok {
    /// a name or a word of the language: letters, digits and `_`
    Ident(String),
    /// a name in backquotes
    Quoted(String),
    /// a part of a pattern of names (`KEEP`, `DROP`, `RENAME`): the pattern, and whether a star of it is one
    Pattern(String, bool),
    /// the name of an index, unquoted
    Source(String),
    Str(String),
    Int(String),
    Dec(String),
    /// `?` (nothing), `?1`, `?name`; with two marks: a name rather than a value
    Param(String, bool),
    Sym(&'static str),
    End,
}

#[derive(Clone, Debug)]
pub(super) struct Lx {
    pub t: Tok,
    pub at: usize,
    pub end: usize,
}

const SYMS: [&str; 24] = [
    "::", "==", "!=", "<=", ">=", "=~", "|", ",", "(", ")", "=", "<", ">", "+", "-", "*", "/", "%", ".", "[", "]", "{",
    "}", ":",
];

/// Characters of a query.
const MAX_TEXT: usize = 1_000_000;

/// What the words of a command are.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// the next word is a command
    Command,
    Source,
    Names,
    Expr,
}

/// The words of a part of `src`; their places, and those of errors, are in the whole of it.
pub(super) fn lex(src: &str, part: std::ops::Range<usize>) -> EsResult<Vec<Lx>> {
    if part.len() > MAX_TEXT {
        let n = src[part.clone()].chars().count();
        if n > MAX_TEXT {
            return Err(EsError::new(
                400,
                "parsing_exception",
                format!("line -1:-1: ESQL statement is too large [{n} characters > {MAX_TEXT}]"),
            ));
        }
    }
    let src = &src[..part.end];
    let b = src.as_bytes();
    let bad = |at: usize, what: &str| parsing(src, at, format!("token recognition error at: '{what}'"));
    let mut out: Vec<Lx> = Vec::new();
    let mut mode = Mode::Command;
    // the modes the parentheses opened in
    let mut outer: Vec<Mode> = Vec::new();
    let mut i = part.start;
    while i < b.len() {
        let c = b[i];
        if matches!(c, b' ' | b'\t' | b'\r' | b'\n') {
            i += 1;
            continue;
        }
        if c == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && !matches!(b[i], b'\n' | b'\r') {
                i += 1;
            }
            continue;
        }
        if c == b'/' && b.get(i + 1) == Some(&b'*') {
            // (they nest)
            let start = i;
            let mut depth = 1;
            i += 2;
            while depth > 0 {
                match b.get(i..i + 2) {
                    Some(b"/*") => (depth, i) = (depth + 1, i + 2),
                    Some(b"*/") => (depth, i) = (depth - 1, i + 2),
                    Some(_) => i += 1,
                    None => return Err(bad(start, &src[start..])),
                }
            }
            continue;
        }
        let start = i;
        if c == b'"' {
            let (s, end) = quoted(src, i)?;
            i = end;
            out.push(Lx {
                t: Tok::Str(s),
                at: start,
                end,
            });
            continue;
        }
        let word = |i: usize| -> usize {
            let mut j = i;
            while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'_') {
                j += 1;
            }
            j
        };
        if mode == Mode::Command && c.is_ascii_alphabetic() {
            i = word(i);
            let w = src[start..i].to_ascii_lowercase();
            mode = match w.as_str() {
                "from" | "ts" => Mode::Source,
                "keep" | "drop" | "rename" | "mv_expand" => Mode::Names,
                // (one more word of the same command)
                "inline" => Mode::Command,
                _ => Mode::Expr,
            };
            out.push(Lx {
                t: Tok::Ident(src[start..i].to_string()),
                at: start,
                end: i,
            });
            continue;
        }
        if c == b'?' {
            let two = b.get(i + 1) == Some(&b'?');
            i += if two { 2 } else { 1 };
            let from = i;
            if b.get(i).is_some_and(|c| c.is_ascii_digit()) {
                while b.get(i).is_some_and(|c| c.is_ascii_digit()) {
                    i += 1;
                }
            } else {
                i = word(i);
            }
            out.push(Lx {
                t: Tok::Param(src[from..i].to_string(), two),
                at: start,
                end: i,
            });
            continue;
        }
        if mode == Mode::Source && !matches!(c, b':' | b'=' | b'|' | b',' | b'[' | b']' | b'(' | b')') {
            while i < b.len()
                && !matches!(
                    b[i],
                    b':' | b'"' | b'=' | b'|' | b',' | b'[' | b']' | b'(' | b')' | b' ' | b'\t' | b'\r' | b'\n'
                )
                && !(b[i] == b'/' && matches!(b.get(i + 1), Some(b'/' | b'*')))
            {
                i += 1;
            }
            out.push(Lx {
                t: Tok::Source(src[start..i].to_string()),
                at: start,
                end: i,
            });
            continue;
        }
        if mode == Mode::Names && (c.is_ascii_alphabetic() || matches!(c, b'_' | b'@' | b'*' | b'`')) {
            // (parts in backquotes and parts without them make one name)
            let (mut text, mut star) = (String::new(), false);
            while let Some(&c) = b.get(i) {
                if c == b'`' {
                    let (s, end) = back_quoted(src, i)?;
                    text.push_str(&s);
                    i = end;
                } else if c.is_ascii_alphanumeric() || matches!(c, b'_' | b'*' | b'@') {
                    star |= c == b'*';
                    text.push(if c == b'*' { STAR } else { c as char });
                    i += 1;
                } else {
                    break;
                }
            }
            out.push(Lx {
                t: Tok::Pattern(text, star),
                at: start,
                end: i,
            });
            continue;
        }
        if c == b'`' {
            let (s, end) = back_quoted(src, i)?;
            i = end;
            out.push(Lx {
                t: Tok::Quoted(s),
                at: start,
                end,
            });
            continue;
        }
        if c.is_ascii_digit() || (c == b'.' && b.get(i + 1).is_some_and(|d| d.is_ascii_digit())) {
            let mut dec = false;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            if b.get(i) == Some(&b'.') {
                dec = true;
                i += 1;
                while i < b.len() && b[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if matches!(b.get(i), Some(b'e' | b'E')) {
                let mut j = i + 1;
                if matches!(b.get(j), Some(b'+' | b'-')) {
                    j += 1;
                }
                if b.get(j).is_some_and(|d| d.is_ascii_digit()) {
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
        if c.is_ascii_alphabetic()
            || (matches!(c, b'_' | b'@') && b.get(i + 1).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_'))
        {
            i = word(i + 1);
            out.push(Lx {
                t: Tok::Ident(src[start..i].to_string()),
                at: start,
                end: i,
            });
            continue;
        }
        if let Some(s) = SYMS.iter().find(|s| src[i..].starts_with(**s)) {
            i += s.len();
            match *s {
                "|" => mode = Mode::Command,
                "(" => {
                    outer.push(mode);
                    if mode != Mode::Source {
                        mode = Mode::Expr;
                    } else {
                        mode = Mode::Command;
                    }
                }
                ")" => mode = outer.pop().unwrap_or(mode),
                _ => {}
            }
            out.push(Lx {
                t: Tok::Sym(s),
                at: start,
                end: i,
            });
            continue;
        }
        let ch = src[i..].chars().next().unwrap_or('?');
        return Err(bad(start, ch.encode_utf8(&mut [0; 4])));
    }
    out.push(Lx {
        t: Tok::End,
        at: src.len(),
        end: src.len(),
    });
    Ok(out)
}

/// The text in the quotes that open at `at`, and where it ends.
fn quoted(src: &str, at: usize) -> EsResult<(String, usize)> {
    let bad = |at: usize, what: &str| parsing(src, at, format!("token recognition error at: '{what}'"));
    let line = |i: usize| src[i..].find(['\n', '\r']).map_or(src.len(), |n| i + n);
    if src[at..].starts_with("\"\"\"") {
        let rest = &src[at + 3..];
        // (up to its end or that of the line, not further: there may be many texts in a line)
        let mut n = 0;
        loop {
            match rest[n..].find(['"', '\n', '\r']).map(|i| n + i) {
                Some(i) if rest[i..].starts_with("\"\"\"") => {
                    n = i;
                    break;
                }
                Some(i) if rest[i..].starts_with('"') => n = i + 1,
                _ => return Err(bad(at, &src[at..line(at)])),
            }
        }
        // (two more quotes belong to the text)
        let more = rest[n + 3..].bytes().take(2).take_while(|c| *c == b'"').count();
        return Ok((rest[..n + more].to_string(), at + 6 + n + more));
    }
    let mut s = String::new();
    let mut chars = src[at + 1..].char_indices();
    while let Some((n, c)) = chars.next() {
        match c {
            '"' => return Ok((s, at + 2 + n)),
            '\n' | '\r' => return Err(bad(at, &src[at..at + 1 + n])),
            '\\' => s.push(match chars.next().map(|c| c.1) {
                Some('n') => '\n',
                Some('t') => '\t',
                Some('r') => '\r',
                Some('"') => '"',
                Some('\\') => '\\',
                other => {
                    let to = at + 2 + n + other.map_or(0, char::len_utf8);
                    return Err(bad(at, &src[at..to]));
                }
            }),
            c => s.push(c),
        }
    }
    Err(bad(at, &src[at..]))
}

/// The name in the backquotes that open at `at` (two of them inside are one), and where it ends.
fn back_quoted(src: &str, at: usize) -> EsResult<(String, usize)> {
    let mut s = String::new();
    let mut i = at + 1;
    while let Some(n) = src[i..].find('`') {
        s.push_str(&src[i..i + n]);
        i += n + 1;
        if src[i..].starts_with('`') {
            s.push('`');
            i += 1;
        } else if s.is_empty() {
            break;
        } else {
            return Ok((s, i));
        }
    }
    Err(parsing(
        src,
        at,
        format!("token recognition error at: '{}'", &src[at..]),
    ))
}

// ---------------------------------------------------------------- syntax tree

#[derive(Clone, Debug)]
pub(super) enum Ast {
    /// a constant
    Val(V, Ty),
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
    In(Box<Node>, Vec<Node>),
    /// a text and patterns: of `RLIKE` or of `LIKE`
    Like(Box<Node>, Vec<String>, bool),
    /// options of a function: `{"name": value, ...}`
    Options(Vec<(String, Node)>),
}

#[derive(Clone, Debug)]
pub(super) struct Node {
    pub ast: Ast,
    pub at: usize,
    pub end: usize,
}

#[derive(Clone, Debug)]
pub(super) struct Field {
    pub name: Option<String>,
    pub expr: Node,
    /// where the field begins and ends, with its name
    pub at: usize,
    pub end: usize,
    /// where its expression does, with the parentheses around it
    pub from: usize,
    pub to: usize,
    /// `WHERE` of an aggregate
    pub filter: Option<Node>,
}

#[derive(Clone, Debug)]
pub(super) struct Order {
    pub expr: Node,
    pub desc: bool,
    pub nulls_first: bool,
}

/// A name or a pattern of names, and where it stands.
/// (what stands for any characters in it is [`STAR`]: a `*` in backquotes is one of the name)
pub(super) type Named = (String, usize);

/// The wildcard of a pattern of names.
pub(super) const STAR: char = '\u{1}';

#[derive(Clone, Debug)]
pub(super) enum Cmd {
    /// the names of indices, and the columns about the documents
    From(Vec<String>, Vec<Named>),
    Row(Vec<Field>),
    /// the rows of these queries, one after another: views together with others and with indices
    /// (with a number of its own, which its copies share)
    Union(u64, Vec<(Vec<Cmd>, Vec<Src>)>),
    ShowInfo,
    /// what a query wants to know of the documents of a view: null where the view does not tell
    Absent(Vec<Named>),
    Where(Node),
    Eval(Vec<Field>),
    Stats(Vec<Field>, Vec<Field>),
    InlineStats(Vec<Field>, Vec<Field>),
    Sort(Vec<Order>),
    Limit(usize),
    /// `LIMIT n BY key, ...`: the first `n` rows of every group
    LimitBy(usize, Vec<Node>),
    Keep(Vec<Named>),
    Drop(Vec<Named>),
    /// the old name and the new one
    Rename(Vec<(Named, Named)>),
    MvExpand(String, usize),
    /// the text, the pattern, where it stands, and what is put between values appended
    Dissect(Node, String, usize, String),
    Grok(Node, Vec<String>, usize),
}

const COMMANDS_EXPECTED: &str = "{'change_point', 'enrich', 'completion', 'dissect', 'eval', 'grok', 'limit', 'rerank', 'sample', 'sort', STATS, 'where', 'uri_parts', 'metrics_info', 'registered_domain', 'ts_info', 'user_agent', 'ts_collapse', 'ip_location', 'fork', 'fuse', 'inline', 'inlinestats', 'lookup', 'mmr', 'mv_expand', 'drop', 'keep', 'rename'}";
const EXPRESSION_EXPECTED: &str = "{QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, 'false', 'not', 'null', '?', 'true', '+', '-', NAMED_OR_POSITIONAL_PARAM, '(', UNQUOTED_IDENTIFIER, QUOTED_IDENTIFIER}";

/// The commands Elasticsearch has and this server has not.
const OTHER_COMMANDS: [&str; 20] = [
    "change_point",
    "enrich",
    "completion",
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
    "lookup",
    "mmr",
    "left",
    "right",
    "inner",
    "join",
];

/// The words no name without backquotes can be.
const WORDS: [&str; 18] = [
    "and", "asc", "by", "desc", "false", "first", "in", "is", "last", "like", "not", "null", "nulls", "on", "or",
    "rlike", "true", "with",
];

const MAX_EXPRESSION_DEPTH: usize = 400;
const MAX_CHAINED: usize = 1_000;
/// The most commands of a query.
const MAX_COMMANDS: usize = 500;

/// What a parameter of the request stands for.
#[derive(Clone, Debug)]
pub(super) enum Given {
    Value(V, Ty),
    Identifier(String),
    Pattern(String),
}

/// The parameters of a request: with their names, or in their order.
#[derive(Default, Debug)]
pub(super) struct Params {
    named: bool,
    all: Vec<(String, Given)>,
}

impl Params {
    /// Reads `params` of a request.
    pub fn of(v: &J) -> EsResult<Params> {
        let fail = |why: String| {
            let mut e = EsError::x_content("[1:1] [esql/query] failed to parse field [params]");
            e.extra.push((
                "caused_by".into(),
                json!({"type": "x_content_parse_exception", "reason": format!("Failed to parse params: {why}")}),
            ));
            e
        };
        let J::Array(list) = v else {
            return Err(fail(
                "Unexpected token, expected START_ARRAY. Please check documentation for the correct format of the 'params' field."
                    .into(),
            ));
        };
        let mut out = Params::default();
        let mut wrong: Vec<String> = Vec::new();
        for p in list {
            let J::Object(o) = p else {
                match constant(p, "") {
                    Ok((v, t)) => out.all.push((String::new(), Given::Value(v, t))),
                    Err(e) => wrong.push(e),
                }
                continue;
            };
            out.named = true;
            if o.len() > 1 {
                wrong.push(format!(
                    "Cannot parse more than one key:value pair as parameter, found [{}]",
                    p
                ));
            }
            for (name, v) in o {
                let mut letters = name.chars();
                let first = letters.next();
                if !first.is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                    || !letters.all(|c| c.is_ascii_alphanumeric() || c == '_')
                {
                    wrong.push(format!("[{name}] is not a valid parameter name, a valid parameter name starts with a letter or underscore, and contains letters, digits and underscores only"));
                }
                const KINDS: &str = "VALUE, IDENTIFIER, PATTERN";
                let (kind, v) = match v {
                    J::Object(o) => match o.iter().next() {
                        Some((k, v)) if o.len() == 1 => (k.to_ascii_lowercase(), v),
                        Some(_) => {
                            let names: Vec<&str> = o.keys().map(String::as_str).collect();
                            wrong.push(format!("[{name}] has multiple param attributes [{}], only one of {KINDS} can be defined in a param", names.join(", ")));
                            continue;
                        }
                        None => {
                            wrong.push(format!(
                                "[{name}] has no valid param attribute, only one of {KINDS} can be defined in a param"
                            ));
                            continue;
                        }
                    },
                    v => ("value".to_string(), v),
                };
                match (kind.as_str(), v) {
                    ("value", v) => match constant(v, name) {
                        Ok((v, t)) => out.all.push((name.clone(), Given::Value(v, t))),
                        Err(e) => wrong.push(e),
                    },
                    ("identifier", J::String(s)) => out.all.push((name.clone(), Given::Identifier(s.clone()))),
                    ("pattern", J::String(s)) => out.all.push((name.clone(), Given::Pattern(s.clone()))),
                    ("identifier" | "pattern", v) => wrong.push(format!(
                        "[{v}] is not a valid value for {} parameter, a valid value for {} parameter is a string",
                        kind.to_uppercase(),
                        kind.to_uppercase()
                    )),
                    _ => wrong.push(format!(
                        "[{kind}] is not a valid param attribute, a valid attribute is any of {KINDS}"
                    )),
                }
            }
        }
        if out.named && list.iter().any(|p| !p.is_object()) {
            wrong.push("Params cannot contain both named and unnamed parameters".into());
        }
        match wrong.is_empty() {
            true => Ok(out),
            false => Err(fail(wrong.join("; "))),
        }
    }
}

/// A value of the request as a constant, with the type Elasticsearch gives it.
fn constant(v: &J, name: &str) -> Result<(V, Ty), String> {
    let whose = if name.is_empty() {
        String::new()
    } else {
        format!("[{name}] ")
    };
    Ok(match v {
        J::Null => (V::Null, Ty::Null),
        J::Bool(b) => (V::B(*b), Ty::Boolean),
        J::String(s) => (V::S(s.clone()), Ty::Keyword),
        J::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => (V::I(i), whole(i)),
            (None, Some(u)) => (V::U(u), Ty::UnsignedLong),
            _ => (V::D(n.as_f64().unwrap_or(f64::NAN)), Ty::Double),
        },
        J::Array(a) => {
            if a.iter().any(J::is_array) {
                return Err("START_ARRAY is not supported as a parameter".into());
            }
            let each: Vec<(V, Ty)> = a.iter().map(|x| constant(x, name)).collect::<Result<_, _>>()?;
            let Some(first) = each.first().map(|x| x.1) else {
                return Ok((V::Null, Ty::Null));
            };
            if each.iter().any(|x| x.1 == Ty::Null) {
                return Err(format!(
                    "Parameter {whose}contains a null entry: {v}. Null values are not allowed in multivalued params"
                ));
            }
            if each.iter().any(|x| x.1 != first) {
                return Err(format!("Parameter {whose}contains mixed data types: {v}. Mixed data types are not allowed in multivalued params."));
            }
            (V::many(each.into_iter().map(|x| x.0).collect()), first)
        }
        J::Object(_) => return Err("START_OBJECT is not supported as a parameter".into()),
    })
}

/// The type of a whole number of a query.
fn whole(i: i64) -> Ty {
    if i32::try_from(i).is_ok() {
        Ty::Integer
    } else {
        Ty::Long
    }
}

pub(super) struct Parser<'a> {
    src: &'a str,
    toks: Vec<Lx>,
    i: usize,
    /// expression nesting depth, bounded like ES's MAX_EXPRESSION_DEPTH
    depth: usize,
    /// operators of chains in the expression so far
    chained: usize,
    params: &'a Params,
    /// the parameters without a name or a number so far
    asked: usize,
    /// words a client should not use any more
    pub deprecated: Vec<String>,
    /// where each command stands
    pub spans: Vec<Src>,
}

fn tok_text(src: &str, l: &Lx) -> String {
    match l.t {
        Tok::End => "<EOF>".into(),
        _ => src[l.at..l.end].to_string(),
    }
}

/// The first byte from `i` on that is not blank and not in a comment.
fn blank(src: &str, mut i: usize) -> usize {
    let b = src.as_bytes();
    loop {
        match b.get(i..).unwrap_or_default() {
            [b' ' | b'\t' | b'\r' | b'\n', ..] => i += 1,
            [b'/', b'/', rest @ ..] => {
                i += 2 + rest
                    .iter()
                    .position(|c| matches!(c, b'\n' | b'\r'))
                    .unwrap_or(rest.len())
            }
            [b'/', b'*', ..] => {
                let mut depth = 0;
                while i < b.len() {
                    match b.get(i..i + 2) {
                        Some(b"/*") => (depth, i) = (depth + 1, i + 2),
                        Some(b"*/") => (depth, i) = (depth - 1, i + 2),
                        _ => i += 1,
                    }
                    if depth == 0 {
                        break;
                    }
                }
            }
            _ => return i,
        }
    }
}

/// A `SET name = value;` before the query, and where it stands.
pub(super) struct Setting {
    pub name: String,
    pub value: J,
    pub at: usize,
}

/// The settings before the query, and where the query begins.
pub(super) fn settings(src: &str) -> EsResult<(usize, Vec<Setting>)> {
    let b = src.as_bytes();
    let mut out = Vec::new();
    let mut from = 0;
    loop {
        let at = blank(src, from);
        let word = b.get(at..at + 3).is_some_and(|w| w.eq_ignore_ascii_case(b"set"));
        if !word || (b.get(at + 3)).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') {
            return Ok((from, out));
        }
        // (the mark that ends it is not one of a text or of a comment)
        let mut end = at;
        while end < b.len() && b[end] != b';' {
            end = match &b[end..] {
                [b'"', b'"', b'"', ..] => (src[end + 3..].find("\"\"\"")).map_or(b.len(), |n| end + 3 + n + 3),
                [b'"', ..] => {
                    let mut i = end + 1;
                    while i < b.len() && b[i] != b'"' {
                        i += if b[i] == b'\\' { 2 } else { 1 };
                    }
                    (i + 1).min(b.len())
                }
                [b'/', b'/' | b'*', ..] => blank(src, end),
                _ => end + 1,
            };
        }
        let none = Params::default();
        let mut p = Parser::between(src, at..end, &none)?;
        p.next();
        let (Tok::Ident(name) | Tok::Quoted(name)) = p.peek().t.clone() else {
            return Err(p.unexpected("{UNQUOTED_IDENTIFIER, QUOTED_IDENTIFIER}"));
        };
        p.next();
        if !p.eat_sym("=") {
            return Err(p.unexpected("'='"));
        }
        let value = match p.peek().t.clone() {
            Tok::Str(s) => J::String(s),
            Tok::Int(n) | Tok::Dec(n) => crate::jsonin::from_str(&n).unwrap_or(J::Null),
            Tok::Ident(w) if w.eq_ignore_ascii_case("true") => J::Bool(true),
            Tok::Ident(w) if w.eq_ignore_ascii_case("false") => J::Bool(false),
            Tok::Ident(w) if w.eq_ignore_ascii_case("null") => J::Null,
            _ => return Err(p.unexpected("{QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, 'false', 'null', 'true'}")),
        };
        p.next();
        if !matches!(p.peek().t, Tok::End) || end >= b.len() {
            return Err(p.unexpected("';'"));
        }
        out.push(Setting { name, value, at });
        from = end + 1;
    }
}

impl<'a> Parser<'a> {
    pub fn new(src: &'a str, params: &'a Params) -> EsResult<Parser<'a>> {
        Parser::after(src, 0, params)
    }

    /// Reads what is in `src` from the byte `from` on; the places are those in `src`.
    pub fn after(src: &'a str, from: usize, params: &'a Params) -> EsResult<Parser<'a>> {
        Parser::between(src, from..src.len(), params)
    }

    fn between(src: &'a str, part: std::ops::Range<usize>, params: &'a Params) -> EsResult<Parser<'a>> {
        let toks = lex(src, part)?;
        Ok(Parser {
            src,
            toks,
            i: 0,
            depth: 0,
            chained: 0,
            params,
            asked: 0,
            deprecated: Vec::new(),
            spans: Vec::new(),
        })
    }

    fn peek(&self) -> &Lx {
        &self.toks[self.i]
    }
    fn peek_at(&self, n: usize) -> &Tok {
        &self.toks[(self.i + n).min(self.toks.len() - 1)].t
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
        self.is_kw_at(0, k)
    }
    fn is_kw_at(&self, n: usize, k: &str) -> bool {
        matches!(self.peek_at(n), Tok::Ident(x) | Tok::Source(x) | Tok::Pattern(x, false) if x.eq_ignore_ascii_case(k))
    }
    fn eat_sym(&mut self, s: &str) -> bool {
        let is = self.is_sym(s);
        if is {
            self.next();
        }
        is
    }
    fn eat_kw(&mut self, k: &str) -> bool {
        let is = self.is_kw(k);
        if is {
            self.next();
        }
        is
    }
    /// The end of the last token taken.
    fn end(&self) -> usize {
        match self.peek().t {
            Tok::End if self.i > 0 && self.toks[self.i - 1].end > 0 => self.toks[self.i - 1].end,
            _ => self.toks[self.i.saturating_sub(1)].end,
        }
    }
    fn unexpected(&self, expecting: &str) -> EsError {
        let l = self.peek();
        let text = tok_text(self.src, l);
        let what = if matches!(l.t, Tok::End) && self.src[l.at..].starts_with(';') {
            // (a setting ends there, not the text)
            "';'".to_string()
        } else if matches!(l.t, Tok::End) {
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
    fn text(&self, at: usize) -> &'a str {
        &self.src[at..self.end().max(at)]
    }

    pub fn query(&mut self) -> EsResult<Vec<Cmd>> {
        let at = self.peek().at;
        let mut cmds = vec![self.source()?];
        self.spans.push(Src::from(at, self.end()));
        while self.eat_sym("|") {
            if cmds.len() >= MAX_COMMANDS {
                return Err(parsing(
                    self.src,
                    self.peek().at,
                    format!("ES|QL statement exceeded the maximum query depth allowed ({MAX_COMMANDS})"),
                ));
            }
            let at = self.peek().at;
            cmds.push(self.command()?);
            self.spans.push(Src::from(at, self.end()));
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
                if self.is_sym("(") {
                    return Err(unsupported("a subquery in FROM is not supported by this server"));
                }
                names.push(self.index_name()?);
                if !self.eat_sym(",") {
                    break;
                }
            }
            let mut meta: Vec<Named> = Vec::new();
            if self.eat_kw("metadata") {
                loop {
                    let l = self.next();
                    let Tok::Source(name) = l.t else {
                        self.back(l.at);
                        return Err(self.unexpected("UNQUOTED_SOURCE"));
                    };
                    crate::util::paced(1 + meta.len());
                    if let Some((_, at)) = meta.iter().find(|m| m.0 == name) {
                        let (line, Column(col, _)) = line_col(self.src, *at);
                        return Err(parsing(
                            self.src,
                            l.at,
                            format!("metadata field [{name}] already declared [@{line}:{col}]"),
                        ));
                    }
                    meta.push((name, l.at));
                    if !self.eat_sym(",") {
                        break;
                    }
                }
            }
            return Ok(Cmd::From(names, meta));
        }
        if self.eat_kw("row") {
            return Ok(Cmd::Row(self.fields(false)?));
        }
        if self.eat_kw("show") {
            return match self.eat_kw("info") {
                true => Ok(Cmd::ShowInfo),
                false => Err(self.unexpected("'info'")),
            };
        }
        for other in ["ts", "promql", "set", "explain"] {
            if self.is_kw(other) {
                return Err(unsupported(format!(
                    "command [{}] is not supported by this server",
                    other.to_ascii_uppercase()
                )));
            }
        }
        Err(self.unexpected("{'row', 'from', 'ts', 'promql', 'set', 'show'}"))
    }

    /// One pattern of `FROM`: `name`, `"names"`, `cluster:name`, `name::selector`.
    fn index_name(&mut self) -> EsResult<String> {
        let l = self.next();
        match l.t {
            Tok::Str(s) => Ok(s),
            Tok::Source(mut name) => {
                if self.eat_sym(":") {
                    let l = self.next();
                    let Tok::Source(rest) = l.t else {
                        self.back(l.at);
                        return Err(self.unexpected("UNQUOTED_SOURCE"));
                    };
                    name = format!("{name}:{rest}");
                }
                if self.eat_sym("::") {
                    let l = self.next();
                    let Tok::Source(selector) = l.t else {
                        self.back(l.at);
                        return Err(self.unexpected("UNQUOTED_SOURCE"));
                    };
                    name = format!("{name}::{selector}");
                }
                Ok(name)
            }
            _ => {
                self.back(l.at);
                Err(self.unexpected("{QUOTED_STRING, UNQUOTED_SOURCE}"))
            }
        }
    }

    fn command(&mut self) -> EsResult<Cmd> {
        // (DISSECT and GROK read a cast without an expression around it)
        self.chained = 0;
        let l = self.peek().clone();
        let Tok::Ident(word) = &l.t else {
            return Err(self.unexpected(COMMANDS_EXPECTED));
        };
        let word = word.to_ascii_lowercase();
        if OTHER_COMMANDS.contains(&word.as_str()) {
            return Err(unsupported(format!(
                "command [{}] is not supported by this server",
                word.to_ascii_uppercase()
            )));
        }
        let known = [
            "where",
            "eval",
            "stats",
            "sort",
            "limit",
            "keep",
            "drop",
            "rename",
            "mv_expand",
            "inline",
            "inlinestats",
            "dissect",
            "grok",
        ];
        if !known.contains(&word.as_str()) {
            return Err(self.unexpected(COMMANDS_EXPECTED));
        }
        self.next();
        match word.as_str() {
            "where" => Ok(Cmd::Where(self.expr()?)),
            "eval" => Ok(Cmd::Eval(self.fields(false)?)),
            "stats" => {
                let (aggs, by) = self.stats()?;
                Ok(Cmd::Stats(aggs, by))
            }
            "inline" | "inlinestats" => {
                if word == "inline" && !self.eat_kw("stats") {
                    return Err(self.unexpected("'stats'"));
                }
                if word == "inlinestats" {
                    let (line, col) = line_col(self.src, l.at);
                    self.deprecated.push(format!(
                        "Line {line}:{}: INLINESTATS is deprecated, use INLINE STATS instead",
                        col.0
                    ));
                }
                if self.is_kw("by") {
                    return Err(self.unexpected(EXPRESSION_EXPECTED));
                }
                let (aggs, by) = self.stats()?;
                Ok(Cmd::InlineStats(aggs, by))
            }
            "sort" => self.sort(),
            "limit" => self.limit(l.at),
            "keep" => Ok(Cmd::Keep(self.patterns()?)),
            "drop" => {
                let names = self.patterns()?;
                match names.iter().find(|n| n.0 == "\u{1}") {
                    Some((_, at)) => Err(parsing(self.src, *at, "Removing all fields is not allowed [*]")),
                    None => Ok(Cmd::Drop(names)),
                }
            }
            "rename" => {
                let mut all = Vec::new();
                loop {
                    let first = self.pattern()?;
                    let as_new = self.eat_kw("as");
                    if !as_new && !self.eat_sym("=") {
                        return Err(self.unexpected("{'.', 'as'}"));
                    }
                    let second = self.pattern()?;
                    if first.0.contains(STAR) || second.0.contains(STAR) {
                        let clause = self.src[first.1..self.toks[self.i - 1].end].to_string();
                        return Err(parsing(
                            self.src,
                            first.1,
                            format!("Using wildcards [*] in RENAME is not allowed [{clause}]"),
                        ));
                    }
                    all.push(if as_new { (first, second) } else { (second, first) });
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                Ok(Cmd::Rename(all))
            }
            "mv_expand" => {
                let (name, at) = self.pattern()?;
                if let Some(star) = name.find(STAR) {
                    return Err(parsing(self.src, at + star, "token recognition error at: '*'"));
                }
                Ok(Cmd::MvExpand(name, at))
            }
            "dissect" => {
                let e = self.cast()?;
                let l = self.next();
                let Tok::Str(pattern) = l.t else {
                    self.back(l.at);
                    return Err(self.unexpected("QUOTED_STRING"));
                };
                let mut between = String::new();
                while let Tok::Ident(option) = self.peek().t.clone() {
                    let at = self.next().at;
                    self.expect_sym("=")?;
                    let v = self.primary()?;
                    if !option.eq_ignore_ascii_case("append_separator") {
                        return Err(parsing(self.src, at, format!("Invalid option for dissect: [{option}]")));
                    }
                    between = match v.ast {
                        Ast::Str(s) => s,
                        _ => {
                            return Err(parsing(
                                self.src,
                                at,
                                format!(
                                    "Invalid value for dissect append_separator: expected a string, but was [{}]",
                                    &self.src[v.at..v.end]
                                ),
                            ))
                        }
                    };
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                Ok(Cmd::Dissect(e, pattern, l.at, between))
            }
            _ => {
                let e = self.cast()?;
                let mut patterns = Vec::new();
                let at = self.peek().at;
                loop {
                    let l = self.next();
                    let Tok::Str(p) = l.t else {
                        self.back(l.at);
                        return Err(self.unexpected("QUOTED_STRING"));
                    };
                    patterns.push(p);
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                Ok(Cmd::Grok(e, patterns, at))
            }
        }
    }

    fn stats(&mut self) -> EsResult<(Vec<Field>, Vec<Field>)> {
        let aggs = if self.is_kw("by") || matches!(self.peek().t, Tok::End) || self.is_sym("|") {
            vec![]
        } else {
            self.fields(true)?
        };
        let by = if self.eat_kw("by") { self.fields(false)? } else { vec![] };
        if aggs.is_empty() && by.is_empty() {
            return Err(self.unexpected(EXPRESSION_EXPECTED));
        }
        Ok((aggs, by))
    }

    fn sort(&mut self) -> EsResult<Cmd> {
        let mut orders = Vec::new();
        loop {
            let expr = self.expr()?;
            let desc = self.eat_kw("desc") || {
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

    fn limit(&mut self, start: usize) -> EsResult<Cmd> {
        let signed = matches!(self.peek().t, Tok::Sym("-" | "+"));
        let expects = "{QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, 'false', 'null', '?', 'true', '+', '-', NAMED_OR_POSITIONAL_PARAM}";
        if !signed
            && !matches!(
                self.peek().t,
                Tok::Int(_) | Tok::Dec(_) | Tok::Str(_) | Tok::Param(_, false) | Tok::Ident(_)
            )
        {
            return Err(self.unexpected(expects));
        }
        let n = if signed { self.unary()? } else { self.primary()? };
        let mut keys = Vec::new();
        if self.eat_kw("by") {
            keys.push(self.expr()?);
            while self.eat_sym(",") {
                keys.push(self.expr()?);
            }
        }
        let (value, kind) = match &n.ast {
            Ast::Val(V::I(i), t) if *i >= 0 => {
                let i = usize::try_from(*i).unwrap_or(usize::MAX);
                if *t == Ty::Integer {
                    return Ok(match keys.is_empty() {
                        true => Cmd::Limit(i),
                        false => Cmd::LimitBy(i, keys),
                    });
                }
                (i.to_string(), t.name())
            }
            Ast::Val(v, t) => (written_plain(v), t.name()),
            Ast::Str(s) => (s.clone(), "keyword"),
            _ => return Err(self.unexpected(expects)),
        };
        Err(parsing(
            self.src,
            start,
            format!(
                "value of [{}] must be a non negative integer, found value [{value}] type [{kind}]",
                self.text(start)
            ),
        ))
    }

    fn patterns(&mut self) -> EsResult<Vec<Named>> {
        let mut names = vec![self.pattern()?];
        while self.eat_sym(",") {
            names.push(self.pattern()?);
        }
        Ok(names)
    }

    /// A name of a column or a pattern of names, with its parts between dots.
    fn pattern(&mut self) -> EsResult<Named> {
        let at = self.peek().at;
        let mut name = String::new();
        loop {
            let l = self.next();
            match l.t {
                Tok::Pattern(s, _) => name.push_str(&s),
                Tok::Ident(s) | Tok::Quoted(s) => name.push_str(&s),
                Tok::Param(which, two) => match self.given(&which, l.at)? {
                    Given::Pattern(s) => name.push_str(&s.replace('*', "\u{1}")),
                    Given::Identifier(s) => name.push_str(&s),
                    Given::Value(V::S(s), _) if two => name.push_str(&s),
                    Given::Value(v, _) => {
                        return Err(parsing(
                            self.src,
                            l.at,
                            format!("Query parameter [{}] with value [{}] declared as a constant, cannot be used as an identifier or pattern", &self.src[l.at..l.end], written_plain(&v)),
                        ))
                    }
                },
                _ => {
                    self.back(l.at);
                    return Err(self.unexpected("{'?', '??', NAMED_OR_POSITIONAL_PARAM, NAMED_OR_POSITIONAL_DOUBLE_PARAMS, ID_PATTERN}"));
                }
            }
            if !self.eat_sym(".") {
                return Ok((name, at));
            }
            name.push('.');
        }
    }

    /// The value of a parameter: by its name, its number, or the next one.
    fn given(&mut self, which: &str, at: usize) -> EsResult<Given> {
        let p = self.params;
        if which.is_empty() || which.as_bytes()[0].is_ascii_digit() {
            let n = match which.is_empty() {
                true => {
                    self.asked += 1;
                    self.asked
                }
                false => which.parse().unwrap_or(usize::MAX),
            };
            return match n.checked_sub(1).and_then(|n| p.all.get(n)) {
                Some((_, g)) => Ok(g.clone()),
                None if which.is_empty() => Err(parsing(
                    self.src,
                    at,
                    format!("Not enough actual parameters {}", p.all.len()),
                )),
                None => {
                    let hint = match p.all.len() {
                        0 => String::new(),
                        1 => ", did you mean position 1?".into(),
                        n => format!(", did you mean any position between 1 and {n}?"),
                    };
                    Err(parsing(
                        self.src,
                        at,
                        format!("No parameter is defined for position {which}{hint}"),
                    ))
                }
            };
        }
        crate::util::paced(1 + p.all.len());
        if let Some((_, g)) = p.all.iter().find(|(n, _)| p.named && n == which) {
            return Ok(g.clone());
        }
        let names: Vec<&str> = p.all.iter().filter(|_| p.named).map(|(n, _)| n.as_str()).collect();
        let near = similar(which, &names);
        let hint = match near.len() {
            0 => String::new(),
            1 => format!(", did you mean [{}]?", near[0]),
            _ => format!(", did you mean any of [{}]?", near.join(", ")),
        };
        Err(parsing(
            self.src,
            at,
            format!("Unknown query parameter [{which}]{hint}"),
        ))
    }

    /// A name of a column, of a function or of a new column: parts between dots, one of which may be a parameter.
    /// `None`: there is none here, and nothing was taken.
    fn name(&mut self) -> EsResult<Option<String>> {
        let from = self.i;
        let asked = self.asked;
        let mut name = String::new();
        loop {
            let l = self.next();
            match l.t {
                Tok::Ident(s) => {
                    if WORDS.contains(&s.to_ascii_lowercase().as_str()) {
                        self.i = from;
                        return Ok(None);
                    }
                    name.push_str(&s);
                }
                Tok::Quoted(s) => name.push_str(&s),
                Tok::Pattern(s, _) => name.push_str(&s.replace(STAR, "*")),
                Tok::Param(which, two) => match self.given(&which, l.at)? {
                    Given::Identifier(s) => name.push_str(&s),
                    Given::Value(V::S(s), _) if two => name.push_str(&s),
                    Given::Value(..) if !two && name.is_empty() && !self.is_sym(".") => {
                        (self.i, self.asked) = (from, asked);
                        return Ok(None);
                    }
                    g => {
                        let how = match g {
                            Given::Pattern(_) => format!("[{which}] declared as a pattern"),
                            Given::Value(V::Null, _) => " is null or undefined".to_string(),
                            Given::Value(v, _) => {
                                format!(" with value [{}] declared as a constant", written_plain(&v))
                            }
                            Given::Identifier(_) => String::new(),
                        };
                        return Err(parsing(
                            self.src,
                            l.at,
                            format!(
                                "Query parameter [{}]{how}, cannot be used as an identifier",
                                &self.src[l.at..l.end]
                            ),
                        ));
                    }
                },
                _ => {
                    (self.i, self.asked) = (from, asked);
                    return Ok(None);
                }
            }
            if !self.is_sym(".") {
                return Ok(Some(name));
            }
            self.next();
            name.push('.');
        }
    }

    /// `name = expression` or a bare one, with commas between them; `aggs`: each may have a `WHERE`.
    fn fields(&mut self, aggs: bool) -> EsResult<Vec<Field>> {
        let mut out = Vec::new();
        loop {
            let (save, asked) = (self.i, self.asked);
            let at = self.peek().at;
            let name = match self.name()? {
                Some(n) if self.eat_sym("=") => Some(n),
                _ => {
                    (self.i, self.asked) = (save, asked);
                    None
                }
            };
            let from = self.peek().at;
            let expr = self.expr()?;
            let to = self.end();
            let filter = match aggs && self.eat_kw("where") {
                true => Some(self.expr()?),
                false => None,
            };
            let end = self.end();
            out.push(Field {
                name,
                expr,
                at,
                end,
                from,
                to,
                filter,
            });
            if !self.eat_sym(",") {
                break;
            }
        }
        Ok(out)
    }

    fn node(&self, ast: Ast, at: usize) -> Node {
        Node {
            ast,
            at,
            end: self.end(),
        }
    }

    /// One more operator in a chain (`a + b + c`): every one makes the tree a level taller, and chains in
    /// parentheses one in another add up. `chained` is how tall the tree of what was read last is, above what it is in.
    fn chain(&mut self) -> EsResult<()> {
        self.chained += 1;
        if self.chained > MAX_CHAINED {
            return Err(self.too_deep(MAX_CHAINED));
        }
        Ok(())
    }
    /// Reads something beside what was read last, both of them in what was `base` tall: the taller one counts.
    fn beside<T>(&mut self, base: usize, read: impl FnOnce(&mut Self) -> EsResult<T>) -> EsResult<T> {
        let so_far = std::mem::replace(&mut self.chained, base);
        let r = read(self)?;
        self.chained = self.chained.max(so_far);
        Ok(r)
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
        let (at, base) = (self.peek().at, self.chained);
        let mut l = self.and()?;
        while self.eat_kw("or") {
            let r = self.beside(base, Self::and)?;
            self.chain()?;
            l = self.node(Ast::Bin("or", Box::new(l), Box::new(r)), at);
        }
        Ok(l)
    }
    fn and(&mut self) -> EsResult<Node> {
        let (at, base) = (self.peek().at, self.chained);
        let mut l = self.not()?;
        while self.eat_kw("and") {
            let r = self.beside(base, Self::not)?;
            self.chain()?;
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
        let (at, base) = (self.peek().at, self.chained);
        let mut l = self.add()?;
        if self.is_sym(":") {
            return self.sought(l, at, false);
        }
        for op in ["==", "!=", "<=", ">=", "<", ">"] {
            if self.eat_sym(op) {
                let r = self.beside(base, Self::add)?;
                l = self.node(Ast::Bin(op, Box::new(l), Box::new(r)), at);
                break;
            }
        }
        if self.is_sym(":") {
            return self.sought(l, at, true);
        }
        if self.is_kw("is") {
            self.next();
            let neg = self.eat_kw("not");
            if !self.eat_kw("null") {
                return Err(self.unexpected("{'not', 'null'}"));
            }
            return Ok(self.node(Ast::IsNull(Box::new(l), neg), at));
        }
        let neg = self.is_kw("not") && ["like", "rlike", "in"].iter().any(|k| self.is_kw_at(1, k));
        if neg {
            self.next();
        }
        let e = if self.eat_kw("in") {
            self.expect_sym("(")?;
            let next = self.peek_at(1);
            let column = matches!(next, Tok::Sym("," | ")" | "." | "::" | "+" | "-" | "/" | "%"));
            if !column && (self.is_kw("from") || self.is_kw("row") || self.is_kw("ts")) {
                return Err(unsupported("a subquery in IN is not supported by this server"));
            }
            let mut list = vec![self.beside(base, Self::expr)?];
            while self.eat_sym(",") {
                list.push(self.beside(base, Self::expr)?);
            }
            self.expect_sym(")")?;
            self.node(Ast::In(Box::new(l), list), at)
        } else if self.is_kw("like") || self.is_kw("rlike") {
            let regex = self.is_kw("rlike");
            self.next();
            let word = if regex { "RLIKE" } else { "LIKE" };
            let mut patterns = Vec::new();
            if self.eat_sym("(") {
                loop {
                    patterns.push(self.text_or_param(word)?);
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                self.expect_sym(")")?;
            } else {
                patterns.push(self.text_or_param(word)?);
            }
            self.node(Ast::Like(Box::new(l), patterns, regex), at)
        } else {
            return Ok(l);
        };
        Ok(match neg {
            true => self.node(Ast::Not(Box::new(e)), at),
            false => e,
        })
    }
    /// `field: value`, at the sign. `compared`: what is before it is a comparison.
    fn sought(&mut self, field: Node, at: usize, compared: bool) -> EsResult<Node> {
        const LITERAL: &str = "{QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, 'false', 'null', '?', 'true', '+', '-', NAMED_OR_POSITIONAL_PARAM, '['}";
        let named = match &field.ast {
            Ast::Col(_) => true,
            Ast::Cast(x, _) => matches!(x.ast, Ast::Col(_)),
            _ => false,
        };
        if compared || !named || self.src[at..].starts_with('(') {
            let dot = if compared { " '.'," } else { "" };
            return Err(self.unexpected(&format!(
                "{{<EOF>, '|', 'and', '::',{dot} 'or', '+', '-', '*', '/', '%'}}"
            )));
        }
        self.next();
        let from = self.peek().at;
        let literal = match &self.peek().t {
            Tok::Str(_) | Tok::Int(_) | Tok::Dec(_) | Tok::Param(_, false) | Tok::Sym("+" | "-" | "[") => true,
            Tok::Ident(w) => ["true", "false", "null"].iter().any(|l| w.eq_ignore_ascii_case(l)),
            _ => false,
        };
        if !literal {
            let mut e = self.unexpected(LITERAL);
            if self.is_sym("(") {
                e.reason = e.reason.replacen("mismatched input", "extraneous input", 1);
            }
            return Err(e);
        }
        let value = self.primary()?;
        if let (Ast::Col(_), true) = (&value.ast, from == value.at) {
            self.i -= 1;
            return Err(self.unexpected(LITERAL));
        }
        let ends = match &self.peek().t {
            Tok::End | Tok::Sym("|" | ")" | "," | "]") => true,
            Tok::Ident(w) => ["and", "or", "by", "where"].iter().any(|l| w.eq_ignore_ascii_case(l)),
            _ => false,
        };
        if !ends {
            return Err(self.unexpected("{<EOF>, '|', 'and', 'or'}"));
        }
        Ok(self.node(Ast::Call(":".into(), vec![field, value]), at))
    }
    /// A pattern of `LIKE` or `RLIKE`.
    fn text_or_param(&mut self, word: &str) -> EsResult<String> {
        let l = self.next();
        match l.t {
            Tok::Str(s) => Ok(s),
            Tok::Param(which, false) => match self.given(&which, l.at)? {
                Given::Value(V::S(s), _) => Ok(s),
                g => {
                    let found = match g {
                        Given::Value(V::M(_), _) => "list".to_string(),
                        Given::Value(_, t) => t.name().to_string(),
                        _ => "identifier".into(),
                    };
                    Err(parsing(
                        self.src,
                        l.at,
                        format!(
                            "Invalid pattern parameter type for {word} [{}]: expected string, found {found}",
                            &self.src[l.at..l.end]
                        ),
                    ))
                }
            },
            _ => {
                self.back(l.at);
                Err(self.unexpected("{QUOTED_STRING, '?', NAMED_OR_POSITIONAL_PARAM, '('}"))
            }
        }
    }
    fn add(&mut self) -> EsResult<Node> {
        let (at, base) = (self.peek().at, self.chained);
        let mut l = self.mul()?;
        loop {
            let op = if self.eat_sym("+") {
                "+"
            } else if self.eat_sym("-") {
                "-"
            } else {
                break;
            };
            let r = self.beside(base, Self::mul)?;
            self.chain()?;
            l = self.node(Ast::Bin(op, Box::new(l), Box::new(r)), at);
        }
        Ok(l)
    }
    fn mul(&mut self) -> EsResult<Node> {
        let (at, base) = (self.peek().at, self.chained);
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
            let r = self.beside(base, Self::unary)?;
            self.chain()?;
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
        let minus = self.is_sym("-");
        if minus || self.is_sym("+") {
            // (the sign of a number is a part of it, before a cast and a unit)
            if matches!(self.peek_at(1), Tok::Int(_) | Tok::Dec(_)) {
                return self.cast();
            }
            self.next();
            let e = self.unary()?;
            return Ok(match minus {
                true => self.node(Ast::Neg(Box::new(e)), at),
                false => Node { at, ..e },
            });
        }
        self.cast()
    }
    fn cast(&mut self) -> EsResult<Node> {
        let at = self.peek().at;
        let mut e = self.primary()?;
        while self.eat_sym("::") {
            self.chain()?;
            let l = self.next();
            let (Tok::Ident(t) | Tok::Quoted(t)) = l.t else {
                self.back(l.at);
                return Err(self.unexpected("{UNQUOTED_IDENTIFIER, QUOTED_IDENTIFIER}"));
            };
            e = self.node(Ast::Cast(Box::new(e), t.to_ascii_lowercase()), at);
        }
        Ok(e)
    }

    /// A number with its sign, and the unit after it.
    fn number(&mut self) -> EsResult<Ast> {
        let at = self.peek().at;
        let minus = self.is_sym("-");
        if minus || self.is_sym("+") {
            self.next();
        }
        let sign = if minus { "-" } else { "" };
        let l = self.next();
        match l.t {
            Tok::Dec(s) => {
                let d: f64 = format!("{sign}{s}").parse().unwrap_or(f64::NAN);
                if !d.is_finite() {
                    return Err(parsing(self.src, at, format!("Number [{sign}{s}] is too large")));
                }
                Ok(Ast::Val(V::D(d), Ty::Double))
            }
            Tok::Int(s) => {
                let text = format!("{sign}{s}");
                if let Tok::Ident(unit) = self.peek().t.clone() {
                    if !WORDS.contains(&unit.to_ascii_lowercase().as_str()) && !self.is_kw("where") && !self.is_kw("as")
                    {
                        self.next();
                        let n: i64 = text
                            .parse()
                            .map_err(|_| parsing(self.src, at, format!("Number [{text}] outside of [{unit}] range")))?;
                        return match time::span(n, &unit) {
                            Ok((v, t)) => Ok(Ast::Val(v, t)),
                            Err(time::BadSpan::Unit) => {
                                Err(parsing(self.src, at, format!("Unexpected temporal unit: '{unit}'")))
                            }
                            Err(time::BadSpan::Range) => Err(parsing(
                                self.src,
                                at,
                                format!("Number [{text}] outside of [{unit}] range"),
                            )),
                        };
                    }
                }
                Ok(match (text.parse::<i64>(), text.parse::<u64>()) {
                    (Ok(i), _) => Ast::Val(V::I(i), whole(i)),
                    (_, Ok(u)) => Ast::Val(V::U(u), Ty::UnsignedLong),
                    _ if !text.parse::<f64>().is_ok_and(f64::is_finite) => {
                        return Err(parsing(self.src, at, format!("Number [{text}] is too large")))
                    }
                    _ => Ast::Val(V::D(text.parse().unwrap_or(f64::INFINITY)), Ty::Double),
                })
            }
            _ => {
                self.back(l.at);
                Err(self.unexpected("{INTEGER_LITERAL, DECIMAL_LITERAL}"))
            }
        }
    }

    /// `[1, 2]`, `["a", "b"]`, `[true, false]`, after the bracket.
    fn list(&mut self) -> EsResult<Ast> {
        let at = self.peek().at;
        let mut all: Vec<(V, Ty)> = Vec::new();
        loop {
            let ast = match self.peek().t.clone() {
                Tok::Str(s) => {
                    self.next();
                    Ast::Val(V::S(s), Ty::Keyword)
                }
                Tok::Ident(w) if w.eq_ignore_ascii_case("true") || w.eq_ignore_ascii_case("false") => {
                    self.next();
                    Ast::Val(V::B(w.eq_ignore_ascii_case("true")), Ty::Boolean)
                }
                Tok::Int(_) | Tok::Dec(_) | Tok::Sym("+" | "-") => self.number()?,
                _ => {
                    return Err(
                        self.unexpected("{QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, 'false', 'true', '+', '-'}")
                    )
                }
            };
            if let Ast::Val(v, t) = ast {
                let same = |a: Ty| a == t || a.number() && t.number();
                if t.span() || !all.first().is_none_or(|f| same(f.1)) {
                    self.i -= 1;
                    return Err(self.unexpected("{',', ']'}"));
                }
                all.push((v, t));
            }
            if !self.eat_sym(",") {
                break;
            }
        }
        self.expect_sym("]")?;
        // (numbers become the widest of their types)
        let ty = [Ty::Double, Ty::UnsignedLong, Ty::Long]
            .into_iter()
            .find(|t| all.iter().any(|v| v.1 == *t))
            .or(all.first().map(|v| v.1))
            .unwrap_or(Ty::Null);
        let one = |(v, _): (V, Ty)| {
            Ok(match (ty, v) {
                (Ty::Double, v) => V::D(v.f64().unwrap_or(f64::NAN)),
                (Ty::UnsignedLong, V::I(i)) => V::U(u64::try_from(i).map_err(|_| {
                    parsing(
                        self.src,
                        at,
                        format!("Number [{i}] is out of the range of [unsigned_long]"),
                    )
                })?),
                (_, v) => v,
            })
        };
        let values = all.into_iter().map(one).collect::<EsResult<Vec<V>>>()?;
        Ok(Ast::Val(V::many(values), ty))
    }

    fn primary(&mut self) -> EsResult<Node> {
        let at = self.peek().at;
        if matches!(self.peek().t, Tok::Int(_) | Tok::Dec(_) | Tok::Sym("+" | "-")) {
            let ast = self.number()?;
            return Ok(self.node(ast, at));
        }
        if let Some(name) = self.name()? {
            if !self.eat_sym("(") {
                return Ok(self.node(Ast::Col(name), at));
            }
            let args = self.arguments()?;
            return Ok(self.node(Ast::Call(name, args), at));
        }
        let l = self.next();
        let ast = match l.t {
            Tok::Str(s) => Ast::Str(s),
            Tok::Param(which, false) => match self.given(&which, l.at)? {
                Given::Value(V::S(s), Ty::Keyword) => Ast::Str(s),
                Given::Value(v, t) => Ast::Val(v, t),
                Given::Identifier(s) => Ast::Col(s),
                Given::Pattern(s) => {
                    return Err(parsing(
                        self.src,
                        l.at,
                        format!(
                            "Query parameter [?{which}][{s}] declared as a pattern, cannot be used as an identifier"
                        ),
                    ))
                }
            },
            Tok::Sym("[") => self.list()?,
            Tok::Sym("(") => {
                self.depth += 1;
                let e = self.expr();
                self.depth -= 1;
                let e = e?;
                self.expect_sym(")")?;
                return Ok(e);
            }
            Tok::Ident(s) => match s.to_ascii_lowercase().as_str() {
                "null" => Ast::Val(V::Null, Ty::Null),
                "true" => Ast::Val(V::B(true), Ty::Boolean),
                "false" => Ast::Val(V::B(false), Ty::Boolean),
                // (functions with a name that is a word)
                "first" | "last" if self.eat_sym("(") => {
                    let args = self.arguments()?;
                    Ast::Call(s, args)
                }
                _ => {
                    self.back(at);
                    return Err(self.unexpected(EXPRESSION_EXPECTED));
                }
            },
            _ => {
                self.back(at);
                return Err(self.unexpected(EXPRESSION_EXPECTED));
            }
        };
        Ok(self.node(ast, at))
    }

    /// The arguments of a call, after the parenthesis.
    fn arguments(&mut self) -> EsResult<Vec<Node>> {
        let (mut args, base) = (Vec::new(), self.chained);
        if self.is_sym("*") {
            let a = self.next();
            args.push(Node {
                ast: Ast::Star,
                at: a.at,
                end: a.end,
            });
        } else if !self.is_sym(")") {
            loop {
                if self.is_sym("{") && !args.is_empty() {
                    args.push(self.options()?);
                    break;
                }
                args.push(self.beside(base, Self::expr)?);
                if !self.eat_sym(",") {
                    break;
                }
            }
        }
        self.expect_sym(")")?;
        Ok(args)
    }

    fn options(&mut self) -> EsResult<Node> {
        self.enter()?;
        let r = self.options_inner();
        self.depth -= 1;
        r
    }
    fn options_inner(&mut self) -> EsResult<Node> {
        let at = self.peek().at;
        self.expect_sym("{")?;
        let mut all: Vec<(String, Node)> = Vec::new();
        while !self.is_sym("}") {
            let l = self.next();
            let Tok::Str(name) = l.t else {
                self.back(l.at);
                return Err(self.unexpected("QUOTED_STRING"));
            };
            self.expect_sym(":")?;
            let v = match self.is_sym("{") {
                true => self.options()?,
                false => {
                    let v = self.primary()?;
                    if matches!(v.ast, Ast::Col(_) | Ast::Call(..) | Ast::Star) {
                        let text = &self.src[v.at..v.end];
                        return Err(parsing(
                            self.src,
                            v.at,
                            format!("no viable alternative at input '{text}'"),
                        ));
                    }
                    v
                }
            };
            if name.trim().is_empty() {
                return Err(parsing(
                    self.src,
                    at,
                    format!(
                        "Invalid named parameter [{}], empty key is not supported",
                        &self.src[l.at..v.end]
                    ),
                ));
            }
            crate::util::paced(1 + all.len());
            if all.iter().any(|o| o.0 == name) {
                return Err(parsing(
                    self.src,
                    at,
                    format!("Duplicated named parameters with the same name [{name}] is not supported"),
                ));
            }
            all.push((name, v));
            if !self.eat_sym(",") {
                break;
            }
            if self.is_sym("}") {
                return Err(self.unexpected("QUOTED_STRING"));
            }
        }
        self.expect_sym("}")?;
        Ok(self.node(Ast::Options(all), at))
    }
}

/// A constant as a message shows it.
pub(super) fn written_plain(v: &V) -> String {
    match v {
        V::Null => "null".into(),
        V::B(b) => b.to_string(),
        V::I(i) => i.to_string(),
        V::U(u) => u.to_string(),
        V::D(d) => jd(*d),
        V::S(s) => s.clone(),
        V::M(all) => {
            let all: Vec<String> = all.iter().map(written_plain).collect();
            format!("[{}]", all.join(", "))
        }
        _ => "?".into(),
    }
}
