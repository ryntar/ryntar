//! `<target>/_eql/search`: event queries of the Event Query Language, translated into searches.
//!
//! Supported: `<category> where <condition>` and `any where <condition>`, with `==`, `!=`, `<`, `<=`, `>`,
//! `>=`, `:` (case-insensitive wildcard), `in`, `not in`, `and`, `or`, `not`, `true`, `false`, `null`; the pipes
//! `| head n` and `| tail n`; request options `size`, `filter`, `timestamp_field`, `event_category_field`.
//! Sequences (`by`, `?optional` keys, `with maxspan`, `until`). The string functions `startsWith`,
//! `endsWith`, `stringContains`, `concat`, `length`, `between` (and their `~` case-insensitive forms) are a query of
//! their own ([`Filter`]), which every shard evaluates over its columns. Samples and the other pipes are refused.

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
    /// the characters it is made of
    start: usize,
    end: usize,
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
        let start = i;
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
        } else if c.is_ascii_digit() || (c == '.' && chars.get(i + 1).is_some_and(char::is_ascii_digit)) {
            let s = i;
            let digits = |mut i: usize| {
                while chars.get(i).is_some_and(char::is_ascii_digit) {
                    i += 1;
                }
                i
            };
            i = digits(i);
            if chars.get(i) == Some(&'.') {
                i = digits(i + 1);
            }
            if matches!(chars.get(i), Some('e' | 'E')) {
                let sign = matches!(chars.get(i + 1), Some('+' | '-')) as usize;
                let end = digits(i + 1 + sign);
                if end > i + 1 + sign {
                    i = end;
                }
            }
            Tok::Num(chars[s..i].iter().collect())
        } else if chars[i..].starts_with(&['"'; 3]) {
            // (raw: nothing is escaped, and up to two more quotes at the end belong to the text)
            let from = i + 3;
            let line_end = chars[from..].iter().position(|c| matches!(c, '\r' | '\n'));
            let rest = &chars[from..line_end.map_or(chars.len(), |n| from + n)];
            match rest.windows(3).position(|w| w == ['"'; 3]) {
                Some(n) => {
                    let more = rest[n + 3..].iter().take(2).take_while(|c| **c == '"').count();
                    i = from + n + 3 + more;
                    Tok::Str(rest[..n + more].iter().collect())
                }
                None => {
                    return Err(EsError::parsing(format!(
                        "line {line}:{col}: token recognition error at: '\"\"\"{}'",
                        rest.iter().collect::<String>()
                    )))
                }
            }
        } else if c == '"' {
            let mut s = String::new();
            i += 1;
            loop {
                match chars.get(i) {
                    None | Some('\r' | '\n') => {
                        return Err(EsError::parsing(format!(
                            "line {line}:{col}: token recognition error at: '\"{s}'"
                        )))
                    }
                    Some('"') => {
                        i += 1;
                        break;
                    }
                    Some('\\') if chars.get(i + 1) == Some(&'u') => {
                        let (x, end) = code_point(&chars, i, line, col)?;
                        s.push(x);
                        i = end;
                    }
                    Some('\\') => {
                        s.push(match chars.get(i + 1) {
                            Some('n') => '\n',
                            Some('t') => '\t',
                            Some('r') => '\r',
                            Some('b') => '\u{8}',
                            Some('f') => '\u{c}',
                            Some(e @ ('"' | '\'' | '\\')) => *e,
                            e => {
                                return Err(EsError::parsing(format!(
                                    "line {line}:{col}: token recognition error at: '\"{s}\\{}'",
                                    e.map_or(String::new(), char::to_string)
                                )))
                            }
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
        out.push(Token {
            tok,
            start,
            end: i,
            line,
            col,
        });
    }
    let col = chars.len() - col0 + 1;
    out.push(Token {
        tok: Tok::End,
        start: chars.len(),
        end: chars.len(),
        line,
        col,
    });
    Ok(out)
}

/// A condition as a search answers it. Every comparison is true or false, as in Elasticsearch: one of a value that
/// is not there is false, and `not` makes it true.
#[derive(Clone, Debug)]
enum Cond {
    /// a query of a field
    Q(J),
    /// a condition of functions: see [`filter`]
    F(Ex),
    /// `null`: neither it nor its negation holds
    Null,
    And(Vec<Cond>),
    Or(Vec<Cond>),
    Not(Box<Cond>),
}

/// An expression of the functions.
#[derive(Clone, Debug, PartialEq)]
enum Ex {
    /// a field, and its place among the fields of the condition
    Field(String, usize),
    Lit(J),
    /// a function, its arguments, case-insensitive (`~`)
    Call(Fun, Vec<Ex>, bool),
    /// `==`, `<`, `<=`, `>` or `>=` of two values
    Cmp(Op, Box<Ex>, Box<Ex>),
    /// whether a value is one of those
    In(Box<Ex>, Vec<J>),
    IsNull(Box<Ex>),
    /// `:`: whether a text is like a pattern, in either case
    Like(Box<Ex>, Vec<String>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
}

const OPS: [(&str, Op); 5] = [
    ("==", Op::Eq),
    ("<", Op::Lt),
    ("<=", Op::Le),
    (">", Op::Gt),
    (">=", Op::Ge),
];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fun {
    StartsWith,
    EndsWith,
    StringContains,
    Concat,
    Length,
    Between,
}

/// The functions known (lower case).
const FUNCTIONS: [(&str, Fun); 6] = [
    ("startswith", Fun::StartsWith),
    ("endswith", Fun::EndsWith),
    ("stringcontains", Fun::StringContains),
    ("concat", Fun::Concat),
    ("length", Fun::Length),
    ("between", Fun::Between),
];

/// What the values of an expression are.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Ty {
    Str,
    Int,
    Dec,
    Bool,
    Null,
    /// a date, an address, a version: only comparisons and `concat` take them
    Other,
}

impl Cond {
    fn query(&self) -> J {
        let all = |v: &[Cond]| v.iter().map(Cond::query).collect::<Vec<_>>();
        match self {
            Cond::Q(q) => q.clone(),
            Cond::F(e) => {
                let mut steps = Vec::new();
                e.steps(&mut steps);
                json!({FILTER: {"steps": steps, crate::query::OWN: crate::query::own_word()}})
            }
            Cond::Null => json!({"match_none": {}}),
            Cond::And(v) => json!({"bool": {"filter": all(v)}}),
            Cond::Or(v) => json!({"bool": {"should": all(v), "minimum_should_match": 1}}),
            Cond::Not(c) => json!({"bool": {"must_not": [c.query()]}}),
        }
    }
    fn not(self) -> Cond {
        match self {
            Cond::Null => Cond::Null,
            Cond::Not(c) => *c,
            c => Cond::Not(Box::new(c)),
        }
    }
}

/// The query of a condition of functions, which every shard evaluates over the columns of its documents. It is made
/// here alone: Elasticsearch puts a script in its place.
pub const FILTER: &str = "_eql_condition";

thread_local!(static OWN: std::cell::RefCell<bool> = const { std::cell::RefCell::new(false) });

/// Runs `f`, in which [`FILTER`] is a query: a search of this server, not of a client.
pub(crate) fn own<T>(f: impl FnOnce() -> T) -> T {
    let _own = crate::util::lend(&OWN, true);
    f()
}

pub(crate) fn is_own() -> bool {
    OWN.with_borrow(|o| *o)
}

/// See [`FILTER`].
#[derive(Clone, Debug)]
pub struct Filter(Ex);

impl Ex {
    /// The steps that make the value, one after another: a step takes its operands from those before it.
    fn steps(&self, out: &mut Vec<J>) {
        let of: &[Ex] = match self {
            Ex::Call(_, a, _) => a,
            Ex::Cmp(_, a, b) => {
                a.steps(out);
                b.steps(out);
                &[]
            }
            Ex::In(a, _) | Ex::IsNull(a) | Ex::Like(a, _) => std::slice::from_ref(&**a),
            Ex::Field(..) | Ex::Lit(_) => &[],
        };
        of.iter().for_each(|x| x.steps(out));
        out.push(match self {
            Ex::Field(f, _) => json!({"field": f}),
            Ex::Lit(v) => json!({"value": v}),
            Ex::Call(f, a, ci) => {
                let name = FUNCTIONS.iter().find(|x| x.1 == *f).map_or("", |x| x.0);
                json!({"function": name, "arguments": a.len(), "any_case": ci})
            }
            Ex::Cmp(op, ..) => json!({"compare": OPS.iter().find(|x| x.1 == *op).map_or("", |x| x.0)}),
            Ex::In(_, list) => json!({"in": list}),
            Ex::IsNull(_) => json!({"is_null": true}),
            Ex::Like(_, p) => match &p[..] {
                [one] => json!({"like": one}),
                all => json!({"like": all}),
            },
        });
    }

    fn of_steps(steps: &[J]) -> Option<Ex> {
        let mut fields = 0;
        // (with the height of every value)
        let mut made: Vec<(Ex, usize)> = Vec::new();
        for step in steps {
            let (key, v) = step
                .as_object()?
                .iter()
                .find(|(k, _)| *k != "arguments" && *k != "any_case")?;
            let takes = match key.as_str() {
                "field" | "value" => 0,
                "function" => step["arguments"].as_u64()? as usize,
                "compare" => 2,
                _ => 1,
            };
            let mut of = made.split_off(made.len().checked_sub(takes)?);
            let height = 1 + of.iter().map(|x| x.1).max().unwrap_or(0);
            if height > MAX_EXPRESSION_DEPTH + 2 {
                return None;
            }
            let mut last = || of.pop().map(|x| Box::new(x.0));
            let e = match key.as_str() {
                "field" => {
                    fields += 1;
                    Ex::Field(v.as_str()?.to_string(), fields - 1)
                }
                "value" => Ex::Lit(v.clone()),
                "compare" => {
                    let (b, a) = (last()?, last()?);
                    Ex::Cmp(OPS.iter().find(|x| *v == x.0)?.1, a, b)
                }
                "in" => Ex::In(last()?, v.as_array()?.clone()),
                "like" => Ex::Like(
                    last()?,
                    match v {
                        J::String(one) => vec![one.clone()],
                        all => {
                            let all = all.as_array()?.iter();
                            all.map(|p| p.as_str().map(String::from)).collect::<Option<_>>()?
                        }
                    },
                ),
                "is_null" => Ex::IsNull(last()?),
                "function" => {
                    let f = FUNCTIONS.iter().find(|x| *v == x.0)?.1;
                    let args = of.into_iter().map(|x| x.0).collect();
                    Ex::Call(f, args, step["any_case"].as_bool()?)
                }
                _ => return None,
            };
            made.push((e, height));
        }
        match (made.pop(), made.pop()) {
            (Some((e, _)), None) => Some(e),
            _ => None,
        }
    }

    /// The fields, in the order of their places.
    fn fields<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Ex::Field(f, _) => out.push(f),
            Ex::Lit(_) => {}
            Ex::Call(_, a, _) => a.iter().for_each(|x| x.fields(out)),
            Ex::Cmp(_, a, b) => {
                a.fields(out);
                b.fields(out);
            }
            Ex::In(a, _) | Ex::IsNull(a) | Ex::Like(a, _) => a.fields(out),
        }
    }
}

/// The query of [`FILTER`].
pub fn filter(body: &J) -> EsResult<Filter> {
    body["steps"]
        .as_array()
        .and_then(|steps| Ex::of_steps(steps))
        .map(Filter)
        .ok_or_else(|| EsError::parsing(format!("[{FILTER}] query malformed")))
}

impl Filter {
    /// The documents of a segment the condition holds for: for one of the values of a field that has several, or of
    /// their combinations when it has several such fields (as in Elasticsearch).
    pub fn eval(
        &self,
        ctx: &crate::query::ShardCtx<'_>,
        st: &crate::index::SegState,
    ) -> EsResult<roaring::RoaringBitmap> {
        let mut mentions = Vec::new();
        self.0.fields(&mut mentions);
        // (a condition may name a field many times: it is read once)
        let mut names = mentions.clone();
        names.sort_unstable();
        names.dedup();
        let cols = names
            .iter()
            .map(|f| Column::of(ctx, st, f))
            .collect::<EsResult<Vec<_>>>()?;
        let of: Vec<usize> = mentions.iter().filter_map(|m| names.binary_search(m).ok()).collect();
        let mut docs = roaring::RoaringBitmap::new();
        let mut vals = Vals {
            at: vec![0; of.len()],
            of,
            lists: vec![Vec::new(); cols.len()],
        };
        for row in (0..st.seg.rows).filter(|r| st.live(*r)) {
            crate::util::paced(64 + vals.at.len());
            for (list, c) in vals.lists.iter_mut().zip(&cols) {
                list.clear();
                list.push(c.first(row));
                list.extend((0..c.further(row).len()).map(|i| c.value(row, i)));
            }
            vals.at.fill(0);
            loop {
                if *self.0.eval(&vals) == J::Bool(true) {
                    docs.insert(row);
                    break;
                }
                crate::util::paced(64 + vals.at.len());
                let more = |i: &usize| vals.at[*i] + 1 < vals.lists[vals.of[*i]].len();
                let Some(i) = (0..vals.at.len()).find(more) else {
                    break;
                };
                vals.at[i] += 1;
                vals.at[..i].fill(0);
            }
        }
        Ok(docs)
    }
}

/// The values of a field in a segment.
struct Column {
    dv: rdb_common::sync::Arc<crate::index::Dv>,
    /// the values after the first
    multi: Option<rdb_common::sync::Arc<crate::index::MultiCol>>,
    kind: Kind,
}

enum Kind {
    /// the index does not have the field
    None,
    Const(J),
    /// numbers as they are
    Number,
    Bool,
    Date,
    /// how to show the key of a text, an address or a version
    Key(fn(&str) -> String),
}

impl Column {
    fn of(ctx: &crate::query::ShardCtx<'_>, st: &crate::index::SegState, name: &str) -> EsResult<Column> {
        use crate::mapping::FType;
        let bare = |kind| Column {
            dv: rdb_common::sync::Arc::new(crate::index::Dv::Missing),
            multi: None,
            kind,
        };
        let Some(f) = ctx.mapping.get(name) else {
            return Ok(bare(Kind::None));
        };
        if let Some(c) = &f.constant {
            return Ok(bare(Kind::Const(json!(c))));
        }
        let kind = match &f.ty {
            FType::Keyword { .. } => Kind::Key(str::to_string),
            FType::Ip => Kind::Key(crate::ip::key_text),
            FType::Version => Kind::Key(crate::version::text),
            FType::Boolean => Kind::Bool,
            FType::Date { .. } => Kind::Date,
            t if t.is_numeric() => Kind::Number,
            _ => {
                return Err(EsError::unsupported(format!(
                    "field [{name}] of type [{}] in EQL functions",
                    f.type_name()
                )))
            }
        };
        Ok(Column {
            dv: st.seg.dv(f.col)?,
            multi: st.seg.multi.get(&f.col).cloned(),
            kind,
        })
    }

    fn first(&self, row: u32) -> J {
        let r = row as usize;
        match &self.kind {
            Kind::None => J::Null,
            Kind::Const(v) => v.clone(),
            Kind::Key(show) => self.dv.str(r).map_or(J::Null, |k| show(k).into()),
            _ => match self.dv.i64(r) {
                Some(v) => self.whole(v),
                None => self.dv.f64(r).map_or(J::Null, J::from),
            },
        }
    }

    fn whole(&self, v: i64) -> J {
        match self.kind {
            Kind::Bool => (v != 0).into(),
            Kind::Date => zoned(v).into(),
            _ => v.into(),
        }
    }

    /// The places of the values of a document after its first one.
    fn further(&self, row: u32) -> std::ops::Range<usize> {
        match &self.multi {
            Some(m) if self.dv.has(row as usize) => m.range(row),
            _ => 0..0,
        }
    }

    /// The value `i` of them.
    fn value(&self, row: u32, i: usize) -> J {
        use crate::index::{Dv, MvVals};
        let Some(m) = &self.multi else { return J::Null };
        let i = m.range(row).start + i;
        match (m.vals(), &*self.dv, &self.kind) {
            (MvVals::K(codes), Dv::K { dict, .. }, Kind::Key(show)) => {
                dict.get(codes.get(i) as usize).map_or(J::Null, |k| show(k).into())
            }
            (MvVals::I(v), ..) => self.whole(v.get(i)),
            (MvVals::F(v), ..) => v.get(i).into(),
            _ => J::Null,
        }
    }
}

/// The character of `\u{2-8 hex digits}` whose backslash stands at `at`, and where the text goes on.
fn code_point(chars: &[char], at: usize, line: usize, col: usize) -> EsResult<(char, usize)> {
    let hex: String = match chars.get(at + 2) {
        Some('{') => chars[at + 3..].iter().take_while(|c| c.is_ascii_hexdigit()).collect(),
        _ => String::new(),
    };
    let end = at + 3 + hex.len();
    if hex.is_empty() || chars.get(end) != Some(&'}') {
        return Err(EsError::parsing(format!(
            "line {line}:{col}: token recognition error at: '\\u'"
        )));
    }
    if !(2..=8).contains(&hex.len()) {
        return Err(EsError::parsing(format!(
            "line {line}:{col}: Unicode sequence should use [2-8] hex digits, [\\u{{{hex}}}] has [{}]",
            hex.len()
        )));
    }
    let code = u32::from_str_radix(&hex, 16).unwrap_or(u32::MAX);
    match char::from_u32(code) {
        Some(c) => Ok((c, end + 1)),
        None if (0xd800..=0xdfff).contains(&code) => Err(EsError::parsing(format!(
            "line {line}:{col}: Invalid unicode character code, [{hex}] is a surrogate code"
        ))),
        None => Err(EsError::parsing(format!(
            "line {line}:{col}: Invalid unicode character code [{hex}]"
        ))),
    }
}

/// A date as Java prints a `ZonedDateTime` of UTC: `2024-01-02T00:00Z`, seconds and their parts only when there are any.
fn zoned(ms: i64) -> String {
    let t = crate::util_fmt::date_string(ms);
    let t = t.strip_suffix(".000Z").map_or(t.clone(), |t| format!("{t}Z"));
    match t.strip_suffix(":00Z") {
        Some(t) => format!("{t}Z"),
        None => t,
    }
}

/// A value as `concat` writes it.
fn eql_text(v: &J) -> Option<Cow<'_, str>> {
    match v {
        J::String(s) => Some(s.as_str().into()),
        J::Number(n) if n.is_f64() => n.as_f64().map(|x| crate::util_fmt::java_double_string(x).into()),
        J::Number(n) => Some(n.to_string().into()),
        J::Bool(b) => Some(if *b { "true" } else { "false" }.into()),
        _ => None,
    }
}

/// How two values compare; `None`: they are of different kinds.
fn order(x: &J, y: &J) -> Option<std::cmp::Ordering> {
    match (x, y) {
        (J::String(p), J::String(q)) => Some(p.cmp(q)),
        (J::Bool(p), J::Bool(q)) => Some(p.cmp(q)),
        (J::Number(p), J::Number(q)) => {
            let whole = |n: &serde_json::Number| n.as_i64().map(i128::from).or_else(|| n.as_u64().map(i128::from));
            match (whole(p), whole(q)) {
                (Some(p), Some(q)) => Some(p.cmp(&q)),
                _ => p.as_f64()?.partial_cmp(&q.as_f64()?),
            }
        }
        _ => None,
    }
}

/// Whether a text is like a pattern of `*` and `?`, both in lower case. As in Elasticsearch neither stands for the
/// end of a line (it is the `.` of a regular expression there).
fn like(text: &str, pattern: &str) -> bool {
    let (t, p): (Vec<char>, Vec<char>) = (text.chars().collect(), pattern.chars().collect());
    let (mut i, mut j) = (0, 0);
    // (the last `*` and where the text it stands for ends)
    let mut star: Option<(usize, usize)> = None;
    let ends = |c: char| matches!(c, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}');
    while i < t.len() {
        crate::util::paced(1);
        match p.get(j) {
            Some('*') => {
                star = Some((j, i));
                j += 1;
            }
            Some(c) if *c == t[i] || (*c == '?' && !ends(t[i])) => {
                i += 1;
                j += 1;
            }
            _ => match star {
                Some((s, end)) if !ends(t[end]) => {
                    star = Some((s, end + 1));
                    i = end + 1;
                    j = s + 1;
                }
                _ => return false,
            },
        }
    }
    p[j..].iter().all(|c| *c == '*')
}

/// The values a condition is asked about.
#[derive(Default)]
struct Vals {
    /// for every mention of a field: which field it is, and which of its values counts
    of: Vec<usize>,
    at: Vec<usize>,
    /// the values of every field in the document, at least one (`null`)
    lists: Vec<Vec<J>>,
}

impl Vals {
    fn of(&self, mention: usize) -> Option<&J> {
        self.lists.get(*self.of.get(mention)?)?.get(*self.at.get(mention)?)
    }
}

impl Ex {
    /// The value; `vals`: those of the fields.
    fn eval<'a>(&'a self, vals: &'a Vals) -> Cow<'a, J> {
        const NULL: Cow<J> = Cow::Owned(J::Null);
        Cow::Owned(match self {
            Ex::Field(_, i) => return vals.of(*i).map_or(NULL, Cow::Borrowed),
            Ex::Lit(v) => return Cow::Borrowed(v),
            Ex::Cmp(op, a, b) => {
                use std::cmp::Ordering::*;
                let (x, y) = (a.eval(vals), b.eval(vals));
                J::Bool(order(&x, &y).is_some_and(|o| match op {
                    Op::Eq => o == Equal,
                    Op::Lt => o == Less,
                    Op::Le => o != Greater,
                    Op::Gt => o == Greater,
                    Op::Ge => o != Less,
                }))
            }
            Ex::In(a, list) => {
                let x = a.eval(vals);
                crate::util::paced(list.len());
                J::Bool(list.iter().any(|y| order(&x, y) == Some(std::cmp::Ordering::Equal)))
            }
            Ex::IsNull(a) => J::Bool(a.eval(vals).is_null()),
            Ex::Like(a, patterns) => J::Bool(match &*a.eval(vals) {
                J::String(s) => {
                    let s = s.to_lowercase();
                    patterns.iter().any(|p| {
                        crate::util::paced(1);
                        like(&s, p)
                    })
                }
                _ => false,
            }),
            Ex::Call(Fun::Concat, args, _) => {
                // (one argument after another: each may be a copy of a large field)
                let mut out = String::new();
                for a in args {
                    match eql_text(&a.eval(vals)) {
                        Some(t) => out.push_str(&t),
                        None => return NULL,
                    }
                    crate::util::paced(1 + out.len() / 64);
                    if out.len() > MAX_MADE {
                        crate::memgov::raise(EsError::illegal(format!(
                            "Required result length [{}] exceeds implementation limit [{MAX_MADE}] bytes",
                            out.len()
                        )));
                    }
                }
                J::String(out)
            }
            Ex::Call(f, args, ci) => {
                let args: Vec<Cow<J>> = args.iter().map(|a| a.eval(vals)).collect();
                let mut texts = Vec::with_capacity(3);
                for v in args.iter().take(3) {
                    let J::String(s) = &**v else { return NULL };
                    crate::util::paced(1 + s.len() / 64);
                    texts.push(match ci {
                        true => Cow::Owned(s.to_lowercase()),
                        false => Cow::Borrowed(s.as_str()),
                    });
                }
                match (f, &texts[..]) {
                    (Fun::StartsWith, [a, b]) => a.starts_with(&**b).into(),
                    (Fun::EndsWith, [a, b]) => a.ends_with(&**b).into(),
                    (Fun::StringContains, [a, b]) => (!b.is_empty() && a.contains(&**b)).into(),
                    // (as Java counts the characters)
                    (Fun::Length, [a]) => a.encode_utf16().count().into(),
                    (Fun::Between, [_, l, r]) if l.is_empty() || r.is_empty() => args[0].clone().into_owned(),
                    // between(source, left, right[, greedy])
                    (Fun::Between, [a, l, r]) => {
                        let greedy = args.get(3).is_some_and(|v| **v == J::Bool(true));
                        let start = a.find(&**l).map(|i| i + l.len());
                        let end = start.and_then(|s| match greedy {
                            true => a[s..].rfind(&**r),
                            false => a[s..].find(&**r),
                        });
                        match (start, end, &*args[0]) {
                            (Some(s), Some(e), J::String(orig)) => lowered_part(orig, a, s, s + e).into(),
                            _ => "".into(),
                        }
                    }
                    _ => J::Null,
                }
            }
        })
    }
}

/// A field as the indices of the search have it.
struct Field {
    /// the field its exact values are read from; none for a text without a keyword of its own
    exact: Option<String>,
    /// the indices do not agree on its type, or on where its exact values are
    mixed: bool,
    ty: Ty,
    date: bool,
}

/// The fields of the indices by name.
fn fields_of(srv: &Server, target: &str) -> EsResult<crate::btree::BTreeMap<String, Field>> {
    use crate::mapping::FType;
    let mut out = crate::btree::BTreeMap::new();
    for i in &srv.cat().resolve(target, false)? {
        let m = i.mapping();
        // (the first keyword of every text)
        let mut keywords = std::collections::HashMap::new();
        for (p, f) in m
            .fields
            .iter()
            .filter(|(p, f)| f.source_path != **p && !f.source_path.is_empty())
        {
            if matches!(f.ty, FType::Keyword { .. }) && !f.hidden {
                keywords.entry(f.source_path.as_str()).or_insert(p);
            }
        }
        for name in m.fields.keys() {
            let Some(f) = m.get(name).filter(|f| !f.hidden) else {
                continue;
            };
            let exact = match f.ty.is_text() {
                true => keywords.get(f.path.as_str()).map(|p| p.to_string()),
                false => Some(name.clone()),
            };
            let ty = match &f.ty {
                FType::Keyword { .. } | FType::Text { .. } | FType::SearchAsYouType { .. } => Ty::Str,
                FType::Boolean => Ty::Bool,
                FType::Long | FType::Integer | FType::Short | FType::Byte => Ty::Int,
                FType::Double | FType::Float | FType::HalfFloat => Ty::Dec,
                _ => Ty::Other,
            };
            match out.get_mut(name) {
                None => {
                    let date = matches!(f.ty, FType::Date { .. });
                    let mixed = false;
                    out.insert(name.clone(), Field { exact, mixed, ty, date });
                }
                // (a text in one index and a keyword in another)
                Some(there) => {
                    let numbers = |t: &Ty| matches!(t, Ty::Int | Ty::Dec);
                    let one_type = there.ty == ty || numbers(&there.ty) && numbers(&ty);
                    let one_place = there.exact.is_none() || exact.is_none() || there.exact == exact;
                    there.mixed |= !one_type || !one_place;
                    if there.ty != ty && one_type {
                        there.ty = Ty::Dec;
                    }
                    if there.exact.is_none() {
                        there.exact = exact;
                    }
                }
            }
        }
    }
    Ok(out)
}

struct Parser {
    chars: Vec<char>,
    toks: Vec<Token>,
    pos: usize,
    fields: crate::btree::BTreeMap<String, Field>,
    /// nesting depth of conditions and function calls
    depth: usize,
}

const MAX_EXPRESSION_DEPTH: usize = 200;

/// A part of a condition, before it is known whether it is a value or a condition of its own.
enum Part {
    Value(Ex),
    Cond(Cond),
}

impl Parser {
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
    /// Takes the sign when it is next.
    fn sym(&mut self, s: &str) -> bool {
        let next = matches!(self.peek(), Tok::Sym(x) if *x == s);
        if next {
            self.bump();
        }
        next
    }
    fn need(&mut self, s: &str) -> EsResult<()> {
        match self.sym(s) {
            true => Ok(()),
            false => Err(self.fail("mismatched input")),
        }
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
    /// The text from a token to the one before the next.
    fn text(&self, from: usize) -> String {
        let end = self.toks[self.pos.max(from + 1) - 1].end;
        self.chars[self.toks[from].start..end].iter().take(200).collect()
    }
    /// An error of what was read from the token `from` on.
    fn wrong(&self, from: usize, why: String) -> EsError {
        let t = &self.toks[from];
        crate::sql::verification(vec![((t.line, t.col), why)])
    }

    fn or(&mut self) -> EsResult<Cond> {
        let mut parts = vec![self.and()?];
        while self.word("or") {
            self.bump();
            parts.push(self.and()?);
        }
        Ok(match parts.pop() {
            Some(one) if parts.is_empty() => one,
            last => Cond::Or(parts.into_iter().chain(last).collect()),
        })
    }
    fn and(&mut self) -> EsResult<Cond> {
        let mut parts = vec![self.not()?];
        while self.word("and") {
            self.bump();
            parts.push(self.not()?);
        }
        Ok(match parts.pop() {
            Some(one) if parts.is_empty() => one,
            last => Cond::And(parts.into_iter().chain(last).collect()),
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
        let r = if self.word("not") {
            self.bump();
            self.not().map(Cond::not)
        } else {
            self.predicate()
        };
        self.depth -= 1;
        r
    }
    /// A field, by the one its exact values are in.
    fn field(&self, name: &str, at: usize) -> EsResult<Ex> {
        let Some(f) = self.fields.get(name) else {
            return Err(self.wrong(at, format!("Unknown column [{name}]")));
        };
        if f.mixed {
            let why = format!("Cannot use field [{name}] due to ambiguities being mapped as incompatible types");
            return Err(self.wrong(at, why));
        }
        match &f.exact {
            Some(e) => Ok(Ex::Field(e.clone(), 0)),
            None => Err(self.wrong(
                at,
                format!(
                    "[{}] cannot operate on first argument field of data type [text]: {}",
                    self.text(at),
                    crate::sql::no_exact(name)
                ),
            )),
        }
    }
    /// A literal, a field or a call.
    fn operand(&mut self) -> EsResult<Ex> {
        self.enter()?;
        let from = self.pos;
        let r = match self.peek().clone() {
            Tok::Word(w) if !matches!(w.as_str(), "true" | "false" | "null") => {
                self.bump();
                if matches!(self.peek(), Tok::Sym("(" | "~")) {
                    self.call(w, from)
                } else {
                    self.field(&w, from)
                }
            }
            _ => self.value().map(Ex::Lit),
        };
        self.depth -= 1;
        r
    }
    fn type_of(&self, e: &Ex) -> Ty {
        match e {
            Ex::Field(f, _) => self.fields.get(f).map_or(Ty::Other, |f| f.ty),
            Ex::Lit(J::String(_)) => Ty::Str,
            Ex::Lit(J::Bool(_)) => Ty::Bool,
            Ex::Lit(J::Number(n)) if n.is_f64() => Ty::Dec,
            Ex::Lit(J::Number(_)) => Ty::Int,
            Ex::Lit(_) => Ty::Null,
            Ex::Call(Fun::Concat | Fun::Between, ..) => Ty::Str,
            Ex::Call(Fun::Length, ..) => Ty::Int,
            _ => Ty::Bool,
        }
    }
    /// `name[~](args...)`, the name (the token `from`) already read.
    fn call(&mut self, name: String, from: usize) -> EsResult<Ex> {
        let ci = self.sym("~");
        let lower = name.to_lowercase();
        let Some((_, f)) = FUNCTIONS.iter().find(|x| x.0 == lower) else {
            return Err(EsError::unsupported(format!("EQL function [{name}]")));
        };
        self.need("(")?;
        // (the arguments and the tokens they begin at)
        let (mut args, mut at) = (Vec::new(), Vec::new());
        if !self.sym(")") {
            loop {
                at.push(self.pos);
                args.push(self.operand()?);
                if !self.sym(",") {
                    break;
                }
            }
            self.need(")")?;
        }
        let (least, most, expects) = match f {
            Fun::Concat => (1, usize::MAX, "at least one argument"),
            Fun::Length => (1, 1, "exactly one argument"),
            Fun::Between => (3, 4, "between three and four arguments"),
            _ => (2, 2, "exactly two arguments"),
        };
        if args.len() < least || args.len() > most {
            let t = &self.toks[from];
            return Err(EsError::parsing(format!(
                "line {}:{}: error building [{lower}]: expects {expects}",
                t.line,
                t.col + 1
            )));
        }
        for (i, a) in args.iter().enumerate().filter(|_| *f != Fun::Concat) {
            let (want, kind) = match i {
                3 => (Ty::Bool, "boolean"),
                _ => (Ty::Str, "string"),
            };
            let ty = self.type_of(a);
            if ty != want && ty != Ty::Null {
                let which = ["first ", "second ", "third ", "fourth "][i];
                let end = self.toks[at.get(i + 1).copied().unwrap_or(self.pos) - 1].start;
                let shown: String = self.chars[self.toks[at[i]].start..end].iter().take(200).collect();
                return Err(self.wrong(
                    from,
                    format!(
                        "{}argument of [{}] must be [{kind}], found value [{}]",
                        if *f == Fun::Length { "" } else { which },
                        self.text(from),
                        shown.trim_end()
                    ),
                ));
            }
        }
        if matches!(f, Fun::StartsWith | Fun::EndsWith | Fun::StringContains) && args[1] == Ex::Lit(J::Null) {
            return Err(EsError::illegal("value cannot be null"));
        }
        if *f == Fun::Between && args[1..].contains(&Ex::Lit(J::Null)) {
            return Err(EsError::illegal("A string/char is required; received [null]"));
        }
        Ok(Ex::Call(*f, args, ci))
    }
    fn value(&mut self) -> EsResult<J> {
        let neg = self.sym("-");
        let at = self.pos;
        match self.bump() {
            Tok::Str(s) if !neg => Ok(J::String(s)),
            Tok::Num(n) => {
                let n = if neg { format!("-{n}") } else { n };
                // (a whole number out of the range of all types equals no value of theirs)
                let v = match (n.parse::<i64>(), n.parse::<u64>()) {
                    (Ok(v), _) => json!(v),
                    (_, Ok(v)) => json!(v),
                    _ => json!(n.parse::<f64>().ok().filter(|v| v.is_finite())),
                };
                match v {
                    J::Null => {
                        self.pos = at;
                        Err(self.fail("mismatched input"))
                    }
                    v => Ok(v),
                }
            }
            Tok::Word(w) if !neg && (w == "true" || w == "false") => Ok(J::Bool(w == "true")),
            Tok::Word(w) if !neg && w == "null" => Ok(J::Null),
            _ => {
                self.pos = at;
                Err(EsError::unsupported(
                    "EQL comparisons other than of a field and a literal",
                ))
            }
        }
    }
    /// `( value, ... )`
    fn list(&mut self) -> EsResult<Vec<J>> {
        self.need("(")?;
        let mut out = vec![self.value()?];
        while self.sym(",") {
            out.push(self.value()?);
        }
        self.need(")")?;
        Ok(out)
    }
    fn part(&mut self) -> EsResult<Part> {
        if self.sym("(") {
            let from = self.pos;
            // (a value in parentheses is one still)
            if !matches!(self.peek(), Tok::Sym("(")) && !self.word("not") {
                if let Ok(v) = self.operand() {
                    if self.sym(")") {
                        return Ok(Part::Value(v));
                    }
                }
                self.pos = from;
            }
            let c = self.or()?;
            self.need(")")?;
            return Ok(Part::Cond(c));
        }
        self.operand().map(Part::Value)
    }
    /// A value where a condition has to be.
    fn condition(&self, e: Ex, from: usize) -> EsResult<Cond> {
        match (self.type_of(&e), e) {
            (_, Ex::Lit(J::Null)) => Ok(Cond::Null),
            (_, Ex::Lit(J::Bool(b))) => Ok(Cond::Q(all_or_none(b))),
            (Ty::Bool, Ex::Field(f, _)) => Ok(Cond::Q(json!({"term": {f: {"value": true}}}))),
            (Ty::Bool, e) => Ok(holds(e)),
            (_, _) => Err(self.wrong(
                from,
                format!("Condition expression needs to be boolean, found [{}]", self.text(from)),
            )),
        }
    }
    fn predicate(&mut self) -> EsResult<Cond> {
        let from = self.pos;
        let left = self.part()?;
        let negated = self.word("not");
        if negated {
            self.bump();
        }
        if self.word("in") || self.word("like") || self.word("regex") {
            let Tok::Word(op) = self.bump() else { unreachable!() };
            if op != "in" || self.peek() == &Tok::Sym("~") {
                let ci = if self.sym("~") { "~" } else { "" };
                return Err(EsError::unsupported(format!("EQL [{op}{ci}]")));
            }
            let mut list = self.list()?;
            // (no value equals null)
            list.retain(|v| !v.is_null());
            let c = match left {
                Part::Value(_) if list.is_empty() => Cond::Null,
                Part::Value(Ex::Field(f, _)) => Cond::Q(json!({"terms": {f: list}})),
                Part::Value(e) => Cond::F(Ex::In(Box::new(e), list)),
                Part::Cond(_) => return Err(EsError::unsupported("EQL [in] of a condition")),
            };
            return Ok(if negated { c.not() } else { c });
        }
        if negated {
            return Err(self.fail("mismatched input"));
        }
        let op = match self.peek() {
            Tok::Sym(op @ ("==" | "!=" | "<" | "<=" | ">" | ">=" | ":")) => *op,
            _ => {
                return match left {
                    Part::Cond(c) => Ok(c),
                    Part::Value(e) => self.condition(e, from),
                }
            }
        };
        self.bump();
        if op == ":" {
            return self.like(left, from);
        }
        let to = self.pos;
        let right = self.operand()?;
        let (left, right, op) = match (left, right) {
            (Part::Value(l), Ex::Lit(r)) => (l, r, op),
            // (a literal goes to the right)
            (Part::Value(Ex::Lit(l)), r) => {
                let turned = match op {
                    "<" => ">",
                    "<=" => ">=",
                    ">" => "<",
                    ">=" => "<=",
                    op => op,
                };
                (r, l, turned)
            }
            // a condition is only compared with `true` and `false`
            (Part::Cond(c), Ex::Lit(J::Bool(b))) if matches!(op, "==" | "!=") => {
                return Ok(if b == (op == "==") { c } else { c.not() });
            }
            (Part::Cond(_), _) => return Err(EsError::unsupported("EQL comparisons of a condition")),
            _ => {
                let t = &self.toks[to];
                return Err(EsError::new(
                    400,
                    "invalid_argument_exception",
                    format!(
                        "Line {}:{}: Comparisons against fields are not (currently) supported; offender [{}] in [{op}]",
                        t.line,
                        t.col,
                        self.text(to)
                    ),
                ));
            }
        };
        self.compared(left, op, right)
    }
    fn compared(&self, left: Ex, op: &str, right: J) -> EsResult<Cond> {
        if op == "!=" {
            return Ok(self.compared(left, "==", right)?.not());
        }
        let whole = OPS.iter().find(|x| x.0 == op).map_or(Op::Eq, |x| x.1);
        Ok(match (left, right) {
            (Ex::Lit(l), r) => {
                let e = match r.is_null() && whole == Op::Eq {
                    true => Ex::IsNull(Box::new(Ex::Lit(l))),
                    false => Ex::Cmp(whole, Box::new(Ex::Lit(l)), Box::new(Ex::Lit(r))),
                };
                Cond::Q(all_or_none(*e.eval(&Vals::default()) == J::Bool(true)))
            }
            (Ex::Field(f, _), J::Null) if whole == Op::Eq => Cond::Q(json!({"exists": {"field": f}})).not(),
            (e, J::Null) if whole == Op::Eq => Cond::F(Ex::IsNull(Box::new(e))),
            (_, J::Null) => Cond::Q(all_or_none(false)),
            (Ex::Field(f, _), v) => {
                let key = match whole {
                    Op::Eq => return Ok(Cond::Q(json!({"term": {f: {"value": v}}}))),
                    Op::Lt => "lt",
                    Op::Le => "lte",
                    Op::Gt => "gt",
                    Op::Ge => "gte",
                };
                Cond::Q(json!({"range": {f: {key: v}}}))
            }
            // (of a function that is true or false)
            (e, J::Bool(b)) if whole == Op::Eq && self.type_of(&e) == Ty::Bool => match b {
                true => holds(e),
                false => holds(e).not(),
            },
            (e, v) => Cond::F(Ex::Cmp(whole, Box::new(e), Box::new(Ex::Lit(v)))),
        })
    }
    /// `value : pattern` or `value : (pattern, ...)`, the sign already read.
    fn like(&mut self, left: Part, from: usize) -> EsResult<Cond> {
        let shown = self.chars[self.toks[from].start..self.toks[self.pos - 1].start]
            .iter()
            .take(200);
        let shown = shown.collect::<String>();
        let ty = match &left {
            Part::Value(e) => self.type_of(e),
            Part::Cond(_) => Ty::Bool,
        };
        let (Part::Value(e), Ty::Str) = (left, ty) else {
            return Err(self.wrong(
                from,
                format!(
                    "first argument of [:] must be [string], found value [{}]; consider using [==] instead",
                    shown.trim_end()
                ),
            ));
        };
        let patterns = match self.peek() {
            Tok::Sym("(") => self.list()?,
            _ => vec![self.value()?],
        };
        let mut any = Vec::with_capacity(patterns.len());
        // (those of an expression stand together: it may be long)
        let mut likes = Vec::new();
        for p in patterns {
            let J::String(p) = p else {
                return Err(self.wrong(
                    from,
                    format!("second argument of [:] must be [string], found value [{p}]; consider using [==] instead"),
                ));
            };
            match &e {
                // (`\` is a character like any other here)
                Ex::Field(f, _) => {
                    let p = p.replace('\\', "\\\\");
                    any.push(Cond::Q(
                        json!({"wildcard": {f.clone(): {"value": p, "case_insensitive": true}}}),
                    ));
                }
                _ => likes.push(p.to_lowercase()),
            }
        }
        if !likes.is_empty() {
            return Ok(Cond::F(Ex::Like(Box::new(e), likes)));
        }
        Ok(match any.pop() {
            Some(one) if any.is_empty() => one,
            last => Cond::Or(any.into_iter().chain(last).collect()),
        })
    }

    /// `[<category>] where <condition>`: its query.
    fn event(&mut self, cat_field: &str) -> EsResult<J> {
        let at = self.pos;
        let any = matches!(self.peek(), Tok::Word(w) if w == "any");
        let category = match self.bump() {
            Tok::Word(w) => w,
            Tok::Str(s) => s,
            _ => {
                self.pos = at;
                return Err(self.fail("mismatched input"));
            }
        };
        if !self.word("where") {
            return Err(self.fail("missing 'where' at"));
        }
        self.bump();
        let from = self.pos;
        let cond = self.or()?;
        if matches!(cond, Cond::Null) && self.text(from) == "null" {
            return Err(self.wrong(from, "Condition expression needs to be boolean, found [NULL]".into()));
        }
        let mut filter = vec![cond.query()];
        if !any {
            // (a text is compared by its keyword, as in the conditions)
            let field = match self.fields.contains_key(cat_field).then(|| self.field(cat_field, at)) {
                Some(f) => match f? {
                    Ex::Field(f, _) => f.to_string(),
                    _ => cat_field.to_string(),
                },
                None => cat_field.to_string(),
            };
            filter.push(json!({"term": {field: {"value": category}}}));
        }
        Ok(json!({"bool": {"filter": filter}}))
    }

    /// `| head n | tail m ...` to the end of the query.
    fn pipes(&mut self) -> EsResult<Vec<Pipe>> {
        let mut out = Vec::new();
        while self.sym("|") {
            let Tok::Word(pipe) = self.peek().clone() else {
                return Err(self.fail("mismatched input"));
            };
            if pipe != "head" && pipe != "tail" {
                return Err(EsError::unsupported(format!("EQL pipe [{pipe}]")));
            }
            self.bump();
            let at = self.at();
            let n = self.value().ok();
            let Some(n) = n.as_ref().and_then(J::as_u64) else {
                let found = n.map_or(self.shown(), |n| n.to_string());
                return Err(EsError::parsing(format!(
                    "line {}:{}: Pipe [{pipe}] expects a positive integer but found [{found}]",
                    at.0, at.1
                )));
            };
            out.push(Pipe {
                tail: pipe == "tail",
                n: usize::try_from(n).unwrap_or(usize::MAX),
            });
        }
        if self.peek() != &Tok::End {
            return Err(self.fail("extraneous input"));
        }
        Ok(out)
    }
}

/// A condition that is a function. How a field begins, what it ends with and what it contains is a query of its terms,
/// which finds them without a look at every document.
fn holds(e: Ex) -> Cond {
    if let Ex::Call(f, args, ci) = &e {
        if let [Ex::Field(field, _), Ex::Lit(J::String(s))] = &args[..] {
            // (`*`, `?` and `\` are characters like any other)
            let mut escaped = String::with_capacity(s.len() + 2);
            for c in s.chars() {
                if matches!(c, '*' | '?' | '\\') {
                    escaped.push('\\');
                }
                escaped.push(c);
            }
            let (kind, text) = match f {
                Fun::StartsWith => ("prefix", s.clone()),
                Fun::EndsWith => ("wildcard", format!("*{escaped}")),
                Fun::StringContains => ("wildcard", format!("*{escaped}*")),
                _ => return Cond::F(e),
            };
            return Cond::Q(json!({kind: {field: {"value": text, "case_insensitive": ci}}}));
        }
    }
    Cond::F(e)
}

fn all_or_none(all: bool) -> J {
    match all {
        true => json!({"match_all": {}}),
        false => json!({"match_none": {}}),
    }
}

/// `head n` or `tail n`
#[derive(Clone, Copy)]
struct Pipe {
    tail: bool,
    n: usize,
}

impl Pipe {
    /// Applies the pipes, one after another, to what is in the order of time.
    fn apply<T>(pipes: &[Pipe], rows: &mut Vec<T>) {
        for p in pipes {
            match p.tail {
                true => drop(rows.drain(..rows.len().saturating_sub(p.n))),
                false => rows.truncate(p.n),
            }
        }
    }
    /// The `size` of a request goes before the pipes, from the end of the first of them; without any it takes the
    /// latest.
    fn with_size(mut pipes: Vec<Pipe>, size: usize) -> Vec<Pipe> {
        let tail = pipes.first().is_none_or(|p| p.tail);
        pipes.insert(0, Pipe { tail, n: size });
        pipes
    }
}

/// [`search`], whose functions may take some time over the events, but not any.
pub fn in_time(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    /// As long as the default `request_timeout` of `_sql`.
    const MOST: std::time::Duration = std::time::Duration::from_secs(90);
    let end = std::time::Instant::now() + MOST;
    // (its searches have the same end: a shard whose request has none looks at no clock)
    let done = crate::util::finished_by(end, || crate::search::until(end, || search(srv, target, body)));
    done.filter(|_| std::time::Instant::now() < end).unwrap_or_else(|| {
        let reason = format!("the functions of the query took longer than [{}s]", MOST.as_secs());
        Err(EsError::new(429, "timeout_exception", reason))
    })
}

/// The hits of a search.
fn hits(srv: &Server, target: &str, req: &J) -> EsResult<J> {
    let path = format!("/{}/_search", crate::util::url_encode(target));
    crate::join::whole(own(|| srv.dispatch("POST", &path, vec![], req))?)
}

/// A hit as an event is given.
fn event_of(h: &J) -> J {
    let src = crate::util::source_of(h);
    json!({"_index": h["_index"], "_id": h["_id"], "_source": src})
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
    const NAME: &str = "eql/search";
    let invalid = |why: &str| {
        let why = format!("Validation Failed: 1: {why};");
        EsError::new(400, "action_request_validation_exception", why)
    };
    let word = |key: &str, or: Option<&'static str>, what: &str| match obj.get(key) {
        None => or
            .map(String::from)
            .ok_or_else(|| invalid(&format!("{what} is null or empty"))),
        Some(J::String(s)) if s.is_empty() => Err(invalid(&format!("{what} is null or empty"))),
        Some(J::String(s)) => Ok(s.clone()),
        Some(v) => Err(crate::query::no_such_kind(NAME, key, v, "a text")),
    };
    let number = |key: &str, or: i32| match obj.get(key) {
        None | Some(J::Number(_) | J::String(_)) => {
            crate::query::int_option(NAME, body, key, or).map_err(|e| crate::query::bad_option(NAME, key, e))
        }
        Some(v) => Err(crate::query::no_such_kind(NAME, key, v, "numeric")),
    };
    let text = &word("query", None, "query")?;
    let ts = &word("timestamp_field", Some("@timestamp"), "@timestamp field")?;
    let cat_field = &word("event_category_field", Some("event.category"), "event category field")?;
    let size = number("size", 10)?;
    let size = usize::try_from(size).map_err(|_| invalid("size must be greater than or equal to 0"))?;
    if number("fetch_size", 1_000)? <= 1 {
        return Err(invalid("fetch size must be greater than 1"));
    }
    if let Some(f) = obj.get("filter").filter(|f| !f.is_object()) {
        return Err(crate::query::no_such_kind(NAME, "filter", f, "an object"));
    }

    let fields = fields_of(srv, target)?;
    if text.len() > crate::sql::MAX_QUERY_BYTES {
        return Err(EsError::parsing(format!(
            "EQL statement is too large: [{}] bytes, the limit is [{}]",
            text.len(),
            crate::sql::MAX_QUERY_BYTES
        )));
    }
    let mut p = Parser {
        toks: lex(text)?,
        chars: text.chars().collect(),
        pos: 0,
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
    let mut filter = vec![p.event(cat_field)?];
    let pipes = Pipe::with_size(p.pipes()?, size);
    filter.extend(obj.get("filter").cloned());
    // (the first two take from the same end)
    let tail = pipes[0].tail;
    let least = pipes.iter().take_while(|x| x.tail == tail).map(|x| x.n).min();
    let req = json!({
        "size": least,
        "query": {"bool": {"filter": filter}},
        "sort": [{ts: {"order": if tail { "desc" } else { "asc" }}}],
        "track_total_hits": false
    });
    let res = hits(srv, target, &req)?;
    let mut events: Vec<J> = res["hits"]["hits"]
        .as_array()
        .into_iter()
        .flatten()
        .map(event_of)
        .collect();
    if tail {
        events.reverse();
    }
    Pipe::apply(&pipes, &mut events);
    Ok(json!({
        "is_partial": false,
        "is_running": false,
        "took": started.elapsed().as_millis() as u64,
        "timed_out": false,
        "hits": {"total": {"value": events.len(), "relation": "eq"}, "events": events}
    }))
}

/// A field the events of a sequence have in common.
#[derive(Clone)]
struct Key {
    name: String,
    /// an event without it joins as null; without a required key an event takes no part
    optional: bool,
    /// whether an index has it
    known: bool,
}

/// `by f1, ?f2, ...`: the fields; they must be known unless optional.
fn keys(p: &mut Parser) -> EsResult<Vec<Key>> {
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
        let at = p.pos;
        match p.peek().clone() {
            Tok::Word(w) => {
                p.bump();
                let (name, known) = match p.fields.get(&w) {
                    Some(_) => match p.field(&w, at)? {
                        Ex::Field(f, _) => (f, true),
                        _ => (w, true),
                    },
                    None if optional => (w, false),
                    None => return Err(p.wrong(at, format!("Unknown column [{w}]"))),
                };
                out.push(Key { name, optional, known });
            }
            _ => return Err(p.fail("mismatched input")),
        }
        if p.peek() != &Tok::Sym(",") {
            return Ok(out);
        }
        p.bump();
    }
}

/// `[ <category> where <condition> ]`: its query.
fn stage(p: &mut Parser, cat_field: &str) -> EsResult<J> {
    p.need("[")?;
    let q = p.event(cat_field)?;
    p.need("]")?;
    Ok(q)
}

/// The most events of one stage a sequence query reads.
const MAX_STAGE_EVENTS: usize = 10_000;

/// An event of a sequence.
struct Event {
    time: i64,
    /// its place in the answer of its first stage
    place: u64,
    /// the values of the keys
    fields: J,
    /// the event as it is given
    shown: J,
}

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
        if *p.peek() != Tok::Sym("=") {
            return Err(p.fail("mismatched input"));
        }
        p.bump();
        let n: i64 = match p.peek().clone() {
            Tok::Num(n) => {
                p.bump();
                n.parse().map_err(|_| p.fail("mismatched input"))?
            }
            _ => return Err(p.fail("mismatched input")),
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
    type Stage = (J, Vec<Key>);
    let mut stages: Vec<Stage> = Vec::new();
    let mut until: Option<Stage> = None;
    while p.peek() == &Tok::Sym("[") || p.word("until") {
        let is_until = p.word("until");
        if is_until {
            p.bump();
        }
        // (before the keys of all are copied once more)
        if !is_until && stages.len() == MAX_STAGES {
            return Err(EsError::parsing(format!(
                "a sequence of more than [{MAX_STAGES}] events"
            )));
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
    if stages.len() < 2 {
        return Err(p.fail("mismatched input"));
    }
    // (Elasticsearch fails there: "Expected timestamp as a Timestamp but got class java.lang.Long")
    if p.fields.get(ts).is_some_and(|f| !f.date) {
        return Err(EsError::illegal(format!(
            "a sequence of events needs a timestamp that is a date, [{ts}] is not"
        )));
    }
    let width = stages[0].1.len();
    if stages.iter().chain(until.iter()).any(|s| s.1.len() != width) {
        return Err(EsError::unsupported(
            "EQL sequences whose stages have different numbers of join keys",
        ));
    }
    let pipes = Pipe::with_size(p.pipes()?, size);
    // the events of every stage, in time order (then index order)
    let mut events: indexmap::IndexMap<(String, String), Event> = Default::default();
    let mut matches: Vec<std::collections::HashSet<(String, String)>> = Vec::new();
    let all: Vec<&Stage> = stages.iter().chain(until.iter()).collect();
    // (the values of the keys as the index has them; those of an event are read with its first stage)
    let mut read: Vec<J> = Vec::new();
    for k in all.iter().flat_map(|s| &s.1).filter(|k| k.known) {
        let f = match p.fields.get(&k.name).is_some_and(|f| f.date) {
            true => json!({"field": k.name, "format": "strict_date_optional_time"}),
            false => json!({"field": k.name}),
        };
        if !read.contains(&f) {
            read.push(f);
        }
    }
    for (q, _) in &all {
        crate::memgov::check_search("<eql>")?;
        // (an event without a time is before and after none)
        let mut filter = vec![q.clone(), json!({"exists": {"field": ts}})];
        filter.extend(obj.get("filter").cloned());
        let _window = crate::join::wide();
        let req = json!({
            "size": MAX_STAGE_EVENTS,
            "query": {"bool": {"filter": filter}},
            // (the second: the same order of events of one time in every stage)
            "sort": [{ts: {"order": "asc", "format": "epoch_millis"}}, "_shard_doc"],
            "fields": read,
            "track_total_hits": MAX_STAGE_EVENTS + 1
        });
        let mut res = hits(srv, target, &req)?;
        if res["hits"]["total"]["value"].as_u64().unwrap_or(0) > MAX_STAGE_EVENTS as u64 {
            return Err(EsError::unsupported(format!(
                "EQL sequences with more than {MAX_STAGE_EVENTS} events in a stage"
            )));
        }
        let J::Array(found) = res["hits"]["hits"].take() else {
            continue;
        };
        let mut set = std::collections::HashSet::new();
        for mut h in found {
            let key = (
                h["_index"].as_str().unwrap_or_default().to_string(),
                h["_id"].as_str().unwrap_or_default().to_string(),
            );
            set.insert(key.clone());
            events.entry(key).or_insert_with(|| {
                let shown = event_of(&h);
                let place = h["sort"][1].as_u64().unwrap_or(0);
                Event {
                    time: match &h["sort"][0] {
                        J::String(ms) => ms.parse().unwrap_or(i64::MIN),
                        v => v.as_i64().unwrap_or(i64::MIN),
                    },
                    place,
                    fields: h["fields"].take(),
                    shown,
                }
            });
        }
        matches.push(set);
    }
    let mut order: Vec<((String, String), Event)> = events.into_iter().collect();
    order.sort_by(|(a, x), (b, y)| (x.time, &a.0, x.place).cmp(&(y.time, &b.0, y.place)));
    let n = stages.len();
    // (None: a required key is missing, the event takes no part)
    let key_of = |e: &Event, keys: &[Key]| -> Option<Vec<J>> {
        keys.iter()
            .map(|k| match e.fields[&k.name].get(0) {
                Some(v) => Some(v.clone()),
                None => k.optional.then_some(J::Null),
            })
            .collect()
    };
    // pending[stage][join key] = the events so far (indices into `order`)
    let mut pending: Vec<std::collections::HashMap<String, Vec<usize>>> = vec![Default::default(); n];
    let mut done: Vec<(Vec<J>, Vec<usize>)> = Vec::new();
    for (i, (id, ev)) in order.iter().enumerate() {
        crate::util::in_time();
        crate::memgov::check_search("<eql>")?;
        for s in (0..n).rev() {
            if !matches[s].contains(id) {
                continue;
            }
            let Some(kv) = key_of(ev, &stages[s].1) else {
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
                if ev.time.saturating_sub(order[seq[0]].1.time) > span {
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
        // (an event that ends the sequences may complete one)
        if let Some((_, keys)) = until.as_ref().filter(|_| matches[n].contains(id)) {
            if let Some(kv) = key_of(ev, keys) {
                let k = serde_json::to_string(&kv).unwrap_or_default();
                pending.iter_mut().for_each(|st| drop(st.remove(&k)));
            }
        }
    }
    Pipe::apply(&pipes, &mut done);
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
                J::Array(seq.iter().map(|&i| order[i].1.shown.clone()).collect()),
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
