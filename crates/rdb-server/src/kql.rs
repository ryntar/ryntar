//! `kql`, the query language of Kibana: as a query of a search and as a function of ES|QL.
//!
//! The text is parsed when the request is. What a name in it stands for is known on the shard, as with `query_string`,
//! whose way through a search this takes ([`crate::querystring::Node::Kql`]): there the tree becomes ordinary queries.
//!
//! `field: words`, `field: "a phrase"`, `field: *`, `field > value`, `field: (a or b)`, values without a field,
//! `path: { a query about each nested object }`, `*` in names and values, `and`, `or`, `not`. `and` and `or` bind
//! alike: from right to left between conditions, from left to right among the values of a field.
use crate::error::{EsError, EsResult};
use crate::mapping::{FType, FieldDef, Mapping};
use crate::query::limits;
use crate::query::Q;
use crate::querystring;
use rdb_common::sync::Arc;
use serde_json::{json, Value as J};

/// How deep parentheses, `not` and nested queries may stand in each other.
const MAX_DEPTH: usize = 128;

#[derive(Clone, Debug, PartialEq)]
pub struct Kql {
    text: String,
    tree: Tree,
    /// matches what stands in keywords in any case
    any_case: bool,
    time_zone: Option<String>,
    default_field: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
enum Tree {
    All,
    /// `true`: all of them
    Join(bool, Vec<Tree>),
    Not(Box<Tree>),
    Exists(Name),
    Range(Name, &'static str, String),
    Is(Option<Name>, Value),
    /// the name, and where in the text it is
    Nested(String, usize, Box<Tree>),
}

/// The name of a field, or a pattern of names.
#[derive(Clone, Debug, PartialEq)]
struct Name {
    text: String,
    pattern: bool,
}

#[derive(Clone, Debug, PartialEq, Default)]
struct Value {
    text: String,
    quoted: bool,
    /// the places of the `*` in the text that stand for anything
    stars: Vec<usize>,
}

// ---------------------------------------------------------------- text

#[derive(Clone, Copy, Debug, PartialEq)]
enum Word {
    And,
    Or,
    Not,
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Word(Word, String),
    Plain(Value),
    Quoted(String),
    Compared(&'static str),
    Sign(char),
}

fn blank(c: char) -> bool {
    matches!(c, ' ' | '\n' | '\r' | '\t' | '\u{3000}')
}

/// The words and signs of a text, and where each begins.
fn tokens(s: &str) -> Parsed<Vec<(Tok, usize)>> {
    let mut out = Vec::new();
    let mut it = s.char_indices().peekable();
    // the character that `\` and what follows it stand for; none: they stand for themselves
    let escaped = |at: usize| -> Option<(Result<Option<char>, Bad>, usize)> {
        let rest = &s[at + 1..];
        let c = rest.chars().next()?;
        let one = 1 + c.len_utf8();
        Some(match c {
            't' => (Ok(Some('\t')), one),
            'r' => (Ok(Some('\r')), one),
            'n' => (Ok(Some('\n')), one),
            'u' => {
                let hex = rest.get(1..5).filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit()))?;
                let n = u32::from_str_radix(hex, 16).ok()?;
                (char::from_u32(n).map(Some).ok_or(Bad::Half(at + 2, n)), 6)
            }
            '\\' | '(' | ')' | ':' | '<' | '>' | '"' | '*' | '{' | '}' => (Ok(Some(c)), one),
            c if blank(c) => (Ok(None), one),
            _ => return None,
        })
    };
    let word = |at: usize| {
        let rest = &s[at..];
        [("and", Word::And), ("or", Word::Or), ("not", Word::Not)]
            .into_iter()
            .find(|(w, _)| rest.get(..w.len()).is_some_and(|r| r.eq_ignore_ascii_case(w)))
    };
    while let Some(&(at, c)) = it.peek() {
        crate::util::paced(1);
        if blank(c) {
            it.next();
            continue;
        }
        let two = s.as_bytes().get(at + 1) == Some(&b'=');
        let sign = match c {
            '<' if two => Some((Tok::Compared("lte"), 2)),
            '>' if two => Some((Tok::Compared("gte"), 2)),
            '<' => Some((Tok::Compared("lt"), 1)),
            '>' => Some((Tok::Compared("gt"), 1)),
            '(' | ')' | ':' | '{' | '}' => Some((Tok::Sign(c), 1)),
            _ => None,
        };
        if let Some((t, n)) = sign {
            (0..n).for_each(|_| {
                it.next();
            });
            out.push((t, at));
            continue;
        }
        let mut end = at;
        let mut v = Value::default();
        if c == '"' {
            it.next();
            loop {
                let (i, c) = it.next().ok_or(Bad::At(s.len()))?;
                match c {
                    '"' => break,
                    '\\' => {
                        // (in quotes anything may follow, and stands for itself with the sign before it)
                        let (c, n) = match escaped(i) {
                            Some((Err(e), _)) => return Err(e),
                            Some((Ok(Some(c)), n)) if c != '*' => (Some(c), n),
                            _ => (None, 1 + s[i + 1..].chars().next().ok_or(Bad::At(s.len()))?.len_utf8()),
                        };
                        match c {
                            Some(c) => v.text.push(c),
                            None => v.text.push_str(&s[i..i + n]),
                        }
                        end = i + n;
                        while it.peek().is_some_and(|x| x.0 < end) {
                            it.next();
                        }
                    }
                    c => v.text.push(c),
                }
            }
            out.push((Tok::Quoted(v.text), at));
            continue;
        }
        while let Some(&(i, c)) = it.peek() {
            let n = match c {
                '\\' => match word(i + 1) {
                    Some((w, _)) => {
                        v.text.push_str(&s[i + 1..i + 1 + w.len()]);
                        1 + w.len()
                    }
                    None => {
                        let (c, n) = escaped(i).ok_or(Bad::At(i))?;
                        match c? {
                            Some(c) => v.text.push(c),
                            None => v.text.push_str(&s[i..i + n]),
                        }
                        n
                    }
                },
                '*' => {
                    v.stars.push(v.text.len());
                    v.text.push('*');
                    1
                }
                c if blank(c) || matches!(c, '(' | ')' | ':' | '<' | '>' | '"' | '{' | '}') => break,
                c => {
                    v.text.push(c);
                    c.len_utf8()
                }
            };
            end = i + n;
            while it.peek().is_some_and(|x| x.0 < end) {
                it.next();
            }
        }
        let t = match word(at) {
            Some((w, k)) if w.len() == end - at => Tok::Word(k, s[at..end].to_string()),
            _ => Tok::Plain(v),
        };
        out.push((t, at));
    }
    Ok(out)
}

// ---------------------------------------------------------------- syntax

struct Parser<'a> {
    toks: &'a [(Tok, usize)],
    at: usize,
    depth: usize,
    /// the end of the text
    end: usize,
}

/// Where a text is no KQL, or it stands too deep.
enum Bad {
    At(usize),
    /// half of a character, by its number
    Half(usize, u32),
    Deep,
}

type Parsed<T> = Result<T, Bad>;

/// A tree and how many levels it has: whoever goes over it does so by recursion. What stands in parentheses and what
/// `and` and `or` make of a list add up, so that a bound of either alone is none.
struct High(Tree, usize);

impl High {
    fn leaf(t: Tree) -> Parsed<High> {
        Ok(High(t, 0))
    }
    /// `t` over trees of which the highest has `below` levels.
    fn over(t: Tree, below: usize) -> Parsed<High> {
        match below < MAX_DEPTH {
            true => Ok(High(t, below + 1)),
            false => Err(Bad::Deep),
        }
    }
    fn join(and: bool, all: Vec<High>) -> Parsed<High> {
        let below = all.iter().map(|t| t.1).max().unwrap_or(0);
        High::over(Tree::Join(and, all.into_iter().map(|t| t.0).collect()), below)
    }
}

impl Parser<'_> {
    fn peek(&self, n: usize) -> Option<&Tok> {
        self.toks.get(self.at + n).map(|t| &t.0)
    }
    fn bad<T>(&self) -> Parsed<T> {
        Err(Bad::At(self.toks.get(self.at).map_or(self.end, |t| t.1)))
    }
    fn sign(&mut self, c: char) -> bool {
        let is = self.peek(0) == Some(&Tok::Sign(c));
        self.at += is as usize;
        is
    }
    fn closes(&self, n: usize) -> bool {
        matches!(self.peek(n), None | Some(Tok::Sign(')' | '}')))
    }
    fn joins(&self, n: usize) -> Option<bool> {
        match self.peek(n)? {
            Tok::Word(Word::And, _) => Some(true),
            Tok::Word(Word::Or, _) => Some(false),
            _ => None,
        }
    }
    fn deeper<T>(&mut self, f: impl FnOnce(&mut Self) -> Parsed<T>) -> Parsed<T> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Bad::Deep);
        }
        let r = f(self);
        self.depth -= 1;
        r
    }

    /// Conditions with `and` and `or` between them. `nested`: about a nested object, where each names its field.
    fn query(&mut self, nested: bool) -> Parsed<High> {
        let mut all = vec![self.simple(nested)?];
        let mut ops = Vec::new();
        while let Some(and) = self.joins(0) {
            crate::util::paced(1);
            self.at += 1;
            ops.push(and);
            all.push(self.simple(nested)?);
        }
        // from right to left, as few levels as there can be
        let mut right = all.pop().map_or_else(|| self.bad(), Ok)?;
        while let (Some(and), Some(_)) = (ops.pop(), all.last()) {
            let mut list = vec![right];
            list.extend(all.pop());
            while ops.last() == Some(&and) {
                ops.pop();
                list.extend(all.pop());
            }
            list.reverse();
            right = High::join(and, list)?;
        }
        Ok(right)
    }

    fn simple(&mut self, nested: bool) -> Parsed<High> {
        if let (Some(Tok::Word(Word::Not, _)), false) = (self.peek(0), self.closes(1)) {
            self.at += 1;
            let High(q, below) = self.deeper(|p| p.simple(nested))?;
            return High::over(Tree::Not(Box::new(q)), below);
        }
        if self.sign('(') {
            let q = self.deeper(|p| p.query(nested))?;
            return match self.sign(')') {
                true => Ok(q),
                false => self.bad(),
            };
        }
        let name = match self.peek(0) {
            Some(Tok::Plain(v)) => Some(Name {
                text: v.text.clone(),
                pattern: !v.stars.is_empty(),
            }),
            Some(Tok::Quoted(s)) => Some(Name {
                text: s.clone(),
                pattern: false,
            }),
            _ => None,
        };
        let every = |n: &Name| n.pattern && n.text.bytes().all(|b| b == b'*');
        let place = self.toks.get(self.at).map_or(self.end, |t| t.1);
        match (name, self.peek(1)) {
            (Some(name), Some(Tok::Compared(op))) => {
                let op = *op;
                self.at += 2;
                let v = match self.peek(0) {
                    Some(Tok::Quoted(s)) => {
                        let s = s.clone();
                        self.at += 1;
                        s
                    }
                    Some(Tok::Plain(_)) => self.words(None).text,
                    _ => return self.bad(),
                };
                High::leaf(Tree::Range(name, op, v))
            }
            (Some(name), Some(Tok::Sign(':'))) => {
                self.at += 2;
                if self.sign('{') {
                    if name.pattern {
                        return self.bad();
                    }
                    let High(q, below) = self.deeper(|p| p.query(true))?;
                    return match self.sign('}') {
                        true => High::over(Tree::Nested(name.text, place, Box::new(q)), below),
                        false => self.bad(),
                    };
                }
                match self.value(Some(&name))? {
                    High(Tree::Exists(_), _) if every(&name) => High::leaf(Tree::All),
                    q => Ok(q),
                }
            }
            (name, _) => match name.is_some_and(|n| every(&n)) && !matches!(self.peek(1), Some(Tok::Plain(_))) {
                true => {
                    self.at += 1;
                    High::leaf(Tree::All)
                }
                false if nested => self.bad(),
                false => self.value(None),
            },
        }
    }

    /// The words from here on, after `first`.
    fn words(&mut self, first: Option<String>) -> Value {
        let mut out = Value {
            text: first.unwrap_or_default(),
            ..Value::default()
        };
        while let Some((Tok::Plain(v), _)) = self.toks.get(self.at) {
            crate::util::paced(1);
            if !out.text.is_empty() {
                out.text.push(' ');
            }
            let base = out.text.len();
            out.stars.extend(v.stars.iter().map(|s| base + s));
            out.text.push_str(&v.text);
            self.at += 1;
        }
        out
    }

    /// What a field is asked for, or all of them are.
    fn value(&mut self, name: Option<&Name>) -> Parsed<High> {
        let is = |v: Value| match name {
            Some(n) if !v.quoted && !v.stars.is_empty() && v.stars.len() == v.text.len() => Tree::Exists(n.clone()),
            n => Tree::Is(n.cloned(), v),
        };
        let word = |t: Option<&Tok>| match t {
            Some(Tok::Word(_, s)) => s.clone(),
            _ => String::new(),
        };
        match self.peek(0) {
            Some(Tok::Quoted(s)) => {
                let text = s.clone();
                self.at += 1;
                High::leaf(is(Value {
                    text,
                    quoted: true,
                    stars: vec![],
                }))
            }
            Some(Tok::Word(Word::Not, _)) if !self.closes(1) => {
                self.at += 1;
                let High(q, below) = self.deeper(|p| p.value(name))?;
                High::over(Tree::Not(Box::new(q)), below)
            }
            Some(Tok::Word(w, s)) => {
                // (a word of the language where it can join nothing is a word like others)
                let (w, mut text) = (*w, s.clone());
                self.at += 1;
                if w != Word::Not {
                    if let Some(Tok::Plain(_)) = self.peek(0) {
                        let v = self.words(Some(text));
                        return High::leaf(is(self.trailing(v)));
                    }
                    if matches!(self.peek(0), Some(Tok::Word(..))) && self.closes(1) {
                        text = format!("{text} {}", word(self.peek(0)));
                        self.at += 1;
                    }
                }
                High::leaf(is(Value {
                    text,
                    ..Value::default()
                }))
            }
            Some(Tok::Plain(_)) => {
                let v = self.words(None);
                High::leaf(is(self.trailing(v)))
            }
            Some(Tok::Sign('(')) if name.is_some() => {
                self.at += 1;
                let q = self.deeper(|p| p.values(name))?;
                match self.sign(')') {
                    true => Ok(q),
                    false => self.bad(),
                }
            }
            _ => self.bad(),
        }
    }

    /// `and`, `or` or `not` after words, where it can join nothing.
    fn trailing(&mut self, mut v: Value) -> Value {
        let last = match self.peek(0) {
            Some(Tok::Word(Word::Not, _)) => self.closes(1) || self.joins(1).is_some(),
            Some(Tok::Word(..)) => self.closes(1) || self.joins(1).is_some() && !self.closes(2),
            _ => false,
        };
        if let (true, Some(Tok::Word(_, s))) = (last, self.peek(0)) {
            v.text = format!("{} {s}", v.text);
            self.at += 1;
        }
        v
    }

    /// The values in the parentheses of a field.
    fn values(&mut self, name: Option<&Name>) -> Parsed<High> {
        let mut left = self.value(name)?;
        let mut last = None;
        while let Some(and) = self.joins(0) {
            crate::util::paced(1);
            self.at += 1;
            let right = self.value(name)?;
            left = match left {
                High(Tree::Join(_, mut list), levels) if last == Some(and) => {
                    let below = right.1.max(levels - 1);
                    list.push(right.0);
                    High::over(Tree::Join(and, list), below)?
                }
                left => High::join(and, vec![left, right])?,
            };
            last = Some(and);
        }
        Ok(left)
    }
}

fn too_deep() -> EsError {
    EsError::illegal(format!(
        "The nested depth of the query exceeds the maximum nested depth for bool queries set in [indices.query.bool.max_nested_depth] which is [{}]",
        limits::MAX_NESTED_DEPTH
    ))
}

/// The error of what is at a place of the text.
fn failed(text: &str, at: usize, why: String) -> EsError {
    let line = text[..at].matches('\n').count() + 1;
    let column = text[..at].chars().rev().take_while(|c| *c != '\n').count() + 1;
    let mut e = EsError::new(
        400,
        "query_shard_exception",
        format!("Failed to parse KQL query [{text}]"),
    );
    let cause = json!({"type": "kql_parsing_exception", "reason": format!("line {line}:{column}: {why}")});
    e.extra.push(("caused_by".into(), cause));
    e
}

fn tree_of(text: &str) -> EsResult<Tree> {
    crate::memgov::made(32 * text.len(), "kql");
    let bad = |e: Bad| match e {
        Bad::At(at) => {
            let near = text[at..].chars().next().map_or("<EOF>".to_string(), |c| c.to_string());
            failed(text, at, format!("mismatched input '{near}'"))
        }
        Bad::Half(at, n) => {
            let why = format!("Invalid unicode character code, [{n:04x}] is a surrogate code");
            failed(text, at, why)
        }
        Bad::Deep => too_deep(),
    };
    let toks = tokens(text).map_err(bad)?;
    if toks.is_empty() {
        return Ok(Tree::All);
    }
    let mut p = Parser {
        toks: &toks,
        at: 0,
        depth: 0,
        end: text.len(),
    };
    let all = p.query(false).and_then(|q| match p.at == toks.len() {
        true => Ok(q.0),
        false => p.bad(),
    });
    all.map_err(bad)
}

/// Parses the body of a `kql` query.
pub fn parse(p: &J) -> EsResult<Q> {
    let of = p
        .as_object()
        .ok_or_else(|| EsError::parsing("[kql] query malformed, no start_object after query name"))?;
    let known = [
        "query",
        "case_insensitive",
        "time_zone",
        "default_field",
        "boost",
        "_name",
    ];
    if let Some(k) = of.keys().find(|k| !known.contains(&k.as_str())) {
        return Err(EsError::parsing(format!("[kql] unknown field [{k}]")).at_value(k));
    }
    let word = |key: &str| match of.get(key) {
        None => Ok(None),
        Some(J::String(s)) => Ok(Some(s.clone())),
        Some(v) => Err(EsError::parsing(format!(
            "[kql] {key} doesn't support values of type: {}",
            crate::query::token_name(v)
        ))
        .at_value(key)),
    };
    let text = word("query")?.ok_or_else(|| EsError::parsing("Required [query]"))?;
    let time_zone = word("time_zone")?;
    if let Some(z) = &time_zone {
        crate::datemath::DateOpts::new(None, Some(z))
            .map_err(|_| EsError::new(400, "zone_rules_exception", format!("Unknown time-zone ID: {z}")))?;
    }
    let boost = crate::query::boost_of("kql", p)?;
    let q = Kql {
        tree: tree_of(&text)?,
        text,
        any_case: crate::query::bool_option("kql", p, "case_insensitive")?.unwrap_or(false),
        time_zone,
        default_field: word("default_field")?,
    };
    querystring::of_kql(q, boost)
}

// ---------------------------------------------------------------- expansion

impl Kql {
    pub(crate) fn bytes(&self) -> usize {
        self.text.len()
    }

    /// The ordinary queries it stands for in an index.
    pub(crate) fn expand(&self, mapping: &Mapping) -> EsResult<Q> {
        let made = std::cell::Cell::new(0);
        let x = Expander {
            of: self,
            mapping,
            made,
        };
        crate::query::parse_inner(&x.tree(&self.tree, None)?)
    }
}

struct Expander<'a> {
    of: &'a Kql,
    mapping: &'a Mapping,
    /// clauses made so far
    made: std::cell::Cell<usize>,
}

impl<'a> Expander<'a> {
    fn count(&self, n: usize) -> EsResult<()> {
        self.made.set(self.made.get() + n);
        if self.made.get() > limits::MAX_CLAUSE_COUNT {
            return Err(limits::too_many_clauses());
        }
        crate::util::paced(1);
        crate::memgov::made(n * (256 + self.of.text.len().min(4096)), "kql");
        crate::memgov::check_search("kql")
    }

    /// `within`: the nested objects it is about.
    fn tree(&self, t: &Tree, within: Option<&str>) -> EsResult<J> {
        Ok(match t {
            Tree::All => json!({"match_all": {}}),
            Tree::Not(q) => json!({"bool": {"must_not": [self.tree(q, within)?]}}),
            Tree::Join(and, all) => {
                let each: Vec<J> = all.iter().map(|q| self.tree(q, within)).collect::<EsResult<_>>()?;
                match and {
                    true => json!({"bool": {"must": each}}),
                    false => any(each),
                }
            }
            Tree::Nested(name, at, q) => {
                let path = full(name, within);
                if !self.mapping.nested.contains_key(&path) {
                    let why = format!("[{name}] is not a valid nested field name.");
                    return Err(failed(&self.of.text, *at, why));
                }
                nested(&path, self.tree(q, Some(&path))?)
            }
            Tree::Exists(name) => self.each(name, within, false, |f| {
                // (nothing tells which documents have a text without an index)
                let none = |d: &FieldDef| d.ty.is_text() && crate::ip::disabled(d, "index");
                Ok(match f.def.is_some_and(none) {
                    true => json!({"match_none": {}}),
                    false => json!({"exists": {"field": &f.name}}),
                })
            })?,
            Tree::Range(name, op, v) => self.each(name, within, true, |f| {
                if let (None, false) = (f.def, f.keys) {
                    return Err(crate::query::no_ranges(&f.name, &f.name));
                }
                let mut range = json!({*op: v});
                if let (true, Some(z)) = (f.date(), &self.of.time_zone) {
                    range["time_zone"] = json!(z);
                }
                Ok(json!({"range": {&f.name: range}}))
            })?,
            Tree::Is(Some(name), v) => self.each(name, within, true, |f| {
                if f.name == "_id" && !v.stars.is_empty() {
                    return Err(crate::query::no_id_prefix());
                }
                Ok(self.is(f, v, false))
            })?,
            Tree::Is(None, v) => self.anywhere(v)?,
        })
    }

    /// The query of every field a name stands for: adds up what they give.
    fn each(
        &self,
        name: &Name,
        within: Option<&str>,
        by_value: bool,
        f: impl Fn(&Field<'a>) -> EsResult<J>,
    ) -> EsResult<J> {
        let path = full(&name.text, within);
        let fields = match name.pattern {
            true => self.fields(&path, by_value),
            false => self.field(&path).into_iter().collect(),
        };
        self.count(fields.len().max(1))?;
        let one = |x: &Field<'a>| {
            let q = f(x)?;
            // (a field of nested objects is asked in them)
            Ok(match x.def.and_then(|d| d.nested.as_deref()) {
                Some(p) if Some(p) != within => nested(p, q),
                _ => q,
            })
        };
        let mut each: Vec<J> = fields.iter().map(one).collect::<EsResult<_>>()?;
        Ok(match each.len() {
            0 => json!({"match_none": {}}),
            1 => each.swap_remove(0),
            _ => any(each),
        })
    }

    fn field(&self, name: &str) -> Option<Field<'a>> {
        let known = self.mapping.get(name).map(|def| Field {
            // (a key of a `flattened` field has the definition of that)
            keys: def.type_name() == "flattened" || self.is_key(name),
            name: match self.is_key(name) {
                true => name.to_string(),
                false => def.path.clone(),
            },
            def: Some(def),
        });
        known.or_else(|| {
            // (the documents have these without a mapping; the keys of a `flattened` field are known to it alone)
            let keys = self.is_key(name);
            (keys || matches!(name, "_id" | "_index")).then(|| Field {
                name: name.to_string(),
                def: None,
                keys,
            })
        })
    }

    fn is_key(&self, name: &str) -> bool {
        if self.mapping.flattened.is_empty() {
            return false;
        }
        name.match_indices('.').any(|(i, _)| {
            crate::util::paced(1 + i / 64);
            let of = self.mapping.get(&name[..i]);
            of.is_some_and(|d| d.type_name() == "flattened")
        })
    }

    fn fields(&self, pattern: &str, by_value: bool) -> Vec<Field<'a>> {
        let all = self.mapping.matching(pattern).into_iter();
        all.filter(|d| !by_value || querystring::searchable(d) || d.type_name() == "flattened")
            .map(|def| Field {
                name: def.path.clone(),
                def: Some(def),
                keys: def.type_name() == "flattened",
            })
            .collect()
    }

    /// A field that is asked for a value. `lenient`: what it cannot hold it has not.
    fn is(&self, f: &Field<'_>, v: &Value, lenient: bool) -> J {
        let keyword = !f.keys && f.def.is_some_and(|d| d.type_name() == "keyword");
        let field = &f.name;
        // (the text once here, and once where this is read)
        crate::memgov::made(2 * (v.text.len() + field.len()), "kql");
        if !v.stars.is_empty() {
            if keyword || f.keys || field == "_index" {
                let pattern = pattern_of(v);
                return json!({"wildcard": {field: {"value": pattern, "case_insensitive": keyword && self.of.any_case}}});
            }
            // (one that takes letters of both cases is refused for a field of numbers, as in Elasticsearch)
            let lenient = lenient && !self.of.any_case;
            return json!({"query_string": {"query": escaped(v), "fields": [field], "lenient": lenient}});
        }
        if keyword && self.of.any_case {
            return json!({"term": {field: {"value": v.text, "case_insensitive": true}}});
        }
        if field == "_index" {
            return json!({"term": {field: v.text}});
        }
        if f.date() && !lenient {
            let mut range = json!({"gte": v.text, "lte": v.text});
            if let Some(z) = &self.of.time_zone {
                range["time_zone"] = json!(z);
            }
            return json!({"range": {field: range}});
        }
        match v.quoted {
            true => json!({"match_phrase": {field: v.text}}),
            false => json!({"match": {field: {"query": v.text, "lenient": true}}}),
        }
    }

    /// A value that may stand in any of the default fields.
    fn anywhere(&self, v: &Value) -> EsResult<J> {
        self.count(1)?;
        let of = self.of.default_field.as_deref().filter(|f| *f != "*");
        let of = of.filter(|f| !self.mapping.matching(f).is_empty());
        if self.of.any_case && !v.quoted {
            let name = Name {
                text: of.unwrap_or("*").to_string(),
                pattern: of.is_none_or(|f| f.contains('*')),
            };
            return self.each(&name, None, true, |f| Ok(self.is(f, v, true)));
        }
        if !v.stars.is_empty() {
            let mut q = json!({"query": escaped(v)});
            if let Some(f) = of {
                q["fields"] = json!([f]);
            }
            return Ok(json!({"query_string": q}));
        }
        let mut q = json!({"query": v.text, "lenient": true});
        if v.quoted {
            q["type"] = json!("phrase");
        }
        if let Some(f) = of {
            q["fields"] = json!([f]);
        }
        Ok(json!({"multi_match": q}))
    }
}

/// A field of the index that a name stands for.
struct Field<'a> {
    name: String,
    /// none: one that every document has, or a key of a `flattened` field
    def: Option<&'a FieldDef>,
    /// whether its values are those of a `flattened` field
    keys: bool,
}

impl Field<'_> {
    fn date(&self) -> bool {
        self.def.is_some_and(|d| matches!(d.ty, FType::Date { .. }))
    }
}

fn any(each: Vec<J>) -> J {
    json!({"bool": {"should": each, "minimum_should_match": 1}})
}

fn nested(path: &str, q: J) -> J {
    json!({"nested": {"path": path, "query": q, "score_mode": "none"}})
}

fn full(name: &str, within: Option<&str>) -> String {
    match within {
        Some(p) => format!("{p}.{name}"),
        None => name.to_string(),
    }
}

/// The value as a pattern of `wildcard`.
fn pattern_of(v: &Value) -> String {
    let mut out = String::with_capacity(v.text.len() + 8);
    for (i, c) in v.text.char_indices() {
        if matches!(c, '\\' | '?') || c == '*' && v.stars.binary_search(&i).is_err() {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// The value as a `query_string`, where only `*` means something.
fn escaped(v: &Value) -> String {
    let mut out = String::with_capacity(v.text.len() + 8);
    let mut from = 0;
    for &i in &v.stars {
        out.push_str(&querystring::escape(&v.text[from..i]));
        out.push('*');
        from = i + 1;
    }
    out.push_str(&querystring::escape(&v.text[from..]));
    out
}

/// A `kql` query with its tree, for [`querystring::expand`].
pub(crate) type Shared = Arc<Kql>;

#[cfg(test)]
mod tests {
    use super::*;

    fn shown(t: &Tree) -> String {
        let value = |v: &Value| match v.quoted {
            true => format!("{:?}", v.text),
            false => v.text.clone(),
        };
        match t {
            Tree::All => "all".into(),
            Tree::Join(and, l) => {
                let each: Vec<String> = l.iter().map(shown).collect();
                format!("({})", each.join(if *and { " & " } else { " | " }))
            }
            Tree::Not(q) => format!("!{}", shown(q)),
            Tree::Exists(n) => format!("{}:exists", n.text),
            Tree::Range(n, op, v) => format!("{} {op} {v}", n.text),
            Tree::Is(None, v) => value(v),
            Tree::Is(Some(n), v) => format!("{}:{}", n.text, value(v)),
            Tree::Nested(n, _, q) => format!("{}{{{}}}", n, shown(q)),
        }
    }

    #[test]
    fn words_of_the_language_join_or_are_words() {
        for (text, want) in [
            ("", "all"),
            ("*:*", "all"),
            ("a:1 and b:2 or c:3", "(a:1 & (b:2 | c:3))"),
            ("a:1 or b:2 or c:3", "(a:1 | b:2 | c:3)"),
            ("a:(1 or 2 and 3)", "((a:1 | a:2) & a:3)"),
            ("a:x y and", "a:x y and"),
            ("a:x and and b:y", "(a:x and & b:y)"),
            ("x or and", "(x | and)"),
            ("not", "not"),
            ("not and", "!and"),
            ("a:not b", "!a:b"),
            ("not a:b and c:d", "(!a:b & c:d)"),
            ("\\and:x", "and:x"),
            ("a:\"x \\\" y\"", "a:\"x \\\" y\""),
            ("a >= 5 6", "a gte 5 6"),
            ("n:{ a:1 and m:{ b:* } }", "n{(a:1 & m{b:exists})}"),
            ("a\\u003ab", "a:b"),
        ] {
            assert_eq!(tree_of(text).map(|t| shown(&t)).unwrap_or_default(), want, "{text}");
        }
        for text in [
            "and a:b", "a:", "a:(b", "()", "a:b c:d", "n:{ x }", "n:{}", "a\\", "a:\\x", "\"a", "a:>5",
        ] {
            let e = tree_of(text).unwrap_err();
            assert_eq!(e.reason, format!("Failed to parse KQL query [{text}]"));
        }
    }

    #[test]
    fn depth_and_length_have_ends() {
        for deep in [
            "(".repeat(100_000),
            "not ".repeat(100_000) + "a:b",
            "a:(".to_string() + &"(".repeat(100_000),
            "a:{".repeat(100_000),
            "a:b and c:d or ".repeat(100_000) + "a:b",
            "a:(".to_string() + &"b and c or ".repeat(100_000) + "d)",
            // (each bracket, and each run of `and` and `or`, is within the bound)
            format!("({}", "* and * or ".repeat(60)).repeat(120) + "*" + &")".repeat(120),
            "a:".to_string() + &format!("({}", "b and c or ".repeat(60)).repeat(120) + "d" + &")".repeat(120),
            format!("n:{{{}", "a:b and c:d or ".repeat(60)).repeat(120) + "a:b" + &"}".repeat(120),
        ] {
            assert!(tree_of(&deep).unwrap_err().reason.contains("nested depth"));
        }
        assert!(tree_of(&("a:b or ".repeat(200_000) + "a:b")).is_ok());
    }
}
