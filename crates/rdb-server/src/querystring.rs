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
use crate::qsyntax::{k, Read, Tok};
use crate::query::{Fuzz, Q};
use rdb_common::sync::Arc;
use serde_json::{json, Value as J};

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
    /// a query of its own language
    Kql(crate::kql::Shared),
    MatchAll,
    MatchNone,
    /// several words in a row with no operator between them: one text for the analyzer, a clause for each word
    /// where the analyzer makes a term of each
    Words {
        field: Option<Arc<str>>,
        text: String,
    },
    /// the clauses of a `query_string` group. Which of them are required is known once they are queries: a word
    /// that the analyzer drops is no clause
    Group(Vec<(Conj, Mods, Node)>),
    /// what stands in a `simple_query_string` group, in order
    Simple(Vec<Item>),
    Boost(Box<Node>, f32),
}

/// The operator before a clause of a `query_string` query.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Conj {
    None,
    And,
    Or,
}

/// The modifier of a clause of a `query_string` query.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mods {
    None,
    Req,
    Not,
}

/// A part of a `simple_query_string` group.
#[derive(Clone, Debug, PartialEq)]
pub enum Item {
    /// `+` or `|`
    Op(Occur),
    /// an empty group or phrase: the operator before it was for it
    Nothing,
    Clause {
        not: bool,
        node: Node,
    },
}

impl Node {
    /// The bytes of all its texts.
    pub(crate) fn bytes(&self) -> usize {
        match self {
            Node::Text { text, .. } | Node::Words { text, .. } | Node::Phrase { text, .. } => text.len(),
            Node::Prefix { value, .. } => value.len(),
            Node::Wildcard { pattern, .. } | Node::Regex { pattern, .. } => pattern.len(),
            Node::Fuzzy { term, .. } => term.len(),
            Node::Range { lo, hi, .. } => [lo, hi].into_iter().flatten().map(|x| x.0.len()).sum(),
            Node::Group(all) => all.iter().map(|x| x.2.bytes()).sum(),
            Node::Simple(all) => all
                .iter()
                .map(|x| match x {
                    Item::Clause { node, .. } => node.bytes(),
                    _ => 0,
                })
                .sum(),
            Node::Boost(x, _) => x.bytes(),
            Node::Kql(k) => k.bytes(),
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
    /// `max_determinized_states`
    pub effort: Option<i64>,
    pub msm: Option<J>,
    /// `None`: that of the type
    pub tie_breaker: Option<f32>,
    /// words add up what their fields give, and do not take the best
    pub most_fields: bool,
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
    /// the analyzer of quoted text
    pub quote_analyzer: Option<String>,
    /// quoted text looks in the field of this suffix, where there is one
    pub quote_field_suffix: Option<String>,
    /// a `simple_query_string` query
    pub simple: bool,
    /// whether the request lists the fields itself
    pub listed: bool,
    /// the query it is a part of
    pub whole: crate::query::OneQuery,
}

const QUERY_STRING_KEYS: &[&str] = &[
    "query",
    "fields",
    "default_field",
    "default_operator",
    "analyzer",
    "quote_analyzer",
    "allow_leading_wildcard",
    "max_determinized_states",
    "enable_position_increments",
    "escape",
    "fuzziness",
    "fuzzy_prefix_length",
    "fuzzy_max_expansions",
    "fuzzy_rewrite",
    "fuzzy_transpositions",
    "phrase_slop",
    "tie_breaker",
    "analyze_wildcard",
    "rewrite",
    "minimum_should_match",
    "quote_field_suffix",
    "lenient",
    "time_zone",
    "type",
    "auto_generate_synonyms_phrase_query",
    "boost",
    "_name",
];

const SIMPLE_KEYS: &[&str] = &[
    "query",
    "fields",
    "default_operator",
    "analyzer",
    "flags",
    "lenient",
    "analyze_wildcard",
    "minimum_should_match",
    "quote_field_suffix",
    "auto_generate_synonyms_phrase_query",
    "fuzzy_prefix_length",
    "fuzzy_max_expansions",
    "fuzzy_transpositions",
    "type",
    "boost",
    "_name",
];

/// The operators of `simple_query_string` a query uses (its `flags`).
pub mod flag {
    pub const AND: i32 = 1;
    pub const NOT: i32 = 1 << 1;
    pub const OR: i32 = 1 << 2;
    pub const PREFIX: i32 = 1 << 3;
    pub const PHRASE: i32 = 1 << 4;
    pub const PRECEDENCE: i32 = 1 << 5;
    pub const ESCAPE: i32 = 1 << 6;
    pub const WHITESPACE: i32 = 1 << 7;
    pub const FUZZY: i32 = 1 << 8;
    pub const NEAR: i32 = 1 << 9;

    /// `flags` of a request: names joined by `|`, or their sum.
    pub fn parse(v: Option<&serde_json::Value>) -> crate::error::EsResult<i32> {
        use crate::error::EsError;
        use serde_json::Value as J;
        let text = match v {
            None => return Ok(-1),
            Some(J::Number(_)) => {
                return crate::query::int_option("simple_query_string", &serde_json::json!({"flags": v}), "flags", -1)
            }
            Some(J::String(s)) => s.clone(),
            Some(J::Bool(b)) => b.to_string(),
            Some(J::Array(_)) => return Err(EsError::parsing("[simple_query_string] query does not support [flags]")),
            Some(v) => {
                let token = crate::query::token_name(v);
                let why = format!("[simple_query_string] unknown token [{token}] after [flags]");
                return Err(EsError::parsing(why));
            }
        };
        if text.is_empty() {
            return Ok(-1);
        }
        let mut all = 0;
        for name in text.split('|').filter(|x| !x.is_empty()) {
            all |= match name.to_uppercase().as_str() {
                "ALL" => return Ok(-1),
                "NONE" => return Ok(0),
                "AND" => AND,
                "NOT" => NOT,
                "OR" => OR,
                "PREFIX" => PREFIX,
                "PHRASE" => PHRASE,
                "PRECEDENCE" => PRECEDENCE,
                "ESCAPE" => ESCAPE,
                "WHITESPACE" => WHITESPACE,
                "FUZZY" => FUZZY,
                "NEAR" | "SLOP" => NEAR,
                _ => {
                    return Err(EsError::illegal(format!("Unknown simple_query_string flag [{name}]")));
                }
            };
        }
        Ok(all)
    }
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

impl Opts {
    /// Parameters shared by both query types. `name` — for messages.
    fn parse(name: &str, p: &J) -> EsResult<Opts> {
        let simple = name == "simple_query_string";
        let known = if simple { SIMPLE_KEYS } else { QUERY_STRING_KEYS };
        if let Some(k) = p
            .as_object()
            .into_iter()
            .flatten()
            .map(|x| x.0)
            .find(|k| !known.contains(&k.as_str()))
        {
            return Err(EsError::parsing(match simple {
                true => format!("[{name}] unsupported field [{k}]"),
                false => format!("[{name}] query does not support [{k}]"),
            }));
        }
        let text = |k: &str| crate::query::text_option(name, p, k);
        let mut fields: Vec<(String, f32)> = Vec::new();
        match p.get("fields") {
            None => {}
            Some(J::Array(a)) => {
                let mut named = std::collections::HashSet::new();
                for f in a {
                    let (name, boost) = crate::query::field_spec(f)?;
                    // (one named again without a boost has the one it was given: in a `multi_match` it has none then)
                    if named.insert(name.clone()) || crate::query::json_text(f).contains('^') {
                        fields.push((name, boost));
                    }
                }
                fields = crate::query::each_once(fields);
            }
            Some(v @ (J::Object(_) | J::Null)) => {
                let token = crate::query::token_name(v);
                let why = format!("[{name}] unknown token [{token}] after [fields]");
                return Err(EsError::parsing(why).at_value("fields"));
            }
            Some(_) => {
                let why = match simple {
                    true => "[simple_query_string] unsupported field [fields]",
                    false => "[query_string] query does not support [fields]",
                };
                return Err(EsError::parsing(why).at_value("fields"));
            }
        }
        let listed = !fields.is_empty();
        if let Some(df) = text("default_field")? {
            if !fields.is_empty() {
                return Err(EsError::illegal(format!(
                    "[{name}] cannot use [fields] parameter in conjunction with [default_field]"
                )));
            }
            fields.push(crate::query::field_spec(&J::String(df))?);
        }
        let all_fields = fields.is_empty();
        if all_fields {
            fields.push((crate::query::OWN_FIELDS.into(), 1.0));
        }
        // (simple_query_string adds up what the fields give)
        let ty = text("type")?.unwrap_or_else(|| if simple { "most_fields" } else { "best_fields" }.into());
        let ty = ty.as_str();
        match ty {
            "best_fields" | "phrase" | "most_fields" => {}
            "cross_fields" | "phrase_prefix" | "bool_prefix" => {
                return Err(EsError::unsupported(format!("[{name}] type [{ty}]")))
            }
            _ => {
                return Err(EsError::new(
                    400,
                    "parse_exception",
                    format!("failed to parse [multi_match] query type [{ty}]. unknown type."),
                ))
            }
        }
        let and = crate::query::and_option(name, p, "default_operator")?;
        let flag = |k: &str| crate::query::bool_option(name, p, k);
        // (a negative number is taken as none at all)
        let count = |k: &str, or: i32| -> EsResult<i32> {
            let n = crate::query::int_option(name, p, k, or)?;
            Ok(if n < 0 { or } else { n })
        };
        flag("analyze_wildcard")?;
        crate::query::rewrite_method(p.get("rewrite"))?;
        crate::query::rewrite_method(p.get("fuzzy_rewrite"))?;
        flag("allow_leading_wildcard")?;
        flag("enable_position_increments")?;
        flag("escape")?;
        let fuzziness = match p.get("fuzziness") {
            None => Fuzz::AUTO,
            f => crate::query::parse_fuzz(f)?,
        };
        Ok(Opts {
            whole: crate::query::OneQuery::now(),
            // (a query over all fields is lenient unless told otherwise, even for the fields its text names)
            lenient: flag("lenient")?
                .unwrap_or_else(|| fields.iter().any(|(f, _)| f == "*" || f == crate::query::OWN_FIELDS)),
            fields,
            and,
            effort: match p.get("max_determinized_states") {
                None => None,
                Some(v) => Some(crate::multiterm::effort_of(v)?),
            },
            analyzer: text("analyzer")?,
            split_synonyms: crate::query::split_synonyms(name, p)?,
            msm: text("minimum_should_match")?.and(p.get("minimum_should_match").cloned()),
            tie_breaker: crate::query::float_option(name, p, "tie_breaker")?,
            most_fields: ty == "most_fields",
            phrase: ty == "phrase",
            phrase_slop: count("phrase_slop", 0)? as u32,
            fuzziness,
            fuzzy_prefix_length: count("fuzzy_prefix_length", 0)? as usize,
            fuzzy_max_expansions: count("fuzzy_max_expansions", 50)? as usize,
            fuzzy_transpositions: flag("fuzzy_transpositions")?.unwrap_or(true),
            date: Arc::new(
                crate::datemath::DateOpts::new(None, text("time_zone")?.as_deref()).map_err(EsError::illegal)?,
            ),
            boost: crate::query::boost_in(name, p)?,
            quote_analyzer: text("quote_analyzer")?,
            quote_field_suffix: text("quote_field_suffix")?,
            simple,
            listed,
        })
    }
}

fn query_text(name: &str, p: &J) -> EsResult<String> {
    crate::query::text_option(name, p, "query")?
        .ok_or_else(|| EsError::parsing(format!("[{name}] must be provided with a [query]")))
}

/// Lucene's `QueryParser.escape`: the text stands for itself, without operators.
pub(crate) fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        if "\\+-!():^[]\"{}~*?|&/".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// Parses the body of a `query_string` query.
pub fn parse_query_string(p: &J) -> EsResult<Q> {
    let text = query_text("query_string", p)?;
    let flag = |k: &str| crate::query::bool_option("query_string", p, k);
    let text = match flag("escape")? {
        Some(true) => escape(&text),
        _ => text,
    };
    let opts = Arc::new(Opts::parse("query_string", p)?);
    let allow_leading = flag("allow_leading_wildcard")?.unwrap_or(true);
    let fail = |typ: &str, why: String| {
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
        let c = cause(
            "parse_exception",
            format!("Cannot parse '{text}': {why}"),
            Some(cause(typ, why, None)),
        );
        e.extra.push(("caused_by".into(), c));
        e
    };
    if text.chars().all(crate::qsyntax::is_ws) {
        return Ok(Q::QueryString {
            ast: Arc::new(Node::MatchNone),
            opts,
        });
    }
    let toks = match crate::qsyntax::read(&text) {
        Read::Tokens(toks) => toks,
        Read::Bad(e) => return Err(fail(e.typ, e.message)),
        Read::Deep => return Err(fail("parse_exception", "too many nested clauses".into())),
    };
    let mut parser = Classic {
        toks,
        at: 0,
        allow_leading,
        compares: !opts.listed,
        depth: 0,
        clauses: 0,
    };
    let node = parser.query(None).map_err(|why| fail("parse_exception", why))?;
    Ok(Q::QueryString {
        ast: Arc::new(node),
        opts,
    })
}

/// A `kql` query: it goes the way of these until it is expanded.
pub(crate) fn of_kql(q: crate::kql::Kql, boost: f32) -> EsResult<Q> {
    let mut opts = Opts::parse("query_string", &json!({"query": ""}))?;
    opts.boost = boost;
    opts.lenient = false;
    Ok(Q::QueryString {
        ast: Arc::new(Node::Kql(Arc::new(q))),
        opts: Arc::new(opts),
    })
}

/// Parses the body of a `simple_query_string` query.
pub fn parse_simple_query_string(p: &J) -> EsResult<Q> {
    let text = query_text("simple_query_string", p)?;
    let mut opts = Opts::parse("simple_query_string", p)?;
    // this query type is lenient about field types only on request, but its patterns are never an error
    opts.fuzziness = Fuzz::AUTO;
    let node = match text.trim() {
        "*" => Node::MatchAll,
        _ => Simple::of(&text, flag::parse(p.get("flags"))?).parse()?,
    };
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
        // (what is neither true nor false is refused with the query)
        body["lenient"] = v
            .parse::<bool>()
            .map_or_else(|_| if v.is_empty() { json!(true) } else { json!(v) }, J::Bool);
    }
    Some(json!({ "query_string": body }))
}

// ------------------------------------------------------------------ query_string syntax

struct Classic {
    /// its syntax is valid: what has to follow a token does
    toks: Vec<Tok>,
    at: usize,
    allow_leading: bool,
    /// whether `>5` without a field is a comparison, as it is unless several fields are listed
    compares: bool,
    depth: usize,
    /// clauses read so far, of all levels
    clauses: usize,
}

/// Words in parentheses are a query of their own, not clauses of the query around them.
fn grouped(node: Node) -> Node {
    match node {
        Node::Words { .. } => Node::Group(vec![(Conj::None, Mods::None, node)]),
        node => node,
    }
}

/// The text a token stands for: Lucene's `discardEscapeChar`.
fn unescaped(image: &str) -> Result<String, String> {
    if !image.contains('\\') {
        return Ok(image.to_string());
    }
    // (two escapes may be the halves of one character)
    let mut out: Vec<u16> = Vec::with_capacity(image.len());
    let mut it = image.chars();
    while let Some(c) = it.next() {
        let c = match c {
            '\\' => it.next().ok_or("Term can not end with escape character.")?,
            c => {
                out.extend(c.encode_utf16(&mut [0; 2]).iter());
                continue;
            }
        };
        if c != 'u' {
            out.extend(c.encode_utf16(&mut [0; 2]).iter());
            continue;
        }
        let mut unit = 0;
        for _ in 0..4 {
            let h = it.next().ok_or("Truncated Unicode escape sequence.")?;
            let digit = (h.to_digit(16)).ok_or_else(|| format!("Non-hex character in Unicode escape sequence: {h}"))?;
            unit = unit * 16 + digit as u16;
        }
        out.push(unit);
    }
    Ok(String::from_utf16_lossy(&out))
}

/// A word with wildcards as the pattern matcher takes it: the only escapes left are those of the characters it knows.
fn pattern_of(image: &str) -> String {
    let mut out = String::with_capacity(image.len());
    let mut it = image.chars();
    while let Some(c) = it.next() {
        match c {
            '\\' => {
                let Some(e) = it.next() else { break };
                if matches!(e, '*' | '?' | '\\') {
                    out.push('\\');
                }
                out.push(e);
            }
            c => out.push(c),
        }
    }
    out
}

impl Classic {
    fn kind(&self, ahead: usize) -> usize {
        self.toks.get(self.at + ahead).map_or(k::EOF, |t| t.kind)
    }

    /// Takes the next token, if it is of the kind: its text.
    fn eat(&mut self, kind: usize) -> Option<String> {
        let t = self.toks.get_mut(self.at).filter(|t| t.kind == kind)?;
        self.at += 1;
        Some(std::mem::take(&mut t.image))
    }

    fn next(&mut self) -> (usize, String) {
        let kind = self.kind(0);
        (kind, self.eat(kind).unwrap_or_default())
    }

    /// Whether the next token is a word that stands beside others: one text for the analyzer. A word is a clause of its
    /// own before a colon, an operator, `^`, `~` and `*`.
    fn joins(&self) -> bool {
        let alone = [k::COLON, k::STAR, k::CARAT, k::FUZZY_SLOP, k::AND, k::OR];
        self.kind(0) == k::TERM && !alone.contains(&self.kind(1))
    }

    /// A sequence of clauses up to `)` or the end.
    fn query(&mut self, field: Option<&Arc<str>>) -> Result<Node, String> {
        self.depth += 1;
        if self.depth > 64 {
            return Err("too many nested clauses".into());
        }
        let mut clauses: Vec<(Conj, Mods, Node)> = Vec::new();
        while !matches!(self.kind(0), k::EOF | k::RPAREN) {
            let before = self.clauses;
            let clause = match self.words(field)? {
                Some(words) => (Conj::None, Mods::None, words),
                None => {
                    let conj = match self.kind(0) {
                        k::AND => Conj::And,
                        k::OR => Conj::Or,
                        _ => Conj::None,
                    };
                    self.at += usize::from(conj != Conj::None);
                    let mods = match self.kind(0) {
                        k::PLUS => Mods::Req,
                        k::MINUS | k::NOT => Mods::Not,
                        _ => Mods::None,
                    };
                    self.at += usize::from(mods != Mods::None);
                    (conj, mods, self.clause(field)?)
                }
            };
            // (each becomes a clause at least: more of them than a query may have are not kept until it is made. A
            // group is none of its own, its clauses are counted)
            if self.clauses == before {
                self.clauses += 1;
            }
            if self.clauses > crate::query::limits::MAX_CLAUSE_COUNT {
                return Err("too many boolean clauses".into());
            }
            clauses.push(clause);
        }
        self.depth -= 1;
        Ok(match clauses.len() {
            0 => Node::MatchNone,
            1 if clauses[0].1 == Mods::None => clauses.remove(0).2,
            _ => Node::Group(clauses),
        })
    }

    /// Two words or more with no operator between them (`MultiTerm`, the parser with split_on_whitespace = false).
    fn words(&mut self, field: Option<&Arc<str>>) -> Result<Option<Node>, String> {
        self.at += 1;
        let more = self.joins();
        self.at -= 1;
        if self.kind(0) != k::TERM || !more {
            return Ok(None);
        }
        let mut text = unescaped(&self.next().1)?;
        while self.joins() {
            text.push(' ');
            text.push_str(&unescaped(&self.next().1)?);
        }
        let field = field.cloned();
        Ok(Some(match self.compared(&field, &text) {
            Some(range) => range,
            None => Node::Words { field, text },
        }))
    }

    /// `>5`, `>=5`, `<5` and `<=5`.
    fn compared(&self, field: &Option<Arc<str>>, text: &str) -> Option<Node> {
        if field.is_none() && !self.compares {
            return None;
        }
        let up = text.starts_with('>');
        let of = text.strip_prefix(['>', '<']).filter(|v| !v.is_empty())?;
        let (v, inclusive) = match of.strip_prefix('=').filter(|v| !v.is_empty()) {
            Some(v) => (v, true),
            None => (of, false),
        };
        let bound = Some((v.to_string(), inclusive));
        let (lo, hi) = if up { (bound, None) } else { (None, bound) };
        Some(Node::Range {
            field: field.clone(),
            lo,
            hi,
        })
    }

    /// `^2.5` after a clause.
    fn boost(&mut self) -> Result<Option<f32>, String> {
        if self.eat(k::CARAT).is_none() {
            return Ok(None);
        }
        let number = self.eat(k::NUMBER).and_then(|n| n.parse::<f32>().ok());
        let b = number.ok_or("a number is expected after [^]")?;
        crate::query::valid_boost(b, "query").map(Some).map_err(|e| e.reason)
    }

    /// `~` and what is after it, and the boost, in any order.
    fn suffix(&mut self) -> Result<(Option<String>, Option<f32>), String> {
        let mut near = self.eat(k::FUZZY_SLOP);
        let boost = self.boost()?;
        if near.is_none() && boost.is_some() {
            near = self.eat(k::FUZZY_SLOP);
        }
        Ok((near.map(|n| n[1..].to_string()), boost))
    }

    fn clause(&mut self, field: Option<&Arc<str>>) -> Result<Node, String> {
        // `field:` holds for the next word or group
        let named: Option<Arc<str>> = match self.kind(1) {
            k::COLON => {
                let name = unescaped(&self.next().1)?;
                self.at += 1;
                Some(name.into())
            }
            _ => None,
        };
        let field = named.as_ref().or(field);
        let (node, boost) = if self.eat(k::LPAREN).is_some() {
            let inner = grouped(self.query(field)?);
            self.eat(k::RPAREN).ok_or("missing [)]")?;
            (inner, self.boost()?)
        } else {
            self.term(field.cloned())?
        };
        Ok(match boost {
            Some(b) => Node::Boost(Box::new(node), b),
            None => node,
        })
    }

    /// A bound of a range; `None`: `*`.
    fn range_bound(&mut self) -> Result<Option<String>, String> {
        let (kind, image) = self.next();
        match kind {
            k::RANGE_GOOP if image == "*" => Ok(None),
            k::RANGE_QUOTED => unescaped(&image[1..image.len() - 1]).map(Some),
            _ => unescaped(&image).map(Some),
        }
    }

    fn term(&mut self, field: Option<Arc<str>>) -> Result<(Node, Option<f32>), String> {
        let (kind, image) = self.next();
        if matches!(kind, k::RANGEIN_START | k::RANGEEX_START) {
            let lo = self.range_bound()?;
            self.eat(k::RANGE_TO).ok_or("[TO] is expected in a range")?;
            let hi = self.range_bound()?;
            let close = self.next().0;
            let node = Node::Range {
                field,
                lo: lo.map(|v| (v, kind == k::RANGEIN_START)),
                hi: hi.map(|v| (v, close == k::RANGEIN_END)),
            };
            return Ok((node, self.boost()?));
        }
        let (near, boost) = self.suffix()?;
        // (a pattern has no use for what is after `~`)
        let node = match kind {
            k::QUOTED => Node::Phrase {
                field,
                text: unescaped(&image[1..image.len() - 1])?,
                slop: near.and_then(|n| n.parse::<f32>().ok()).map(|n| n as u32),
            },
            k::STAR => match field {
                Some(name) if &*name != "*" => Node::Exists(name),
                Some(_) => Node::MatchAll,
                None => Node::Wildcard { field, pattern: image },
            },
            k::PREFIXTERM => Node::Prefix {
                field,
                value: unescaped(&image[..image.len() - 1])?,
            },
            k::WILDTERM if !self.allow_leading && image.starts_with(['*', '?']) => {
                return Err("'*' or '?' not allowed as first character in WildcardQuery".into());
            }
            k::WILDTERM => Node::Wildcard {
                field,
                pattern: pattern_of(&image),
            },
            // (as it is written: the syntax of regular expressions knows `\/`)
            k::REGEXPTERM => Node::Regex {
                field,
                pattern: image[1..image.len() - 1].to_string(),
            },
            // (a sign with a space behind it is a word like others: `a - b`)
            k::BAREOPER => Node::Text {
                field,
                text: image[..1].to_string(),
            },
            _ => {
                let text = unescaped(&image)?;
                match near.as_deref() {
                    None => match self.compared(&field, &text) {
                        Some(range) => range,
                        None => Node::Text { field, text },
                    },
                    Some(n) => Node::Fuzzy {
                        field,
                        term: text,
                        edits: match n {
                            "" => None,
                            n => match crate::query::parse_fuzz(Some(&json!(n))).map_err(|e| e.reason)? {
                                Fuzz::Fixed(n) => Some(n),
                                _ => None,
                            },
                        },
                    },
                }
            }
        };
        Ok((node, boost))
    }
}

// ------------------------------------------------------------------ simple_query_string syntax

/// Lucene's `SimpleQueryParser`.
struct Simple {
    s: Vec<char>,
    at: usize,
    flags: i32,
    /// the `)` of each `(` that has one
    closes: std::collections::HashMap<usize, usize>,
    /// clauses read so far, of all levels
    clauses: usize,
}

/// Bound on the parentheses nesting and on the height of the query of a `simple_query_string`: the parser, the
/// expansion and the drop of the tree recurse over it.
const SIMPLE_MAX_DEPTH: usize = 256;

fn too_deep() -> EsError {
    EsError::parsing(format!(
        "[simple_query_string] query nests deeper than {SIMPLE_MAX_DEPTH} levels"
    ))
}

impl Simple {
    fn of(text: &str, flags: i32) -> Simple {
        let s: Vec<char> = text.chars().collect();
        let (mut open, mut closes) = (Vec::new(), std::collections::HashMap::new());
        let mut i = 0;
        while flags & flag::PRECEDENCE != 0 && i < s.len() {
            match s[i] {
                '\\' if flags & flag::ESCAPE != 0 => i += 1,
                '(' => open.push(i),
                ')' => {
                    if let Some(o) = open.pop() {
                        closes.insert(o, i);
                    }
                }
                _ => {}
            }
            i += 1;
        }
        Simple {
            s,
            at: 0,
            flags,
            closes,
            clauses: 0,
        }
    }

    fn parse(mut self) -> EsResult<Node> {
        let (items, _) = self.sub(self.s.len(), 0)?;
        crate::query::limits::check_clauses(self.clauses)?;
        Ok(Node::Simple(items))
    }

    fn has(&self, flag: i32) -> bool {
        self.flags & flag != 0
    }

    /// Whether a character ends a word.
    fn ends(&self, c: char) -> bool {
        match c {
            '"' => self.has(flag::PHRASE),
            '|' => self.has(flag::OR),
            '+' => self.has(flag::AND),
            '(' | ')' => self.has(flag::PRECEDENCE),
            ' ' | '\t' | '\n' | '\r' => self.has(flag::WHITESPACE),
            _ => false,
        }
    }

    /// What stands before `end`, and the height of the query it makes.
    fn sub(&mut self, end: usize, depth: usize) -> EsResult<(Vec<Item>, usize)> {
        if depth > SIMPLE_MAX_DEPTH {
            return Err(too_deep());
        }
        let mut items: Vec<Item> = Vec::new();
        let mut not = false;
        // (of the query as `Expander::simple` folds it when every clause is there. The operator of a default is
        // not known here: it counts as another one than `+` and `|` are)
        let (mut height, mut last, mut current) = (0usize, None::<Option<Occur>>, None::<Occur>);
        while self.at < end {
            crate::util::paced(1);
            crate::memgov::check_growth(&items, 1, "query")?;
            let c = self.s[self.at];
            let clause = match c {
                '(' if self.has(flag::PRECEDENCE) => {
                    self.at += 1;
                    match self.closes.get(&(self.at - 1)).copied().filter(|c| *c < end) {
                        // (never closed: it is not there)
                        None => None,
                        Some(close) if close == self.at => {
                            self.at += 1;
                            items.push(Item::Nothing);
                            current = None;
                            None
                        }
                        Some(close) => {
                            let (inner, h) = self.sub(close, depth + 1)?;
                            self.at = close + 1;
                            Some((Node::Simple(inner), h))
                        }
                    }
                }
                ')' if self.has(flag::PRECEDENCE) => {
                    self.at += 1;
                    None
                }
                '"' if self.has(flag::PHRASE) => self.phrase(end, &mut items),
                '+' | '|' if self.ends(c) => {
                    self.at += 1;
                    let op = if c == '+' { Occur::Must } else { Occur::Should };
                    if last.is_some() || height > 0 {
                        current = current.or(Some(op));
                    }
                    // (the first of several counts)
                    if !matches!(items.last(), Some(Item::Op(_))) {
                        items.push(Item::Op(op));
                    }
                    None
                }
                '-' if self.has(flag::NOT) => {
                    self.at += 1;
                    not = !not;
                    continue;
                }
                c if self.ends(c) => {
                    self.at += 1;
                    None
                }
                _ => self.word(end).map(|n| (n, 1)),
            };
            if let Some((node, mut h)) = clause {
                if !matches!(node, Node::Simple(_)) {
                    self.clauses += 1;
                    crate::query::limits::check_clauses(self.clauses)?;
                }
                h += not as usize;
                if height == 0 {
                    height = h;
                } else {
                    let same = last == Some(current);
                    height = if same { height.max(h + 1) } else { height.max(h) + 1 };
                    last = Some(current);
                }
                if height > SIMPLE_MAX_DEPTH {
                    return Err(too_deep());
                }
                current = None;
                items.push(Item::Clause { not, node });
            }
            // (nothing may stand between `-` and what it is for)
            not = false;
        }
        Ok((items, height))
    }

    fn phrase(&mut self, end: usize, items: &mut Vec<Item>) -> Option<(Node, usize)> {
        self.at += 1;
        let start = self.at;
        let mut text = String::new();
        let mut at = start;
        let mut slop = false;
        while at < end && self.s[at] != '"' {
            if self.s[at] == '\\' && self.has(flag::ESCAPE) {
                at += 1;
                if at == end {
                    break;
                }
            }
            text.push(self.s[at]);
            at += 1;
        }
        if at >= end {
            // (never closed: it is not there)
            return None;
        }
        if at + 1 < end && self.s[at + 1] == '~' && self.has(flag::NEAR) {
            at += 1;
            slop = at + 1 < end;
        }
        if at == start {
            self.at = at + 1;
            items.push(Item::Nothing);
            return None;
        }
        self.at = at;
        let slop = if slop { self.edits(end) } else { 0 };
        self.at += 1;
        let node = Node::Phrase {
            field: None,
            text,
            slop: Some(slop),
        };
        Some((node, 1))
    }

    fn word(&mut self, end: usize) -> Option<Node> {
        let mut text = String::new();
        let (mut prefix, mut fuzzy) = (false, false);
        while self.at < end {
            let c = self.s[self.at];
            if c == '\\' && self.has(flag::ESCAPE) {
                prefix = false;
                self.at += 1;
                if self.at < end {
                    text.push(self.s[self.at]);
                    self.at += 1;
                }
                continue;
            }
            if self.ends(c) {
                break;
            }
            if c == '~' && !text.is_empty() && self.has(flag::FUZZY) {
                fuzzy = true;
                break;
            }
            prefix = c == '*' && !text.is_empty() && self.has(flag::PREFIX);
            text.push(c);
            self.at += 1;
        }
        if text.is_empty() {
            return None;
        }
        if fuzzy {
            let edits = self.edits(end).min(crate::query::limits::MAX_FUZZY_EDITS);
            if edits > 0 {
                return Some(Node::Fuzzy {
                    field: None,
                    term: text,
                    edits: Some(edits),
                });
            }
        } else if prefix {
            text.pop();
            return Some(Node::Prefix {
                field: None,
                value: text,
            });
        }
        Some(Node::Text { field: None, text })
    }

    /// The number after `~`: 2 without one, 0 when it is something else.
    fn edits(&mut self, end: usize) -> u32 {
        let start = self.at + 1;
        self.at = start;
        while self.at < end && !self.ends(self.s[self.at]) {
            self.at += 1;
        }
        if self.at == start {
            return 2;
        }
        let n: String = self.s[start..self.at].iter().collect();
        n.parse::<i32>().unwrap_or(0).max(0) as u32
    }
}

// ------------------------------------------------------------------ expansion

/// `_exists_:field`: the text of the clause is the name of a field.
const EXISTS: &str = "_exists_";

/// Whether a field takes part in a pattern of fields: values that queries can address by term.
pub(crate) fn searchable(f: &FieldDef) -> bool {
    f.shingle == 0
        && !crate::fielddata::unsearchable(f)
        && !crate::semantic::is_semantic(f)
        && (f.ty.is_text()
            || f.ty.is_keyword_column()
            || f.ty.is_numeric()
            || matches!(
                f.ty,
                FType::Date { .. } | FType::Boolean | FType::Ip | FType::Range(_) | FType::Version
            ))
}

/// What the expansion asks the shard about a text.
pub trait Words {
    /// The terms of a text for a field: positions, each with the alternatives of one or more words.
    fn graph(&self, f: &FieldDef, text: &str, analyzer: Option<&str>) -> EsResult<Vec<Vec<Vec<String>>>>;
    /// The analyzer that reads the texts of a query for a field.
    fn analyzer<'x>(&self, f: &'x FieldDef) -> std::borrow::Cow<'x, str>;
    /// Whether an analyzer exists.
    fn knows(&self, analyzer: &str) -> bool;
    /// The fields of `index.query.default_field`.
    fn own_fields(&self) -> Vec<(String, f32)> {
        vec![("*".into(), 1.0)]
    }
}

/// A clause as a query. A clause the analyzer leaves nothing of is none.
struct Out {
    q: Q,
    boost: f32,
    /// it is a boolean query in Lucene, `minimum_should_match` applies to it
    boolean: bool,
}

impl Out {
    fn of(q: Q) -> Out {
        Out {
            q,
            boost: 1.0,
            boolean: false,
        }
    }

    fn done(self) -> Q {
        with_boost(self.q, self.boost)
    }
}

/// Whether the name is of a field that each document has without a mapping.
fn of_document(field: &str) -> bool {
    matches!(field, "_id" | "_index" | "_ignored")
}

/// What a clause is for one of its fields.
enum Leaf {
    /// nothing the field could hold
    Misfit,
    /// the analyzer leaves nothing
    Empty,
    Is(Q),
    /// a full-text query of the words
    Words(Q),
}

/// What a clause asks for: it decides how the scores of its fields join.
enum Kind {
    Words,
    Phrase,
    Pattern,
}

type Fields<'a> = std::rc::Rc<Vec<(&'a FieldDef, f32)>>;

struct Expander<'a> {
    mapping: &'a Mapping,
    opts: &'a Opts,
    words: &'a dyn Words,
    /// the fields of the names and patterns asked for so far (`None`: the default ones)
    known: std::cell::RefCell<std::collections::HashMap<Option<Arc<str>>, Fields<'a>>>,
    /// clauses and queries made so far
    made: std::cell::Cell<usize>,
}

impl<'a> Expander<'a> {
    /// The fields a clause addresses, with their boosts.
    fn fields(&self, field: &Option<Arc<str>>) -> EsResult<Fields<'a>> {
        if let Some(known) = self.known.borrow().get(field) {
            return Ok(known.clone());
        }
        let mapping: &'a Mapping = self.mapping;
        let mut out: Vec<(&'a FieldDef, f32)> = Vec::new();
        let mut there = std::collections::HashMap::<&'a str, usize>::new();
        let mut add = |pattern: &str, boost: f32| {
            crate::util::in_time();
            for f in mapping.matching(pattern) {
                let hidden = f.ty.is_text() && crate::ip::disabled(f, "index");
                if !searchable(f) && pattern.contains('*') || hidden {
                    continue;
                }
                // (named by several patterns: once, with the boosts multiplied)
                match there.get(f.path.as_str()) {
                    Some(&i) => {
                        out[i].1 *= boost;
                        crate::query::valid_boost(out[i].1, &f.path)?;
                    }
                    None => {
                        there.insert(&f.path, out.len());
                        out.push((f, boost));
                    }
                }
            }
            Ok::<(), EsError>(())
        };
        match field {
            Some(f) => add(f, 1.0)?,
            None => {
                let given = &self.opts.fields;
                match given.first() {
                    Some((f, _)) if f == crate::query::OWN_FIELDS => {
                        self.words.own_fields().iter().try_for_each(|(f, b)| add(f, *b))?;
                    }
                    _ => given.iter().try_for_each(|(f, b)| add(f, *b))?,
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
        if field.is_none() && !self.opts.lenient {
            if let Some((f, _)) = out.iter().find(|(f, _)| matches!(f.ty, FType::DenseVector(_))) {
                return Err(crate::vectors::no_query(f, "match"));
            }
        }
        let out = std::rc::Rc::new(out);
        self.known.borrow_mut().insert(field.clone(), out.clone());
        Ok(out)
    }

    /// The fields quoted text looks in: `quote_field_suffix` names others, where they are.
    fn quoted(&self, field: &Option<Arc<str>>) -> EsResult<Fields<'a>> {
        let fields = self.fields(field)?;
        let Some(suffix) = &self.opts.quote_field_suffix else {
            return Ok(fields);
        };
        let of = |(f, b): &(&'a FieldDef, f32)| (self.mapping.get(&format!("{}{suffix}", f.path)).unwrap_or(*f), *b);
        Ok(std::rc::Rc::new(fields.iter().map(of).collect()))
    }

    /// Counts clauses and queries as they are made: the limit of clauses is checked once all of them are there.
    fn count(&self, n: usize) -> EsResult<()> {
        self.made.set(self.made.get() + n);
        if self.made.get() > 4 * crate::query::limits::MAX_CLAUSE_COUNT {
            return Err(crate::query::limits::too_many_clauses());
        }
        crate::util::in_time();
        crate::memgov::check_search("query_string")
    }

    /// Whether a word can be a value of the field (numbers, dates and booleans are picky).
    fn fits(&self, f: &FieldDef, v: &str) -> bool {
        match &f.ty {
            FType::Date { .. } => crate::query::date_value(f, &json!(v), false, &self.opts.date).is_ok(),
            FType::Boolean => matches!(v, "true" | "false"),
            FType::Ip => crate::ip::parse(v).is_some() || (v.contains('/') && crate::ip::cidr(v).is_ok()),
            FType::Range(kind) => crate::ranges::fits(f, kind, v, &self.opts.date),
            // nothing is a term of a vector
            FType::DenseVector(_) => false,
            t if t.is_numeric() => {
                // (a lenient query passes over a number the type cannot hold)
                let held = || {
                    let v = Some(json!(v));
                    crate::query::range_pred(f, &None, &v, &None, &None, &self.opts.date).is_ok()
                };
                crate::query::is_number(f, v) && (!self.opts.lenient || held())
            }
            _ => true,
        }
    }

    /// One clause over its fields: the best field wins (`dis_max`), `most_fields` adds them up.
    fn over_fields(
        &self,
        fields: Fields<'a>,
        what: Kind,
        mut leaf: impl FnMut(&'a FieldDef) -> EsResult<Leaf>,
    ) -> EsResult<Option<Out>> {
        let mut queries: Vec<Out> = Vec::new();
        let mut misfit = fields.is_empty();
        for (f, boost) in fields.iter() {
            crate::util::paced(256);
            let (q, boolean) = match leaf(f)? {
                Leaf::Misfit => {
                    misfit = true;
                    continue;
                }
                Leaf::Empty => continue,
                Leaf::Is(q) => (q, false),
                Leaf::Words(q) => (q, true),
            };
            queries.push(Out {
                q,
                boost: *boost,
                boolean,
            });
            self.count(1)?;
        }
        Ok(match queries.len() {
            0 => misfit.then(|| Out::of(Q::MatchNone)),
            1 => queries.pop(),
            _ => Some(Out::of(Q::DisMax {
                queries: queries.into_iter().map(Out::done).collect(),
                tie: self.opts.tie_breaker.unwrap_or(match what {
                    Kind::Phrase => (self.opts.most_fields && !self.opts.simple) as u8 as f32,
                    Kind::Words => self.opts.most_fields as u8 as f32,
                    Kind::Pattern => (self.opts.most_fields || self.opts.simple) as u8 as f32,
                }),
                boost: 1.0,
            })),
        })
    }

    /// A value for a field of a strict type; `Ok(None)` — the field is skipped.
    fn typed(&self, f: &FieldDef, v: &str) -> EsResult<Option<J>> {
        if self.fits(f, v) {
            // (no number has a space around it)
            let v = if self.opts.lenient && f.ty.is_numeric() {
                v.trim()
            } else {
                v
            };
            return Ok(Some(J::String(v.to_string())));
        }
        // (range and vector fields are skipped by any clause whose value does not fit, as in Elasticsearch)
        // (a field that ignores malformed values ignores them in a query too)
        if self.opts.lenient || f.ignore_malformed || matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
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

    /// Whether a query of a pattern runs over the terms of the field. A field that has none is an error, unless the
    /// query is lenient.
    fn patterned(&self, f: &FieldDef, kind: &str) -> EsResult<bool> {
        if f.ty.is_text()
            || matches!(f.ty, FType::Keyword { .. })
            || matches!((&f.ty, kind), (FType::Version, k) if k != "fuzzy")
        {
            return Ok(true);
        }
        if self.opts.lenient {
            return Ok(false);
        }
        let of = format!("not on [{}] which is of type [{}]", f.path, f.type_name());
        let why = match kind {
            "fuzzy" => format!("failed to create query: Can only use fuzzy queries on keyword and text fields - {of}"),
            _ => format!("Can only use {kind} queries on keyword, text and wildcard fields - {of}"),
        };
        Err(EsError::new(400, "query_shard_exception", why))
    }

    /// A clause without a field when fields of the document itself are among the default ones: `None` if none is.
    fn meta_among(&self, n: &Node) -> EsResult<Option<Out>> {
        let own: Vec<&(String, f32)> = self.opts.fields.iter().filter(|(f, _)| of_document(f)).collect();
        if own.is_empty() {
            return Ok(None);
        }
        let mut queries = Vec::new();
        for (name, boost) in &own {
            let mut n = n.clone();
            if let Node::Text { field, .. }
            | Node::Words { field, .. }
            | Node::Phrase { field, .. }
            | Node::Prefix { field, .. }
            | Node::Wildcard { field, .. }
            | Node::Regex { field, .. }
            | Node::Fuzzy { field, .. }
            | Node::Range { field, .. } = &mut n
            {
                *field = Some(name.as_str().into());
            }
            if matches!(&n, Node::Wildcard { pattern, .. } if pattern == "*") {
                n = Node::Exists(name.as_str().into());
            }
            queries.extend(self.meta(&n)?.map(|out| Out { boost: *boost, ..out }));
        }
        if own.len() < self.opts.fields.len() {
            queries.extend(self.expand_mapped(n)?);
        }
        Ok(Some(match queries.len() {
            0 => Out::of(Q::MatchNone),
            1 => queries.swap_remove(0),
            _ => Out::of(Q::DisMax {
                queries: queries.into_iter().map(Out::done).collect(),
                tie: (self.opts.tie_breaker).unwrap_or(f32::from(u8::from(self.opts.most_fields))),
                boost: 1.0,
            }),
        }))
    }

    /// A clause for a field of the document itself ([`of_document`]), which no mapping has, or for the name
    /// `_exists_`. `None`: none of them.
    fn meta(&self, n: &Node) -> EsResult<Option<Out>> {
        let (Node::Text { field, .. }
        | Node::Words { field, .. }
        | Node::Phrase { field, .. }
        | Node::Prefix { field, .. }
        | Node::Wildcard { field, .. }
        | Node::Regex { field, .. }
        | Node::Fuzzy { field, .. }
        | Node::Range { field, .. }) = n
        else {
            return Ok(match n {
                // (each document has them)
                Node::Exists(f) if matches!(&**f, "_id" | "_index") => Some(Out::of(Q::MatchAll(1.0))),
                Node::Exists(f) if &**f == EXISTS => Some(Out::of(Q::MatchNone)),
                Node::Exists(f) if &**f == "_ignored" => Some(Out::of(Q::Exists {
                    field: f.to_string(),
                    boost: 1.0,
                })),
                _ => None,
            });
        };
        let Some(field) = field.as_deref() else {
            return self.meta_among(n);
        };
        if !of_document(field) && field != EXISTS {
            return Ok(None);
        }
        let (kind, text) = match n {
            Node::Text { text, .. } | Node::Words { text, .. } | Node::Phrase { text, .. } if field == EXISTS => {
                if text.contains('*') {
                    return Err(EsError::new(
                        400,
                        "query_shard_exception",
                        "failed to create query: Cannot run exists() query against the nested field path",
                    ));
                }
                return Ok(Some(Out::of(Q::Exists {
                    field: text.clone(),
                    boost: 1.0,
                })));
            }
            _ if field == EXISTS => return Ok(Some(Out::of(Q::MatchNone))),
            Node::Range { lo, hi, .. } if field == "_ignored" => {
                let mut of = serde_json::Map::new();
                for (b, names) in [(lo, ["gt", "gte"]), (hi, ["lt", "lte"])] {
                    if let Some((v, inclusive)) = b {
                        of.insert(names[usize::from(*inclusive)].into(), json!(v));
                    }
                }
                return Ok(Some(Out::of(crate::query::parse(&json!({"range": {field: of}}))?)));
            }
            Node::Text { text, .. } | Node::Words { text, .. } | Node::Phrase { text, .. } => ("term", text),
            Node::Prefix { value, .. } => ("prefix", value),
            Node::Wildcard { pattern, .. } => ("wildcard", pattern),
            Node::Regex { pattern, .. } => ("regexp", pattern),
            Node::Fuzzy { term, .. } => ("fuzzy", term),
            _ => return Ok(Some(Out::of(Q::MatchNone))),
        };
        if kind == "fuzzy" || (field == "_id" && kind != "term") {
            return match self.opts.lenient {
                true => Ok(Some(Out::of(Q::MatchNone))),
                false => Err(EsError::new(
                    400,
                    "query_shard_exception",
                    format!(
                        "Can only use {kind} queries on keyword, text and wildcard fields - not on [{field}] which is of type [{field}]"
                    ),
                )),
            };
        }
        Ok(Some(Out::of(crate::query::parse(
            &json!({kind: {field: {"value": text}}}),
        )?)))
    }

    fn term(&self, f: &FieldDef, text: &str) -> EsResult<Leaf> {
        if matches!(f.ty, FType::GeoPoint | FType::GeoShape) && !self.opts.lenient {
            let why = format!(
                "Field [{}] of type [{}] does not support match queries",
                f.path,
                f.type_name()
            );
            return Err(crate::query::unmade(why));
        }
        Ok(match self.typed(f, text)? {
            None => Leaf::Misfit,
            Some(value) => Leaf::Is(Q::Term {
                field: f.path.clone(),
                value,
                boost: 1.0,
            }),
        })
    }

    /// Whether the analyzer of a field leaves nothing of a text (`seen`: what the analyzers asked so far do).
    fn nothing(
        &self,
        f: &'a FieldDef,
        text: &str,
        analyzer: Option<&'a str>,
        seen: &mut Vec<(std::borrow::Cow<'a, str>, bool)>,
    ) -> EsResult<bool> {
        let name = analyzer.map_or_else(|| self.words.analyzer(f), |a| a.into());
        if let Some((_, nothing)) = seen.iter().find(|x| x.0 == name) {
            return Ok(*nothing);
        }
        let nothing = self.words.graph(f, text, analyzer)?.is_empty();
        seen.push((name, nothing));
        Ok(nothing)
    }

    fn text(&self, field: &Option<Arc<str>>, text: &str) -> EsResult<Option<Out>> {
        let (o, mut seen) = (self.opts, Vec::new());
        self.over_fields(self.fields(field)?, Kind::Words, |f| {
            if !f.ty.is_text() && !matches!(f.ty, FType::Keyword { .. }) {
                return self.term(f, text);
            }
            if f.ty.is_text() && self.nothing(f, text, o.analyzer.as_deref(), &mut seen)? {
                return Ok(Leaf::Empty);
            }
            let q = Q::Match {
                field: f.path.clone(),
                query: text.to_string(),
                and: o.and,
                fuzz: Fuzz::None,
                prefix_length: 0,
                max_expansions: 50,
                transpositions: true,
                msm: None,
                boost: 1.0,
                analyzer: o.analyzer.clone(),
                split_synonyms: o.split_synonyms,
            };
            Ok(if f.ty.is_text() { Leaf::Words(q) } else { Leaf::Is(q) })
        })
    }

    /// The clauses that several words in a row are, when the analyzer makes one term of each: `None` — they are
    /// one clause.
    fn terms(&self, field: &Option<Arc<str>>, text: &str) -> EsResult<Option<Vec<Q>>> {
        let fields = self.fields(field)?;
        let [(f, boost)] = fields.as_slice() else {
            return Ok(None);
        };
        if self.opts.phrase || !f.ty.is_text() || *boost != 1.0 {
            return Ok(None);
        }
        let graph = self.words.graph(f, text, self.opts.analyzer.as_deref())?;
        if graph.len() < 2 || graph.iter().any(|p| p.len() != 1 || p[0].len() != 1) {
            return Ok(None);
        }
        let term = |mut p: Vec<Vec<String>>| Q::Term {
            field: f.path.clone(),
            value: J::String(p.pop().and_then(|mut w| w.pop()).unwrap_or_default()),
            boost: 1.0,
        };
        self.count(graph.len())?;
        Ok(Some(graph.into_iter().map(term).collect()))
    }

    fn phrase(&self, field: &Option<Arc<str>>, text: &str, slop: Option<u32>, quoted: bool) -> EsResult<Option<Out>> {
        let o = self.opts;
        let (fields, analyzer) = match quoted {
            true => (self.quoted(field)?, o.quote_analyzer.as_ref().or(o.analyzer.as_ref())),
            false => (self.fields(field)?, o.analyzer.as_ref()),
        };
        let mut seen = Vec::new();
        self.over_fields(fields, Kind::Phrase, |f| {
            if !f.ty.is_text() {
                return self.term(f, text);
            }
            if self.nothing(f, text, analyzer.map(|a| a.as_str()), &mut seen)? {
                return Ok(Leaf::Empty);
            }
            Ok(Leaf::Is(Q::MatchPhrase {
                field: f.path.clone(),
                query: text.to_string(),
                slop: slop.unwrap_or(o.phrase_slop),
                boost: 1.0,
                analyzer: analyzer.cloned(),
            }))
        })
    }

    /// Lucene's flat clause rule (`QueryParserBase.addClause`): an operator changes the clause before it, and a
    /// clause of nothing is none.
    fn group(&self, all: &[(Conj, Mods, Node)]) -> EsResult<Option<Out>> {
        let and = self.opts.and;
        let mut made: Vec<(Occur, Out)> = Vec::new();
        // the first clause, when it is the only one, is the query
        let mut itself = false;
        for (i, (conj, mods, node)) in all.iter().enumerate() {
            if let Some((last, _)) = made.last_mut().filter(|x| x.0 != Occur::MustNot) {
                match conj {
                    Conj::And => *last = Occur::Must,
                    Conj::Or if and => *last = Occur::Should,
                    _ => {}
                }
            }
            if let (Node::Words { field, text }, true) = (node, self.opts.msm.is_some()) {
                if let Some(terms) = self.terms(field, text)? {
                    let occur = if and { Occur::Must } else { Occur::Should };
                    made.extend(terms.into_iter().map(|q| (occur, Out::of(q))));
                    continue;
                }
            }
            let Some(out) = self.expand(node)? else { continue };
            itself = i == 0 && *mods == Mods::None;
            let required = match and {
                true => *conj != Conj::Or,
                false => *mods == Mods::Req || *conj == Conj::And,
            };
            let occur = match (mods, required) {
                (Mods::Not, _) => Occur::MustNot,
                (_, true) => Occur::Must,
                _ => Occur::Should,
            };
            made.push((occur, out));
        }
        Ok(match made.len() {
            0 => None,
            1 if itself => made.pop().map(|x| x.1),
            _ => Some(bool_of(made)),
        })
    }

    /// The fold of Lucene's `SimpleQueryParser`: operators join the clauses left to right, and another operator
    /// than the one before makes one clause of all there is.
    fn simple(&self, all: &[Item]) -> EsResult<Option<Out>> {
        enum Top {
            None,
            One(Box<Out>),
            Many(Occur, Vec<(Occur, Out)>),
        }
        let default = if self.opts.and { Occur::Must } else { Occur::Should };
        let mut top = Top::None;
        let mut current = None;
        for item in all {
            let (not, node) = match item {
                Item::Nothing => {
                    current = None;
                    continue;
                }
                Item::Op(op) => {
                    // (the first of several operators holds, and one before all clauses joins nothing)
                    if !matches!(top, Top::None) {
                        current = current.or(Some(*op));
                    }
                    continue;
                }
                Item::Clause { not, node } => (*not, node),
            };
            let Some(mut out) = self.expand(node)? else { continue };
            if not {
                out = Out {
                    q: Q::Bool {
                        must: vec![],
                        filter: vec![],
                        should: vec![Q::MatchAll(1.0)],
                        must_not: vec![out.done()],
                        msm: None,
                        boost: 1.0,
                    },
                    boost: 1.0,
                    boolean: true,
                };
            }
            let op = current.take().unwrap_or(default);
            top = match top {
                Top::None => Top::One(Box::new(out)),
                Top::One(first) => Top::Many(op, vec![(op, *first), (op, out)]),
                Top::Many(last, mut clauses) if last == op => {
                    clauses.push((op, out));
                    Top::Many(op, clauses)
                }
                Top::Many(_, clauses) => Top::Many(op, vec![(op, bool_of(clauses)), (op, out)]),
            };
        }
        Ok(match top {
            Top::None => None,
            Top::One(out) => Some(*out),
            Top::Many(_, clauses) => Some(bool_of(clauses)),
        })
    }

    fn expand(&self, n: &Node) -> EsResult<Option<Out>> {
        self.count(1)?;
        match self.meta(n)? {
            Some(out) => Ok(Some(out)),
            None => self.expand_mapped(n),
        }
    }

    /// What a clause is for the fields of the mapping.
    fn expand_mapped(&self, n: &Node) -> EsResult<Option<Out>> {
        let o = self.opts;
        Ok(match n {
            // (`*` in named fields: the documents that have one of them)
            Node::Wildcard { field: None, pattern } if pattern == "*" => {
                let named = |(f, _): &(String, f32)| f.contains('*') || f == crate::query::OWN_FIELDS;
                if o.simple || o.fields.iter().any(named) {
                    return Ok(Some(Out::of(Q::MatchAll(1.0))));
                }
                let fields = self.fields(&None)?;
                self.count(fields.len())?;
                let one = |(f, b): &(&FieldDef, f32)| Q::Exists {
                    field: f.path.clone(),
                    boost: *b,
                };
                let mut queries: Vec<Q> = fields.iter().map(one).collect();
                Some(Out::of(match queries.len() {
                    0 => Q::MatchNone,
                    1 => queries.swap_remove(0),
                    _ => Q::DisMax {
                        queries,
                        tie: o.tie_breaker.unwrap_or(0.0),
                        boost: 1.0,
                    },
                }))
            }
            Node::MatchAll => Some(Out::of(Q::MatchAll(1.0))),
            Node::MatchNone => Some(Out::of(Q::MatchNone)),
            Node::Kql(k) => Some(Out::of(k.expand(self.mapping)?)),
            // (an object is there with any of its fields)
            Node::Exists(field) if self.mapping.objects.contains(&**field) => {
                self.count(1)?;
                Some(Out::of(Q::Exists {
                    field: field.to_string(),
                    boost: 1.0,
                }))
            }
            Node::Exists(field) => {
                let fields = self.mapping.matching(field);
                let n = fields.len();
                // (a clause for each: only their number is limited, as in Lucene)
                const MOST: usize = crate::query::limits::MAX_CLAUSE_COUNT;
                if n > MOST {
                    return Err(EsError::illegal(format!(
                        "field expansion matches too many fields, limit: {MOST}, got: {n}"
                    )));
                }
                self.count(n)?;
                let mut should: Vec<Q> = fields
                    .iter()
                    .map(|f| Q::Exists {
                        field: f.path.clone(),
                        boost: 1.0,
                    })
                    .collect();
                Some(Out::of(match should.len() {
                    0 => Q::MatchNone,
                    1 => should.remove(0),
                    _ => Q::Bool {
                        must: vec![],
                        filter: vec![],
                        should,
                        must_not: vec![],
                        msm: None,
                        boost: 1.0,
                    },
                }))
            }
            Node::Boost(inner, b) => match self.expand(inner)? {
                Some(x) => Some(Out {
                    boost: crate::query::valid_boost(x.boost * b, "query")?,
                    ..x
                }),
                None => None,
            },
            Node::Text { field, text } | Node::Words { field, text } if o.phrase => {
                self.phrase(field, text, None, false)?
            }
            Node::Text { field, text } | Node::Words { field, text } => self.text(field, text)?,
            Node::Phrase { field, text, slop } => self.phrase(field, text, *slop, true)?,
            Node::Prefix { field, value } => self.over_fields(self.fields(field)?, Kind::Pattern, |f| {
                Ok(match self.patterned(f, "prefix")? {
                    false => Leaf::Misfit,
                    true => Leaf::Is(Q::Prefix {
                        field: f.path.clone(),
                        value: normalized(f, value),
                        boost: 1.0,
                    }),
                })
            })?,
            Node::Wildcard { field, pattern } => {
                // (one for the fields of text and one for the others, however many there are)
                let made = [std::cell::OnceCell::new(), std::cell::OnceCell::new()];
                let new = |f| Arc::new(crate::multiterm::TermMatcher::wildcard(&normalized(f, pattern), false));
                self.over_fields(self.fields(field)?, Kind::Pattern, |f| {
                    Ok(match self.patterned(f, "wildcard")? {
                        false => Leaf::Misfit,
                        true => Leaf::Is(Q::MultiTerm {
                            field: f.path.clone(),
                            matcher: made[usize::from(f.ty.is_text())].get_or_init(|| new(f)).clone(),
                            name: "wildcard",
                            boost: 1.0,
                        }),
                    })
                })?
            }
            Node::Regex { field, pattern } => {
                let effort = self.opts.effort.unwrap_or(crate::multiterm::EFFORT);
                let matcher = match crate::multiterm::TermMatcher::regexp_within(pattern, false, effort) {
                    Err(e) if self.opts.lenient && e.status == 400 => return Ok(Some(Out::of(Q::MatchNone))),
                    m => Arc::new(m?),
                };
                self.over_fields(self.fields(field)?, Kind::Pattern, |f| {
                    Ok(match self.patterned(f, "regexp")? {
                        false => Leaf::Misfit,
                        true => Leaf::Is(Q::MultiTerm {
                            field: f.path.clone(),
                            matcher: matcher.clone(),
                            name: "regexp",
                            boost: 1.0,
                        }),
                    })
                })?
            }
            Node::Fuzzy { field, term, edits } => self.over_fields(self.fields(field)?, Kind::Pattern, |f| {
                Ok(match self.patterned(f, "fuzzy")? {
                    false => Leaf::Misfit,
                    true => Leaf::Is(Q::Fuzzy {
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
                    }),
                })
            })?,
            Node::Range { field, lo, hi } => self.over_fields(self.fields(field)?, Kind::Pattern, |f| {
                let bound = |b: &Option<(String, bool)>| -> EsResult<Option<Option<(J, bool)>>> {
                    Ok(match b {
                        None => Some(None),
                        Some((v, inc)) => self.typed(f, &normalized(f, v))?.map(|j| Some((j, *inc))),
                    })
                };
                let (Some(lo), Some(hi)) = (bound(lo)?, bound(hi)?) else {
                    return Ok(Leaf::Misfit);
                };
                let pick = |b: &Option<(J, bool)>, inclusive: bool| {
                    b.as_ref().filter(|(_, inc)| *inc == inclusive).map(|(v, _)| v.clone())
                };
                Ok(Leaf::Is(Q::Range {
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
            Node::Group(all) => self.group(all)?,
            Node::Simple(all) => self.simple(all)?,
        })
    }
}

fn bool_of(clauses: Vec<(Occur, Out)>) -> Out {
    let (mut must, mut should, mut must_not) = (vec![], vec![], vec![]);
    for (occur, out) in clauses {
        match occur {
            Occur::Must => must.push(out.done()),
            Occur::Should => should.push(out.done()),
            Occur::MustNot => must_not.push(out.done()),
        }
    }
    // a query of exclusions alone means "everything except" (Elasticsearch fixes pure negatives)
    // (as a filter: the documents score 0)
    let filter = match must.is_empty() && should.is_empty() {
        true => vec![Q::MatchAll(1.0)],
        false => vec![],
    };
    Out {
        q: Q::Bool {
            must,
            filter,
            should,
            must_not,
            msm: None,
            boost: 1.0,
        },
        boost: 1.0,
        boolean: true,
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

/// Pattern terms are not analyzed; for analyzed text they are lower-cased like the indexed terms
/// (the normalization Elasticsearch applies to wildcard, prefix and fuzzy terms of a text field). What the
/// normalizer of a keyword field makes of a pattern is for the query to know: it is the same without a query
/// string.
fn normalized(f: &FieldDef, s: &str) -> String {
    if f.ty.is_text() {
        s.to_lowercase()
    } else {
        s.to_string()
    }
}

/// Turns a parsed query string into ordinary queries for an index with this mapping.
pub fn expand(ast: &Node, opts: &Opts, mapping: &Mapping, words: &dyn Words) -> EsResult<Q> {
    let name = if opts.simple {
        "simple_query_string"
    } else {
        "query_string"
    };
    for (what, a) in [("analyzer", &opts.analyzer), ("quote_analyzer", &opts.quote_analyzer)] {
        if let Some(a) = a.as_ref().filter(|a| !words.knows(a)) {
            return Err(EsError::new(
                400,
                "query_shard_exception",
                format!("[{name}] {what} [{a}] not found"),
            ));
        }
    }
    let out = Expander {
        mapping,
        opts,
        words,
        known: Default::default(),
        made: Default::default(),
    }
    .expand(ast)?;
    let Some(mut out) = out else { return Ok(Q::MatchNone) };
    // minimum_should_match is for the optional clauses of the query as a whole, under its `^boost` too
    // (simple_query_string has no such boosts: only that of a field, which hides the clauses)
    if out.boolean && (!opts.simple || out.boost == 1.0) {
        if let Q::Bool { msm, .. } | Q::Match { msm, .. } = &mut out.q {
            *msm = opts.msm.clone();
        }
    }
    Ok(with_boost(out.done(), opts.boost))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qs(text: &str) -> Result<Node, String> {
        let toks = match crate::qsyntax::read(text) {
            Read::Tokens(toks) => toks,
            Read::Bad(e) => return Err(e.message),
            Read::Deep => return Err("too deep".into()),
        };
        let mut p = Classic {
            toks,
            at: 0,
            allow_leading: true,
            compares: true,
            depth: 0,
            clauses: 0,
        };
        p.query(None)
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

    /// A text without the word `the`, a field for each name a query says.
    struct Plain;

    impl Words for Plain {
        fn graph(&self, _: &FieldDef, text: &str, _: Option<&str>) -> EsResult<Vec<Vec<Vec<String>>>> {
            let words = text.split(|c: char| !c.is_alphanumeric());
            Ok(words
                .filter(|w| !w.is_empty() && *w != "the")
                .map(|w| vec![vec![w.to_string()]])
                .collect())
        }
        fn analyzer<'x>(&self, _: &'x FieldDef) -> std::borrow::Cow<'x, str> {
            "plain".into()
        }
        fn knows(&self, _: &str) -> bool {
            true
        }
    }

    /// A query as Lucene prints it.
    fn shown(q: &Q, top: bool) -> String {
        let of = |field: &str| {
            if field == "t" {
                String::new()
            } else {
                format!("{field}:")
            }
        };
        match q {
            Q::MatchAll(_) => "*:*".into(),
            Q::MatchNone => "none".into(),
            Q::Match { field, query, msm, .. } => {
                let msm = msm.as_ref().map_or(String::new(), |m| format!("~{m}"));
                match query.contains(' ') {
                    true => format!("{}<{query}>{msm}", of(field)),
                    false => format!("{}{query}{msm}", of(field)),
                }
            }
            Q::Term { field, value, .. } => format!("{}{}", of(field), value.as_str().unwrap()),
            Q::MatchPhrase { field, query, slop, .. } => format!("{}\"{query}\"~{slop}", of(field)),
            Q::Prefix { field, value, .. } => format!("{}{value}*", of(field)),
            Q::Fuzzy { field, value, fuzz, .. } => match fuzz {
                Fuzz::Fixed(n) => format!("{}{value}~{n}", of(field)),
                _ => format!("{}{value}~", of(field)),
            },
            Q::DisMax { queries, .. } => {
                let all: Vec<String> = queries.iter().map(|q| shown(q, false)).collect();
                format!("({})", all.join(" | "))
            }
            Q::Bool {
                must,
                filter,
                should,
                must_not,
                msm,
                boost,
            } => {
                let mut all = Vec::new();
                for (sign, part) in [("+", must), ("#", filter), ("", should), ("-", must_not)] {
                    all.extend(part.iter().map(|q| format!("{sign}{}", shown(q, false))));
                }
                let mut out = all.join(" ");
                if !top || *boost != 1.0 || msm.is_some() {
                    out = format!("({out})");
                }
                if let Some(m) = msm {
                    out += &format!("~{m}");
                }
                if *boost != 1.0 {
                    out += &format!("^{boost}");
                }
                out
            }
            other => format!("{other:?}"),
        }
    }

    fn made(kind: &str, body: J) -> String {
        let text = |f: &str| (f.to_string(), json!({"type": "text"}));
        let fields: serde_json::Map<String, J> = ["t", "u", "title"].into_iter().map(text).collect();
        let mapping = Mapping::from_json(&json!({ "properties": fields })).unwrap();
        let q = match kind {
            "simple" => parse_simple_query_string(&body),
            _ => parse_query_string(&body),
        };
        match q {
            Ok(Q::QueryString { ast, opts }) => match expand(&ast, &opts, &mapping, &Plain) {
                Ok(q) => shown(&q, true),
                Err(e) => e.reason,
            },
            Ok(_) => unreachable!(),
            Err(e) => e.reason,
        }
    }

    fn classic(text: &str, and: bool) -> String {
        let op = if and { "and" } else { "or" };
        made("", json!({"query": text, "fields": ["t"], "default_operator": op}))
    }

    #[test]
    fn words_and_operators() {
        for (text, or, and) in [
            // adjacent words are one text for the analyzer
            ("quick brown fox", "<quick brown fox>", "<quick brown fox>"),
            ("a AND b", "+a +b", "+a +b"),
            ("a OR b", "a b", "a b"),
            ("a && b || c", "+a +b c", "+a b c"),
            ("+a -b c", "+a c -b", "+a +c -b"),
            ("a NOT b", "a -b", "+a -b"),
            ("NOT a", "#*:* -a", "#*:* -a"),
            ("+a b", "+a b", "+a +b"),
            ("a", "a", "a"),
            ("((a))", "a", "a"),
            // an operator takes the word next to it out of the words before
            ("a b AND c", "+b +c a", "+a +b +c"),
            ("a b OR c", "a b c", "+a b c"),
            ("a b AND c d e", "+b +c a <d e>", "+a +b +c +<d e>"),
            ("a b NOT c", "<a b> -c", "+<a b> -c"),
            ("a b OR c^2 d", "a b (+c)^2 d", "+a +d b (+c)^2"),
            // a word the analyzer drops is no clause, an operator before it still tells of the clause before
            ("the AND b", "+b", "+b"),
            ("b AND the", "b", "b"),
            ("b AND the AND c", "+b +c", "+b +c"),
            ("(the) AND \"the\" AND b", "+b", "+b"),
            ("NOT the", "none", "none"),
            ("the", "none", "none"),
            ("", "none", "none"),
        ] {
            assert_eq!(classic(text, false), or, "{text}");
            assert_eq!(classic(text, true), and, "and: {text}");
        }
    }

    /// Words of one field were one query that did not hear of `minimum_should_match`, and a boosted query lost its
    /// boost to it.
    #[test]
    fn minimum_should_match_is_for_the_clauses_of_the_query() {
        let of = |text: &str, fields: J| {
            made(
                "",
                json!({"query": text, "fields": fields, "minimum_should_match": 2, "boost": 3}),
            )
        };
        for (text, one, two) in [
            ("a b c", "(+<a b c>~2)^3", "(+(<a b c> | u:<a b c>))^3"),
            ("a b OR c", "(+(a b c)~2)^3", "(+((a | u:a) (b | u:b) (c | u:c))~2)^3"),
            ("+a b c", "(+(+a b c)~2)^3", "(+(+(a | u:a) (<b c> | u:<b c>))~2)^3"),
            ("a^2", "(+(+a~2)^2)^3", "(+(+(a | u:a))^2)^3"),
            ("(a b)^2", "(+(+(a b)~2)^2)^3", "(+(+(<a b> | u:<a b>))^2)^3"),
            ("a*", "(+a*)^3", "(+(a* | u:a*))^3"),
            ("(a b) c", "(+((a b) c)~2)^3", "(+((<a b> | u:<a b>) (c | u:c))~2)^3"),
        ] {
            assert_eq!(of(text, json!(["t"])), one, "{text}");
            assert_eq!(of(text, json!(["t", "u"])), two, "two fields: {text}");
        }
        let simple = |text: &str, field: &str| {
            made(
                "simple",
                json!({"query": text, "fields": [field], "minimum_should_match": 2}),
            )
        };
        assert_eq!(simple("a b c", "t"), "(a b c)~2");
        assert_eq!(simple("a-b", "t"), "a-b~2");
        // (the boost of the field hides the clauses)
        assert_eq!(simple("a-b", "t^2"), "(+a-b)^2");
        assert_eq!(simple("-a", "t"), "(*:* -a)~2");
    }

    /// A pattern no field fits went over the whole mapping for each clause and was not counted.
    #[test]
    fn clauses_without_a_field_are_counted() {
        let clauses = |n: usize| classic(&r"zz\*:a ".repeat(n), false);
        assert_eq!(clauses(1000).len(), "none ".len() * 1000 - 1);
        assert_eq!(classic(r"zz\*:a zz\*:b", false), "none none");
        let nested = format!("{}a{}", "(".repeat(60), ")".repeat(60));
        assert_eq!(classic(&nested, false), "a");
    }

    #[test]
    fn parameters() {
        let q = |more: J| {
            let mut body = json!({"query": "\"a b\" c", "fields": ["t"]});
            body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            (made("", body.clone()), made("simple", body))
        };
        assert_eq!(q(json!({})).0, "\"a b\"~0 c");
        assert_eq!(
            q(json!({"quote_field_suffix": "itle"})),
            ("title:\"a b\"~0 c".into(), "title:\"a b\"~0 c".into())
        );
        assert_eq!(q(json!({"quote_field_suffix": "x"})).0, "\"a b\"~0 c");
        assert_eq!(q(json!({"escape": true})).0, "<\"a b\" c>");
        assert_eq!(
            q(json!({"escape": true})).1,
            "[simple_query_string] unsupported field [escape]"
        );
        assert_eq!(
            q(json!({"flags": "OR"})).0,
            "[query_string] query does not support [flags]"
        );
        assert_eq!(q(json!({"flags": "OR|x"})).1, "Unknown simple_query_string flag [x]");
    }

    #[test]
    fn fields_groups_and_leaves() {
        assert_eq!(qs("title:fox").unwrap(), ft("title", "fox"));
        // whitespace around the colon; the field covers the first word only
        assert_eq!(qs("title: fox").unwrap(), ft("title", "fox"));
        assert_eq!(qs("title :\tfox").unwrap(), ft("title", "fox"));
        assert_eq!(
            qs("title: quick brown fox").unwrap(),
            Node::Group(vec![
                (Conj::None, Mods::None, ft("title", "quick")),
                (
                    Conj::None,
                    Mods::None,
                    Node::Words {
                        field: None,
                        text: "brown fox".into()
                    }
                )
            ])
        );
        assert_eq!(
            qs("title: (quick OR brown)").unwrap(),
            qs("title:(quick OR brown)").unwrap()
        );
        assert_eq!(classic("_exists_: title", false), classic("title:*", false));
        assert_eq!(classic("title:(quick OR brown)", false), "title:quick title:brown");
        assert_eq!(classic("(a OR b) AND c", false), "+(a b) +c");
        assert_eq!(
            qs(r#"title:"quick fox"~2"#).unwrap(),
            Node::Phrase {
                field: Some("title".into()),
                text: "quick fox".into(),
                slop: Some(2)
            }
        );
        assert_eq!(
            qs("qu*").unwrap(),
            Node::Prefix {
                field: None,
                value: "qu".into()
            }
        );
        assert_eq!(
            qs("q?ick*x").unwrap(),
            Node::Wildcard {
                field: None,
                pattern: "q?ick*x".into()
            }
        );
        assert_eq!(qs(r"a\*b").unwrap(), t("a*b"));
        // an escaped wildcard is a character of a prefix; in a pattern the matcher understands the escape
        assert_eq!(
            qs(r"a\*b*").unwrap(),
            Node::Prefix {
                field: None,
                value: "a*b".into()
            }
        );
        assert_eq!(
            qs(r"a\*\b?").unwrap(),
            Node::Wildcard {
                field: None,
                pattern: r"a\*b?".into()
            }
        );
        // (which documents have any of the fields: those are known later)
        let any = Node::Wildcard {
            field: None,
            pattern: "*".into(),
        };
        assert_eq!(qs("*").unwrap(), any);
        assert_eq!(qs("*:*").unwrap(), Node::MatchAll);
        assert_eq!(qs("title:*").unwrap(), Node::Exists("title".into()));
        assert_eq!(classic("_exists_:\"title\"", false), classic("title:*", false));
        assert_eq!(classic("_exists_:t*", false), "none");
        assert_eq!(
            qs("/joh?n(ath[oa]n)/").unwrap(),
            Node::Regex {
                field: None,
                pattern: "joh?n(ath[oa]n)".into()
            }
        );
        assert_eq!(
            qs("quikc~").unwrap(),
            Node::Fuzzy {
                field: None,
                term: "quikc".into(),
                edits: None
            }
        );
        assert_eq!(
            qs("quikc~1").unwrap(),
            Node::Fuzzy {
                field: None,
                term: "quikc".into(),
                edits: Some(1)
            }
        );
        assert_eq!(qs("fox^2").unwrap(), Node::Boost(Box::new(t("fox")), 2.0));
        assert_eq!(classic(r"a\:b c\-d", false), "<a:b c-d>");
        // a boosted word does not join its neighbours
        assert_eq!(classic("a^2 b", false), "(+a)^2 b");
    }

    /// The words, operators, suffixes and escapes of a query, as Elasticsearch 9.5.7 reads them.
    #[test]
    fn tokens_are_those_of_lucene() {
        for (text, same) in [
            ("fox ~1", "fox~1"),
            ("fox^2~1", "fox~1^2"),
            ("fox^2 ~1", "fox~1^2"),
            ("fo*~1", "fo*"),
            ("f?x ~ ^3", "f?x^3"),
            ("/fo./^2~1", "/fo./^2"),
            (r#""quick fox" ~1"#, r#""quick fox"~1"#),
            (r#""quick fox"^2~1"#, r#""quick fox"~1^2"#),
            (r#""a" AND"b""#, r#""a" AND "b""#),
            (r#"a NOT"b""#, r#"a NOT "b""#),
            ("a OR[b TO c]", "a OR [b TO c]"),
            ("a AND/b/", "a AND /b/"),
            // (the longest token is taken)
            ("a &&b", r"a \&\&b"),
            ("a AND+b", "a AND\\+b"),
            ("a\u{a0}b", "a\\\u{a0}b"),
            ("a\u{b}b", "a\\\u{b}b"),
            ("a\u{3000}b", "a b"),
            (r"\u0041", "A"),
            (r#""\u0041""#, r#""A""#),
            (r"\uD83D\uDE00", "😀"),
            (r"k\u003a:x", r"k\::x"),
            (r"[\u0041 TO b]", "[A TO b]"),
            (r#"[a\"b TO c]"#, r#"["a\"b" TO "c"]"#),
            (">=10", "[10 TO *]"),
            ("<10^3", "[* TO 10}^3"),
            ("> 5", r#"{" 5" TO *]"#),
            (">5 6 7", r#"{"5 6 7" TO *]"#),
            ("k:>a b", "k:{a TO *] b"),
            (r"k:\>5", "k:{5 TO *]"),
            (r"k:>=\=5", "k:[=5 TO *]"),
            ("(a) - b", r#"(a) "-" b"#),
        ] {
            let (a, b) = (qs(text).unwrap(), qs(same).unwrap());
            // (`-` is a word there and a phrase here)
            let shown = |n: Node| format!("{n:?}").replace("Phrase", "Text").replace(", slop: None", "");
            assert_eq!(shown(a), shown(b), "{text}");
        }
        assert_eq!(qs(">").unwrap(), t(">"));
        assert_eq!(classic(">5", false), ">5");
        for (bad, why) in [
            (r"\u41", "Truncated Unicode escape sequence."),
            (r"\u00zz", "Non-hex character in Unicode escape sequence: z"),
            (r#"t:["a b\" TO c]"#, "Term can not end with escape character."),
            (r"[a\ TO b]", "Term can not end with escape character."),
        ] {
            assert_eq!(qs(bad).unwrap_err(), why, "{bad}");
        }
        // (a word before `*` is a clause of its own, as one before an operator)
        for (text, clauses) in [
            ("a b *", 3),
            ("a b (c)", 2),
            ("a b c*", 2),
            ("- a b", 2),
            ("a b - c d", 3),
        ] {
            assert!(
                matches!(qs(text).unwrap(), Node::Group(all) if all.len() == clauses),
                "{text}"
            );
        }
    }

    /// A parameter of another type is refused; a boost that two make is a number.
    #[test]
    fn parameters_are_of_their_types() {
        let of = |more: J| {
            let mut body = json!({"query": "fox"});
            body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            body
        };
        let why = |more: J| parse_query_string(&of(more)).err().map(|e| e.reason);
        for key in [
            "default_field",
            "analyzer",
            "quote_analyzer",
            "quote_field_suffix",
            "type",
            "time_zone",
        ] {
            let no = format!("[query_string] query does not support [{key}]");
            assert_eq!(why(json!({key: ["t"]})), Some(no), "{key}");
            let no = format!("[query_string] unknown token [VALUE_NULL] after [{key}]");
            assert_eq!(why(json!({key: null})), Some(no), "{key}");
        }
        for v in [json!(5), json!("t"), json!({})] {
            assert!(
                why(json!({"fields": v})).is_some() && parse_simple_query_string(&of(json!({"fields": v}))).is_err()
            );
        }
        assert!(why(json!({"time_zone": 3})).is_some());
        assert_eq!(why(json!({"query": 2024, "default_field": 5})), None);
        assert!(parse_simple_query_string(&json!({"query": true})).is_ok());
        assert!(why(json!({"query": null})).is_some() && why(json!({"query": ["a"]})).is_some());

        let boosted = |fields: J| made("", json!({"query": "a", "fields": fields}));
        assert_eq!(boosted(json!(["t^2", "t^3"])), "(+a)^3");
        assert_eq!(boosted(json!(["t^3", "t"])), "(+a)^3");
        assert_eq!(boosted(json!(["t^2", "t*^3"])), "((+a)^6 | (+title:a)^3)");
        let infinite = "boost must be a positive float, got Infinity";
        assert_eq!(
            boosted(json!(["t^1e30", "t*^1e30"])),
            format!("failed to create query: {infinite}")
        );
        let big = format!("1{}", "0".repeat(30));
        assert_eq!(classic(&format!("((a^0 b)^{big})^{big}"), false), infinite);
    }

    #[test]
    fn ranges() {
        let r = |lo: Option<(&str, bool)>, hi: Option<(&str, bool)>| Node::Range {
            field: Some("n".into()),
            lo: lo.map(|(v, i)| (v.to_string(), i)),
            hi: hi.map(|(v, i)| (v.to_string(), i)),
        };
        assert_eq!(qs("n:[1 TO 5]").unwrap(), r(Some(("1", true)), Some(("5", true))));
        assert_eq!(qs("n:{1 TO 5}").unwrap(), r(Some(("1", false)), Some(("5", false))));
        assert_eq!(qs("n:[1 TO 5}").unwrap(), r(Some(("1", true)), Some(("5", false))));
        assert_eq!(qs("n:[* TO 5]").unwrap(), r(None, Some(("5", true))));
        assert_eq!(qs("n:>=10").unwrap(), r(Some(("10", true)), None));
        assert_eq!(qs("n:<10").unwrap(), r(None, Some(("10", false))));
        assert_eq!(
            qs(r#"d:["2026-01-01 10:00" TO *]"#).unwrap(),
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
            assert!(qs(bad).is_err(), "{bad}");
        }
        assert!(qs(&"(".repeat(100)).is_err());
    }

    fn simple_with(text: &str, and: bool, flags: J) -> String {
        let op = if and { "and" } else { "or" };
        made(
            "simple",
            json!({"query": text, "fields": ["t"], "default_operator": op, "flags": flags}),
        )
    }

    #[test]
    fn simple_deep_nesting_is_an_error() {
        let deep = "[simple_query_string] query nests deeper than 256 levels";
        let nested = |n: usize| format!("{}a{}", "(".repeat(n), ")".repeat(n));
        assert_eq!(simple_with(&nested(100_000), false, json!("ALL")), deep);
        assert_eq!(simple_with(&"a +b |".repeat(1_000), false, json!("ALL")), deep);
        assert_eq!(simple_with(&nested(100), false, json!("ALL")), "a");
        // (never closed: they are not there)
        assert_eq!(
            simple_with(&format!("{}a", "(".repeat(100_000)), false, json!("ALL")),
            "a"
        );
        assert_eq!(
            simple_with(&format!("{}a", "\"(".repeat(100_001)), false, json!("NONE")).len(),
            200_003
        );
        assert!(!simple_with(&"(a +b | c)".repeat(100), false, json!("ALL")).contains("deeper"));
    }

    /// As Lucene's `SimpleQueryParser` folds them, compared with Elasticsearch 9.5.7.
    #[test]
    fn simple_syntax() {
        for (text, or, and) in [
            ("a b", "a b", "+a +b"),
            ("a + b", "+a +b", "+a +b"),
            ("a | b", "a b", "a b"),
            // an operator change starts a new level
            ("a + b | c", "(+a +b) c", "(+a +b) c"),
            // the first clause has no operator: what follows a group does not join it
            ("(a + b) | c", "(+a +b) c", "(+a +b) c"),
            ("(a | b) c", "(a b) c", "+(a b) +c"),
            ("-a b", "(*:* -a) b", "+(*:* -a) +b"),
            ("a -b", "a (*:* -b)", "+a +(*:* -b)"),
            ("--a", "a", "a"),
            // nothing may stand between `-` and its clause
            ("a - b", "a b", "+a +b"),
            ("a | - b", "a b", "a b"),
            ("a -() b", "a b", "+a +b"),
            // the first of several operators holds, one before all clauses joins nothing
            ("a + | b", "+a +b", "+a +b"),
            ("+ a b", "a b", "+a +b"),
            // an empty group or phrase takes the operator before it
            ("a + () b", "a b", "+a +b"),
            ("a + \"\" b", "a b", "+a +b"),
            // a `)` too many is not there, neither is what is never closed
            ("a) b", "a b", "+a +b"),
            (")a b", "a b", "+a +b"),
            ("(a)) b", "a b", "+a +b"),
            ("(a b", "a b", "+a +b"),
            ("a \"b", "a b", "+a +b"),
            ("\"a b\"~2 c", "\"a b\"~2 c", "+\"a b\"~2 +c"),
            ("\"a \\\" b\"", "\"a \" b\"~0", "\"a \" b\"~0"),
            ("qu* a\\*", "qu* a*", "+qu* +a*"),
            ("quikc~1 fox~ a~0 b~x", "quikc~1 fox~2 a b", "+quikc~1 +fox~2 +a +b"),
            // a word the analyzer drops is no clause and leaves the operator to the next
            ("a + the b", "+a +b", "+a +b"),
            ("the + a b", "a b", "+a +b"),
            ("-the", "none", "none"),
            ("*", "*:*", "*:*"),
            (")", "none", "none"),
            ("", "none", "none"),
        ] {
            assert_eq!(simple_with(text, false, json!("ALL")), or, "{text}");
            assert_eq!(simple_with(text, true, json!("ALL")), and, "and: {text}");
        }
        for (flags, text, want) in [
            (json!("NONE"), "a + b", "<a + b>"),
            (json!("OR|WHITESPACE"), "a | b +c", "a b +c"),
            (json!("or|and"), "a | b", "<a > < b>"),
            (json!(1 << 2), "a|b", "a b"),
            (json!(-1), "a + b", "+a +b"),
        ] {
            assert_eq!(simple_with(text, false, flags), want, "{text}");
        }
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
