//! Full text in ES|QL: `MATCH`, `:`, `MATCH_PHRASE`, `QSTR`, `KQL` and `SCORE`.
//!
//! A call about a field of an index becomes a query ([`E::Asked`]), never something that is worked out from the values
//! of a row. A condition made of such calls alone goes into the search of the shards ([`exact`]); within others a call
//! is a question that the shards answer for every row ([`super::rows::Asked`]): [`settle`] puts the column of the
//! answers into the steps of the plan and the calls become looks at it. `MATCH` of what no index has compares values.
//!
//! `_score` is what the conditions that find a row give: of the search as Lucene adds them up (a `float`), and of the
//! conditions that Elasticsearch cannot push into it as sums of the calls that match (a `double`), which is also what
//! `SCORE` is.

use super::parse::{written_plain, Ast, Cmd, Field, Node};
use super::{fold, rows, unsupported, verification, Col, Ctx, Fun, Origin, Plan, Src, Step, Ty, Warnings, E, V};
use crate::error::{EsError, EsResult};
use serde_json::{json, Value as J};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The field of an index that a column is.
#[derive(Clone, Debug)]
pub(super) struct Indexed {
    pub name: Arc<str>,
    pub how: Known,
}

/// How a column came to be one of an index.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Known {
    Own,
    Renamed,
    /// `EVAL a = b`
    Copied,
    /// it is that of several queries, each of which has its own
    United,
}

/// What `MATCH` looks for in values that no index has.
#[derive(Debug)]
pub(super) enum Sought {
    Value(V),
    /// one of these words, as the analyzer `standard` makes them
    Words(HashSet<String>),
}

impl Sought {
    pub fn is_in(&self, v: &V) -> bool {
        match (self, v) {
            (_, V::Null) => false,
            (s, V::M(all)) => all.iter().any(|v| s.is_in(v)),
            (s, V::Of(_, v)) => s.is_in(v),
            (Sought::Value(x), v) => super::cmp_v(x, v).is_eq(),
            (Sought::Words(words), V::S(text)) => {
                crate::util::paced(1 + text.len() / 16);
                crate::analysis::shared("standard")
                    .is_some_and(|a| a.analyze(text).iter().any(|t| words.contains(&t.term)))
            }
            _ => false,
        }
    }
}

thread_local! {
    /// What is wrong with a call that is told of only when nothing is wrong with its place.
    static LATER: RefCell<Option<EsError>> = const { RefCell::new(None) };
}

fn later(e: EsError) {
    LATER.with(|l| {
        l.borrow_mut().get_or_insert(e);
    });
}

/// Takes what was put off.
pub(super) fn put_off() -> Option<EsError> {
    LATER.with(|l| l.borrow_mut().take())
}

const TAKEN: &str =
    "boolean, date_nanos, datetime, double, integer, ip, keyword, long, null, text, unsigned_long, version";
const SOUGHT: &str = "boolean, date_nanos, datetime, double, integer, ip, keyword, long, unsigned_long, version";

#[derive(Clone, Copy)]
enum Kind {
    Text,
    Bool,
    Float,
    Int,
}

/// The options of the calls, in the order Elasticsearch tells of them.
const MATCH: [(&str, Kind); 12] = [
    ("fuzziness", Kind::Text),
    ("fuzzy_rewrite", Kind::Text),
    ("fuzzy_transpositions", Kind::Bool),
    ("analyzer", Kind::Text),
    ("zero_terms_query", Kind::Text),
    ("lenient", Kind::Bool),
    ("prefix_length", Kind::Int),
    ("minimum_should_match", Kind::Text),
    ("auto_generate_synonyms_phrase_query", Kind::Bool),
    ("operator", Kind::Text),
    ("boost", Kind::Float),
    ("max_expansions", Kind::Int),
];
const PHRASE: [(&str, Kind); 4] = [
    ("slop", Kind::Int),
    ("zero_terms_query", Kind::Text),
    ("analyzer", Kind::Text),
    ("boost", Kind::Float),
];
const KQL: [(&str, Kind); 4] = [
    ("case_insensitive", Kind::Bool),
    ("time_zone", Kind::Text),
    ("default_field", Kind::Text),
    ("boost", Kind::Float),
];
const QSTR: [(&str, Kind); 20] = [
    ("time_zone", Kind::Text),
    ("fuzzy_prefix_length", Kind::Int),
    ("boost", Kind::Float),
    ("phrase_slop", Kind::Int),
    ("default_field", Kind::Text),
    ("minimum_should_match", Kind::Text),
    ("rewrite", Kind::Text),
    ("analyze_wildcard", Kind::Bool),
    ("fuzzy_max_expansions", Kind::Int),
    ("default_operator", Kind::Text),
    ("fuzziness", Kind::Text),
    ("fuzzy_transpositions", Kind::Bool),
    ("enable_position_increments", Kind::Bool),
    ("analyzer", Kind::Text),
    ("lenient", Kind::Bool),
    ("auto_generate_synonyms_phrase_query", Kind::Bool),
    ("max_determinized_states", Kind::Int),
    ("quote_field_suffix", Kind::Text),
    ("quote_analyzer", Kind::Text),
    ("allow_leading_wildcard", Kind::Bool),
];

/// The name of a call of full text as messages have it.
fn shown(name: &str) -> Option<&'static str> {
    Some(match name.to_ascii_lowercase().as_str() {
        ":" => "[:] operator",
        "match" => "[MATCH] function",
        "match_phrase" => "[MatchPhrase] function",
        "qstr" => "[QSTR] function",
        "kql" => "[KQL] function",
        _ => return None,
    })
}

pub(super) fn knows(name: &str) -> bool {
    name == "score" || shown(name).is_some()
}

fn parts(n: &Node) -> Vec<&Node> {
    match &n.ast {
        Ast::Val(..) | Ast::Str(_) | Ast::Col(_) | Ast::Star | Ast::Options(_) => vec![],
        Ast::Call(_, a) => a.iter().collect(),
        Ast::Bin(_, a, b) => vec![a, b],
        Ast::Not(a) | Ast::Neg(a) | Ast::IsNull(a, _) | Ast::Cast(a, _) | Ast::Like(a, ..) => vec![a],
        Ast::In(a, all) => std::iter::once(&**a).chain(all).collect(),
    }
}

/// Calls `f` with the expression and all it is made of, until it finds something.
fn find<'n, R>(n: &'n Node, f: &mut dyn FnMut(&'n Node, &str) -> Option<R>) -> Option<R> {
    crate::util::paced(1);
    if let Ast::Call(name, _) = &n.ast {
        if let Some(r) = f(n, name) {
            return Some(r);
        }
    }
    parts(n).into_iter().find_map(|p| find(p, f))
}

/// The first call of full text in an expression.
pub(super) fn asks(n: &Node) -> Option<(&Node, &'static str)> {
    find(n, &mut |n, name| Some((n, shown(name)?)))
}

pub(super) fn asks_in(cmd: &Cmd) -> bool {
    matches!(cmd, Cmd::Where(n) if asks(n).is_some())
}

// ---------------------------------------------------------------- the calls

impl Ctx<'_> {
    /// A call of full text.
    pub(super) fn sought(&self, n: &Node, name: &str, args: &[Node], cols: &[Col]) -> EsResult<(E, Ty)> {
        match name {
            "score" => {
                self.arity(n, "score", args.len(), (1, 1))?;
                let (e, _) = self.compile(&args[0], cols)?;
                let e = simplified(e);
                let mut all = given(&e);
                // (what the index does not answer is worked out all the same, and may fail)
                let mut others = Vec::new();
                unasked(&e, &mut others);
                all.extend(others.into_iter().map(|e| {
                    let none = E::Lit(V::D(0.0));
                    E::Case(vec![e.clone(), none.clone(), none], Src { at: 0, end: 0 })
                }));
                return Ok((sum(all, false), Ty::Double));
            }
            "qstr" | "kql" => {
                self.arity(n, name, args.len(), (1, 2))?;
                let text = self.text_sought(n, &args[0], 0, cols, &[Ty::Keyword, Ty::Text], "keyword, text")?;
                let (dsl, known) = match name {
                    "qstr" => ("query_string", &QSTR[..]),
                    _ => ("kql", &KQL[..]),
                };
                let mut q = json!({"query": text.0});
                self.chosen(n, args.get(1), 1, (dsl, "", known), &mut q)?;
                return Ok((E::Asked(Arc::new(json!({dsl: q})), false), Ty::Boolean));
            }
            _ => {}
        }
        let phrase = name == "match_phrase";
        self.arity(n, if phrase { name } else { "match" }, args.len(), (2, 3))?;
        let (e, ty) = self.compile(&args[0], cols)?;
        let fits = match phrase {
            true => matches!(ty, Ty::Keyword | Ty::Text | Ty::Null),
            false => sortable(ty) || matches!(ty, Ty::Text | Ty::Null),
        };
        if !fits {
            let wanted = if phrase { "keyword, null, text" } else { TAKEN };
            return Err(self.type_err(n, "first ", &args[0], ty, wanted));
        }
        let of = [
            Ty::Boolean,
            Ty::DateNanos,
            Ty::Datetime,
            Ty::Double,
            Ty::Integer,
            Ty::Ip,
            Ty::Keyword,
            Ty::Long,
            Ty::UnsignedLong,
            Ty::Version,
        ];
        let (value, literal, asked_ty) = match phrase {
            true => self.text_sought(n, &args[1], 1, cols, &[Ty::Keyword, Ty::Text], "keyword, text")?,
            false => self.text_sought(n, &args[1], 1, cols, &of, SOUGHT)?,
        };
        let mut q = match phrase {
            true => json!({"query": value}),
            false => json!({"query": value, "lenient": true}),
        };
        let known = match phrase {
            true => ("match_phrase", self.text(&args[0]), &PHRASE[..]),
            false => ("match", self.text(&args[0]), &MATCH[..]),
        };
        self.chosen(n, args.get(2), 2, known, &mut q)?;
        if !phrase && !(ty == asked_ty || asked_ty == Ty::Keyword || ty == Ty::Null) {
            let number = |t: Ty| t.numeric() || t == Ty::UnsignedLong;
            let numbers = number(ty) && number(asked_ty);
            if numbers && asked_ty == Ty::UnsignedLong && ty != Ty::UnsignedLong {
                return Err(self.err(
                    n,
                    format!(
                        "first argument of [{}] is [{}] and second is [unsigned_long]. [unsigned_long] can only be operated on together with another [unsigned_long]",
                        self.text(n),
                        ty.name()
                    ),
                ));
            }
            if !numbers {
                let kind = if number(ty) { "numeric" } else { ty.name() };
                return Err(self.err(
                    n,
                    format!(
                        "first argument of [{}] is [{kind}] so second argument must also be [{kind}] but was [{}]",
                        self.text(n),
                        asked_ty.name()
                    ),
                ));
            }
        }
        if ty == Ty::Null {
            return Ok((E::Lit(V::Null), Ty::Boolean));
        }
        let field = indexed(&args[0], ty, cols);
        // (a conversion of a column with another name is that column to the search, and none to the checks)
        let own = field.is_some_and(|f| f.how == Known::Own);
        if field.is_some_and(|f| f.how == Known::United) {
            later(united(self.text(n)));
            return Ok((E::Lit(V::B(false)), Ty::Boolean));
        }
        let what = self.text(&args[0]);
        if phrase {
            let renamed = field.is_some_and(|f| matches!(f.how, Known::Own | Known::Renamed));
            let Some(f) = field.filter(|_| renamed) else {
                // (of several types it is told of without its conversion)
                let what = match &args[0].ast {
                    Ast::Cast(x, _) if several(x, cols) => self.text(x),
                    _ => what,
                };
                later(self.err(
                    &args[0],
                    format!(
                        "[MatchPhrase] function cannot operate on [{what}], which is not a field from an index mapping"
                    ),
                ));
                return Ok((E::Lit(V::B(false)), Ty::Boolean));
            };
            return Ok((
                E::Asked(Arc::new(json!({"match_phrase": {&*f.name: q}})), false),
                Ty::Boolean,
            ));
        }
        if !own {
            if args.get(2).is_some() {
                let what = match &args[0].ast {
                    Ast::Cast(x, _) if several(x, cols) => self.text(x),
                    _ => what,
                };
                later(self.err(
                    &args[0],
                    format!("Options are not supported for [MATCH] function call on non-index-mapped field [{what}]"),
                ));
            }
            let sought = self.value_sought(&literal, asked_ty, ty);
            match (sought, field) {
                (Some(_), Some(_)) => {}
                (Some(s), None) => return Ok((E::Holds(Box::new(e), Arc::new(s)), Ty::Boolean)),
                (None, _) => {
                    later(self.err(
                        &args[1],
                        format!(
                            "[MATCH] query value [{}] does not match the type ([{}]) of non-index-mapped field [{what}]",
                            self.text(&args[1]),
                            ty.name()
                        ),
                    ));
                    return Ok((E::Lit(V::B(false)), Ty::Boolean));
                }
            }
        }
        let name = field.map_or("", |f| &*f.name);
        Ok((E::Asked(Arc::new(json!({"match": {name: q}})), false), Ty::Boolean))
    }

    /// What is looked for: as a query takes it, as it is, and its type.
    fn text_sought(
        &self,
        n: &Node,
        arg: &Node,
        place: usize,
        cols: &[Col],
        of: &[Ty],
        wanted: &str,
    ) -> EsResult<(J, V, Ty)> {
        let which = super::fun::ordinal(place);
        if let Ast::Options(_) = arg.ast {
            return Err(self.err(n, format!("{which}argument of [{}] must be a constant", self.text(n))));
        }
        let (e, ty) = self.compile(arg, cols)?;
        if ty != Ty::Null && !of.contains(&ty) {
            return Err(self.type_err(n, which, arg, ty, wanted));
        }
        let e = fold(e);
        let v = match e {
            E::Lit(V::Null) => {
                return Err(self.err(
                    n,
                    format!(
                        "{which}argument of [{}] cannot be null, received [{}]",
                        self.text(n),
                        self.text(arg)
                    ),
                ))
            }
            // (a list of one is a list here)
            E::Lit(v) if self.text(arg).starts_with('[') && !matches!(v, V::M(_)) => V::M(vec![v]),
            E::Lit(v) => v,
            _ => {
                return Err(self.err(
                    arg,
                    format!(
                        "Query must be a constant string in [{}], found [{}]",
                        self.text(n),
                        self.text(arg)
                    ),
                ))
            }
        };
        let q = match (&v, ty) {
            (V::B(b), _) => json!(b),
            (V::I(i), Ty::Integer | Ty::Long) => json!(i),
            (V::U(u), _) => json!(u),
            (V::D(d), _) if d.is_finite() => json!(d),
            // (a list is the text of its Java object)
            (V::M(all), Ty::Keyword | Ty::Text) => {
                let hex = |v: &V| match v {
                    V::S(s) => {
                        crate::memgov::take(6 * s.len(), "esql"); // (the text grows by doubling)
                        let each = s.bytes().fold(String::new(), |o, b| o + &format!("{b:x} "));
                        format!("[{}]", each.trim_end())
                    }
                    v => written_plain(v),
                };
                let all: Vec<String> = all.iter().map(hex).collect();
                json!(format!("[{}]", all.join(", ")))
            }
            (V::M(_), _) => json!(written_plain(&v)),
            (v, ty) => json!(super::text_of(v, ty)),
        };
        Ok((q, v, ty))
    }

    /// The options of a call into its query.
    fn chosen(
        &self,
        n: &Node,
        arg: Option<&Node>,
        place: usize,
        (dsl, field, known): (&str, &str, &[(&str, Kind)]),
        q: &mut J,
    ) -> EsResult<()> {
        let Some(arg) = arg else { return Ok(()) };
        let which = super::fun::ordinal(place);
        let all = match &arg.ast {
            Ast::Options(all) => all,
            Ast::Val(V::Null, _) => {
                return Err(self.err(
                    n,
                    format!(
                        "{which}argument of [{}] cannot be null, received [{}]",
                        self.text(n),
                        self.text(arg)
                    ),
                ))
            }
            _ => {
                return Err(self.err(
                    n,
                    format!(
                        "{which}argument of [{}] must be a map expression, received [{}]",
                        self.text(n),
                        self.text(arg)
                    ),
                ))
            }
        };
        let names: Vec<&str> = known.iter().map(|k| k.0).collect();
        let inner = all.iter().find(|o| matches!(o.1.ast, Ast::Options(_)));
        if let Some((name, kind)) = inner.and_then(|o| known.iter().find(|k| k.0 == o.0)) {
            let wanted = match kind {
                Kind::Text => "KEYWORD",
                Kind::Bool => "BOOLEAN",
                Kind::Float => "FLOAT",
                Kind::Int => "INTEGER",
            };
            return Err(self.err(
                n,
                format!(
                    "Invalid option [{name}] in [{}], expected a [{wanted}] value",
                    self.text(n)
                ),
            ));
        }
        for (name, v) in self.options(n, all, &names)? {
            let Some((_, kind)) = known.iter().find(|k| k.0 == name) else {
                continue;
            };
            let text = written_plain(&v);
            let made = match (kind, &v) {
                (_, V::Null) => None,
                (Kind::Text, _) => Some(json!(text)),
                (Kind::Bool, V::B(b)) => Some(json!(b)),
                (Kind::Bool, V::S(s)) => match s.to_ascii_lowercase().as_str() {
                    "true" => Some(json!(true)),
                    "false" => Some(json!(false)),
                    _ => None,
                },
                (Kind::Float, V::I(_) | V::U(_) | V::D(_)) => v.f64().map(|d| json!(d)),
                (Kind::Float, V::S(s)) => super::fun::java_f64(s).filter(|d| d.is_finite()).map(|d| json!(d)),
                (Kind::Int, V::I(i)) => i32::try_from(*i).ok().map(|i| json!(i)),
                (Kind::Int, V::S(s)) => s.parse::<i32>().ok().map(|i| json!(i)),
                _ => None,
            };
            let to = match kind {
                Kind::Text => "keyword",
                Kind::Bool => "boolean",
                Kind::Float => "float",
                Kind::Int => "integer",
            };
            let Some(made) = made else {
                return Err(self.err(
                    n,
                    format!(
                        "Invalid option [{name}] in [{}], cannot cast [{text}] to [{to}]",
                        self.text(n)
                    ),
                ));
            };
            if name == "boost" && made.as_f64().is_some_and(|b| b < 0.0) {
                later(EsError::illegal(format!(
                    "negative [boost] are not allowed in [{}], use a value between 0 and 1 to deboost",
                    java(&negative(dsl, field, q), 0)
                )));
            }
            q[name] = made;
        }
        Ok(())
    }

    /// The value looked for as one of the type of the values; none: it cannot be one.
    fn value_sought(&self, v: &V, from: Ty, ty: Ty) -> Option<Sought> {
        if ty == Ty::Text {
            let a = crate::analysis::shared("standard")?;
            let text = super::text_of(v, from);
            return Some(Sought::Words(a.analyze(&text).into_iter().map(|t| t.term).collect()));
        }
        let to = match ty {
            Ty::Keyword => return Some(Sought::Value(v.copy())),
            Ty::Boolean => "to_boolean",
            Ty::Datetime => "to_datetime",
            Ty::DateNanos => "to_date_nanos",
            Ty::Double => "to_double",
            Ty::Integer => "to_integer",
            Ty::Ip => "to_ip",
            Ty::Long => "to_long",
            Ty::UnsignedLong => "to_unsigned_long",
            Ty::Version => "to_version",
            _ => return None,
        };
        if from == ty {
            return Some(Sought::Value(v.copy()));
        }
        // (the text of the call does not matter: what fails is told of otherwise)
        let at = |ast| Node { ast, at: 0, end: 0 };
        let node = at(Ast::Call(to.into(), vec![at(Ast::Val(v.copy(), from))]));
        let (e, _) = self.compile_quietly(&node)?;
        let mut w = Warnings::default();
        let v = super::eval(&e, &[], &mut w);
        (!v.is_null() && w.of.is_empty()).then_some(Sought::Value(v))
    }

    fn compile_quietly(&self, n: &Node) -> Option<(E, Ty)> {
        let Ast::Call(name, args) = &n.ast else { return None };
        let Ast::Val(v, t) = &args[0].ast else { return None };
        self.applied(n, name, vec![(E::Lit(v.copy()), *t, &args[0])]).ok()
    }
}

/// The query that a negative boost is refused for, as Elasticsearch prints it.
fn negative(dsl: &str, field: &str, q: &J) -> J {
    let mut q = q.clone();
    if let Some(m) = q.as_object_mut().filter(|_| dsl == "match") {
        m.remove("lenient");
    }
    match dsl {
        "match" | "match_phrase" => return json!({dsl: {field: q}}),
        "kql" if q.get("case_insensitive").is_none() => q["case_insensitive"] = json!(false),
        "query_string" => q["fields"] = json!([]),
        _ => {}
    }
    json!({dsl: q})
}

/// JSON as the tools of Elasticsearch print it for people.
fn java(v: &J, depth: usize) -> String {
    match v {
        J::Array(a) if a.is_empty() => "[ ]".into(),
        J::Object(m) if !m.is_empty() => {
            let pad = "  ".repeat(depth + 1);
            let each: Vec<String> = (m.iter())
                .map(|(k, v)| format!("{pad}{} : {}", J::from(k.as_str()), java(v, depth + 1)))
                .collect();
            format!("{{\n{}\n{}}}", each.join(",\n"), "  ".repeat(depth))
        }
        v => v.to_string(),
    }
}

fn united(what: &str) -> EsError {
    unsupported(format!(
        "[{what}]: a search in several queries is not supported by this server after other commands than WHERE and SORT"
    ))
}

fn sortable(ty: Ty) -> bool {
    matches!(
        ty,
        Ty::Boolean
            | Ty::DateNanos
            | Ty::Datetime
            | Ty::Double
            | Ty::Integer
            | Ty::Ip
            | Ty::Keyword
            | Ty::Long
            | Ty::UnsignedLong
            | Ty::Version
    )
}

fn several(n: &Node, cols: &[Col]) -> bool {
    match &n.ast {
        Ast::Col(name) => cols.iter().any(|c| c.name == *name && c.union.is_some()),
        _ => false,
    }
}

/// The field of an index that the first argument is, itself or converted to `ty` in a way that the index does not mind.
fn indexed<'c>(n: &Node, ty: Ty, cols: &'c [Col]) -> Option<&'c Indexed> {
    let of = |n: &Node| match &n.ast {
        Ast::Col(name) => cols.iter().rfind(|c| c.name == *name),
        _ => None,
    };
    if let Some(c) = of(n) {
        return c.field.as_ref();
    }
    let from = match &n.ast {
        Ast::Cast(x, _) => &**x,
        Ast::Call(name, args) if super::fun::converts(name) && args.len() == 1 => &args[0],
        _ => return None,
    };
    let c = of(from)?;
    // (a text is compared as a whole when it is made a keyword, and what is no keyword has other values)
    let same = ty != Ty::Keyword || c.ty == Ty::Keyword && c.union.is_none();
    c.field.as_ref().filter(|_| same)
}

// ---------------------------------------------------------------- places

/// Commands before one, by the words messages have for them.
pub(super) fn word(cmd: &Cmd) -> &'static str {
    match cmd {
        Cmd::From(..) | Cmd::Union(..) | Cmd::Absent(_) => "FROM",
        Cmd::Row(_) => "ROW",
        Cmd::ShowInfo => "SHOW",
        Cmd::Where(_) => "WHERE",
        Cmd::Eval(_) => "EVAL",
        Cmd::Stats(..) => "STATS",
        Cmd::InlineStats(..) => "INLINE",
        Cmd::Sort(_) => "SORT",
        Cmd::Limit(_) | Cmd::LimitBy(..) => "LIMIT",
        Cmd::Keep(_) => "KEEP",
        Cmd::Drop(_) => "DROP",
        Cmd::Rename(_) => "RENAME",
        Cmd::MvExpand(..) => "MV_EXPAND",
        Cmd::Dissect(..) => "DISSECT",
        Cmd::Grok(..) => "GROK",
    }
}

/// The calls of full text in a command.
pub(super) enum Calls {
    None,
    Where(Node),
    /// the columns with what they are filtered by, and the keys
    Stats(Vec<Field>, Vec<Node>),
    Other(Vec<Node>),
}

/// The calls of a command, before it is read. `cols`: the columns it has.
pub(super) fn calls(cmd: &Cmd) -> Calls {
    let has = |n: &Node| find(n, &mut |_, name| knows(&name.to_ascii_lowercase()).then_some(())).is_some();
    let some = |all: Vec<&Node>| -> Calls {
        match all.iter().any(|n| has(n)) {
            true => Calls::Other(all.into_iter().cloned().collect()),
            false => Calls::None,
        }
    };
    match cmd {
        Cmd::Where(n) if has(n) => Calls::Where(n.clone()),
        Cmd::Stats(aggs, by) | Cmd::InlineStats(aggs, by) => {
            let filtered = |f: &Field| f.filter.is_some() && counts_score(&f.expr);
            let some = |f: &Field| has(&f.expr) || f.filter.as_ref().is_some_and(has) || filtered(f);
            match aggs.iter().any(some) || by.iter().any(|g| has(&g.expr)) {
                true => Calls::Stats(aggs.clone(), by.iter().map(|g| g.expr.clone()).collect()),
                false => Calls::None,
            }
        }
        Cmd::Row(f) | Cmd::Eval(f) => some(f.iter().map(|f| &f.expr).collect()),
        Cmd::Sort(o) => some(o.iter().map(|o| &o.expr).collect()),
        Cmd::LimitBy(_, all) => some(all.iter().collect()),
        Cmd::Dissect(n, ..) | Cmd::Grok(n, ..) => some(vec![n]),
        _ => Calls::None,
    }
}

fn counts_score(n: &Node) -> bool {
    matches!(&n.ast, Ast::Col(c) if c == "_score") || parts(n).into_iter().any(counts_score)
}

impl Calls {
    /// Whether the calls may stand where they do. `at`: where the command begins; `before`: the commands before it;
    /// `cols`: the columns it had; `inner`: it was one after the query that this is a part of.
    pub(super) fn check(self, cx: &Ctx, at: Src, before: &[&'static str], cols: &[Col], inner: bool) -> EsResult<()> {
        let refuse = |what: &str, after: &str| {
            Err(verification(
                cx.src,
                at.at as usize,
                format!("{what} cannot be used after {after}"),
            ))
        };
        let own = |n: &Node| match &n.ast {
            Ast::Call(_, args) => args
                .first()
                .is_some_and(|a| indexed(a, Ty::Long, cols).is_some_and(|f| f.how == Known::Own)),
            _ => false,
        };
        // the last command before this one that a call may not come after
        let last = |n: &Node, expands: bool| {
            let stops = |w: &&&str| match **w {
                "LIMIT" | "STATS" | "INLINE" => true,
                "MV_EXPAND" => {
                    expands
                        && !matches!(&n.ast, Ast::Call(f, _) if matches!(f.to_ascii_lowercase().as_str(), ":" | "match") && !own(n))
                }
                _ => false,
            };
            before.iter().rev().find(stops).copied()
        };
        let scores = |n: &Node| {
            let score = find(n, &mut |_, name| name.eq_ignore_ascii_case("score").then_some(())).is_some();
            let after = before
                .iter()
                .rev()
                .find(|w| matches!(**w, "LIMIT" | "STATS" | "INLINE"));
            match (score, after) {
                (true, Some(w)) => refuse("[SCORE] function", w),
                _ => Ok(()),
            }
        };
        let misplaced = |n: &Node, more: &str| match asks(n) {
            Some((call, what)) => Err(cx.err(
                call,
                format!("{what} is only supported in WHERE and STATS commands{more}"),
            )),
            None => Ok(()),
        };
        match self {
            Calls::None => Ok(()),
            Calls::Where(n) => {
                // (these two are about whole documents)
                let whole = find(&n, &mut |_, name| {
                    matches!(name.to_ascii_lowercase().as_str(), "qstr" | "kql").then(|| shown(name))?
                });
                let plain = |w: &&&str| !matches!(**w, "FROM" | "WHERE" | "SORT");
                if let (Some(what), Some(after), false) = (whole, before.iter().rev().find(plain), inner) {
                    return refuse(what, after);
                }
                let stopped = find(&n, &mut |c, name| Some((shown(name)?, last(c, true)?)));
                if let Some((what, after)) = stopped {
                    return refuse(what, after);
                }
                parents(cx, &n)
            }
            Calls::Stats(aggs, by) => {
                let why = "cannot use _score aggregations with a WHERE filter in a STATS command";
                let filtered = aggs.iter().filter(|f| f.filter.is_some() && counts_score(&f.expr));
                super::verifications(filtered.map(|f| verification(cx.src, f.at, why)).collect())?;
                for f in &aggs {
                    for n in f.filter.iter().chain([&f.expr]) {
                        if let Some((what, after)) = find(n, &mut |c, name| Some((shown(name)?, last(c, false)?))) {
                            return refuse(what, after);
                        }
                        scores(n)?;
                    }
                }
                // (only the first one with a call is looked into)
                let asking = |f: &&Field| f.filter.iter().chain([&f.expr]).any(|n| asks(n).is_some());
                if let Some(n) = aggs.iter().find(asking).and_then(|f| f.filter.as_ref()) {
                    parents(cx, n)?;
                }
                by.iter().try_for_each(|n| misplaced(n, ""))
            }
            Calls::Other(all) => {
                all.iter().try_for_each(scores)?;
                // (beside a score the others are something like true and false)
                let scored = |n: &Node| find(n, &mut |_, name| name.eq_ignore_ascii_case("score").then_some(()));
                if all.iter().any(|n| scored(n).is_some()) {
                    return Ok(());
                }
                all.iter()
                    .try_for_each(|n| misplaced(n, " or in EVAL within score(.) function"))
            }
        }
    }
}

/// Refuses a condition where a call of full text is in something else than a condition.
fn parents(cx: &Ctx, whole: &Node) -> EsResult<()> {
    fn first(n: &Node, inner: &mut Vec<String>) -> Option<&'static str> {
        if let Ast::Call(name, _) = &n.ast {
            if let Some(what) = shown(name) {
                return Some(what);
            }
        }
        let what = parts(n).into_iter().find_map(|p| first(p, inner))?;
        match &n.ast {
            Ast::Not(_) | Ast::In(..) => {}
            Ast::Bin("and" | "or" | "==" | "!=" | "<" | "<=" | ">" | ">=", ..) => {}
            Ast::Bin(op, ..) => inner.push(op.to_string()),
            Ast::IsNull(_, true) => inner.push("ISNOTNULL".into()),
            Ast::IsNull(..) => inner.push("ISNULL".into()),
            Ast::Cast(_, to) => inner.push(match to.as_str() {
                "keyword" => "TO_STRING".into(),
                to => format!("TO_{}", to.to_ascii_uppercase()),
            }),
            Ast::Neg(_) => inner.push("NEG".into()),
            Ast::Like(..) => inner.push("LIKE".into()),
            Ast::Call(name, _) => inner.push(name.to_ascii_uppercase()),
            _ => {}
        }
        Some(what)
    }
    let mut inner = Vec::new();
    let what = first(whole, &mut inner);
    match (what, inner.first()) {
        (Some(what), Some(by)) => Err(cx.err(
            whole,
            format!("Invalid condition [{}]. {what} can't be used with {by}", cx.text(whole)),
        )),
        _ => Ok(()),
    }
}

/// `WHERE SCORE(..)`.
pub(super) fn only_score(cx: &Ctx, n: &Node, cols: &[Col]) -> EsResult<()> {
    match &n.ast {
        Ast::Call(name, _) if name.eq_ignore_ascii_case("score") => {
            cx.compile(n, cols)?;
            let why = "[SCORE] function can't be used in WHERE or LOOKUP JOIN ON conditions";
            Err(cx.err(n, why))
        }
        _ => Ok(()),
    }
}

// ---------------------------------------------------------------- conditions

/// Whether an expression asks the index something.
pub(super) fn asked(e: &E) -> bool {
    matches!(e, E::Asked(..)) || e.parts().into_iter().any(asked)
}

/// Conditions compared with `true` and `false`, or denied twice, are themselves, where they ask the index something.
pub(super) fn simplified(e: E) -> E {
    // (and whether it asks: to look for that at every level takes the square of the depth)
    fn of(e: E) -> (E, bool) {
        let not = |e: E, at: Src| match e {
            E::Not(x, _) => *x,
            e => E::Not(Box::new(e), at),
        };
        let both = |a: E, b: E| {
            let ((a, x), (b, y)) = (of(a), of(b));
            (Box::new(a), Box::new(b), x || y)
        };
        crate::util::paced(1);
        match e {
            E::And(a, b) => {
                let (a, b, asks) = both(*a, *b);
                (E::And(a, b), asks)
            }
            E::Or(a, b) => {
                let (a, b, asks) = both(*a, *b);
                (E::Or(a, b), asks)
            }
            E::Not(x, at) => match of(*x) {
                (x, true) => (not(x, at), true),
                (x, false) => (E::Not(Box::new(x), at), false),
            },
            E::Cmp(op @ ("==" | "!="), a, b, at) => match (*a, *b) {
                (x, E::Lit(V::B(is))) => match of(x) {
                    (x, false) => (E::Cmp(op, Box::new(x), Box::new(E::Lit(V::B(is))), at), false),
                    (x, true) if (op == "==") == is => (x, true),
                    (x, true) => (not(x, at), true),
                },
                (E::Lit(V::B(is)), x) => match of(x) {
                    (x, false) => (E::Cmp(op, Box::new(E::Lit(V::B(is))), Box::new(x), at), false),
                    (x, true) if (op == "==") == is => (x, true),
                    (x, true) => (not(x, at), true),
                },
                (a, b) => {
                    let asks = asked(&a) || asked(&b);
                    (E::Cmp(op, Box::new(a), Box::new(b), at), asks)
                }
            },
            E::In(x, all, at) => match all[..] {
                [E::Lit(V::B(is))] => match of(*x) {
                    (x, false) => (E::In(Box::new(x), all, at), false),
                    (x, true) if is => (x, true),
                    (x, true) => (not(x, at), true),
                },
                _ => {
                    crate::util::paced(all.len() / 8);
                    let asks = asked(&x) || all.iter().any(asked);
                    (E::In(x, all, at), asks)
                }
            },
            e => {
                let asks = asked(&e);
                (e, asks)
            }
        }
    }
    of(e).0
}

/// The parts of a chain of `AND` (or of `OR`).
fn chain<'e>(e: &'e E, and: bool, out: &mut Vec<&'e E>) {
    match (e, and) {
        (E::And(a, b), true) | (E::Or(a, b), false) => {
            chain(a, and, out);
            chain(b, and, out);
        }
        _ => out.push(e),
    }
}

/// The query that a condition is, if it is one of nothing but calls about the index.
pub(super) fn exact(e: &E) -> Option<J> {
    let each = |and: bool| {
        let mut all = Vec::new();
        chain(e, and, &mut all);
        all.into_iter().map(exact).collect::<Option<Vec<J>>>()
    };
    crate::memgov::made(128, "esql");
    Some(match e {
        E::Asked(q, _) => (**q).clone(),
        E::And(..) => json!({"bool": {"must": each(true)?}}),
        E::Or(..) => json!({"bool": {"should": each(false)?, "minimum_should_match": 1}}),
        E::Not(x, _) => json!({"bool": {"must_not": [exact(x)?]}}),
        _ => return None,
    })
}

/// The parts of a condition that only an evaluation decides.
fn unasked<'e>(e: &'e E, out: &mut Vec<&'e E>) {
    let field = |e: &E| matches!(e, E::Col(_) | E::Lit(_));
    match e {
        E::And(a, b) | E::Or(a, b) => {
            unasked(a, out);
            unasked(b, out);
        }
        E::Not(x, _) => unasked(x, out),
        E::Asked(..) | E::Lit(_) | E::Col(_) => {}
        E::Cmp(_, a, b, _) if field(a) && field(b) => {}
        E::In(x, all, _) if field(x) && all.iter().all(field) => {}
        E::IsNull(x, _) | E::Like(x, ..) if field(x) => {}
        e => out.push(e),
    }
}

/// Whether Elasticsearch gives the condition to Lucene as a whole. (Over the places of `origins`.)
pub(super) fn light(e: &E, origins: &[Origin]) -> bool {
    let field = |e: &E| matches!(e, E::Col(i) if matches!(origins[*i], Origin::Field(..)));
    given_to_index(e, &field, &|e| matches!(e, E::Lit(_)))
}

/// The same with what is a field the index has, and what a constant.
pub(super) fn given_to_index(e: &E, column: &dyn Fn(&E) -> bool, plain: &dyn Fn(&E) -> bool) -> bool {
    // (a date that is compared with nanoseconds is still the field)
    let field = |e: &E| column(e) || matches!(e, E::Arith("ns", x, ..) if column(x));
    let whole = |e: &E| given_to_index(e, column, plain);
    match e {
        E::Asked(..) | E::Answer(..) | E::Lit(_) => true,
        E::And(a, b) | E::Or(a, b) => whole(a) && whole(b),
        E::Not(x, _) | E::Quiet(x) => whole(x),
        E::Cmp(op, a, b, _) => {
            // (a text compared in one case)
            let cased = |e: &E| match e {
                E::Call(c, args) => {
                    matches!(*op, "==" | "!=") && matches!(c.name(), "to_lower" | "to_upper") && field(&args[0])
                }
                _ => false,
            };
            (field(a) || cased(a)) && plain(b) || plain(a) && (field(b) || cased(b))
        }
        E::In(x, all, _) => field(x) && all.iter().all(plain),
        E::IsNull(x, _) | E::Like(x, ..) => field(x),
        E::Fun(Fun::StRel(..), args, _) => args.iter().all(|a| field(a) || plain(a)),
        E::Call(c, args) => {
            matches!(c.name(), "starts_with" | "ends_with" | "contains" | "cidr_match")
                && field(&args[0])
                && args[1..].iter().all(plain)
        }
        _ => false,
    }
}

pub(super) fn sum(of: Vec<E>, float: bool) -> E {
    match of.is_empty() {
        true => E::Lit(V::D(0.0)),
        false => E::Total(of, float),
    }
}

/// The scores a condition gives outside of Lucene: of every call in it that matches.
pub(super) fn given(e: &E) -> Vec<E> {
    match e {
        E::Asked(q, _) => vec![E::Asked(q.clone(), true)],
        E::And(a, b) | E::Or(a, b) => {
            let mut all = given(a);
            all.extend(given(b));
            all
        }
        _ => vec![],
    }
}

/// The score that Lucene gives for a condition: what does not match as a whole gives nothing.
pub(super) fn scored(e: &E) -> Vec<E> {
    let of = |and| {
        let mut all = Vec::new();
        chain(e, and, &mut all);
        crate::util::paced(all.len());
        let all: Vec<E> = all.into_iter().flat_map(scored).collect();
        // (nothing in it has a score)
        (!all.is_empty()).then(|| sum(all, true))
    };
    match e {
        E::Asked(..) => given(e),
        E::Or(..) => of(false).into_iter().collect(),
        E::And(..) => {
            let of = of(true).map(|all| vec![quiet(e.clone()), all, E::Lit(V::D(0.0))]);
            of.map(|each| E::Case(each, Src { at: 0, end: 0 }))
                .into_iter()
                .collect()
        }
        _ => vec![],
    }
}

/// What Lucene looks at fails without a word.
pub(super) fn quiet(e: E) -> E {
    E::Quiet(Box::new(e))
}

// ---------------------------------------------------------------- the column of the answers

/// What the conditions of a plan ask the index.
#[derive(Default)]
pub(super) struct Searches {
    /// conditions that are searches as they are
    pub all: Vec<J>,
    /// the scores of the others that Lucene would look at, and of those it would not
    pub floats: Vec<E>,
    pub doubles: Vec<E>,
    /// whether there is any
    pub full: bool,
    /// what is asked for every row, and whether for a score
    pub questions: Vec<(J, bool)>,
}

/// An expression with others in place of some of its parts.
pub(super) fn with(e: &E, of: &mut dyn FnMut(&E) -> Option<E>) -> E {
    crate::util::paced(1);
    match of(e) {
        Some(e) => e,
        None => e.over(&mut |x| Some(with(x, of))).unwrap_or(E::Lit(V::Null)),
    }
}

/// Puts the column of the answers after those of the source and through the steps, as far as anything looks at it.
pub(super) fn settle(p: &mut Plan) -> EsResult<()> {
    let mut s = std::mem::take(&mut p.searches);
    let score = p.source.as_ref().and_then(|(_, fields)| {
        let plain = fields.len() - p.metas;
        fields
            .iter()
            .skip(plain)
            .position(|f| f.0 == "_score")
            .map(|i| i + plain)
    });
    if let (Some(at), false) = (score, s.floats.is_empty() && s.doubles.is_empty()) {
        let mut all = Vec::new();
        if s.floats.is_empty() {
            all.push(E::Col(at));
        } else {
            // (they are added up at once, and only then rounded)
            let mut each: Vec<E> = (s.all.iter()).map(|q| E::Asked(Arc::new(q.clone()), true)).collect();
            p.filter.append(&mut s.all);
            each.append(&mut s.floats);
            all.push(sum(each, true));
        }
        all.append(&mut s.doubles);
        p.steps.insert(0, Step::Score(at, sum(all, false)));
    }
    let asks = |step: &Step| step.expressions().into_iter().any(asked);
    let Some(last) = p.steps.iter().rposition(asks) else {
        p.searches = s;
        return Ok(());
    };
    let Some((_, fields)) = &mut p.source else {
        return Err(united("MATCH, QSTR, KQL"));
    };
    let first = fields.len();
    fields.push((rows::ANSWERS.to_string(), Ty::Boolean));
    p.metas += 1;
    let questions = std::mem::take(&mut s.questions);
    let known = questions.iter().enumerate();
    let known: HashMap<(String, bool), usize> = known.map(|(i, (x, s))| ((x["query"].to_string(), *s), i)).collect();
    let questions = RefCell::new((questions, known));
    let mut place = Some(first);
    let mut width = first + 1;
    for (k, step) in p.steps.iter_mut().enumerate() {
        let Some(at) = place else { break };
        let moved = |i: usize| if i >= at { i + 1 } else { i };
        let mut one = |e: &E| match e {
            E::Col(i) => Some(E::Col(moved(*i))),
            E::Asked(q, scored) => {
                let (all, known) = &mut *questions.borrow_mut();
                let i = known.entry((q.to_string(), *scored)).or_insert_with(|| {
                    all.push((json!({"query": **q}), *scored));
                    all.len() - 1
                });
                Some(E::Answer(at, *i))
            }
            _ => None,
        };
        match &mut *step {
            Step::Project(keep) => {
                keep.iter_mut().for_each(|i| *i = moved(*i));
                place = (k < last).then(|| {
                    keep.push(at);
                    keep.len() - 1
                });
            }
            Step::Expand(i) => *i = moved(*i),
            Step::Limit(_) => {}
            step => {
                step.rewrite(&mut |e| with(e, &mut one));
                match step {
                    Step::Score(i, _) => *i = moved(*i),
                    Step::Stats(..) => place = None,
                    _ => {}
                }
            }
        }
        width = step.width(width);
    }
    if let Some(at) = place {
        p.steps.push(Step::Project((0..width).filter(|i| *i != at).collect()));
    }
    s.questions = questions.into_inner().0;
    // (each is a search of its own; as many as a query may have clauses)
    const MOST: usize = 1024;
    if s.questions.len() > MOST {
        return Err(EsError::illegal(format!(
            "[{}] different full text conditions, more than the limit of [{MOST}]",
            s.questions.len()
        )));
    }
    p.searches = s;
    Ok(())
}
