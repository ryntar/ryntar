//! A subset of painless: arithmetic, comparisons, logic, ternary operator, `params.x` / `params['x']`,
//! `doc['f'].value` (numbers, dates as epoch milliseconds, booleans, keywords), `doc['f'].size()`,
//! `doc['f'].empty`, `doc.containsKey('f')`, `_score`, `Math.*`, the vector functions (`cosineSimilarity`,
//! `dotProduct`, `l1norm`, `l2norm`, `hamming` of a list parameter and a `dense_vector` field,
//! `doc['f'].magnitude`, `doc['f'].vectorValue[i]`), `doc['f'].lat` / `.lon` of a `geo_point`, the first value as
//! `doc['f'][0]` / `((List)doc.f).get(0)`, `decayGeoGauss`. The `expression` language is the same grammar with
//! bare functions (`abs`, `ln`, ...), `doc['f']` standing for the value and 0 for a missing value. Everything
//! else is a "not supported" error.
use crate::error::{EsError, EsResult};
use crate::query::limits;
use serde_json::{json, Value as J};
use std::collections::HashMap;

/// The longest string a script makes, as in `painless.rs`.
const MAX_STRING_LEN: usize = 10 << 20;

#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Num(f64),
    /// a `long` no `f64` holds (see [`Val::long`]): every other number is a `Num`
    Int(i64),
    Bool(bool),
    Str(String),
    Null,
    /// a list of numbers (a parameter): the query vector of a vector function
    List(rdb_common::sync::Arc<Vec<f64>>),
}

#[derive(Clone, Debug)]
enum E {
    /// `true`: an integer
    Num(f64, bool),
    Str(String),
    Bool(bool),
    Null,
    Param(String),
    Doc(String),
    /// value of a field, 0 when the document has none (the `expression` language)
    DocOr0(String),
    /// all values of a field (`doc['f']` of painless): only its first element can be taken
    DocList(String),
    /// latitude (`true`) or longitude of a `geo_point` field; the last flag: 0 when the document has none
    DocGeo(String, bool, bool),
    /// `decayGeoGauss(origin, scale, offset, decay, doc['f'].value)`, or `Exp`, or `Linear`
    GeoDecay(Box<GeoDecay>),
    /// number of values of a field in the document
    DocSize(String),
    /// whether the mapping has the field
    DocHas(String),
    Score,
    Un(char, Box<E>),
    Bin(Op, Box<E>, Box<E>),
    Tern(Box<E>, Box<E>, Box<E>),
    Call(String, Vec<E>),
    /// a vector function of a query vector and the vector of a field
    VecFn(crate::vectors::VecFn, Box<E>, String),
    /// length of the vector of a field
    VecMag(String),
    /// an element of the vector of a field
    VecElem(String, Box<E>),
}

#[derive(Clone, Debug)]
struct GeoDecay {
    name: &'static str,
    /// origin, scale, offset, decay
    args: [E; 4],
    field: String,
    /// the arguments are parameters and literals: they are resolved once, not per document
    constant: bool,
    resolved: rdb_common::sync::Arc<rdb_common::sync::OnceLock<GeoDecayConsts>>,
}

const GEO_DECAYS: [&str; 3] = ["decayGeoGauss", "decayGeoExp", "decayGeoLinear"];

/// Origin (latitude, longitude), offset and scale in meters, and the decay there.
#[derive(Clone, Copy, Debug)]
struct GeoDecayConsts {
    lat: f64,
    lon: f64,
    offset: f64,
    scale: f64,
    decay: f64,
}

/// A binary operator, resolved when the script is compiled.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

impl Op {
    fn parse(o: &str) -> Option<Op> {
        Some(match o {
            "||" => Op::Or,
            "&&" => Op::And,
            "==" => Op::Eq,
            "!=" => Op::Ne,
            "<" => Op::Lt,
            "<=" => Op::Le,
            ">" => Op::Gt,
            ">=" => Op::Ge,
            "+" => Op::Add,
            "-" => Op::Sub,
            "*" => Op::Mul,
            "/" => Op::Div,
            "%" => Op::Rem,
            _ => return None,
        })
    }

    fn prec(self) -> u8 {
        match self {
            Op::Or => 1,
            Op::And => 2,
            Op::Eq | Op::Ne => 3,
            Op::Lt | Op::Le | Op::Gt | Op::Ge => 4,
            Op::Add | Op::Sub => 5,
            Op::Mul | Op::Div | Op::Rem => 6,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Program {
    e: E,
    /// there are divisions of fields or parameters, which are whole when both sides are
    open: bool,
    /// the parameters that are integers
    whole: Vec<String>,
    /// there is a literal whose type is more than whether it is whole (`0.1f`)
    typed: bool,
}

/// Numbers here are all `f64`, while Painless divides two integers as integers: marks the divisions of integers in `e`.
/// `param`, `field`: whether a parameter, and the values of a field, are integers. Whether `e` is one itself.
/// `open`: set when a division is left.
fn settle(e: &mut E, param: &dyn Fn(&str) -> bool, field: &dyn Fn(&str) -> bool, open: &mut bool) -> bool {
    let mut of = |x: &mut E| settle(x, param, field, open);
    match e {
        E::Num(_, whole) => *whole,
        E::DocSize(_) => true,
        E::Param(p) => param(p),
        E::Doc(f) | E::DocList(f) => field(f),
        E::Un(_, x) => of(x),
        E::Bin(op, a, b) => {
            let whole = of(a) & of(b);
            match op {
                Op::Add | Op::Sub | Op::Mul => whole,
                Op::Div | Op::Rem if whole => {
                    let division = std::mem::replace(e, E::Null);
                    *e = E::Call(INTEGER.to_string(), vec![division]);
                    true
                }
                Op::Div | Op::Rem => {
                    *open = true;
                    false
                }
                _ => false,
            }
        }
        E::Tern(c, a, b) => {
            of(c);
            of(a) & of(b)
        }
        // (marked before, with all that is in it)
        E::Call(f, _) if f == INTEGER => true,
        // (the functions of `Math` take and return doubles, `round` returns a long)
        E::Call(f, args) => {
            args.iter_mut().for_each(|a| {
                of(a);
            });
            f == "__trunc" || f == "round" || f == MILLIS
        }
        E::VecFn(_, x, _) | E::VecElem(_, x) => {
            of(x);
            false
        }
        E::GeoDecay(g) => {
            g.args.iter_mut().for_each(|a| {
                of(a);
            });
            false
        }
        E::Str(_) | E::Bool(_) | E::Null | E::DocOr0(_) | E::DocGeo(..) | E::DocHas(_) | E::Score | E::VecMag(_) => {
            false
        }
    }
}

/// The name of the call around a division of two integers.
const INTEGER: &str = "__integer";

/// That of the call around a date whose milliseconds are asked for.
const MILLIS: &str = "__millis";

/// Before the name of a function of `InternalQlScriptUtils` in a call.
const QL: &str = "ql:";

/// What a script sees of the document it runs on.
pub trait DocView {
    /// First (smallest) value of the field; `Val::Null` when the document has none.
    fn value(&self, field: &str) -> EsResult<Val>;
    /// Number of values of the field in the document.
    fn count(&self, field: &str) -> EsResult<usize> {
        Ok(!matches!(self.value(field)?, Val::Null) as usize)
    }
    /// Whether the mapping has the field.
    fn has(&self, _field: &str) -> bool {
        false
    }
    fn score(&self) -> f64 {
        0.0
    }
    /// The vectors of a `dense_vector` field and the row of the document among them.
    fn vector(&self, _field: &str) -> EsResult<(&crate::vectors::ScriptVec, u32)> {
        Err(unsupported("vector functions in this script context"))
    }
    /// Latitude and longitude of the first point of a `geo_point` field; `None` when the document has none.
    fn geo(&self, _field: &str) -> EsResult<Option<(f64, f64)>> {
        Err(unsupported("geo_point values in this script context"))
    }
}

/// A script that runs without a document (pipeline aggregations).
pub struct NoDoc;

impl DocView for NoDoc {
    fn value(&self, field: &str) -> EsResult<Val> {
        Err(EsError::new(
            400,
            "script_exception",
            format!("runtime error: No field found for [{field}] in mapping"),
        ))
    }
}

#[derive(Clone, Debug, PartialEq)]
enum T {
    Num(f64),
    Str(String),
    Id(String),
    Op(String),
}

/// The tokens of a script, for each token whether it is an integer literal (`2`, `3L`, not `2.0`), and where
/// it starts (in characters).
fn lex(s: &str) -> EsResult<(Vec<T>, Vec<bool>, Vec<usize>, bool)> {
    let c: Vec<char> = s.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    let mut ints = Vec::new();
    let mut at = Vec::new();
    let mut typed = false;
    while i < c.len() {
        // (blanks start no token: their place is replaced)
        at.truncate(out.len());
        at.push(i);
        let ch = c[i];
        if ch.is_whitespace() {
            i += 1;
        } else if ch.is_ascii_digit() || (ch == '.' && c.get(i + 1).is_some_and(|x| x.is_ascii_digit())) {
            let st = i;
            while i < c.len()
                && (c[i].is_ascii_digit()
                    || c[i] == '.'
                    || c[i] == 'e'
                    || c[i] == 'E'
                    || ((c[i] == '-' || c[i] == '+') && matches!(c[i - 1], 'e' | 'E')))
            {
                i += 1;
            }
            let txt: String = c[st..i].iter().collect();
            // (`-2147483648` is an `int`, and `010` is eight)
            typed |= txt == "2147483648" || txt.len() > 1 && txt.starts_with('0') && !txt.contains('.');
            let mut int = !txt.contains(['.', 'e', 'E']);
            // type suffixes (1L, 2.0d, 3f)
            if i < c.len() && matches!(c[i], 'L' | 'l' | 'd' | 'D' | 'f' | 'F') {
                int &= matches!(c[i], 'L' | 'l');
                typed |= matches!(c[i], 'f' | 'F');
                i += 1;
            }
            ints.resize(out.len(), false);
            ints.push(int);
            out.push(T::Num(txt.parse().map_err(|_| {
                EsError::new(400, "script_exception", format!("compile error: bad number [{txt}]"))
            })?));
        } else if ch == '\'' || ch == '"' {
            let q = ch;
            i += 1;
            let st = i;
            while i < c.len() && c[i] != q {
                i += 1;
            }
            if i >= c.len() {
                return Err(EsError::new(
                    400,
                    "script_exception",
                    "compile error: unterminated string literal",
                ));
            }
            out.push(T::Str(c[st..i].iter().collect()));
            i += 1;
        } else if ch.is_alphabetic() || ch == '_' {
            let st = i;
            while i < c.len() && (c[i].is_alphanumeric() || c[i] == '_') {
                i += 1;
            }
            // (a cast to it rounds, which the columns do not)
            typed |= c[st..i] == ['f', 'l', 'o', 'a', 't'];
            out.push(T::Id(c[st..i].iter().collect()));
        } else {
            let two: String = c[i..(i + 2).min(c.len())].iter().collect();
            if ["==", "!=", "<=", ">=", "&&", "||"].contains(&two.as_str()) {
                out.push(T::Op(two));
                i += 2;
            } else if "+-*/%<>!?:()[].,;".contains(ch) {
                out.push(T::Op(ch.to_string()));
                i += 1;
            } else {
                return Err(EsError::new(
                    400,
                    "script_exception",
                    format!("compile error: unexpected character [{ch}]"),
                ));
            }
        }
    }
    ints.resize(out.len(), false);
    at.truncate(out.len());
    Ok((out, ints, at, typed))
}

struct Parser {
    t: Vec<T>,
    /// which tokens are integer literals
    ints: Vec<bool>,
    i: usize,
    /// current recursion depth of the parser (parentheses, unary operators, casts, ternaries, call arguments)
    depth: usize,
    /// the `expression` language instead of painless
    expression: bool,
    /// where the tokens start
    at: Vec<usize>,
    marks: Marks,
}

/// What the parser writes into the tree for those who walk it with another purpose than its value.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Marks {
    None,
    /// what is a double by its text (`2.0`, `(double) x`) is in a `__double` (see [`Doubles`])
    Doubles,
    /// a parameter is in an `__at` with its place, a cast in a `__cast` (see [`Trace`])
    Places,
}

/// The functions of the `expression` language this server has, with the name `ev` knows them by.
/// (And how many numbers each takes.)
const EXPRESSION_FNS: [(&str, &str, usize); 10] = [
    ("abs", "abs", 1),
    ("ceil", "ceil", 1),
    ("exp", "exp", 1),
    ("floor", "floor", 1),
    ("ln", "log", 1),
    ("log10", "log10", 1),
    ("max", "max", 2),
    ("min", "min", 2),
    ("pow", "pow", 2),
    ("sqrt", "sqrt", 1),
];

/// What is wrong with an expression: how it is written, or (`link`) what it names.
fn bad_expression(why: String, link: bool) -> EsError {
    let mut e = EsError::new(
        400,
        "script_exception",
        if link { "link error" } else { "compile error" },
    );
    let cause = serde_json::json!({"type": "parse_exception", "reason": why});
    e.extra.push(("caused_by".into(), cause));
    e
}

/// `Math.pow`: unlike here, what is raised to no number is none, nor is 1 to one without end.
pub fn java_pow(x: f64, y: f64) -> f64 {
    match y.is_nan() || x.abs() == 1.0 && y.is_infinite() {
        true => f64::NAN,
        false => x.powf(y),
    }
}

/// An expression together with the height of its tree. The height bounds the recursion of everything that
/// walks the tree afterwards (`ev`, `Drop`), including long left-deep chains such as `a + b + c + ...`
/// that the parser itself builds in a loop.
type Parsed = (E, usize);

fn too_deep() -> EsError {
    EsError::new(
        400,
        "script_exception",
        "compile error: the expression is nested too deeply",
    )
}

fn node(e: E, height: usize) -> EsResult<Parsed> {
    if height > limits::MAX_SCRIPT_TREE_HEIGHT {
        return Err(too_deep());
    }
    Ok((e, height))
}

fn unsupported(what: &str) -> EsError {
    EsError::new(400, "script_exception", format!("compile error: not supported by this server: {what} (only arithmetic, comparisons, ternary, params and doc['field'].value)"))
}

impl Parser {
    fn peek_op(&self, o: &str) -> bool {
        matches!(self.t.get(self.i), Some(T::Op(x)) if x == o)
    }
    fn expect(&mut self, o: &str) -> EsResult<()> {
        if self.peek_op(o) {
            self.i += 1;
            Ok(())
        } else {
            Err(EsError::new(
                400,
                "script_exception",
                format!("compile error: expected [{o}]"),
            ))
        }
    }
    /// Run a recursive production one level deeper; the depth limit turns pathological nesting
    /// (`((((...`, `----...`, `(int)(int)...`) into a compile error instead of a stack overflow.
    fn nested(&mut self, f: fn(&mut Self) -> EsResult<Parsed>) -> EsResult<Parsed> {
        // (how much a level takes is the compiler's choice: the stack itself is looked at, too)
        const SPARE: usize = 96 << 10;
        if self.depth >= limits::MAX_SCRIPT_NESTING || rdb_common::thread::stack_left() < SPARE {
            return Err(too_deep());
        }
        self.depth += 1;
        let r = f(self);
        self.depth -= 1;
        r
    }
    fn expr(&mut self) -> EsResult<Parsed> {
        self.nested(Self::expr_inner)
    }
    fn expr_inner(&mut self) -> EsResult<Parsed> {
        let (c, hc) = self.bin(0)?;
        if self.peek_op("?") {
            self.i += 1;
            let (a, ha) = self.expr()?;
            self.expect(":")?;
            let (b, hb) = self.expr()?;
            return node(E::Tern(Box::new(c), Box::new(a), Box::new(b)), 1 + hc.max(ha).max(hb));
        }
        Ok((c, hc))
    }
    fn bin(&mut self, min: u8) -> EsResult<Parsed> {
        let (mut lhs, mut h) = self.unary()?;
        while let Some(T::Op(o)) = self.t.get(self.i) {
            let Some(op) = Op::parse(o) else { break };
            let p = op.prec();
            // left-associative: the right operand takes only strictly higher-precedence operators
            if p <= min {
                break;
            }
            self.i += 1;
            let (rhs, hr) = self.bin(p)?;
            (lhs, h) = node(E::Bin(op, Box::new(lhs), Box::new(rhs)), 1 + h.max(hr))?;
        }
        Ok((lhs, h))
    }
    /// `(a, b, ...)` after a function name.
    fn args(&mut self) -> EsResult<(Vec<E>, usize)> {
        self.expect("(")?;
        let mut args = Vec::new();
        let mut h = 0;
        if !self.peek_op(")") {
            loop {
                let (a, ha) = self.expr()?;
                h = h.max(ha);
                args.push(a);
                if self.peek_op(",") {
                    self.i += 1;
                    continue;
                }
                break;
            }
        }
        self.expect(")")?;
        Ok((args, h))
    }
    /// `[0]` or `.get(0)` after the values of a field: the first value. Anything else passes through.
    fn first_of_list(&mut self, parsed: Parsed) -> EsResult<Parsed> {
        let E::DocList(f) = &parsed.0 else { return Ok(parsed) };
        let index = if self.peek_op("[") {
            self.i += 1;
            let (index, _) = self.expr()?;
            self.expect("]")?;
            index
        } else if self.peek_op(".") && matches!(self.t.get(self.i + 1), Some(T::Id(m)) if m == "get") {
            self.i += 2;
            self.expect("(")?;
            let (index, _) = self.expr()?;
            self.expect(")")?;
            index
        } else {
            return Ok(parsed);
        };
        match index {
            E::Num(0.0, _) => Ok((E::Doc(f.clone()), 1)),
            _ => Err(unsupported("an index other than 0 into the values of a field")),
        }
    }
    // (the two below are out of line: `unary_inner` recurses, and its frame must stay small)
    /// The arguments of a geo decay function, after its name.
    #[inline(never)]
    fn geo_decay(&mut self, name: &'static str) -> EsResult<Parsed> {
        let (args, h) = self.args()?;
        let Ok([origin, scale, offset, decay, E::Doc(field)]) = <[E; 5]>::try_from(args) else {
            return Err(unsupported(
                "a decay function other than (origin, scale, offset, decay, doc['field'].value)",
            ));
        };
        let args = [origin, scale, offset, decay];
        let constant = args.iter().all(|a| matches!(a, E::Param(_) | E::Num(..) | E::Str(_)));
        node(
            E::GeoDecay(Box::new(GeoDecay {
                name,
                args,
                field,
                constant,
                resolved: Default::default(),
            })),
            h + 1,
        )
    }
    /// A function of the `expression` language with its arguments, after its name.
    #[inline(never)]
    fn expression_call(&mut self, name: &str) -> EsResult<Parsed> {
        let Some((_, f, takes)) = EXPRESSION_FNS.iter().find(|f| f.0 == name) else {
            let others = "acos acosh asin asinh atan atan2 atanh cos cosh haversin logn sin sinh tan tanh";
            return Err(match others.split(' ').any(|f| f == name) {
                true => unsupported(&format!("the function [{name}] of the expression language")),
                false => bad_expression(format!("Unrecognized function call ({name})."), false),
            });
        };
        let (args, h) = self.args()?;
        if args.len() != *takes {
            let found = args.len();
            return Err(bad_expression(
                format!("Expected ({takes}) arguments for function call ({name}), but found ({found})."),
                false,
            ));
        }
        node(E::Call(f.to_string(), args), h + 1)
    }
    /// The value of a field: an error for a document without one in painless, 0 in an expression.
    fn doc_value(&self, f: String) -> E {
        if self.expression {
            E::DocOr0(f)
        } else {
            E::Doc(f)
        }
    }
    fn unary(&mut self) -> EsResult<Parsed> {
        self.nested(Self::unary_inner)
    }
    fn unary_inner(&mut self) -> EsResult<Parsed> {
        for op in ['-', '!'] {
            if self.peek_op(op.encode_utf8(&mut [0; 4])) {
                self.i += 1;
                let (x, h) = self.unary()?;
                return node(E::Un(op, Box::new(x)), h + 1);
            }
        }
        if self.peek_op("(") {
            self.i += 1;
            // type cast: (double) x, (int) x
            if let (Some(T::Id(t)), Some(T::Op(c))) = (self.t.get(self.i), self.t.get(self.i + 1)) {
                if c == ")" && matches!(t.as_str(), "double" | "float" | "int" | "long" | "def" | "List") {
                    let int = matches!(t.as_str(), "int" | "long");
                    let mark = match (self.marks, t.as_str()) {
                        (Marks::Places, _) => Some("__cast"),
                        (_, "double" | "float") => Some("__double"),
                        _ => None,
                    };
                    self.i += 2;
                    let (x, h) = self.unary()?;
                    // a cast to an integer type truncates toward zero
                    return if int {
                        node(E::Call("__trunc".to_string(), vec![x]), h + 1)
                    } else if let Some(mark) = mark {
                        node(E::Call(mark.to_string(), vec![x]), h + 1)
                    } else {
                        Ok((x, h))
                    };
                }
            }
            let e = self.expr()?;
            self.expect(")")?;
            return self.first_of_list(e);
        }
        let tok = self
            .t
            .get(self.i)
            .cloned()
            .ok_or_else(|| EsError::new(400, "script_exception", "compile error: unexpected end of script"))?;
        self.i += 1;
        let leaf = match tok {
            T::Num(n) if self.marks == Marks::Doubles && self.ints.get(self.i - 1) == Some(&false) => {
                Ok(E::Call("__double".to_string(), vec![E::Num(n, false)]))
            }
            T::Num(n) => Ok(E::Num(n, self.ints.get(self.i - 1) == Some(&true))),
            T::Str(s) => Ok(E::Str(s)),
            T::Id(id) => match id.as_str() {
                "true" => Ok(E::Bool(true)),
                "false" => Ok(E::Bool(false)),
                "null" => Ok(E::Null),
                "params" if !self.expression => {
                    let place = self.at.get(self.i).copied();
                    let param = |name: String| match (self.marks, place) {
                        (Marks::Places, Some(at)) => {
                            E::Call("__at".to_string(), vec![E::Param(name), E::Num(at as f64, true)])
                        }
                        _ => E::Param(name),
                    };
                    if self.peek_op(".") {
                        self.i += 1;
                        match self.t.get(self.i).cloned() {
                            Some(T::Id(n)) => {
                                let e = param(n);
                                self.i += 1;
                                Ok(e)
                            }
                            _ => Err(unsupported("params access")),
                        }
                    } else if self.peek_op("[") {
                        self.i += 1;
                        let n = match self.t.get(self.i).cloned() {
                            Some(T::Str(s)) => s,
                            _ => return Err(unsupported("params access")),
                        };
                        let e = param(n);
                        self.i += 1;
                        self.expect("]")?;
                        Ok(e)
                    } else {
                        Err(unsupported("params as a map"))
                    }
                }
                "doc" => {
                    let f = if self.peek_op("[") {
                        self.i += 1;
                        let f = match self.t.get(self.i).cloned() {
                            Some(T::Str(s)) => s,
                            _ => return Err(unsupported("doc access")),
                        };
                        self.i += 1;
                        self.expect("]")?;
                        f
                    } else {
                        // doc.containsKey('f') or the shortcut doc.field
                        self.expect(".")?;
                        match self.t.get(self.i).cloned() {
                            Some(T::Id(m)) if m == "containsKey" => {
                                self.i += 1;
                                self.expect("(")?;
                                let f = match self.t.get(self.i).cloned() {
                                    Some(T::Str(s)) => s,
                                    _ => return Err(unsupported("doc.containsKey of a non-literal")),
                                };
                                self.i += 1;
                                self.expect(")")?;
                                return Ok((E::DocHas(f), 1));
                            }
                            Some(T::Id(f)) => {
                                self.i += 1;
                                f
                            }
                            _ => return Err(unsupported("doc access")),
                        }
                    };
                    if !self.peek_op(".") {
                        // the field itself: its value in an expression, the list of its values in painless
                        if self.expression {
                            return Ok((E::DocOr0(f), 1));
                        }
                        return self.first_of_list((E::DocList(f), 1));
                    }
                    self.i += 1;
                    let member = match self.t.get(self.i).cloned() {
                        Some(T::Id(v)) => v,
                        _ => return Err(unsupported("doc[...] access")),
                    };
                    self.i += 1;
                    let call = |p: &mut Self| -> EsResult<()> {
                        p.expect("(")?;
                        p.expect(")")
                    };
                    match member.as_str() {
                        "value" => {}
                        "getValue" => call(self)?,
                        "size" => {
                            call(self)?;
                            return Ok((E::DocSize(f), 1));
                        }
                        "length" => return Ok((E::DocSize(f), 1)),
                        "empty" => {
                            return node(E::Bin(Op::Eq, Box::new(E::DocSize(f)), Box::new(E::Num(0.0, true))), 2)
                        }
                        "isEmpty" => {
                            call(self)?;
                            return node(E::Bin(Op::Eq, Box::new(E::DocSize(f)), Box::new(E::Num(0.0, true))), 2);
                        }
                        "lat" | "lon" => return Ok((E::DocGeo(f, member == "lat", self.expression), 1)),
                        "get" => {
                            self.i -= 2;
                            return self.first_of_list((E::DocList(f), 1));
                        }
                        "magnitude" => return Ok((E::VecMag(f), 1)),
                        "vectorValue" => {
                            if !self.peek_op("[") {
                                return Err(unsupported(
                                    "doc[...].vectorValue as a whole (index it: vectorValue[i])",
                                ));
                            }
                            self.i += 1;
                            let (index, h) = self.expr()?;
                            self.expect("]")?;
                            return node(E::VecElem(f, Box::new(index)), h + 1);
                        }
                        _ => return Err(unsupported("doc[...] methods other than .value, .size() and .empty")),
                    }
                    // a date value is its epoch milliseconds: the accessors that say so are accepted
                    let mut millis = false;
                    loop {
                        match (self.t.get(self.i), self.t.get(self.i + 1)) {
                            (Some(T::Op(d)), Some(T::Id(m))) if d == "." => match m.as_str() {
                                "lat" | "lon" => {
                                    self.i += 2;
                                    return Ok((E::DocGeo(f, m == "lat", self.expression), 1));
                                }
                                "millis" => self.i += 2,
                                "getMillis" | "toInstant" | "toEpochMilli" => {
                                    millis = m == "toEpochMilli";
                                    self.i += 2;
                                    call(self)?;
                                }
                                _ => return Err(unsupported("methods of a field value")),
                            },
                            _ => break,
                        }
                    }
                    let value = self.doc_value(f);
                    if millis {
                        return node(E::Call(MILLIS.to_string(), vec![value]), 2);
                    }
                    Ok(value)
                }
                "_score" => Ok(E::Score),
                "Math" => {
                    self.expect(".")?;
                    let f = match self.t.get(self.i).cloned() {
                        Some(T::Id(f)) => f,
                        _ => return Err(unsupported("Math")),
                    };
                    self.i += 1;
                    match f.as_str() {
                        "PI" => return Ok((E::Num(std::f64::consts::PI, false), 1)),
                        "E" => return Ok((E::Num(std::f64::consts::E, false), 1)),
                        _ => {}
                    }
                    let (args, h) = self.args()?;
                    return node(E::Call(f, args), h + 1);
                }
                "InternalQlScriptUtils" => {
                    self.expect(".")?;
                    let f = match self.t.get(self.i).cloned() {
                        Some(T::Id(f)) => f,
                        _ => return Err(unsupported("InternalQlScriptUtils")),
                    };
                    self.i += 1;
                    let (args, h) = self.args()?;
                    if f == "docValue" || !crate::painless::is_sql("InternalQlScriptUtils", &f, args.len()) {
                        return Err(unsupported(&format!("InternalQlScriptUtils.{f}")));
                    }
                    return node(E::Call(format!("{QL}{f}"), args), h + 1);
                }
                "return" => return self.expr(),
                other => match crate::vectors::VecFn::parse(other) {
                    // cosineSimilarity(params.q, 'field') and the like
                    Some(func) if self.peek_op("(") => {
                        self.i += 1;
                        let (query, h) = self.expr()?;
                        self.expect(",")?;
                        let field = match self.t.get(self.i).cloned() {
                            Some(T::Str(s)) => s,
                            _ => {
                                return Err(unsupported(
                                    "a vector function whose second argument is not a field name",
                                ))
                            }
                        };
                        self.i += 1;
                        self.expect(")")?;
                        return node(E::VecFn(func, Box::new(query), field), h + 1);
                    }
                    _ if GEO_DECAYS.contains(&other) && self.peek_op("(") => {
                        let name = GEO_DECAYS.iter().find(|n| **n == other).copied().unwrap_or_default();
                        return self.geo_decay(name);
                    }
                    _ if self.expression && self.peek_op("(") => return self.expression_call(other),
                    // (a parameter is called by its name alone, which may have points)
                    _ if self.expression => {
                        let mut name = id;
                        while let (true, Some(T::Id(part))) = (self.peek_op("."), self.t.get(self.i + 1)) {
                            name = format!("{name}.{part}");
                            self.i += 2;
                        }
                        Ok(E::Param(name))
                    }
                    _ => Err(unsupported(&format!("identifier [{other}]"))),
                },
            },
            T::Op(o) => Err(EsError::new(
                400,
                "script_exception",
                format!("compile error: unexpected [{o}]"),
            )),
        };
        leaf.map(|e| (e, 1))
    }
}

#[cfg(test)]
pub fn compile(src: &str) -> EsResult<Program> {
    compile_lang(src, false)
}

/// Scripts compiled since the start, for the statistics of the node.
pub(crate) static COMPILED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Compiles a painless script, or one in the `expression` language.
pub fn compile_lang(src: &str, expression: bool) -> EsResult<Program> {
    COMPILED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let e = expression_of(src, expression, Marks::None)?;
    let mut out = Program {
        e: if expression { numeric(e) } else { e },
        // (the `expression` language computes in doubles only)
        open: !expression,
        typed: lex(src)?.3,
        whole: Vec::new(),
    };
    out.settle(&|_| false);
    Ok(out)
}

/// An expression of the `expression` language, where all is a number: a condition is 1 or 0, and what is not 0 is true.
fn numeric(e: E) -> E {
    let all = |x: Box<E>| Box::new(numeric(*x));
    let told = |c: E| {
        let [one, zero] = [1.0, 0.0].map(|x| Box::new(E::Num(x, false)));
        E::Tern(Box::new(c), one, zero)
    };
    match e {
        E::Bool(b) => E::Num(b as u8 as f64, false),
        E::DocHas(f) => told(E::DocHas(f)),
        E::Un('-', x) => E::Un('-', all(x)),
        E::Un(op, x) => told(E::Un(op, Box::new(condition(*x)))),
        E::Bin(op @ (Op::And | Op::Or), a, b) => told(E::Bin(op, Box::new(condition(*a)), Box::new(condition(*b)))),
        E::Bin(op @ (Op::Eq | Op::Ne | Op::Lt | Op::Le | Op::Gt | Op::Ge), a, b) => told(E::Bin(op, all(a), all(b))),
        E::Bin(op, a, b) => E::Bin(op, all(a), all(b)),
        E::Tern(c, a, b) => E::Tern(Box::new(condition(*c)), all(a), all(b)),
        E::Call(f, args) => E::Call(f, args.into_iter().map(numeric).collect()),
        e => e,
    }
}

/// `e` where the language asks whether it is so.
fn condition(e: E) -> E {
    match numeric(e) {
        E::Tern(c, a, b) if matches!((&*a, &*b), (E::Num(a, _), E::Num(b, _)) if *a == 1.0 && *b == 0.0) => *c,
        e => E::Bin(Op::Ne, Box::new(e), Box::new(E::Num(0.0, false))),
    }
}

fn expression_of(src: &str, expression: bool, marks: Marks) -> EsResult<E> {
    if src.len() > limits::MAX_SCRIPT_SIZE {
        return Err(EsError::illegal(format!(
            "exceeded max allowed inline script size in bytes [{}] with size [{}]",
            limits::MAX_SCRIPT_SIZE,
            src.len()
        )));
    }
    let (mut t, ints, at, _) = lex(src)?;
    while matches!(t.last(), Some(T::Op(o)) if o == ";") {
        t.pop();
    }
    let mut p = Parser {
        t,
        ints,
        i: 0,
        depth: 0,
        expression,
        at,
        marks,
    };
    let (e, _) = p.expr().map_err(|mut e| {
        let cause = e.extra.iter_mut().find(|(k, _)| k == "caused_by");
        if let Some((_, c)) = cause.filter(|_| expression) {
            c["reason"] = J::String(format!(
                "Invalid expression '{src}': {}",
                c["reason"].as_str().unwrap_or("")
            ));
        }
        e
    })?;
    if p.i != p.t.len() {
        return Err(unsupported("statements other than a single expression"));
    }
    Ok(e)
}

/// The numeric type of the result of a script: the values here are all `f64`, while a script field prints a
/// double and an integer differently (`2.0`, `2`).
#[derive(Debug)]
pub struct Doubles {
    e: E,
    /// the parameters given as doubles
    params: Vec<String>,
    /// the `expression` language computes in doubles only
    always: bool,
}

impl Doubles {
    /// Of a script as [`parse_script`] takes it.
    pub fn of(v: &J) -> EsResult<Doubles> {
        let src = v.as_str().or_else(|| v.get("source").or(v.get("inline"))?.as_str());
        let always = v.get("lang").and_then(|x| x.as_str()) == Some("expression");
        // (all of an expression is doubles: it is not read again for each hit)
        let src = if always { Some("0") } else { src };
        let params = v.get("params").and_then(|p| p.as_object()).into_iter().flatten();
        Ok(Doubles {
            e: expression_of(src.unwrap_or_default(), always, Marks::Doubles)?,
            params: params.filter(|(_, x)| x.is_f64()).map(|(k, _)| k.clone()).collect(),
            always,
        })
    }

    /// A result of the script; `field` tells whether the values of a field are floating-point numbers.
    pub fn json(&self, v: &Val, field: &dyn Fn(&str) -> bool) -> J {
        match v {
            Val::Num(x) if self.always || self.is(&self.e, field) => match x {
                x if x.is_finite() => J::from(*x),
                x if x.is_nan() => J::from("NaN"),
                x => J::from(if *x > 0.0 { "Infinity" } else { "-Infinity" }),
            },
            Val::Int(x) if self.always || self.is(&self.e, field) => J::from(*x as f64),
            other => other.to_json(),
        }
    }

    fn is(&self, e: &E, field: &dyn Fn(&str) -> bool) -> bool {
        match e {
            E::Num(..) | E::Str(_) | E::Bool(_) | E::Null | E::DocSize(_) | E::DocHas(_) => false,
            E::Param(p) => self.params.contains(p),
            E::Doc(f) | E::DocOr0(f) | E::DocList(f) => field(f),
            E::DocGeo(..) | E::GeoDecay(_) | E::Score | E::VecFn(..) | E::VecMag(_) | E::VecElem(..) => true,
            E::Un(_, x) => self.is(x, field),
            E::Bin(op, a, b) => {
                matches!(op, Op::Add | Op::Sub | Op::Mul | Op::Div | Op::Rem)
                    && (self.is(a, field) || self.is(b, field))
            }
            E::Tern(_, a, b) => self.is(a, field) || self.is(b, field),
            // (the functions of `Math` take and return doubles, `round` returns a long)
            E::Call(f, _) => f != "__trunc" && f != "round" && f != MILLIS,
        }
    }
}

fn num(v: &Val) -> EsResult<f64> {
    match v {
        Val::Num(x) => Ok(*x),
        Val::Int(x) => Ok(*x as f64),
        Val::Bool(_) | Val::Str(_) => Err(EsError::new(
            400,
            "script_exception",
            "runtime error: cannot apply arithmetic to non-number",
        )),
        Val::Null => Err(EsError::new(
            400,
            "script_exception",
            "runtime error: null value in arithmetic",
        )),
        Val::List(_) => Err(EsError::new(
            400,
            "script_exception",
            "runtime error: cannot apply arithmetic to a list",
        )),
    }
}

fn truthy(v: &Val) -> EsResult<bool> {
    match v {
        Val::Bool(b) => Ok(*b),
        _ => Err(EsError::new(
            400,
            "script_exception",
            "runtime error: cannot cast to boolean",
        )),
    }
}

impl Program {
    /// Divides integers as integers where both sides are; `field`: whether the values of a field are.
    fn settle(&mut self, field: &dyn Fn(&str) -> bool) {
        if std::mem::take(&mut self.open) {
            let whole = &self.whole;
            settle(&mut self.e, &|p| whole.iter().any(|w| w == p), field, &mut self.open);
        }
    }

    /// Tells that the parameters `names` are integers.
    pub fn integers(&mut self, names: impl Iterator<Item = String>) {
        self.whole.extend(names);
        self.settle(&|_| false);
    }

    /// The program for the fields of a mapping: see [`Program::settle`].
    pub fn over(&self, mapping: &crate::mapping::Mapping) -> std::borrow::Cow<'_, Program> {
        if !self.open {
            return std::borrow::Cow::Borrowed(self);
        }
        let mut out = self.clone();
        out.settle(&|f| {
            let ty = mapping.get(f).map(|f| &f.ty);
            ty.is_some_and(|t| t.is_integer())
        });
        std::borrow::Cow::Owned(out)
    }

    pub fn eval(&self, params: &HashMap<String, Val>, doc: &dyn DocView) -> EsResult<Val> {
        ev(&self.e, params, doc)
    }

    /// The script as arithmetic over the columns of one segment, when it is only arithmetic over numbers,
    /// numeric fields, points and the score; `cols` gives the column of a field. `exact`: whole numbers are what they are
    /// in Painless, and what is no longer exact in an `f64`, or goes over the end of an `int`, is left to it.
    pub fn fast(
        &self,
        params: &HashMap<String, Val>,
        cols: &dyn Fn(&str) -> Option<FastCol>,
        exact: bool,
    ) -> Option<Fast> {
        if exact && self.typed {
            return None;
        }
        let whole = |p: &str| self.whole.iter().any(|w| w == p);
        let made = Quick {
            params,
            cols,
            exact,
            whole: &whole,
        };
        made.node(&self.e, 0).map(|(f, _)| Fast(f))
    }

    /// Fields of the document the script reads.
    pub fn fields(&self) -> Vec<String> {
        fn walk(e: &E, out: &mut Vec<String>) {
            match e {
                E::Doc(f) | E::DocOr0(f) | E::DocList(f) | E::DocGeo(f, ..) | E::DocSize(f) | E::DocHas(f) => {
                    if !out.contains(f) {
                        out.push(f.clone());
                    }
                }
                E::GeoDecay(g) => {
                    g.args.iter().for_each(|a| walk(a, out));
                    if !out.contains(&g.field) {
                        out.push(g.field.clone());
                    }
                }
                E::Un(_, x) => walk(x, out),
                E::Bin(_, a, b) => {
                    walk(a, out);
                    walk(b, out);
                }
                E::Tern(c, a, b) => {
                    walk(c, out);
                    walk(a, out);
                    walk(b, out);
                }
                E::Call(_, args) => args.iter().for_each(|a| walk(a, out)),
                E::VecFn(_, q, f) => {
                    walk(q, out);
                    if !out.contains(f) {
                        out.push(f.clone());
                    }
                }
                E::VecMag(f) => {
                    if !out.contains(f) {
                        out.push(f.clone());
                    }
                }
                E::VecElem(f, i) => {
                    walk(i, out);
                    if !out.contains(f) {
                        out.push(f.clone());
                    }
                }
                E::Num(..) | E::Str(_) | E::Bool(_) | E::Null | E::Param(_) | E::Score => {}
            }
        }
        let mut out = Vec::new();
        walk(&self.e, &mut out);
        out
    }

    /// Refuses the vector functions: Elasticsearch has them in scripts that compute a score only (the
    /// accessors of `doc['f']` are available everywhere).
    pub fn without_vector_functions(self) -> EsResult<Program> {
        fn walk(e: &E) -> bool {
            match e {
                E::VecFn(..) => true,
                E::GeoDecay(g) => g.args.iter().any(walk),
                E::Un(_, x) | E::VecElem(_, x) => walk(x),
                E::Bin(_, a, b) => walk(a) || walk(b),
                E::Tern(c, a, b) => walk(c) || walk(a) || walk(b),
                E::Call(_, args) => args.iter().any(walk),
                _ => false,
            }
        }
        if walk(&self.e) {
            return Err(EsError::new(
                400,
                "script_exception",
                crate::vectors::NOT_A_SCORE_SCRIPT,
            ));
        }
        Ok(self)
    }

    /// A parameter it names and is not given.
    pub fn unknown(&self, given: &HashMap<String, Val>) -> Option<&str> {
        fn walk<'e>(e: &'e E, given: &HashMap<String, Val>) -> Option<&'e str> {
            match e {
                E::Param(n) => (!given.contains_key(n)).then_some(n),
                E::Un(_, x) => walk(x, given),
                E::Bin(_, a, b) => walk(a, given).or_else(|| walk(b, given)),
                E::Tern(c, a, b) => [c, a, b].into_iter().find_map(|e| walk(e, given)),
                E::Call(_, args) => args.iter().find_map(|e| walk(e, given)),
                _ => None,
            }
        }
        walk(&self.e, given)
    }

    /// Whether the script reads `_score`.
    pub fn uses_score(&self) -> bool {
        fn walk(e: &E) -> bool {
            match e {
                E::Score => true,
                E::Un(_, x) => walk(x),
                E::Bin(_, a, b) => walk(a) || walk(b),
                E::Tern(c, a, b) => walk(c) || walk(a) || walk(b),
                E::Call(_, args) => args.iter().any(walk),
                E::VecFn(_, x, _) | E::VecElem(_, x) => walk(x),
                E::GeoDecay(g) => g.args.iter().any(walk),
                _ => false,
            }
        }
        walk(&self.e)
    }
}

/// A compiled script with its parameters.
#[derive(Debug)]
pub struct Script {
    pub prog: Program,
    pub params: HashMap<String, Val>,
}

impl Script {
    pub fn parse(v: &J) -> EsResult<Script> {
        let (prog, params) = parse_script(v)?;
        Ok(Script { prog, params })
    }

    /// A script that does not compute a score (see [`Program::without_vector_functions`]).
    pub fn parse_plain(v: &J) -> EsResult<Script> {
        let (prog, params) = parse_script(v)?;
        Ok(Script {
            prog: prog.without_vector_functions()?,
            params,
        })
    }
}

/// `{"source": "...", "params": {...}}` or a bare string → compiled script and its parameters.
pub fn parse_script(v: &J) -> EsResult<(Program, HashMap<String, Val>)> {
    let s = Source::parse(v)?;
    let mut prog = s.compile()?;
    if s.expression {
        if let Some(name) = prog.unknown(&s.params) {
            // (the parameters are no variable of their own)
            let name = if name.starts_with("params.") { "params" } else { name };
            return Err(bad_expression(format!("Unknown variable [{name}]"), true));
        }
    }
    let given = v.get("params").and_then(|p| p.as_object()).into_iter().flatten();
    prog.integers(given.filter(|(_, x)| x.is_i64() || x.is_u64()).map(|(k, _)| k.clone()));
    Ok((prog, s.params))
}

/// A script as it is given in a request.
#[derive(Clone, Debug)]
pub struct Source {
    pub text: String,
    /// the `expression` language instead of painless
    expression: bool,
    pub params: HashMap<String, Val>,
}

impl Source {
    pub fn parse(v: &J) -> EsResult<Source> {
        parse_source(v)
    }

    pub fn compile(&self) -> EsResult<Program> {
        compile_lang(&self.text, self.expression)
    }

    /// The program, compiled again only when this thread compiled several others since.
    pub fn compiled(&self) -> EsResult<std::rc::Rc<Program>> {
        const KEPT: usize = 8;
        type Last = Vec<(String, bool, std::rc::Rc<Program>)>;
        thread_local! {
            static LAST: std::cell::RefCell<Last> = const { std::cell::RefCell::new(Vec::new()) };
        }
        LAST.with(|l| {
            let found = |x: &(String, bool, _)| x.0 == self.text && x.1 == self.expression;
            if let Some((.., p)) = l.borrow().iter().find(|x| found(x)) {
                return Ok(p.clone());
            }
            let p = std::rc::Rc::new(self.compile()?);
            let mut l = l.borrow_mut();
            if l.len() == KEPT {
                l.remove(0);
            }
            l.push((self.text.clone(), self.expression, p.clone()));
            Ok(p)
        })
    }

    /// The runtime error `e` of the last of `runs` (the variables of each run, in order) as Elasticsearch
    /// prints it: with the script, the place in it, and the Java exception behind it. A failure this does not
    /// trace has an empty `script_stack`, no place and our reason.
    ///
    /// `runs` shows the variables of one run after another until it is told to stop.
    pub fn runtime_error(&self, runs: impl FnOnce(&mut See<'_>), e: EsError) -> EsError {
        if e.typ != "script_exception" {
            return e;
        }
        let failed = match self.expression {
            true => None,
            false => self.trace(runs),
        };
        let mut out = EsError::new(e.status, "script_exception", "runtime error");
        let stack = match &failed {
            Some(f) => json!([f.snippet, format!("{}^---- HERE", " ".repeat(f.offset - f.start))]),
            None => json!([]),
        };
        let lang = if self.expression { "expression" } else { "painless" };
        out.extra = vec![
            ("script_stack".into(), stack),
            ("script".into(), json!(self.text)),
            ("lang".into(), json!(lang)),
        ];
        let cause = match failed {
            Some(f) => {
                let end = f.start + f.snippet.encode_utf16().count();
                let place = json!({"offset": f.offset, "start": f.start, "end": end});
                out.extra.push(("position".into(), place));
                let reason = format!("Cannot invoke \"Object.getClass()\" because \"{}\" is null", f.operand);
                json!({"type": "null_pointer_exception", "reason": reason})
            }
            None => {
                let reason = e.reason.strip_prefix("runtime error: ").unwrap_or(&e.reason);
                json!({"type": "illegal_argument_exception", "reason": reason})
            }
        };
        out.extra.push(("caused_by".into(), cause));
        out
    }

    fn trace(&self, runs: impl FnOnce(&mut See<'_>)) -> Option<Failed> {
        let e = expression_of(&self.text, false, Marks::Places).ok()?;
        let mut t = Trace::default();
        let mut failed = None;
        runs(&mut |p| {
            crate::util::paced(64);
            failed = t.run(&e, p).err();
            failed.is_none()
        });
        let (operand, at) = failed??;
        // (places are counted in UTF-16 units; the script is one statement, up to its end)
        let units = |chars: usize| self.text.chars().take(chars).map(char::len_utf16).sum::<usize>();
        let snippet = self.text.trim_start();
        Some(Failed {
            operand,
            offset: units(at),
            start: units(self.text.chars().count() - snippet.chars().count()),
            snippet: snippet.to_string(),
        })
    }
}

/// Takes the variables of a run of a script; `false`: no more are needed.
pub type See<'a> = dyn FnMut(&HashMap<String, Val>) -> bool + 'a;

/// Sets a variable of a script.
pub fn set_var(vars: &mut HashMap<String, Val>, name: &str, v: Val) {
    match vars.get_mut(name) {
        Some(old) => *old = v,
        None => {
            vars.insert(name.to_string(), v);
        }
    }
}

/// An operator of a script with a `null` operand.
struct Failed {
    /// the variable of the Java method that found it
    operand: &'static str,
    offset: usize,
    start: usize,
    snippet: String,
}

/// Runs a script parsed with [`Marks::Places`] again to find the operator that failed.
#[derive(Default)]
struct Trace {
    /// the operators evaluated before, by their address: Java links a dynamic operator when it is first
    /// evaluated, and from then on a guard with other names for the operands sees the `null`
    linked: std::collections::HashSet<*const E>,
}

impl Trace {
    /// The value; or the `null` operand with its place, `None` when the failure is of another kind.
    fn run(&mut self, e: &E, p: &HashMap<String, Val>) -> Result<Val, Option<(&'static str, usize)>> {
        let eval = |e: &E| ev(e, p, &NoDoc).map_err(|_| None);
        let known = |v: Val| match v {
            Val::Num(x) => Ok(E::Num(x, false)),
            Val::Int(x) => Ok(E::Num(x as f64, true)),
            Val::Str(s) => Ok(E::Str(s)),
            Val::Bool(b) => Ok(E::Bool(b)),
            Val::Null => Ok(E::Null),
            Val::List(_) => Err(None),
        };
        match e {
            E::Call(f, args) if f == "__at" => eval(&args[0]),
            E::Call(f, args) if f == "__cast" => match self.run(&args[0], p)? {
                Val::Null => Err(None),
                v => Ok(v),
            },
            E::Call(f, args) => {
                let args = args.iter().map(|a| self.run(a, p).and_then(known));
                eval(&E::Call(f.clone(), args.collect::<Result<_, _>>()?))
            }
            E::Un(op, x) => eval(&E::Un(*op, Box::new(known(self.run(x, p)?)?))),
            E::Tern(c, a, b) => match truthy(&self.run(c, p)?).map_err(|_| None)? {
                true => self.run(a, p),
                false => self.run(b, p),
            },
            E::Bin(op @ (Op::And | Op::Or), a, b) => {
                let left = truthy(&self.run(a, p)?).map_err(|_| None)?;
                if left == (*op == Op::Or) {
                    return Ok(Val::Bool(left));
                }
                truthy(&self.run(b, p)?).map(Val::Bool).map_err(|_| None)
            }
            E::Bin(op, a, b) => {
                let (x, y) = (self.run(a, p)?, self.run(b, p)?);
                let linked = !self.linked.insert(e);
                let text = matches!((op, &x, &y), (Op::Add, Val::Str(_), _) | (Op::Add, _, Val::Str(_)));
                let left = matches!(x, Val::Null);
                if !matches!(op, Op::Eq | Op::Ne) && !text && (left || matches!(y, Val::Null)) {
                    // (`+` of two untyped values expects a `null`: one of them may be a string)
                    let guarded = linked && !(*op == Op::Add && untyped(a) && untyped(b));
                    let operand = match (left, guarded) {
                        (true, true) => "leftObject",
                        (true, false) => "left",
                        (false, true) => "rightObject",
                        (false, false) => "right",
                    };
                    return Err(last_place(e).map(|at| (operand, at)));
                }
                eval(&E::Bin(*op, Box::new(known(x)?), Box::new(known(y)?)))
            }
            _ => eval(e),
        }
    }
}

/// Whether an expression is a `def` for Painless: a parameter, or what is computed from one.
fn untyped(e: &E) -> bool {
    match e {
        E::Call(f, _) => f == "__at",
        E::Un('-', x) => untyped(x),
        E::Bin(Op::Add | Op::Sub | Op::Mul | Op::Div | Op::Rem, a, b) => untyped(a) || untyped(b),
        E::Tern(_, a, b) => untyped(a) || untyped(b),
        _ => false,
    }
}

/// The place an error of the operator `e` is reported at: the last one written into the compiled code before
/// the operator, that of the last parameter in it (a constant or the operator itself writes none there).
fn last_place(e: &E) -> Option<usize> {
    match e {
        E::Call(f, args) if f == "__at" => match &args[1] {
            E::Num(at, _) => Some(*at as usize),
            _ => None,
        },
        E::Un(_, x) => last_place(x),
        E::Bin(_, a, b) => last_place(b).or_else(|| last_place(a)),
        E::Tern(c, a, b) => last_place(b).or_else(|| last_place(a)).or_else(|| last_place(c)),
        // (a cast and a call write places of their own after their arguments)
        _ => None,
    }
}

/// Whether the word `name` is in `src`.
fn names(src: &str, name: &str) -> bool {
    let part = |c: char| c.is_alphanumeric() || c == '_';
    src.split(|c| !part(c)).any(|w| w == name)
}

fn parse_source(v: &J) -> EsResult<Source> {
    let mut expression = false;
    let src = match v {
        J::String(s) => s.as_str(),
        J::Object(o) => {
            if let Some(lang) = o.get("lang").and_then(|x| x.as_str()) {
                if lang != "painless" && lang != "expression" {
                    return Err(EsError::illegal(format!("script_lang not supported [{lang}]")));
                }
                expression = lang == "expression";
            }
            if o.contains_key("id") {
                return Err(EsError::unsupported("stored scripts"));
            }
            o.get("source")
                .or(o.get("inline"))
                .and_then(|x| x.as_str())
                .ok_or_else(|| {
                    EsError::illegal("must specify either [source] for an inline script or [id] for a stored script")
                })?
        }
        _ => return Err(EsError::parsing("[script] malformed")),
    };
    let mut params = HashMap::new();
    for (k, x) in v.get("params").and_then(|p| p.as_object()).into_iter().flatten() {
        params.insert(
            k.clone(),
            match x {
                J::Number(n) => n
                    .as_i64()
                    .map_or_else(|| Val::Num(n.as_f64().unwrap_or(f64::NAN)), Val::long),
                // (one the expression does not name is of no matter)
                _ if expression && names(src, k) => {
                    return Err(bad_expression(format!("Parameter [{k}] must be a numeric type"), true));
                }
                J::Bool(b) => Val::Bool(*b),
                J::String(s) => Val::Str(s.clone()),
                J::Null => Val::Null,
                // a list of numbers is a query vector
                J::Array(a) if a.iter().all(|n| n.is_number()) => Val::List(rdb_common::sync::Arc::new(
                    a.iter().filter_map(|n| n.as_f64()).collect(),
                )),
                _ => return Err(unsupported("map parameters and lists of anything but numbers")),
            },
        );
    }
    Ok(Source {
        text: src.to_string(),
        expression,
        params,
    })
}

impl Val {
    /// A `long`: what an `f64` holds exactly is a [`Val::Num`], the digits of the others are kept.
    pub fn long(x: i64) -> Val {
        match (x as f64) as i128 == x as i128 {
            true => Val::Num(x as f64),
            false => Val::Int(x),
        }
    }

    /// The number it is, as a double.
    pub fn number(&self) -> Option<f64> {
        match self {
            Val::Num(x) => Some(*x),
            Val::Int(x) => Some(*x as f64),
            _ => None,
        }
    }

    /// The same with a `long` as a double, for what is one in Elasticsearch: a score, the number a sort goes by.
    pub fn into_double(self) -> Val {
        self.number().map_or(self, Val::Num)
    }

    /// The `long` it is, if a number without a fraction.
    fn whole(&self) -> Option<i64> {
        match self {
            Val::Int(x) => Some(*x),
            Val::Num(x) if x.fract() == 0.0 && x.abs() < i64::MAX as f64 => Some(*x as i64),
            _ => None,
        }
    }

    pub fn to_json(&self) -> J {
        match self {
            Val::Num(x) if x.fract() == 0.0 && x.abs() < 9.0e15 => J::from(*x as i64),
            Val::Num(x) => serde_json::Number::from_f64(*x).map(J::Number).unwrap_or(J::Null),
            Val::Int(x) => J::from(*x),
            Val::Bool(b) => J::Bool(*b),
            Val::Str(s) => J::String(s.clone()),
            Val::Null => J::Null,
            Val::List(l) => J::Array(l.iter().map(|x| Val::Num(*x).to_json()).collect()),
        }
    }
}

/// A binary operator where a side is a `long` no double holds: exact if both are whole numbers, as `long` in Java (which
/// goes round when it overflows), and as doubles otherwise. `None`: a side is no number.
#[cold]
#[inline(never)]
fn long_op(op: Op, x: &Val, y: &Val) -> Option<EsResult<Val>> {
    if !matches!((x, y), (Val::Int(_), _) | (_, Val::Int(_))) {
        return None;
    }
    let doubles = || Some(ev_numbers(op, x.number()?, y.number()?));
    let (Some(a), Some(b)) = (x.whole(), y.whole()) else {
        return doubles();
    };
    Some(Ok(match op {
        Op::Add => Val::long(a.wrapping_add(b)),
        Op::Sub => Val::long(a.wrapping_sub(b)),
        Op::Mul => Val::long(a.wrapping_mul(b)),
        Op::Rem if b != 0 => Val::long(a.wrapping_rem(b)),
        // (a quotient of integers is one by the call around it, see `INTEGER`)
        Op::Div | Op::Rem | Op::And | Op::Or => return doubles(),
        Op::Eq => Val::Bool(a == b),
        Op::Ne => Val::Bool(a != b),
        Op::Lt => Val::Bool(a < b),
        Op::Le => Val::Bool(a <= b),
        Op::Gt => Val::Bool(a > b),
        Op::Ge => Val::Bool(a >= b),
    }))
}

/// A binary operator on two doubles.
#[inline]
fn ev_numbers(op: Op, x: f64, y: f64) -> EsResult<Val> {
    Ok(match op {
        Op::Add => Val::Num(x + y),
        Op::Sub => Val::Num(x - y),
        Op::Mul => Val::Num(x * y),
        Op::Div => Val::Num(x / y),
        Op::Rem => Val::Num(x % y),
        Op::Eq => Val::Bool(x == y),
        Op::Ne => Val::Bool(x != y),
        Op::Lt => Val::Bool(x < y),
        Op::Le => Val::Bool(x <= y),
        Op::Gt => Val::Bool(x > y),
        Op::Ge => Val::Bool(x >= y),
        Op::And | Op::Or => return Err(unsupported("logical operator on numbers")),
    })
}

/// A binary operator where a side is not a number: equality of any values, string concatenation and
/// comparison. Arithmetic on anything else is an error.
#[cold]
#[inline(never)]
fn mixed_op(op: Op, x: Val, y: Val) -> EsResult<Val> {
    if let Some(v) = long_op(op, &x, &y) {
        return v;
    }
    Ok(match (op, &x, &y) {
        (Op::Eq, _, _) => Val::Bool(x == y),
        (Op::Ne, _, _) => Val::Bool(x != y),
        (Op::Add, Val::Str(_), _) | (Op::Add, _, Val::Str(_)) => {
            let text = |v: &Val| match v {
                Val::Str(s) => s.clone(),
                other => other.to_json().to_string(),
            };
            let (x, y) = (text(&x), text(&y));
            if x.len() + y.len() > MAX_STRING_LEN {
                return Err(EsError::new(
                    400,
                    "script_exception",
                    format!("runtime error: string is larger than the limit of [{MAX_STRING_LEN}] bytes"),
                ));
            }
            crate::memgov::check_search("script")?;
            Val::Str(x + &y)
        }
        (Op::Lt, Val::Str(a), Val::Str(b)) => Val::Bool(a < b),
        (Op::Le, Val::Str(a), Val::Str(b)) => Val::Bool(a <= b),
        (Op::Gt, Val::Str(a), Val::Str(b)) => Val::Bool(a > b),
        (Op::Ge, Val::Str(a), Val::Str(b)) => Val::Bool(a >= b),
        _ => {
            // raises the error that says which side is not a number
            num(&x)?;
            num(&y)?;
            Val::Null
        }
    })
}

fn no_value(f: &str) -> EsError {
    EsError::new(
        400,
        "script_exception",
        format!("runtime error: A document doesn't have a value for a field! Use doc[<field>].size()==0 to check if a document is missing a field! [{f}]"),
    )
}

/// The arguments of a geo decay function as the numbers the curve needs.
fn geo_decay_consts(args: &[E; 4], p: &HashMap<String, Val>, doc: &dyn DocView) -> EsResult<GeoDecayConsts> {
    let bad = |what: &str| EsError::illegal(format!("decay function: malformed [{what}]"));
    let meters = |v: Val, what: &str| -> EsResult<f64> {
        match v {
            Val::Num(x) => Ok(x),
            Val::Int(x) => Ok(x as f64),
            Val::Str(s) => crate::geo::parse_distance(&J::String(s)).ok_or_else(|| bad(what)),
            _ => Err(bad(what)),
        }
    };
    let (lat, lon) = match ev(&args[0], p, doc)? {
        Val::Str(s) => crate::painless::origin(&s)?,
        _ => return Err(bad("origin")),
    };
    let scale = meters(ev(&args[1], p, doc)?, "scale")?;
    let offset = meters(ev(&args[2], p, doc)?, "offset")?;
    let decay = num(&ev(&args[3], p, doc)?)?;
    Ok(GeoDecayConsts {
        lat,
        lon,
        offset,
        scale,
        decay,
    })
}

/// A geo decay function of a document (out of line: `ev` recurses, and its frame must stay small).
#[inline(never)]
fn geo_decay_value(g: &GeoDecay, p: &HashMap<String, Val>, doc: &dyn DocView) -> EsResult<Val> {
    let c = match g.resolved.get() {
        Some(c) => *c,
        None => {
            let c = geo_decay_consts(&g.args, p, doc)?;
            if g.constant {
                let _ = g.resolved.set(c);
            }
            c
        }
    };
    let (la, lo) = doc.geo(&g.field)?.ok_or_else(|| no_value(&g.field))?;
    let distance = (crate::geo::sloppy_m(c.lat, c.lon, la, lo) - c.offset).max(0.0);
    Ok(Val::Num(crate::painless::decayed(g.name, distance, c.scale, c.decay)))
}

/// A column a [`Fast`] script reads.
pub enum FastCol {
    Num(rdb_common::sync::Arc<crate::index::Dv>),
    /// dates: numbers only where the script asks for their milliseconds
    Date(rdb_common::sync::Arc<crate::index::Dv>),
    /// latitudes and longitudes
    Geo(
        rdb_common::sync::Arc<crate::index::Dv>,
        rdb_common::sync::Arc<crate::index::Dv>,
    ),
    /// the vectors of a `dense_vector` field
    Vector(rdb_common::sync::Arc<crate::vectors::VecCol>),
}

/// A script compiled for one segment: numbers only, the columns bound. [`Fast::eval`] answers `None` where
/// the interpreter has more to say (a document without a value in painless): the row is then run by [`ev`],
/// which gives the same number or the error.
pub struct Fast(F);

enum F {
    C(f64),
    Score,
    /// a whole number, which is left to the interpreter where it is larger than this, or none
    Within(f64, Box<F>),
    /// a whole number, which has no zero below zero
    Unsigned(Box<F>),
    /// a column; `true`: 0 for a document without a value (the `expression` language)
    Col(rdb_common::sync::Arc<crate::index::Dv>, bool),
    /// a point's latitude (`true`) or longitude, then the same flag
    Geo(
        rdb_common::sync::Arc<crate::index::Dv>,
        rdb_common::sync::Arc<crate::index::Dv>,
        bool,
        bool,
    ),
    /// a geo decay function of the points of a field
    Decay(
        Box<Decay>,
        rdb_common::sync::Arc<crate::index::Dv>,
        rdb_common::sync::Arc<crate::index::Dv>,
    ),
    Neg(Box<F>),
    Bin(Op, Box<F>, Box<F>),
    Call(Math, Vec<F>),
    /// a vector function of a constant query vector
    Vec(Box<crate::vectors::FastVec>),
}

struct Decay {
    name: &'static str,
    from: crate::geo::SloppyFrom,
    c: GeoDecayConsts,
}

impl Decay {
    #[inline]
    fn at(&self, lat: f64, lon: f64) -> f64 {
        let distance = (self.from.m(lat, lon) - self.c.offset).max(0.0);
        crate::painless::decayed(self.name, distance, self.c.scale, self.c.decay)
    }
}

/// The functions a [`Fast`] script calls.
#[derive(Clone, Copy)]
enum Math {
    Max,
    Min,
    Abs,
    Sqrt,
    Ln,
    Log10,
    Exp,
    Pow,
    Round,
    Floor,
    Ceil,
    Trunc,
    /// a quotient of two integers: none when it was divided by zero
    Integer,
    Unary(fn(f64) -> f64),
}

pub(crate) fn unary_math(name: &str) -> Option<fn(f64) -> f64> {
    Some(match name {
        "sin" => f64::sin,
        "cos" => f64::cos,
        "tan" => f64::tan,
        "asin" => f64::asin,
        "acos" => f64::acos,
        "atan" => f64::atan,
        "sinh" => f64::sinh,
        "cosh" => f64::cosh,
        "tanh" => f64::tanh,
        "cbrt" => f64::cbrt,
        "expm1" => f64::exp_m1,
        "log1p" => f64::ln_1p,
        "toRadians" => f64::to_radians,
        "toDegrees" => f64::to_degrees,
        _ => return None,
    })
}

/// What a node of a [`Fast`] script is in Painless.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Whole {
    Int,
    Long,
    /// a fraction
    No,
}

/// The largest whole number that nothing else is rounded to: `2^53` is what the one after it is as an `f64`.
const EXACT: f64 = ((1u64 << 53) - 1) as f64;

impl Whole {
    /// A result of this type: what a wrap or a rounding would change is not `ok`.
    fn held(self, f: F) -> F {
        match self {
            Whole::Int => F::Within(i32::MAX as f64, Box::new(f)),
            Whole::Long => F::Within(EXACT, Box::new(f)),
            Whole::No => f,
        }
    }
}

/// Makes a [`Fast`] script.
struct Quick<'a> {
    params: &'a HashMap<String, Val>,
    cols: &'a dyn Fn(&str) -> Option<FastCol>,
    exact: bool,
    /// which parameters are whole numbers
    whole: &'a dyn Fn(&str) -> bool,
}

impl Quick<'_> {
    fn held(&self, w: Whole, f: F) -> (F, Whole) {
        match self.exact {
            true => (w.held(f), w),
            false => (f, Whole::No),
        }
    }

    /// [`Quick::held`] of what may be zero below zero: any but a sum or a difference.
    fn unsigned(&self, w: Whole, f: F) -> (F, Whole) {
        match self.exact && w != Whole::No {
            true => self.held(w, F::Unsigned(Box::new(f))),
            false => self.held(w, f),
        }
    }

    fn node(&self, e: &E, depth: usize) -> Option<(F, Whole)> {
        use crate::index::Dv;
        if depth > 64 {
            return None;
        }
        let sub = |x: &E| self.node(x, depth + 1);
        // (of one that is larger the digits are lost already)
        let constant = |x: f64| match x.abs() {
            n if n <= i32::MAX as f64 => Some((F::C(x), Whole::Int)),
            n if n <= EXACT || !self.exact => Some((F::C(x), Whole::Long)),
            _ => None,
        };
        let col = |dv: rdb_common::sync::Arc<Dv>, zero: bool| match (&*dv, self.exact) {
            (Dv::I { .. }, true) => self.held(Whole::Long, F::Col(dv, zero)),
            _ => (F::Col(dv, zero), Whole::No),
        };
        Some(match e {
            E::Num(n, true) => constant(*n)?,
            E::Num(n, false) => (F::C(*n), Whole::No),
            E::Param(n) => match self.params.get(n) {
                Some(Val::Num(x)) if (self.whole)(n) => constant(*x)?,
                Some(Val::Num(x)) => (F::C(*x), Whole::No),
                _ => return None,
            },
            E::Doc(f) | E::DocOr0(f) => match (self.cols)(f)? {
                FastCol::Num(dv) => col(dv, matches!(e, E::DocOr0(_))),
                FastCol::Date(dv) if !self.exact => col(dv, matches!(e, E::DocOr0(_))),
                _ => return None,
            },
            E::Call(name, a) if name == MILLIS => match &a[..] {
                [E::Doc(f) | E::DocOr0(f)] => match (self.cols)(f)? {
                    FastCol::Date(dv) => col(dv, false),
                    _ => return None,
                },
                _ => return None,
            },
            E::DocGeo(f, lat, or_zero) => match (self.cols)(f)? {
                FastCol::Geo(la, lo) => (F::Geo(la, lo, *lat, *or_zero), Whole::No),
                _ => return None,
            },
            E::GeoDecay(g) => match (self.cols)(&g.field)? {
                FastCol::Geo(la, lo) => {
                    // (Painless takes texts and then a number, the other languages have no such function)
                    let [a, b, c, d] = &g.args;
                    let text = |e: &E| match e {
                        E::Str(s) => Some(s.clone()),
                        E::Param(n) => match self.params.get(n) {
                            Some(Val::Str(s)) => Some(s.clone()),
                            _ => None,
                        },
                        _ => None,
                    };
                    let meters = |e: &E| crate::geo::parse_distance(&J::String(text(e)?));
                    let (lat, lon) = crate::painless::origin(&text(a)?).ok()?;
                    let (F::C(decay), _) = sub(d)? else { return None };
                    let c = GeoDecayConsts {
                        lat,
                        lon,
                        offset: meters(c)?,
                        scale: meters(b)?,
                        decay,
                    };
                    let from = crate::geo::SloppyFrom::new(lat, lon);
                    (F::Decay(Box::new(Decay { name: g.name, from, c }), la, lo), Whole::No)
                }
                _ => return None,
            },
            E::VecFn(func, q, f) => match (&**q, (self.cols)(f)?) {
                (E::Param(n), FastCol::Vector(col)) => match self.params.get(n) {
                    Some(Val::List(q)) => (
                        F::Vec(Box::new(crate::vectors::FastVec::new(*func, q, col)?)),
                        Whole::No,
                    ),
                    _ => return None,
                },
                _ => return None,
            },
            E::Score => (F::Score, Whole::No),
            E::Un('-', x) => {
                let (f, w) = sub(x)?;
                self.unsigned(w, F::Neg(Box::new(f)))
            }
            E::Bin(op @ (Op::Add | Op::Sub | Op::Mul | Op::Div | Op::Rem), a, b) => {
                let ((a, x), (b, y)) = (sub(a)?, sub(b)?);
                let w = if x > y { x } else { y };
                let f = F::Bin(*op, Box::new(a), Box::new(b));
                // (every result of whole numbers is looked at: none is one of a division by zero)
                match op {
                    Op::Div if self.exact && w != Whole::No => self.unsigned(w, F::Call(Math::Integer, vec![f])),
                    Op::Add | Op::Sub => self.held(w, f),
                    _ => self.unsigned(w, f),
                }
            }
            E::Call(f, args) => {
                let (m, w) = match f.as_str() {
                    "max" => (Math::Max, Whole::No),
                    "min" => (Math::Min, Whole::No),
                    "abs" => (Math::Abs, Whole::No),
                    "sqrt" => (Math::Sqrt, Whole::No),
                    "log" => (Math::Ln, Whole::No),
                    "log10" => (Math::Log10, Whole::No),
                    "exp" => (Math::Exp, Whole::No),
                    "pow" => (Math::Pow, Whole::No),
                    "round" => (Math::Round, Whole::Long),
                    "floor" => (Math::Floor, Whole::No),
                    "ceil" => (Math::Ceil, Whole::No),
                    // (a cast to a type of whole numbers: any of them holds what an `int` does)
                    "__trunc" => (Math::Trunc, Whole::Int),
                    INTEGER => (Math::Integer, Whole::Long),
                    "__double" => return sub(args.first()?).map(|(f, _)| (f, Whole::No)),
                    other => (Math::Unary(unary_math(other)?), Whole::No),
                };
                let a = args.iter().map(sub).collect::<Option<Vec<(F, Whole)>>>()?;
                let w = match m {
                    Math::Integer => a.first().map_or(w, |a| a.1),
                    _ => w,
                };
                let f = F::Call(m, a.into_iter().map(|a| a.0).collect());
                self.unsigned(w, f)
            }
            _ => return None,
        })
    }
}

impl Fast {
    #[inline]
    pub fn eval(&self, row: u32, score: f64) -> Option<f64> {
        fast_ev(&self.0, row as usize, score)
    }
}

impl Fast {
    /// [`Fast::eval`] for many rows at once, node by node over the whole batch: the same numbers, without
    /// walking the tree for every row. `score[i]` is the score of `rows[i]` (there need be none for a script that does not
    /// ask); where there is no number `ok[i]` is taken away.
    pub fn eval_many(&self, rows: &[u32], score: &[f64], ok: &mut [bool]) -> Vec<f64> {
        vec_ev(&self.0, rows, score, ok)
    }
}

/// The coordinate of the points of the rows, as [`crate::geo::quantize`] gives it; as [`vec_col`]. (One a document has it
/// has both of.)
fn vec_geo(dv: &crate::index::Dv, lat: bool, rows: &[u32], or_zero: bool, ok: &mut [bool]) -> Vec<f64> {
    let mut out = vec_col(dv, rows, or_zero, ok);
    crate::geo::quantize_all(&mut out, lat);
    out
}

/// The values of a column for the rows; a row without one is 0 when `or_zero`, otherwise marked not `ok`.
fn vec_col(dv: &crate::index::Dv, rows: &[u32], or_zero: bool, ok: &mut [bool]) -> Vec<f64> {
    use crate::index::Dv;
    let mut out = Vec::with_capacity(rows.len());
    match dv {
        Dv::F { vals, valid: None } => out.extend(rows.iter().map(|r| vals[*r as usize])),
        Dv::I { vals, valid: None } => out.extend(rows.iter().map(|r| vals[*r as usize] as f64)),
        _ => {
            for (i, r) in rows.iter().enumerate() {
                out.push(match dv.f64(*r as usize) {
                    Some(x) => x,
                    None => {
                        ok[i] &= or_zero;
                        0.0
                    }
                });
            }
        }
    }
    out
}

/// `Math.max`: no number is none here either, and 0 is above -0.
#[inline]
fn larger(a: f64, b: f64) -> f64 {
    if a > b || a.is_nan() || a == b && a.is_sign_positive() {
        a
    } else {
        b
    }
}

fn vec_ev(f: &F, rows: &[u32], score: &[f64], ok: &mut [bool]) -> Vec<f64> {
    crate::util::paced(rows.len());
    match f {
        F::Vec(v) => v.many(rows, ok),
        F::C(x) => vec![*x; rows.len()],
        F::Score => score.to_vec(),
        F::Col(dv, or_zero) => vec_col(dv, rows, *or_zero, ok),
        F::Geo(la, lo, lat, or_zero) => vec_geo(if *lat { la } else { lo }, *lat, rows, *or_zero, ok),
        F::Decay(d, la, lo) => {
            let mut a = vec_geo(la, true, rows, false, ok);
            let o = vec_geo(lo, false, rows, false, ok);
            a.iter_mut().zip(o).for_each(|(a, o)| *a = d.at(*a, o));
            a
        }
        F::Within(most, x) => {
            let (x, signed) = match &**x {
                F::Unsigned(x) => (x, false),
                _ => (x, true),
            };
            let mut v = vec_ev(x, rows, score, ok);
            // (no number is not within either)
            let mut all = true;
            if signed {
                v.iter().for_each(|x| all &= x.abs() <= *most);
            } else {
                v.iter_mut().for_each(|x| {
                    *x += 0.0;
                    all &= x.abs() <= *most;
                });
            }
            if !all {
                v.iter().zip(ok).for_each(|(x, ok)| *ok &= x.abs() <= *most);
            }
            v
        }
        F::Unsigned(x) => {
            let mut v = vec_ev(x, rows, score, ok);
            v.iter_mut().for_each(|x| *x += 0.0);
            v
        }
        F::Neg(x) => {
            let mut v = vec_ev(x, rows, score, ok);
            v.iter_mut().for_each(|a| *a = -*a);
            v
        }
        F::Bin(op, a, b) => {
            let mut x = vec_ev(a, rows, score, ok);
            let y = vec_ev(b, rows, score, ok);
            let it = x.iter_mut().zip(&y);
            match op {
                Op::Add => it.for_each(|(a, b)| *a += b),
                Op::Sub => it.for_each(|(a, b)| *a -= b),
                Op::Mul => it.for_each(|(a, b)| *a *= b),
                Op::Div => it.for_each(|(a, b)| *a /= b),
                _ => it.for_each(|(a, b)| *a %= b),
            }
            x
        }
        F::Call(name, args) => {
            let mut a: Vec<Vec<f64>> = args.iter().map(|x| vec_ev(x, rows, score, ok)).collect();
            a.truncate(2);
            let second = if a.len() > 1 { a.pop() } else { None };
            let mut x = a.pop().unwrap_or_else(|| vec![f64::NAN; rows.len()]);
            let y = |i: usize| second.as_ref().map_or(f64::NAN, |s| s[i]);
            for (i, v) in x.iter_mut().enumerate() {
                *v = match name {
                    Math::Max => larger(*v, y(i)),
                    Math::Min => -larger(-*v, -y(i)),
                    Math::Abs => v.abs(),
                    Math::Sqrt => v.sqrt(),
                    Math::Ln => v.ln(),
                    Math::Log10 => v.log10(),
                    Math::Exp => v.exp(),
                    Math::Pow => java_pow(*v, y(i)),
                    Math::Round => crate::present::java_round(*v),
                    Math::Floor => v.floor(),
                    Math::Ceil => v.ceil(),
                    Math::Trunc => v.trunc(),
                    Math::Integer => {
                        ok[i] &= v.is_finite();
                        v.trunc()
                    }
                    Math::Unary(f) => f(*v),
                };
            }
            x
        }
    }
}

fn fast_ev(f: &F, r: usize, score: f64) -> Option<f64> {
    Some(match f {
        F::Vec(v) => v.at(r as u32)?,
        F::C(x) => *x,
        F::Score => score,
        F::Col(dv, or_zero) => match dv.f64(r) {
            Some(x) => x,
            None if *or_zero => 0.0,
            None => return None,
        },
        F::Geo(la, lo, lat, or_zero) => match (la.f64(r), lo.f64(r)) {
            (Some(a), Some(o)) => {
                let (a, o) = crate::geo::quantize(a, o);
                if *lat {
                    a
                } else {
                    o
                }
            }
            _ if *or_zero => 0.0,
            _ => return None,
        },
        F::Decay(d, la, lo) => {
            let (a, o) = crate::geo::quantize(la.f64(r)?, lo.f64(r)?);
            d.at(a, o)
        }
        F::Within(most, x) => fast_ev(x, r, score).filter(|x| x.abs() <= *most)?,
        F::Unsigned(x) => fast_ev(x, r, score)? + 0.0,
        F::Neg(x) => -fast_ev(x, r, score)?,
        F::Bin(op, a, b) => {
            let (x, y) = (fast_ev(a, r, score)?, fast_ev(b, r, score)?);
            match op {
                Op::Add => x + y,
                Op::Sub => x - y,
                Op::Mul => x * y,
                Op::Div => x / y,
                _ => x % y,
            }
        }
        F::Call(name, args) => {
            let mut a = [f64::NAN; 2];
            for (i, x) in args.iter().enumerate() {
                let v = fast_ev(x, r, score)?;
                if i < 2 {
                    a[i] = v;
                }
            }
            match name {
                Math::Max => larger(a[0], a[1]),
                Math::Min => -larger(-a[0], -a[1]),
                Math::Abs => a[0].abs(),
                Math::Sqrt => a[0].sqrt(),
                Math::Ln => a[0].ln(),
                Math::Log10 => a[0].log10(),
                Math::Exp => a[0].exp(),
                Math::Pow => java_pow(a[0], a[1]),
                Math::Round => crate::present::java_round(a[0]),
                Math::Floor => a[0].floor(),
                Math::Ceil => a[0].ceil(),
                Math::Trunc => a[0].trunc(),
                Math::Integer if !a[0].is_finite() => return None,
                Math::Integer => a[0].trunc(),
                Math::Unary(f) => f(a[0]),
            }
        }
    })
}

fn divided_by_zero() -> EsError {
    EsError::new(400, "script_exception", "runtime error: / by zero")
}

/// The integer a double is cut to; `call`: a cast, or the quotient of two integers.
fn truncated(call: &str, x: f64) -> EsResult<Val> {
    match call == INTEGER && !x.is_finite() {
        true => Err(divided_by_zero()),
        false => Ok(Val::Num(x.trunc())),
    }
}

fn ev(e: &E, p: &HashMap<String, Val>, doc: &dyn DocView) -> EsResult<Val> {
    Ok(match e {
        E::Num(n, _) => Val::Num(*n),
        E::Str(s) => Val::Str(s.clone()),
        E::Bool(b) => Val::Bool(*b),
        E::Null => Val::Null,
        E::Param(n) => p.get(n).cloned().unwrap_or(Val::Null),
        E::Doc(f) => match doc.value(f)? {
            Val::Null => return Err(no_value(f)),
            v => v,
        },
        E::DocOr0(f) => match doc.value(f)? {
            Val::Null => Val::Num(0.0),
            // (the language `expression` has doubles only)
            Val::Bool(b) => Val::Num(b as u8 as f64),
            v => v.into_double(),
        },
        E::DocList(_) => {
            return Err(EsError::new(
                400,
                "script_exception",
                "runtime error: cannot apply arithmetic to the list of values of a field: take [0] or .value",
            ))
        }
        E::DocGeo(f, lat, or_zero) => match doc.geo(f)? {
            Some((la, lo)) => Val::Num(if *lat { la } else { lo }),
            None if *or_zero => Val::Num(0.0),
            None => return Err(no_value(f)),
        },
        E::GeoDecay(g) => geo_decay_value(g, p, doc)?,
        E::DocSize(f) => Val::Num(doc.count(f)? as f64),
        E::DocHas(f) => Val::Bool(doc.has(f)),
        E::Score => Val::Num(doc.score()),
        E::Un('-', x) => match ev(x, p, doc)? {
            Val::Int(x) => Val::long(x.wrapping_neg()),
            x => Val::Num(-num(&x)?),
        },
        E::Un(_, x) => Val::Bool(!truthy(&ev(x, p, doc)?)?),
        E::Tern(c, a, b) => {
            if truthy(&ev(c, p, doc)?)? {
                ev(a, p, doc)?
            } else {
                ev(b, p, doc)?
            }
        }
        E::Bin(Op::And, a, b) => Val::Bool(truthy(&ev(a, p, doc)?)? && truthy(&ev(b, p, doc)?)?),
        E::Bin(Op::Or, a, b) => Val::Bool(truthy(&ev(a, p, doc)?)? || truthy(&ev(b, p, doc)?)?),
        E::Bin(op, a, b) => match (ev(a, p, doc)?, ev(b, p, doc)?) {
            // numbers on both sides: the whole of arithmetic scripts
            (Val::Num(x), Val::Num(y)) => ev_numbers(*op, x, y)?,
            (x, y) => mixed_op(*op, x, y)?,
        },
        E::VecFn(func, query, field) => {
            let (vectors, row) = doc.vector(field)?;
            Val::Num(vectors.call(*func, row, &ev(query, p, doc)?)?)
        }
        E::VecMag(field) => {
            let (vectors, row) = doc.vector(field)?;
            Val::Num(vectors.magnitude(row)?)
        }
        E::VecElem(field, index) => {
            let (vectors, row) = doc.vector(field)?;
            Val::Num(vectors.element(row, num(&ev(index, p, doc)?)?)?)
        }
        E::Call(f, args) if f.starts_with(QL) => {
            let a: Vec<Val> = args.iter().map(|x| ev(x, p, doc)).collect::<EsResult<_>>()?;
            crate::painless::sql_value(&f[QL.len()..], &a)?
        }
        E::Call(f, args) if f == INTEGER || f == "__trunc" => match (&args[..], f == INTEGER) {
            ([E::Bin(Op::Div, a, b)], true) => {
                let (a, b) = (ev(a, p, doc)?, ev(b, p, doc)?);
                match (a.whole(), b.whole()) {
                    (_, Some(0)) => return Err(divided_by_zero()),
                    (Some(x), Some(y)) => Val::long(x.wrapping_div(y)),
                    _ => truncated(f, num(&a)? / num(&b)?)?,
                }
            }
            ([x], _) => match ev(x, p, doc)? {
                Val::Int(x) => Val::Int(x),
                x => truncated(f, num(&x)?)?,
            },
            _ => return Err(unsupported(f)),
        },
        E::Call(f, args) => {
            let a: Vec<f64> = args.iter().map(|x| num(&ev(x, p, doc)?)).collect::<EsResult<_>>()?;
            let g = |i: usize| a.get(i).copied().unwrap_or(f64::NAN);
            Val::Num(match f.as_str() {
                "max" => larger(g(0), g(1)),
                "min" => -larger(-g(0), -g(1)),
                "abs" => g(0).abs(),
                "sqrt" => g(0).sqrt(),
                "log" => g(0).ln(),
                "log10" => g(0).log10(),
                "exp" => g(0).exp(),
                "pow" => java_pow(g(0), g(1)),
                "round" => crate::present::java_round(g(0)),
                "floor" => g(0).floor(),
                "ceil" => g(0).ceil(),
                "__double" | MILLIS => g(0),
                other => unary_math(other).ok_or_else(|| unsupported(&format!("Math.{other}")))?(g(0)),
            })
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Errors of scripts of pipelines: the first as Elasticsearch 9.5.7 printed it, the names of the operands
    /// and the places of the others by its sources (`DefBootstrap`, `DefMath`).
    #[test]
    fn places_of_null_operands() {
        let run = |src: &str, runs: &[J]| {
            let s = Source::parse(&json!(src)).unwrap();
            let vars = |r: &J| Source::parse(&json!({"source": "1", "params": r})).unwrap().params;
            let prog = s.compile().unwrap();
            let e = runs.iter().find_map(|r| prog.eval(&vars(r), &NoDoc).err()).unwrap();
            J::Object(
                s.runtime_error(
                    |see| {
                        let _ = runs.iter().map(vars).all(|v| see(&v));
                    },
                    e,
                )
                .cause(),
            )
        };
        let null = json!({"d": null, "e": 1});
        assert_eq!(
            run("params.d > 0", std::slice::from_ref(&null)).to_string(),
            concat!(
                r#"{"type":"script_exception","reason":"runtime error","script_stack":["params.d > 0","#,
                r#""      ^---- HERE"],"script":"params.d > 0","lang":"painless","#,
                r#""position":{"offset":6,"start":0,"end":12},"caused_by":{"type":"null_pointer_exception","#,
                r#""reason":"Cannot invoke \"Object.getClass()\" because \"left\" is null"}}"#
            )
        );
        let what = |src: &str, runs: &[J]| {
            let e = run(src, runs);
            let reason = e["caused_by"]["reason"].as_str().unwrap().to_string();
            let operand = reason.split('"').nth(3).unwrap_or("?").to_string();
            (operand, e["position"].clone())
        };
        let at = |operand: &str, offset: u32, start: u32, end: u32| {
            (
                operand.to_string(),
                json!({"offset": offset, "start": start, "end": end}),
            )
        };
        let two = [json!({"d": 1, "e": 1}), null.clone()];
        let one = std::slice::from_ref(&null);
        assert_eq!(what("params.d > 0", &two), at("leftObject", 6, 0, 12));
        assert_eq!(what("2 * params.d", one), at("right", 10, 0, 12));
        assert_eq!(what(" return params.d + params.e", &two), at("left", 25, 1, 27));
        assert_eq!(what("params.e > 0 && params['d'] < 5", one), at("left", 22, 0, 31));
        assert_eq!(
            what("params.e > 5 || params.d + 1 > 2", &two),
            at("leftObject", 22, 0, 32)
        );
        assert_eq!(what("-params.d > 0", one), ("?".to_string(), J::Null));
    }

    /// A script field prints a double as one (`zz`: 2.0 for 1.0 * 2, `aa`: 1, as Elasticsearch 9.5.7 did).
    #[test]
    fn doubles_of_script_fields() {
        let show = |script: J, v: f64| {
            let d = Doubles::of(&script).unwrap();
            d.json(&Val::Num(v), &|f| f == "v").to_string()
        };
        for (src, text) in [
            ("doc['v'].value * 2", "2.0"),
            ("doc['n'].value * 2", "2"),
            ("1", "1"),
            ("2.0", "2.0"),
            ("(double) doc['n'].value", "2.0"),
            ("(int) doc['v'].value", "2"),
            ("Math.max(1, 2)", "2.0"),
            ("Math.round(doc['v'].value)", "2"),
            ("doc['v'].size()", "2"),
            ("doc['n'].value > 1.5 ? 2 : 3", "2"),
        ] {
            let v: f64 = if text.starts_with('1') { 1.0 } else { 2.0 };
            assert_eq!(show(json!(src), v), text, "{src}");
        }
        let params = json!({"source": "params.a * params.b", "params": {"a": 1, "b": 2.0}});
        assert_eq!(show(params, 2.0), "2.0");
        assert_eq!(show(json!({"source": "1 + 1", "lang": "expression"}), 2.0), "2.0");
    }

    #[test]
    fn integer_semantics() {
        let (p, none) = (HashMap::new(), NoDoc);
        let ev = |src: &str| compile(src).unwrap().eval(&p, &none).unwrap();
        assert_eq!(ev("7 / 2"), Val::Num(3.0));
        assert_eq!(ev("-7 / 2"), Val::Num(-3.0));
        assert_eq!(ev("7.0 / 2"), Val::Num(3.5));
        assert_eq!(ev("(int) 2.7"), Val::Num(2.0));
        assert_eq!(ev("(1 + 2 * 3) / 2 + 0.5"), Val::Num(3.5));
        assert_eq!(ev("0.5 + Math.atan(Math.log(1)) / Math.PI"), Val::Num(0.5));
        assert_eq!(ev("Math.toDegrees(Math.acos(-1))"), Val::Num(180.0));
        assert_eq!(
            compile_lang("7 / 2", true).unwrap().eval(&p, &none).unwrap(),
            Val::Num(3.5)
        );
        assert!(compile("doc['f").is_err());
    }

    #[test]
    fn painless_subset() {
        let mut p = HashMap::new();
        p.insert("n".to_string(), Val::Num(3.0));
        p.insert("d".to_string(), Val::Num(4.0));
        let none = NoDoc;
        struct One;
        impl DocView for One {
            fn value(&self, field: &str) -> EsResult<Val> {
                Ok(match field {
                    "x" => Val::Num(1.0),
                    "k" => Val::Str("a".into()),
                    _ => Val::Null,
                })
            }
            fn has(&self, field: &str) -> bool {
                field == "x" || field == "k"
            }
            fn score(&self) -> f64 {
                2.5
            }
        }
        assert_eq!(
            compile("params.d == 0 ? 0 : params.n / params.d")
                .unwrap()
                .eval(&p, &none)
                .unwrap(),
            Val::Num(0.75)
        );
        assert_eq!(
            compile("params.d - params.n").unwrap().eval(&p, &none).unwrap(),
            Val::Num(1.0)
        );
        assert_eq!(
            compile("1 + 2 * 3 - 4 / 2").unwrap().eval(&p, &none).unwrap(),
            Val::Num(5.0)
        );
        assert_eq!(
            compile("params['n'] > 2 && !(params.d < 1)")
                .unwrap()
                .eval(&p, &none)
                .unwrap(),
            Val::Bool(true)
        );
        assert_eq!(
            compile("Math.max(params.n, 10) + doc['x'].value")
                .unwrap()
                .eval(&p, &One)
                .unwrap(),
            Val::Num(11.0)
        );
        let run = |src: &str| compile(src).unwrap().eval(&p, &One).unwrap();
        assert_eq!(run("doc['x'].size() + doc['zz'].size()"), Val::Num(1.0));
        assert_eq!(run("doc['zz'].empty ? 7 : doc['zz'].value"), Val::Num(7.0));
        assert_eq!(run("doc.containsKey('x') && !doc.containsKey('q')"), Val::Bool(true));
        assert_eq!(run("_score * 2"), Val::Num(5.0));
        assert_eq!(run("doc['k'].value + '-' + doc.x.value"), Val::Str("a-1".into()));
        assert_eq!(run("doc['k'].value == 'a' && doc['k'].value < 'b'"), Val::Bool(true));
        assert_eq!(
            run("doc['x'].value.millis + doc['x'].value.toInstant().toEpochMilli()"),
            Val::Num(2.0)
        );
        assert!(compile("doc['zz'].value").unwrap().eval(&p, &One).is_err());
        assert_eq!(
            compile("doc['a'].value + doc['b'].size() + _score").unwrap().fields(),
            vec!["a", "b"]
        );
        assert!(compile("for (int i = 0; i < 3; i++) {}").is_err());
        assert!(compile("params.x.size()").is_err());
    }

    fn compile_err(src: &str) -> EsError {
        match compile(src) {
            Ok(_) => panic!("must not compile"),
            Err(e) => e,
        }
    }

    /// Pathological nesting is a 400, not a stack overflow (run on a small stack to prove the bound).
    #[test]
    fn deep_nesting_is_a_compile_error() {
        let run = || {
            let none = NoDoc;
            let p = HashMap::new();
            for src in [
                format!("{}1{}", "(".repeat(100_000), ")".repeat(100_000)),
                format!("{}1", "-".repeat(100_000)),
                format!("{}true", "!".repeat(100_000)),
                format!("{}1", "(int)".repeat(100_000)),
                format!("{}1{}", "Math.abs(".repeat(100_000), ")".repeat(100_000)),
                format!("{}1{}", "true ? ".repeat(50_000), " : 0".repeat(50_000)),
            ] {
                if src.len() <= limits::MAX_SCRIPT_SIZE {
                    let e = compile_err(&src);
                    assert_eq!((e.status, e.typ.as_str()), (400, "script_exception"));
                } else {
                    assert_eq!(compile_err(&src).typ, "illegal_argument_exception");
                }
            }
            // the same shapes just under the size limit
            let deep = format!("{}1{}", "(".repeat(30_000), ")".repeat(30_000));
            assert_eq!(compile_err(&deep).typ, "script_exception");
            assert_eq!(compile_err(&format!("{}1", "-".repeat(60_000))).typ, "script_exception");
            // a long left-deep chain is built in a loop: its height is bounded too, and what is accepted
            // evaluates and drops without deep recursion problems
            let chain = |n: usize| format!("1{}", " + 1".repeat(n));
            assert_eq!(
                compile_err(&chain(limits::MAX_SCRIPT_TREE_HEIGHT + 1)).typ,
                "script_exception"
            );
            let ok = compile(&chain(limits::MAX_SCRIPT_TREE_HEIGHT - 1)).unwrap();
            assert_eq!(
                ok.eval(&p, &none).unwrap(),
                Val::Num(limits::MAX_SCRIPT_TREE_HEIGHT as f64)
            );
            // moderate nesting still works
            let fine = format!("{}2{} * 3", "(".repeat(40), ")".repeat(40));
            assert_eq!(compile(&fine).unwrap().eval(&p, &none).unwrap(), Val::Num(6.0));
            assert_eq!(compile("--2").unwrap().eval(&p, &none).unwrap(), Val::Num(2.0));
        };
        rdb_common::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(run)
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn geo_points_expressions_and_first_values() {
        struct Place;
        impl DocView for Place {
            fn value(&self, field: &str) -> EsResult<Val> {
                Ok(match field {
                    "population" => Val::Num(-7.0),
                    _ => Val::Null,
                })
            }
            fn geo(&self, field: &str) -> EsResult<Option<(f64, f64)>> {
                Ok((field == "location").then_some((52.37, 4.8951)))
            }
            fn score(&self) -> f64 {
                2.0
            }
        }
        let none = HashMap::new();
        let run = |src: &str, expression: bool| compile_lang(src, expression).unwrap().eval(&none, &Place);
        assert_eq!(
            run(
                "abs(doc['population']) + doc['location'].lon + ln(1) + doc['missing']",
                true
            )
            .unwrap(),
            Val::Num(7.0 + 4.8951)
        );
        assert_eq!(
            run("Math.abs((int)((List)doc.population).get(0)) + doc.location.lat", false).unwrap(),
            Val::Num(7.0 + 52.37)
        );
        assert_eq!(run("doc['population'][0] * _score", false).unwrap(), Val::Num(-14.0));
        assert_eq!(run("doc['location'].value.lat", false).unwrap(), Val::Num(52.37));
        // the origin itself scores 1, and the score at `scale` from the edge of `offset` is `decay`
        let mut p = HashMap::new();
        p.insert("o".to_string(), Val::Str("52.37, 4.8951".into()));
        let at_origin = compile("decayGeoGauss(params.o, '500km', '0km', 0.1, doc['location'].value)").unwrap();
        assert_eq!(at_origin.eval(&p, &Place).unwrap(), Val::Num(1.0));
        assert_eq!(at_origin.fields(), vec!["location".to_string()]);
        // painless has no bare functions and no implicit value of a field; an expression has no Math
        assert!(compile("abs(1)").is_err());
        assert!(run("doc['population'] + 1", false).is_err());
        assert!(compile("doc['population'].get(1)").is_err());
        assert!(compile_lang("log(1)", true).is_err());
    }
}
