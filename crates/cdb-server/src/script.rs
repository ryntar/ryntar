//! A subset of painless: arithmetic, comparisons, logic, ternary operator, `params.x` / `params['x']`,
//! `doc['f'].value`, `Math.*`. Everything else is a "not supported" error.
use crate::error::{EsError, EsResult};
use crate::query::limits;
use std::collections::HashMap;

#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Num(f64),
    Bool(bool),
    Str(String),
    Null,
}

#[derive(Clone, Debug)]
enum E {
    Num(f64),
    Str(String),
    Bool(bool),
    Null,
    Param(String),
    Doc(String),
    Un(char, Box<E>),
    Bin(String, Box<E>, Box<E>),
    Tern(Box<E>, Box<E>, Box<E>),
    Call(String, Vec<E>),
}

pub struct Program {
    e: E,
}

#[derive(Clone, Debug, PartialEq)]
enum T {
    Num(f64),
    Str(String),
    Id(String),
    Op(String),
}

fn lex(s: &str) -> EsResult<Vec<T>> {
    let c: Vec<char> = s.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    while i < c.len() {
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
            // type suffixes (1L, 2.0d, 3f)
            if i < c.len() && matches!(c[i], 'L' | 'l' | 'd' | 'D' | 'f' | 'F') {
                i += 1;
            }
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
            out.push(T::Str(c[st..i].iter().collect()));
            i += 1;
        } else if ch.is_alphabetic() || ch == '_' {
            let st = i;
            while i < c.len() && (c[i].is_alphanumeric() || c[i] == '_') {
                i += 1;
            }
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
    Ok(out)
}

struct Parser {
    t: Vec<T>,
    i: usize,
    /// current recursion depth of the parser (parentheses, unary operators, casts, ternaries, call arguments)
    depth: usize,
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
        if self.depth >= limits::MAX_SCRIPT_NESTING {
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
    fn prec(o: &str) -> Option<u8> {
        Some(match o {
            "||" => 1,
            "&&" => 2,
            "==" | "!=" => 3,
            "<" | "<=" | ">" | ">=" => 4,
            "+" | "-" => 5,
            "*" | "/" | "%" => 6,
            _ => return None,
        })
    }
    fn bin(&mut self, min: u8) -> EsResult<Parsed> {
        let (mut lhs, mut h) = self.unary()?;
        while let Some(T::Op(o)) = self.t.get(self.i) {
            let op = o.clone();
            let Some(p) = Self::prec(&op) else { break };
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
                if c == ")" && matches!(t.as_str(), "double" | "float" | "int" | "long" | "def") {
                    self.i += 2;
                    return self.unary();
                }
            }
            let e = self.expr()?;
            self.expect(")")?;
            return Ok(e);
        }
        let tok = self
            .t
            .get(self.i)
            .cloned()
            .ok_or_else(|| EsError::new(400, "script_exception", "compile error: unexpected end of script"))?;
        self.i += 1;
        let leaf = match tok {
            T::Num(n) => Ok(E::Num(n)),
            T::Str(s) => Ok(E::Str(s)),
            T::Id(id) => match id.as_str() {
                "true" => Ok(E::Bool(true)),
                "false" => Ok(E::Bool(false)),
                "null" => Ok(E::Null),
                "params" => {
                    if self.peek_op(".") {
                        self.i += 1;
                        match self.t.get(self.i).cloned() {
                            Some(T::Id(n)) => {
                                self.i += 1;
                                Ok(E::Param(n))
                            }
                            _ => Err(unsupported("params access")),
                        }
                    } else if self.peek_op("[") {
                        self.i += 1;
                        let n = match self.t.get(self.i).cloned() {
                            Some(T::Str(s)) => s,
                            _ => return Err(unsupported("params access")),
                        };
                        self.i += 1;
                        self.expect("]")?;
                        Ok(E::Param(n))
                    } else {
                        Err(unsupported("params as a map"))
                    }
                }
                "doc" => {
                    self.expect("[")?;
                    let f = match self.t.get(self.i).cloned() {
                        Some(T::Str(s)) => s,
                        _ => return Err(unsupported("doc access")),
                    };
                    self.i += 1;
                    self.expect("]")?;
                    self.expect(".")?;
                    match self.t.get(self.i).cloned() {
                        Some(T::Id(v)) if v == "value" => {
                            self.i += 1;
                            Ok(E::Doc(f))
                        }
                        _ => Err(unsupported("doc[...] methods other than .value")),
                    }
                }
                "Math" => {
                    self.expect(".")?;
                    let f = match self.t.get(self.i).cloned() {
                        Some(T::Id(f)) => f,
                        _ => return Err(unsupported("Math")),
                    };
                    self.i += 1;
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
                    return node(E::Call(f, args), h + 1);
                }
                "return" => return self.expr(),
                other => Err(unsupported(&format!("identifier [{other}]"))),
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

pub fn compile(src: &str) -> EsResult<Program> {
    if src.len() > limits::MAX_SCRIPT_SIZE {
        return Err(EsError::illegal(format!(
            "exceeded max allowed inline script size in bytes [{}] with size [{}]",
            limits::MAX_SCRIPT_SIZE,
            src.len()
        )));
    }
    let mut t = lex(src)?;
    while matches!(t.last(), Some(T::Op(o)) if o == ";") {
        t.pop();
    }
    let mut p = Parser { t, i: 0, depth: 0 };
    let (e, _) = p.expr()?;
    if p.i != p.t.len() {
        return Err(unsupported("statements other than a single expression"));
    }
    Ok(Program { e })
}

fn num(v: &Val) -> EsResult<f64> {
    match v {
        Val::Num(x) => Ok(*x),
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
    pub fn eval(&self, params: &HashMap<String, Val>, doc: &dyn Fn(&str) -> Option<f64>) -> EsResult<Val> {
        ev(&self.e, params, doc)
    }
}

fn ev(e: &E, p: &HashMap<String, Val>, doc: &dyn Fn(&str) -> Option<f64>) -> EsResult<Val> {
    Ok(match e {
        E::Num(n) => Val::Num(*n),
        E::Str(s) => Val::Str(s.clone()),
        E::Bool(b) => Val::Bool(*b),
        E::Null => Val::Null,
        E::Param(n) => p.get(n).cloned().unwrap_or(Val::Null),
        E::Doc(f) => doc(f).map(Val::Num).ok_or_else(|| EsError::new(400, "script_exception", format!("runtime error: A document doesn't have a value for a field! Use doc[<field>].size()==0 to check if a document is missing a field! [{f}]")))?,
        E::Un('-', x) => Val::Num(-num(&ev(x, p, doc)?)?),
        E::Un(_, x) => Val::Bool(!truthy(&ev(x, p, doc)?)?),
        E::Tern(c, a, b) => {
            if truthy(&ev(c, p, doc)?)? {
                ev(a, p, doc)?
            } else {
                ev(b, p, doc)?
            }
        }
        E::Bin(op, a, b) => {
            if op == "&&" {
                return Ok(Val::Bool(truthy(&ev(a, p, doc)?)? && truthy(&ev(b, p, doc)?)?));
            }
            if op == "||" {
                return Ok(Val::Bool(truthy(&ev(a, p, doc)?)? || truthy(&ev(b, p, doc)?)?));
            }
            let (x, y) = (ev(a, p, doc)?, ev(b, p, doc)?);
            match op.as_str() {
                "==" => Val::Bool(x == y || matches!((&x, &y), (Val::Num(a), Val::Num(b)) if a == b)),
                "!=" => Val::Bool(!(x == y || matches!((&x, &y), (Val::Num(a), Val::Num(b)) if a == b))),
                _ => {
                    let (x, y) = (num(&x)?, num(&y)?);
                    match op.as_str() {
                        "+" => Val::Num(x + y),
                        "-" => Val::Num(x - y),
                        "*" => Val::Num(x * y),
                        "/" => Val::Num(x / y),
                        "%" => Val::Num(x % y),
                        "<" => Val::Bool(x < y),
                        "<=" => Val::Bool(x <= y),
                        ">" => Val::Bool(x > y),
                        ">=" => Val::Bool(x >= y),
                        _ => return Err(unsupported(op)),
                    }
                }
            }
        }
        E::Call(f, args) => {
            let a: Vec<f64> = args.iter().map(|x| num(&ev(x, p, doc)?)).collect::<EsResult<_>>()?;
            let g = |i: usize| a.get(i).copied().unwrap_or(f64::NAN);
            Val::Num(match f.as_str() {
                "max" => g(0).max(g(1)),
                "min" => g(0).min(g(1)),
                "abs" => g(0).abs(),
                "sqrt" => g(0).sqrt(),
                "log" => g(0).ln(),
                "log10" => g(0).log10(),
                "exp" => g(0).exp(),
                "pow" => g(0).powf(g(1)),
                "round" => (g(0) + 0.5).floor(),
                "floor" => g(0).floor(),
                "ceil" => g(0).ceil(),
                other => return Err(unsupported(&format!("Math.{other}"))),
            })
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn painless_subset() {
        let mut p = HashMap::new();
        p.insert("n".to_string(), Val::Num(3.0));
        p.insert("d".to_string(), Val::Num(4.0));
        let none = |_: &str| None;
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
                .eval(&p, &|_| Some(1.0))
                .unwrap(),
            Val::Num(11.0)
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
            let none = |_: &str| None;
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
        std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(run)
            .unwrap()
            .join()
            .unwrap();
    }
}
