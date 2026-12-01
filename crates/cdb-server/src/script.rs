//! A subset of painless: arithmetic, comparisons, logic, ternary operator, `params.x` / `params['x']`,
//! `doc['f'].value`, `Math.*`. Everything else is a "not supported" error.
use crate::error::{EsError, EsResult};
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
    fn expr(&mut self) -> EsResult<E> {
        let c = self.bin(0)?;
        if self.peek_op("?") {
            self.i += 1;
            let a = self.expr()?;
            self.expect(":")?;
            let b = self.expr()?;
            return Ok(E::Tern(Box::new(c), Box::new(a), Box::new(b)));
        }
        Ok(c)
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
    fn bin(&mut self, min: u8) -> EsResult<E> {
        let mut lhs = self.unary()?;
        while let Some(T::Op(o)) = self.t.get(self.i) {
            let op = o.clone();
            let Some(p) = Self::prec(&op) else { break };
            // left-associative: the right operand takes only strictly higher-precedence operators
            if p <= min {
                break;
            }
            self.i += 1;
            let rhs = self.bin(p)?;
            lhs = E::Bin(op, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }
    fn unary(&mut self) -> EsResult<E> {
        if self.peek_op("-") {
            self.i += 1;
            return Ok(E::Un('-', Box::new(self.unary()?)));
        }
        if self.peek_op("!") {
            self.i += 1;
            return Ok(E::Un('!', Box::new(self.unary()?)));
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
        match tok {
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
                    if !self.peek_op(")") {
                        loop {
                            args.push(self.expr()?);
                            if self.peek_op(",") {
                                self.i += 1;
                                continue;
                            }
                            break;
                        }
                    }
                    self.expect(")")?;
                    Ok(E::Call(f, args))
                }
                "return" => self.expr(),
                other => Err(unsupported(&format!("identifier [{other}]"))),
            },
            T::Op(o) => Err(EsError::new(
                400,
                "script_exception",
                format!("compile error: unexpected [{o}]"),
            )),
        }
    }
}

pub fn compile(src: &str) -> EsResult<Program> {
    let mut t = lex(src)?;
    while matches!(t.last(), Some(T::Op(o)) if o == ";") {
        t.pop();
    }
    let mut p = Parser { t, i: 0 };
    let e = p.expr()?;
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
}
