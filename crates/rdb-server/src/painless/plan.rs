//! A script that only computes something of the first values of fields and of its parameters, as most scripts over many
//! rows do: names are resolved and constants are folded once, and no value is made for a step of it.
//!
//! It knows the usual case alone. Whatever else comes (a field without a value, a division by zero, types that do not
//! go together) is `None`, and the interpreter runs the script on that row: so there is one place that says what an error
//! is. A plan changes nothing, so it does not matter how far it came.
use super::ir::{Conv, Op, Rel, St, Stk, Xk, N, X};
use super::lib;
use super::table::Table;
use super::time::Time;
use super::types::{Member, Prim, Ty};
use super::{call, check_made, grown, types, Kind, Name, Program, LOOK, MADE, V};
use crate::tz::Zone;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::fmt::Write;
use std::rc::Rc;

/// A value that is no object.
#[derive(Clone, Copy, Debug)]
pub enum Plain<'a> {
    Null,
    Bool(bool),
    Int(i32),
    Long(i64),
    Num(f64),
    Text(&'a str),
    /// the value of a date field
    Date(i64),
}

use Plain as P;

impl<'a> Plain<'a> {
    fn of(v: &'a V) -> Option<Plain<'a>> {
        Some(match v {
            V::Null => P::Null,
            V::Bool(b) => P::Bool(*b),
            V::I32(i) => P::Int(*i),
            V::Int(i) => P::Long(*i),
            V::Num(x) => P::Num(*x),
            V::Str(s) => P::Text(s),
            _ => return None,
        })
    }

    pub fn value(self) -> V {
        match self {
            P::Null => V::Null,
            P::Bool(b) => V::Bool(b),
            P::Int(i) => V::I32(i),
            P::Long(i) => V::Int(i),
            P::Num(x) => V::Num(x),
            P::Text(s) => V::Str(s.into()),
            P::Date(ms) => V::time(Time::of_millis(ms)),
        }
    }

    fn truth(self) -> Option<bool> {
        match self {
            P::Bool(b) => Some(b),
            _ => None,
        }
    }

    fn real(self) -> Option<f64> {
        match self {
            P::Int(i) => Some(i as f64),
            P::Long(i) => Some(i as f64),
            P::Num(x) => Some(x),
            _ => None,
        }
    }
}

/// The fields of the row a plan is asked about.
pub trait Row {
    /// The first value of a field, `Null` if there is none; `None`: it is not one of [`Plain`].
    fn first(&self, field: u32) -> Option<Plain<'_>>;
    fn count(&self, field: u32) -> usize;
}

/// What a plan is made for.
pub trait Known {
    /// The place of a field all rows can be asked for.
    fn field(&self, name: &str) -> Option<u32>;
    fn mapped(&self, name: &str) -> Option<bool>;
    /// The type `field('f').get(x)` gives and wants (`doc['f'].value` has fewer), if it is one of [`Plain`].
    fn type_of(&self, field: u32) -> Option<Given>;
}

/// See [`Known::type_of`].
#[derive(Clone, Copy, PartialEq)]
pub enum Given {
    Int,
    Long,
    Double,
    Other,
}

pub enum Node {
    Lit(V),
    /// a variable that is given anew for each run, by its place among those
    Var(usize),
    /// `doc['f'].value`
    First(u32),
    /// `docValue(doc, 'f')`: `null` where there is none
    Maybe(u32),
    /// `field('f').get(x)`; `true`: an `int`
    Else(u32, bool, Box<Node>),
    Count(u32),
    Empty(u32),
    Math(Op, N, Box<Node>, Box<Node>),
    Neg(N, Box<Node>),
    Cmp(Rel, Option<N>, Box<Node>, Box<Node>),
    Not(Box<Node>),
    And(Box<Node>, Box<Node>),
    Or(Box<Node>, Box<Node>),
    Tern(Box<Node>, Box<Node>, Box<Node>),
    Elvis(Box<Node>, Box<Node>),
    /// the second, once the first has a value
    After(Box<Node>, Box<Node>),
    To(Prim, Box<Node>),
    /// a cast of what has no known type
    Def(Prim, bool, bool, Box<Node>),
    Text(Box<Node>),
    /// a number, or `null`
    Number(Box<Node>),
    /// a function of `Math`
    Real(&'static str, Box<Node>, Option<Box<Node>>),
    /// a part of a date
    Part(&'static str, Box<Node>),
    Millis(Box<Node>),
    Length(Box<Node>),
    /// of SQL
    SqlMath(Op, Box<Node>, Box<Node>),
    SqlNull(bool, Box<Node>),
    /// (`true`: a `null` is false)
    SqlFilter(Box<Node>),
    SqlCmp(Rel, Box<Node>, Box<Node>),
    SqlAnd(bool, Box<Node>, Box<Node>),
    SqlNot(Box<Node>),
    SqlLength(Box<Node>),
    SqlExtract(Extract, Box<Node>),
    SqlTrunc(i64, Box<Node>),
}

/// The parts of a date that are arithmetic alone in UTC, or by the calendar.
pub enum Extract {
    /// the milliseconds of one, and how many there are
    Clock(i64, i64),
    Other(Box<str>),
}

pub enum Plan {
    Value(Node),
    /// `state.x.add(value)`, all the script does: the variable (by its place), and the name
    Add(usize, Rc<str>, Node),
    /// the value goes into what a map of the state has for a key
    Group(Box<Group>),
}

/// `s = state.x.get(key); if (s == null) { .. } s.add(value)`, or the same by `containsKey` or `computeIfAbsent`: how a
/// script groups. A row whose key is new is one for the interpreter, which makes what is not there; so it does not matter
/// here how the script does that.
pub struct Group {
    var: usize,
    name: Rc<str>,
    key: Word,
    /// the type of the variable it is in, where not everything is of it that can be added to
    ty: Option<Ty>,
    value: Node,
}

/// A key: a value, or a text that is put together of some.
enum Word {
    One(Node),
    Of(Vec<Node>, RefCell<String>),
}

/// The most nodes of a plan. (A variable is written out where it is used.)
const MOST: usize = 200;

struct Maker<'a> {
    known: &'a dyn Known,
    /// the variables that are given: the parameters, `doc`, those of every run
    params: Option<(Name, &'a V)>,
    doc: Option<Name>,
    vars: &'a [(Name, V)],
    /// what the variables of the script stand for
    own: Vec<(Name, &'a X)>,
    left: usize,
}

impl Plan {
    /// `vars`: those of [`Program::step`], in their order.
    pub fn of(prog: &Program, params: &V, vars: &[(Name, V)], known: &dyn Known) -> Option<Plan> {
        let mut m = Maker {
            known,
            params: prog.name("params").map(|n| (n, params)),
            doc: prog.name("doc"),
            vars,
            own: Vec::new(),
            left: MOST,
        };
        if let ([St { k: Stk::Expr(x), .. }], "void") = (prog.body(), prog.context().ret) {
            if let Some(p) = m.add(x) {
                return Some(p);
            }
        }
        if prog.context().ret == "void" {
            return m.group(prog.body());
        }
        m.block(prog.body(), &[]).map(Plan::Value)
    }

    /// What the script gives for the row, or `None`: see above.
    #[inline]
    pub fn run<'a>(&'a self, row: &'a impl Row, vars: &'a [(Name, V)]) -> Option<Plain<'a>> {
        match self {
            Plan::Value(n) => n.eval(row, vars),
            Plan::Add(var, name, n) => Plan::put(*var, name, n, row, vars),
            Plan::Group(g) => g.put(row, vars),
        }
    }

    /// Adds what rows have in a field to a set, when that is all the script does: the set is looked for once. `go` goes to a
    /// row. It ends at the row it has no answer for, and gives how many it did.
    #[inline(never)]
    pub fn add_all(&self, row: &impl Row, vars: &[(Name, V)], rows: &[u32], go: impl Fn(u32)) -> usize {
        let Plan::Add(var, name, Node::First(field)) = self else {
            return 0;
        };
        let V::Map(m) = &vars[*var].1 else { return 0 };
        let m = m.borrow();
        let Some(V::Set(s)) = m.get(name) else { return 0 };
        if s.kind() != Kind::Usual {
            return 0;
        }
        let Ok(mut s) = s.changing() else { return 0 };
        let one = |r: &u32| {
            go(*r);
            // (a field without a value is an error of the interpreter's)
            match row.first(*field)? {
                P::Null => None,
                v => put_in(&mut s, v),
            }
        };
        rows.iter().map(one).take_while(Option::is_some).count()
    }

    /// (apart from [`Plan::run`], which is a part of the loop over the rows)
    #[inline(never)]
    fn put<'a>(var: usize, name: &str, n: &'a Node, row: &'a impl Row, vars: &'a [(Name, V)]) -> Option<Plain<'a>> {
        let V::Map(m) = &vars[var].1 else { return None };
        let m = m.borrow();
        let v = n.eval(row, vars)?;
        into(m.get(name)?, v)
    }
}

/// Adds a value to a set.
#[inline]
fn put_in(s: &mut Table<()>, v: Plain) -> Option<()> {
    let key = match v {
        P::Text(t) if s.get(t).is_some() => return Some(()),
        P::Long(n) if s.has_long(n) => return Some(()),
        v => v.value().key().ok()?,
    };
    // (a sorted one compares it with those there)
    s.takes(&key, true).ok()?;
    grown(s.len(), "set").ok()?;
    looked()?;
    s.insert(key, ());
    Some(())
}

/// (what a script makes is looked at now and then, as in a step of it)
#[inline]
fn looked() -> Option<()> {
    let was = MADE.get();
    if was.1 > LOOK && check_made().is_err() {
        // (a step of the script, which comes instead, has to find the same)
        MADE.set(was);
        return None;
    }
    Some(())
}

/// Adds a value to a set or a list.
#[inline]
fn into<'a>(to: &V, v: Plain) -> Option<Plain<'a>> {
    match to {
        V::Set(s) if s.kind() == Kind::Usual => {
            put_in(&mut *s.changing().ok()?, v)?;
        }
        V::List(l) if l.kind() == Kind::Usual => {
            grown(l.borrow().len(), "list").ok()?;
            let v = v.value();
            looked()?;
            l.putting(false, [&v]).ok()?.push(v);
        }
        _ => return None,
    }
    Some(P::Null)
}

impl Group {
    /// (nothing is changed before all of it is known)
    #[inline(never)]
    fn put<'a>(&'a self, row: &'a impl Row, vars: &'a [(Name, V)]) -> Option<Plain<'a>> {
        let V::Map(m) = &vars[self.var].1 else { return None };
        let m = m.borrow();
        let V::Map(m) = m.get(&self.name)? else { return None };
        if m.kind() != Kind::Usual {
            return None;
        }
        let m = m.borrow();
        let to = match &self.key {
            Word::One(n) => match n.eval(row, vars)? {
                P::Text(t) => m.get(t)?,
                v => m.at(&v.value().key().ok()?)?,
            },
            Word::Of(parts, text) => {
                let mut text = text.borrow_mut();
                text.clear();
                for n in parts {
                    match n.eval(row, vars)? {
                        P::Text(t) => text.push_str(t),
                        P::Int(i) => write!(text, "{i}").ok()?,
                        P::Long(i) => write!(text, "{i}").ok()?,
                        P::Bool(b) => text.push_str(if b { "true" } else { "false" }),
                        _ => return None,
                    }
                }
                m.get(text.as_str())?
            }
        };
        if self.ty.is_some_and(|ty| !call::is(to, ty)) {
            return None;
        }
        into(to, self.value.eval(row, vars)?)
    }
}

impl<'a> Maker<'a> {
    fn add(&mut self, x: &'a X) -> Option<Plan> {
        let (of, [v]) = called(x, "add")? else { return None };
        let (var, name) = self.kept(of)?;
        Some(Plan::Add(var, name, self.node(v)?))
    }

    /// `state.x`: the variable (by its place), and the name.
    fn kept(&self, of: &'a X) -> Option<(usize, Rc<str>)> {
        let (m, name) = match &of.k {
            Xk::Get(m, name, _) => (m, name),
            Xk::At(m, i, _) | Xk::MapAt(m, i) => match &i.bare().k {
                Xk::Lit(V::Str(name)) => (m, name),
                _ => return None,
            },
            _ => return None,
        };
        let Xk::Local(slot, _) = &m.k else { return None };
        if Some(*slot) == self.doc || self.params.is_some_and(|p| p.0 == *slot) {
            return None;
        }
        let var = self
            .vars
            .iter()
            .position(|v| v.0 == *slot && matches!(v.1, V::Map(_)))?;
        Some((var, name.clone()))
    }

    /// What a variable of the script was given, if it is one.
    fn behind(&self, x: &'a X) -> &'a X {
        let mut x = x.bare();
        while let Xk::Local(s, _) = &x.k {
            match self.own.iter().rev().find(|o| o.0 == *s) {
                Some(o) => x = o.1.bare(),
                None => break,
            }
        }
        x
    }

    /// The same of a map, which may be in a variable that says so.
    fn map(&self, x: &'a X) -> Option<(usize, Rc<str>)> {
        let mut x = self.behind(x);
        while let Xk::Conv(Conv::Class(t), a) = &x.k {
            if &*t.name() != "java.util.Map" {
                return None;
            }
            x = self.behind(a);
        }
        self.kept(x)
    }

    /// See [`Group`].
    fn group(&mut self, body: &'a [St]) -> Option<Plan> {
        let (St { k: Stk::Expr(last), .. }, body) = body.split_last()? else {
            return None;
        };
        // what an `if` was about: the variable that is null, or the map and the variable that is no key of it
        let mut none = None;
        let mut asked: Option<(&'a X, Name)> = None;
        for (i, s) in body.iter().enumerate() {
            match &s.k {
                Stk::Let(slot, x) => {
                    // (one that nobody asks for may be an error; what asks for another is asked for itself)
                    let later = body[i + 1..]
                        .iter()
                        .any(|s| matches!(&s.k, Stk::Let(_, x) if first_of(x, *slot)));
                    if self.own.len() >= 64 || self.own.iter().any(|o| o.0 == *slot) || !later && !first_of(last, *slot)
                    {
                        return None;
                    }
                    self.own.push((*slot, x));
                }
                Stk::If(c, _, other) if other.is_empty() && none.is_none() && asked.is_none() => match &c.bare().k {
                    Xk::Cmp(Rel::Eq, _, a, b) | Xk::Same(false, a, b) => {
                        let (Xk::Local(s, _), Xk::Lit(V::Null)) = (&a.bare().k, &b.bare().k) else {
                            return None;
                        };
                        none = Some(*s);
                    }
                    Xk::Not(a) => {
                        let (of, [k]) = called(truth(a), "containsKey")? else {
                            return None;
                        };
                        let Xk::Local(k, _) = &k.bare().k else { return None };
                        asked = Some((of, *k));
                    }
                    _ => return None,
                },
                _ => return None,
            }
        }
        let (of, [value]) = called(last, "add")? else {
            return None;
        };
        if none.is_some_and(|s| !matches!(&of.bare().k, Xk::Local(l, _) if *l == s)) {
            return None;
        }
        let (mut of, mut ty) = (self.behind(of), None);
        while let Xk::Conv(Conv::Class(t), a) = &of.k {
            if ty.replace(*t).is_some() {
                return None;
            }
            of = self.behind(a);
        }
        // (the map is asked for the same key: a variable is given a value once)
        let same = |k: &X| asked.is_none_or(|(_, s)| matches!(&k.bare().k, Xk::Local(l, _) if *l == s));
        let (map, key) = match (called(of, "get"), called(of, "computeIfAbsent"), &of.k) {
            (Some((m, [k])), ..) if same(k) => (m, k),
            (_, Some((m, [k, f])), _) if matches!(&f.bare().k, Xk::Lambda(c, ..) if c.params.len() == 1) => (m, k),
            (None, None, Xk::At(m, k, _) | Xk::MapAt(m, k)) if same(k) => (&**m, &**k),
            _ => return None,
        };
        let (var, name) = self.map(map)?;
        if let Some((m, _)) = asked {
            if self.map(m)? != (var, name.clone()) {
                return None;
            }
        }
        Some(Plan::Group(Box::new(Group {
            var,
            name,
            key: self.word(key)?,
            ty: ty.filter(|t| !matches!(&*t.name(), "java.util.Set" | "java.util.Collection")),
            value: self.node(value)?,
        })))
    }

    fn word(&mut self, x: &'a X) -> Option<Word> {
        let mut parts = Vec::new();
        Some(match self.parts(x, false, &mut parts)? {
            true => Word::Of(parts, RefCell::default()),
            false => Word::One(parts.pop()?),
        })
    }

    /// The parts of a text; whether it is one that is made. `text`: it is a part of one.
    fn parts(&mut self, x: &'a X, text: bool, out: &mut Vec<Node>) -> Option<bool> {
        self.left = self.left.checked_sub(1)?;
        let x = self.behind(x);
        match &x.k {
            Xk::Cat(a, b) => {
                self.parts(a, true, out)?;
                self.parts(b, true, out)?;
                return Some(true);
            }
            Xk::Static(m, args) if m.name == "valueOf" && lib::class_of(m) == "java.lang.String" => {
                let [a] = &args[..] else { return None };
                self.parts(a, true, out)?;
                return Some(true);
            }
            Xk::Conv(Conv::Text(_), a) if !text && matches!(self.behind(a).k, Xk::Cat(..) | Xk::Static(..)) => {
                return self.parts(a, text, out);
            }
            _ => out.push(self.node(x)?),
        }
        Some(text)
    }

    fn block(&mut self, l: &'a [St], after: &[&'a [St]]) -> Option<Node> {
        // (a call for each variable, and for each end of a branch)
        self.left = self.left.checked_sub(1)?;
        let Some((s, rest)) = l.split_first() else {
            let (next, after) = after.split_last()?;
            return self.block(next, after);
        };
        match &s.k {
            Stk::Return(Some(x)) => self.node(x),
            Stk::Let(slot, x) => {
                let n = self.own.len();
                // (declared once: a plan has no loops)
                self.own.push((*slot, x));
                let out = self.block(rest, after);
                self.own.truncate(n);
                // (an error there is one even if nobody asks for the variable)
                match self.asked(rest, *slot) {
                    true => out,
                    false => Some(Node::After(self.one(x)?, out?.into())),
                }
            }
            Stk::If(c, a, b) => {
                let mut all = after.to_vec();
                all.push(rest);
                let c = self.node(c)?;
                let (a, b) = (self.block(a, &all)?, self.block(b, &all)?);
                Some(Node::Tern(c.into(), a.into(), b.into()))
            }
            _ => None,
        }
    }

    /// Whether the first statement needs the variable in any case.
    fn asked(&self, l: &[St], slot: Name) -> bool {
        match l.first().map(|s| &s.k) {
            Some(Stk::Return(Some(x)) | Stk::If(x, ..) | Stk::Let(_, x)) => first_of(x, slot),
            _ => false,
        }
    }

    /// The parameter an expression is.
    fn param(&self, x: &X) -> Option<V> {
        let (of, name) = match &x.k {
            Xk::Get(of, name, _) => (of, name.clone()),
            Xk::At(of, i, _) | Xk::MapAt(of, i) => match &i.bare().k {
                Xk::Lit(V::Str(s)) => (of, s.clone()),
                _ => return None,
            },
            _ => return None,
        };
        let (slot, params) = self.params?;
        match (&of.bare().k, params) {
            (Xk::Local(s, _), V::Map(m)) if *s == slot && !self.hidden(*s) => {
                Some(m.borrow().get(&name).cloned().unwrap_or(V::Null))
            }
            _ => None,
        }
    }

    fn hidden(&self, slot: Name) -> bool {
        self.own.iter().any(|o| o.0 == slot)
    }

    fn is_doc(&self, x: &X) -> bool {
        matches!(&x.bare().k, Xk::Local(s, _) if Some(*s) == self.doc && !self.hidden(*s))
    }

    /// The name of a field: a text, or a parameter that is one.
    fn name(&self, x: &X) -> Option<std::rc::Rc<str>> {
        let mut x = x.bare();
        // (what is no text there fails)
        while let Xk::Conv(Conv::Text(_) | Conv::Class(_), a) = &x.k {
            x = a.bare();
        }
        match (&x.k, self.param(x)) {
            (Xk::Lit(V::Str(s)), _) => Some(s.clone()),
            (_, Some(V::Str(s))) => Some(s),
            _ => None,
        }
    }

    /// `doc['f']`, `doc.f`
    fn values(&self, x: &X) -> Option<u32> {
        let name = match &x.bare().k {
            Xk::Get(of, name, _) if self.is_doc(of) => name.clone(),
            Xk::At(of, i, _) | Xk::MapAt(of, i) if self.is_doc(of) => self.name(i)?,
            _ => return None,
        };
        self.known.field(&name)
    }

    fn two(&mut self, a: &'a X, b: &'a X) -> Option<(Box<Node>, Box<Node>)> {
        Some((self.node(a)?.into(), self.node(b)?.into()))
    }

    fn one(&mut self, a: &'a X) -> Option<Box<Node>> {
        self.node(a).map(Box::new)
    }

    fn node(&mut self, x: &'a X) -> Option<Node> {
        self.left = self.left.checked_sub(1)?;
        if let Some(v) = self.param(x) {
            Plain::of(&v)?;
            return Some(Node::Lit(v));
        }
        Some(match &x.k {
            Xk::Lit(v) => {
                Plain::of(v)?;
                Node::Lit(v.clone())
            }
            Xk::Here(a) => return self.node(a),
            Xk::Local(s, _) => match self.own.iter().rev().find(|o| o.0 == *s) {
                Some((_, x)) => {
                    let x = *x;
                    return self.node(x);
                }
                None => Node::Var(self.vars.iter().position(|v| v.0 == *s && Plain::of(&v.1).is_some())?),
            },
            Xk::Get(of, name, _) => match (self.values(of), &**name) {
                (Some(f), "value") => Node::First(f),
                (Some(f), "length") => Node::Count(f),
                (Some(f), "empty") => Node::Empty(f),
                (Some(_), _) => return None,
                (None, name) => self.method(of, name, true)?,
            },
            Xk::CallDef(of, name, args, ..) => return self.call(of, name, args),
            Xk::Call(of, m, args) => return self.call(of, m.name, args),
            Xk::Conv(c, a) => match c {
                Conv::To(p) => Node::To(known(*p)?, self.one(a)?),
                Conv::Def(p, said, null) => Node::Def(known(*p)?, *said, *null, self.one(a)?),
                Conv::Text(_) => Node::Text(self.one(a)?),
                Conv::Class(ty) if *ty == types::known().string => Node::Text(self.one(a)?),
                Conv::Class(ty) if *ty == types::known().object => return self.node(a),
                Conv::Class(ty) if ty.name() == "java.lang.Number" => Node::Number(self.one(a)?),
                _ => return None,
            },
            Xk::Math(op, n, a, b) => {
                if !matches!(op, Op::Add | Op::Sub | Op::Mul | Op::Div | Op::Rem) || *n == N::Float {
                    return None;
                }
                let (a, b) = self.two(a, b)?;
                Node::Math(*op, *n, a, b)
            }
            Xk::Neg(n, a) => Node::Neg(*n, self.one(a)?),
            Xk::Cmp(rel, n, a, b) => {
                let (a, b) = self.two(a, b)?;
                Node::Cmp(*rel, *n, a, b)
            }
            Xk::Not(a) => Node::Not(self.one(a)?),
            Xk::And(a, b) => {
                let (a, b) = self.two(a, b)?;
                Node::And(a, b)
            }
            Xk::Or(a, b) => {
                let (a, b) = self.two(a, b)?;
                Node::Or(a, b)
            }
            Xk::Tern(c, a, b) => {
                let c = self.one(c)?;
                let (a, b) = self.two(a, b)?;
                Node::Tern(c, a, b)
            }
            Xk::Elvis(a, b) => {
                let (a, b) = self.two(a, b)?;
                Node::Elvis(a, b)
            }
            Xk::Static(m, args) => return self.fixed(m, args),
            Xk::Const(m) => Node::Lit(lib::constant(m).ok().filter(|v| Plain::of(v).is_some())?),
            _ => return None,
        })
    }

    fn call(&mut self, of: &'a X, name: &str, args: &'a [X]) -> Option<Node> {
        if self.is_doc(of) {
            return match (name, args) {
                ("containsKey", [f]) => Some(Node::Lit(V::Bool(self.known.mapped(&self.name(f)?)?))),
                _ => None,
            };
        }
        if let (Xk::Host("field", f), "get", [or]) = (&of.bare().k, name, args) {
            let f = self.name(f.first()?)?;
            let f = self.known.field(&f)?;
            let whole = self.known.type_of(f)? == Given::Int;
            return Some(Node::Else(f, whole, self.one(or)?));
        }
        if !args.is_empty() {
            return None;
        }
        match (self.values(of), name) {
            (Some(f), "size" | "getLength") => Some(Node::Count(f)),
            (Some(f), "isEmpty") => Some(Node::Empty(f)),
            (Some(f), "getValue") => Some(Node::First(f)),
            (Some(_), _) => None,
            (None, name) => self.method(of, name, false),
        }
    }

    /// A method without arguments of a value, or (`get`) the same as `x.name`.
    fn method(&mut self, of: &'a X, name: &str, get: bool) -> Option<Node> {
        const PARTS: [(&str, &str, &str); 6] = [
            ("getYear", "year", "YEAR"),
            ("getMonthValue", "monthValue", "MONTH_OF_YEAR"),
            ("getDayOfMonth", "dayOfMonth", "DAY_OF_MONTH"),
            ("getHour", "hour", "HOUR_OF_DAY"),
            ("getMinute", "minute", "MINUTE_OF_HOUR"),
            ("getSecond", "second", "SECOND_OF_MINUTE"),
        ];
        if let Some(p) = PARTS.iter().find(|p| if get { p.1 == name } else { p.0 == name }) {
            return Some(Node::Part(p.2, self.one(of)?));
        }
        match (name, &of.bare().k) {
            ("length", _) if !get => Some(Node::Length(self.one(of)?)),
            ("toEpochMilli", Xk::CallDef(d, i, a, ..)) if !get && &**i == "toInstant" && a.is_empty() => {
                Some(Node::Millis(self.one(d)?))
            }
            _ => None,
        }
    }

    /// A static method.
    fn fixed(&mut self, m: &'static Member, args: &'a [X]) -> Option<Node> {
        let class = lib::class_of(m);
        if class == "java.lang.Math" && m.ret.prim() == Some(Prim::Double) {
            return Some(match args {
                [a] => Node::Real(m.name, self.one(a)?, None),
                [a, b] => {
                    let (a, b) = self.two(a, b)?;
                    Node::Real(m.name, a, Some(b))
                }
                _ => return None,
            });
        }
        if !class.ends_with("QlScriptUtils") && !class.ends_with("SqlScriptUtils") {
            return None;
        }
        if let ("docValue", [d, f]) = (m.name, args) {
            let f = self.name(f)?;
            return Some(match self.is_doc(d) {
                true if self.known.mapped(&f)? => Node::Maybe(self.known.field(&f)?),
                true => Node::Lit(V::Null),
                false => return None,
            });
        }
        let text = |m: &Self, x: &X| m.name(x);
        Some(match (m.name, args) {
            ("add" | "sub" | "mul" | "div" | "mod", [a, b]) => {
                let op = match m.name {
                    "add" => Op::Add,
                    "sub" => Op::Sub,
                    "mul" => Op::Mul,
                    "div" => Op::Div,
                    _ => Op::Rem,
                };
                let (a, b) = self.two(a, b)?;
                Node::SqlMath(op, a, b)
            }
            ("eq" | "neq" | "lt" | "lte" | "gt" | "gte", [a, b]) => {
                let rel = match m.name {
                    "eq" => Rel::Eq,
                    "neq" => Rel::Ne,
                    "lt" => Rel::Lt,
                    "lte" => Rel::Le,
                    "gt" => Rel::Gt,
                    _ => Rel::Ge,
                };
                let (a, b) = self.two(a, b)?;
                Node::SqlCmp(rel, a, b)
            }
            ("and" | "or", [a, b]) => {
                let (a, b) = self.two(a, b)?;
                Node::SqlAnd(m.name == "or", a, b)
            }
            ("isNull" | "isNotNull", [a]) => Node::SqlNull(m.name == "isNull", self.one(a)?),
            ("not", [a]) => Node::SqlNot(self.one(a)?),
            ("nullSafeFilter", [a]) => Node::SqlFilter(self.one(a)?),
            ("length", [a]) => Node::SqlLength(self.one(a)?),
            ("dateTimeExtract", [d, z, part]) if &*text(self, z)? == "Z" => {
                let part = match &*text(self, part)? {
                    "MINUTE_OF_HOUR" => Extract::Clock(60_000, 60),
                    "HOUR_OF_DAY" => Extract::Clock(3_600_000, 24),
                    "SECOND_OF_MINUTE" => Extract::Clock(1000, 60),
                    "MINUTE_OF_DAY" => Extract::Clock(60_000, 1440),
                    p => {
                        Time::of_millis(0).extract(&Zone::UTC, p)?;
                        Extract::Other(p.into())
                    }
                };
                Node::SqlExtract(part, self.one(d)?)
            }
            ("dateTrunc", [unit, d, z]) if &*text(self, z)? == "Z" => {
                let len = match text(self, unit)?.to_ascii_lowercase().as_str() {
                    "second" | "seconds" => 1000,
                    "minute" | "minutes" => 60_000,
                    "hour" | "hours" => 3_600_000,
                    "day" | "days" => 86_400_000,
                    _ => return None,
                };
                Node::SqlTrunc(len, self.one(d)?)
            }
            _ => return None,
        })
    }
}

/// A call of a method by its name, whatever is known of what it is of: that, and the arguments.
fn called<'a>(x: &'a X, method: &str) -> Option<(&'a X, &'a [X])> {
    match &x.bare().k {
        Xk::CallDef(of, name, args, ..) if &**name == method => Some((of, args)),
        Xk::Call(of, m, args) if m.name == method => Some((of, args)),
        _ => None,
    }
}

/// A condition without the cast of what has no known type.
fn truth(x: &X) -> &X {
    match &x.bare().k {
        Xk::Conv(Conv::Def(Prim::Bool, ..) | Conv::To(Prim::Bool), a) => a.bare(),
        _ => x.bare(),
    }
}

/// Whether the value of an expression cannot be had without the variable.
fn first_of(x: &X, slot: Name) -> bool {
    match &x.k {
        Xk::Local(s, _) => *s == slot,
        Xk::Here(a) | Xk::Conv(_, a) | Xk::Neg(_, a) | Xk::Not(a) | Xk::Get(a, ..) | Xk::Tern(a, ..) => {
            first_of(a, slot)
        }
        Xk::And(a, _) | Xk::Or(a, _) | Xk::Elvis(a, _) => first_of(a, slot),
        Xk::Math(_, _, a, b) | Xk::Cmp(_, _, a, b) | Xk::Cat(a, b) => first_of(a, slot) || first_of(b, slot),
        Xk::At(a, b, _) | Xk::MapAt(a, b) => first_of(a, slot) || first_of(b, slot),
        Xk::Call(a, _, l) | Xk::CallDef(a, _, l, ..) => first_of(a, slot) || l.iter().any(|x| first_of(x, slot)),
        Xk::Static(_, l) => l.iter().any(|x| first_of(x, slot)),
        _ => false,
    }
}

/// The types [`Plain`] has.
fn known(p: Prim) -> Option<Prim> {
    matches!(p, Prim::Bool | Prim::Int | Prim::Long | Prim::Double).then_some(p)
}

/// A number of a type as one of another, as Java casts it.
#[inline]
fn cast(p: Prim, v: Plain) -> Option<Plain> {
    Some(match (p, v) {
        (Prim::Int, P::Int(_)) | (Prim::Long, P::Long(_)) | (Prim::Double, P::Num(_)) | (Prim::Bool, P::Bool(_)) => v,
        (Prim::Long, P::Int(i)) => P::Long(i as i64),
        (Prim::Double, v) => P::Num(v.real()?),
        (Prim::Int, P::Long(i)) => P::Int(i as i32),
        // (Rust and Java agree on what is not a number or does not fit)
        (Prim::Int, P::Num(x)) => P::Int(x as i32),
        (Prim::Long, P::Num(x)) => P::Long(x as i64),
        _ => return None,
    })
}

/// The type two numbers are put together in.
#[inline]
fn both(n: N, a: Plain, b: Plain) -> Option<N> {
    Some(match (n, a, b) {
        (N::Int | N::Long | N::Double, ..) => n,
        (N::Def, P::Num(_), P::Num(_) | P::Long(_) | P::Int(_)) | (N::Def, P::Long(_) | P::Int(_), P::Num(_)) => {
            N::Double
        }
        (N::Def, P::Int(_), P::Int(_)) => N::Int,
        (N::Def, P::Long(_) | P::Int(_), P::Long(_) | P::Int(_)) => N::Long,
        _ => return None,
    })
}

fn whole(v: Plain) -> Option<i64> {
    match v {
        P::Int(i) => Some(i as i64),
        P::Long(i) => Some(i),
        _ => None,
    }
}

#[inline]
fn math<'a>(op: Op, n: N, a: Plain, b: Plain) -> Option<Plain<'a>> {
    Some(match both(n, a, b)? {
        N::Double => {
            let (x, y) = (a.real()?, b.real()?);
            P::Num(match op {
                Op::Add => x + y,
                Op::Sub => x - y,
                Op::Mul => x * y,
                Op::Div => x / y,
                _ => x % y,
            })
        }
        N::Long => {
            let (x, y) = (whole(a)?, whole(b)?);
            P::Long(match op {
                Op::Add => x.wrapping_add(y),
                Op::Sub => x.wrapping_sub(y),
                Op::Mul => x.wrapping_mul(y),
                _ if y == 0 => return None,
                Op::Div => x.wrapping_div(y),
                _ => x.wrapping_rem(y),
            })
        }
        _ => {
            let (P::Int(x), P::Int(y)) = (a, b) else { return None };
            P::Int(match op {
                Op::Add => x.wrapping_add(y),
                Op::Sub => x.wrapping_sub(y),
                Op::Mul => x.wrapping_mul(y),
                _ if y == 0 => return None,
                Op::Div => x.wrapping_div(y),
                _ => x.wrapping_rem(y),
            })
        }
    })
}

fn holds(rel: Rel, o: Option<Ordering>) -> bool {
    match (rel, o) {
        (Rel::Ne, o) => o != Some(Ordering::Equal),
        (_, None) => false,
        (Rel::Eq, Some(o)) => o.is_eq(),
        (Rel::Lt, Some(o)) => o.is_lt(),
        (Rel::Le, Some(o)) => o.is_le(),
        (Rel::Gt, Some(o)) => o.is_gt(),
        (Rel::Ge, Some(o)) => o.is_ge(),
    }
}

fn order(n: N, a: Plain, b: Plain) -> Option<Option<Ordering>> {
    Some(match both(n, a, b)? {
        N::Double => a.real()?.partial_cmp(&b.real()?),
        _ => Some(whole(a)?.cmp(&whole(b)?)),
    })
}

fn compared(rel: Rel, n: Option<N>, a: Plain, b: Plain) -> Option<bool> {
    if matches!(rel, Rel::Eq | Rel::Ne) && matches!(n, None | Some(N::Def)) {
        let same = match (a, b) {
            (P::Text(x), P::Text(y)) => Some(x == y),
            (P::Bool(x), P::Bool(y)) => Some(x == y),
            (P::Null, P::Null) => Some(true),
            (P::Null, _) | (_, P::Null) => Some(false),
            _ => None,
        };
        if let Some(same) = same {
            return Some(same == (rel == Rel::Eq));
        }
    }
    if let (P::Bool(x), P::Bool(y), Some(N::Bool)) = (a, b, n) {
        return Some(holds(rel, Some(x.cmp(&y))));
    }
    // (by `equals` where no type is known: the interpreter)
    order(n?, a, b).map(|o| holds(rel, o))
}

impl Node {
    fn eval<'a>(&'a self, row: &'a impl Row, vars: &'a [(Name, V)]) -> Option<Plain<'a>> {
        let get = |n: &'a Node| n.eval(row, vars);
        let truth = |n: &'a Node| n.eval(row, vars)?.truth();
        let date = |n: &'a Node| match n.eval(row, vars)? {
            P::Date(ms) => Some(Some(ms)),
            P::Null => Some(None),
            _ => None,
        };
        // (`null` in SQL: neither true nor false)
        let maybe = |n: &'a Node| match n.eval(row, vars)? {
            P::Bool(b) => Some(Some(b)),
            P::Null => Some(None),
            _ => None,
        };
        Some(match self {
            Node::Lit(v) => return Plain::of(v),
            Node::Var(i) => return Plain::of(&vars[*i].1),
            Node::First(f) => match row.first(*f)? {
                P::Null => return None,
                v => v,
            },
            Node::Maybe(f) => row.first(*f)?,
            // (what there is instead has to be of the type of the field: looked at first, and where it is taken by
            // the interpreter)
            Node::Else(f, true, or) => match (row.first(*f)?, get(or)?) {
                (P::Long(n), P::Int(_)) => P::Int(n as i32),
                _ => return None,
            },
            Node::Else(f, false, or) => match (row.first(*f)?, get(or)?) {
                (v @ (P::Long(_) | P::Num(_)), P::Int(_)) => v,
                (v @ P::Long(_), P::Long(_)) => v,
                (v @ P::Num(_), P::Num(_)) => v,
                (v @ P::Text(_), P::Text(_)) => v,
                (v @ P::Bool(_), P::Bool(_)) => v,
                _ => return None,
            },
            Node::Count(f) => P::Int(row.count(*f) as i32),
            Node::Empty(f) => P::Bool(row.count(*f) == 0),
            Node::Math(op, n, a, b) => math(*op, *n, get(a)?, get(b)?)?,
            Node::Neg(n, a) => match (n, get(a)?) {
                (N::Int | N::Def, P::Int(i)) => P::Int(i.wrapping_neg()),
                (N::Long | N::Def, P::Long(i)) => P::Long(i.wrapping_neg()),
                (N::Double | N::Def, P::Num(x)) => P::Num(-x),
                _ => return None,
            },
            Node::Cmp(rel, n, a, b) => P::Bool(compared(*rel, *n, get(a)?, get(b)?)?),
            Node::Not(a) => P::Bool(!truth(a)?),
            Node::And(a, b) => P::Bool(truth(a)? && truth(b)?),
            Node::Or(a, b) => P::Bool(truth(a)? || truth(b)?),
            Node::Tern(c, a, b) => match truth(c)? {
                true => get(a)?,
                false => get(b)?,
            },
            Node::Elvis(a, b) => match get(a)? {
                P::Null => get(b)?,
                v => v,
            },
            Node::After(a, b) => {
                get(a)?;
                get(b)?
            }
            Node::To(p, a) => cast(*p, get(a)?)?,
            Node::Def(p, said, null, a) => match (get(a)?, p) {
                (P::Null, _) if *null => P::Null,
                (v @ P::Bool(_), Prim::Bool) => v,
                (v @ P::Int(_), Prim::Int | Prim::Long | Prim::Double) => cast(*p, v)?,
                (v @ P::Long(_), Prim::Long | Prim::Double) => cast(*p, v)?,
                (v @ P::Num(_), Prim::Double) => v,
                (v @ (P::Long(_) | P::Num(_)), Prim::Int | Prim::Long) if *said => cast(*p, v)?,
                _ => return None,
            },
            Node::Text(a) => match get(a)? {
                v @ (P::Text(_) | P::Null) => v,
                _ => return None,
            },
            Node::Number(a) => match get(a)? {
                v @ (P::Int(_) | P::Long(_) | P::Num(_) | P::Null) => v,
                _ => return None,
            },
            Node::Real(name, a, b) => {
                let x = [
                    V::Num(get(a)?.real()?),
                    V::Num(b.as_ref().map_or(Some(0.0), |b| get(b)?.real())?),
                ];
                match lib::math(name, &x[..1 + b.is_some() as usize])? {
                    V::Num(x) => P::Num(x),
                    _ => return None,
                }
            }
            Node::Part(p, a) => P::Int(part(p, date(a)??)? as i32),
            Node::Millis(a) => P::Long(date(a)??),
            Node::Length(a) => match get(a)? {
                P::Text(s) => P::Int(super::text::len(s) as i32),
                _ => return None,
            },
            Node::SqlMath(op, a, b) => {
                let (a, b) = (get(a)?, get(b)?);
                match (a, b) {
                    (P::Null, _) | (_, P::Null) => P::Null,
                    (P::Num(_), _) | (_, P::Num(_)) => math(*op, N::Double, a, b)?,
                    _ => {
                        let (x, y) = (whole(a)?, whole(b)?);
                        P::Long(match op {
                            Op::Add => x.checked_add(y)?,
                            Op::Sub => x.checked_sub(y)?,
                            Op::Mul => x.checked_mul(y)?,
                            Op::Div => x.checked_div(y)?,
                            _ => x.checked_rem(y)?,
                        })
                    }
                }
            }
            Node::SqlNull(is, a) => P::Bool(matches!(get(a)?, P::Null) == *is),
            Node::SqlFilter(a) => P::Bool(maybe(a)?.unwrap_or(false)),
            Node::SqlNot(a) => maybe(a)?.map_or(P::Null, |b| P::Bool(!b)),
            Node::SqlAnd(end, a, b) => match (maybe(a)?, maybe(b)?) {
                (Some(x), _) | (_, Some(x)) if x == *end => P::Bool(*end),
                (_, Some(y)) if y == *end => P::Bool(*end),
                (Some(_), Some(_)) => P::Bool(!*end),
                _ => P::Null,
            },
            Node::SqlCmp(rel, a, b) => match (get(a)?, get(b)?) {
                (P::Null, _) | (_, P::Null) => P::Null,
                (P::Num(x), P::Num(y)) if x.is_nan() || y.is_nan() => return None,
                (a, b) if matches!(both(N::Def, a, b), Some(N::Double)) => {
                    P::Bool(holds(*rel, Some(super::num::order(a.real()?, b.real()?))))
                }
                (a, b) => P::Bool(holds(*rel, order(N::Def, a, b)?)),
            },
            Node::SqlLength(a) => match get(a)? {
                P::Null => P::Null,
                P::Text(s) => P::Long(super::text::len(s.trim_end_matches(super::text::java_space)) as i64),
                _ => return None,
            },
            Node::SqlExtract(p, a) => match date(a)? {
                None => P::Null,
                Some(ms) => P::Long(match p {
                    Extract::Clock(one, n) => ms.div_euclid(*one).rem_euclid(*n),
                    Extract::Other(p) => part(p, ms)?,
                }),
            },
            Node::SqlTrunc(len, a) => match date(a)? {
                None => P::Null,
                Some(ms) => P::Date(ms - ms.rem_euclid(*len)),
            },
        })
    }
}

fn part(name: &str, ms: i64) -> Option<i64> {
    Time::of_millis(ms).extract(&Zone::UTC, name)
}
