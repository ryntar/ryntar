//! Runs a script that was checked.
use std::cell::RefCell;
use std::rc::Rc;

use super::ast::{Block, Ek, Script, Sk, E, S};
use super::call::{self, Fun};
use super::check::check;
use super::context::Context;
use super::fault::{self, class_of, script_error, thrown, Place as Shown, NO_REASON};
use super::ir::*;
use super::misc::Obj;
use super::num;
use super::parse::parse;
use super::place::UNKNOWN;
use super::types::{table, Member, Prim, Ty};
use super::*;

/// The place of a variable a script is given.
pub type Name = Slot;

/// No place in a script.
const NOWHERE: u32 = u32::MAX;

pub struct Program {
    src: Rc<str>,
    body: Vec<St>,
    funcs: Rc<Vec<Func>>,
    slots: u32,
    /// the variables of the context that the script names
    given: Vec<(Rc<str>, Slot)>,
    starts: Vec<u32>,
    reads: DocReads,
    context: &'static Context,
    mask: u64,
    /// see [`compile_kept`]
    kept: bool,
}

impl std::fmt::Debug for Program {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Program({:?})", self.src)
    }
}

/// Reads a script as Elasticsearch does, or says what it says is wrong.
pub fn compile(src: &str, context: &'static Context) -> EsResult<Program> {
    made_of(src, context, false).map_err(|e| *e)
}

/// The same of a script that is stored: one that only a node before 1.4 took, whose Painless was another in places, is
/// still run. (A new one is not taken like that.)
pub fn compile_kept(src: &str, context: &'static Context) -> EsResult<Program> {
    let mut p = match made_of(src, context, false) {
        Ok(p) => p,
        Err(e) => made_of(src, context, true).map_err(|_| *e)?,
    };
    p.kept = true;
    Ok(p)
}

fn made_of(src: &str, context: &'static Context, free: bool) -> Result<Program, Box<EsError>> {
    if src.len() > crate::query::limits::MAX_SCRIPT_SIZE {
        return Err(Box::new(EsError::illegal(format!(
            "exceeded max allowed inline script size in bytes [{}] with size [{}]",
            crate::query::limits::MAX_SCRIPT_SIZE,
            src.len()
        ))));
    }
    crate::script::COMPILED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let bad = |f: Box<fault::Fault>| Box::new(f.error(src));
    let script = parse(src, free).map_err(bad)?;
    let mut reads = DocReads::default();
    reads.script(&script);
    let c = check(&script, context, free).map_err(bad)?;
    Ok(Program {
        src: src.into(),
        body: c.body,
        funcs: Rc::new(c.functions),
        slots: c.slots,
        given: c.given,
        starts: c.starts,
        reads,
        context,
        mask: context.mask(),
        kept: false,
    })
}

/// What a script reads through `doc`, see [`Program::doc_reads`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DocReads {
    /// the fields named in place: `doc['f']`, `doc.f`, `doc.get('f')`, `doc.containsKey('f')`, `field('f')`
    pub fields: Vec<String>,
    /// there are others, whose names are made while the script runs
    pub others: bool,
    /// every text of the script
    pub texts: Vec<String>,
}

impl DocReads {
    fn script(&mut self, s: &Script) {
        s.functions.iter().for_each(|f| self.block(&f.body));
        self.block(&s.body);
        for l in [&mut self.fields, &mut self.texts] {
            l.sort_unstable();
            l.dedup();
        }
    }

    fn block(&mut self, b: &Block) {
        b.body.iter().for_each(|s| self.stmt(s));
    }

    fn stmt(&mut self, s: &S) {
        match &s.k {
            Sk::Expr(e) | Sk::Throw(e) => self.expr(e),
            Sk::Decl(_, l) => l.iter().filter_map(|d| d.2.as_ref()).for_each(|e| self.expr(e)),
            Sk::If(c, a, b) => {
                self.expr(c);
                self.block(a);
                b.iter().for_each(|b| self.block(b));
            }
            Sk::While(c, b) => {
                self.expr(c);
                b.iter().for_each(|b| self.block(b));
            }
            Sk::Do(b, c) | Sk::Each(_, _, c, b) => {
                self.expr(c);
                self.block(b);
            }
            Sk::For(a, c, n, b) => {
                a.iter().for_each(|a| self.stmt(a));
                c.iter().chain(n).for_each(|e| self.expr(e));
                b.iter().for_each(|b| self.block(b));
            }
            Sk::Block(b) => self.block(b),
            Sk::Return(e) => e.iter().for_each(|e| self.expr(e)),
            Sk::Try(b, l) => {
                self.block(b);
                l.iter().for_each(|c| self.block(&c.body));
            }
            Sk::Break | Sk::Continue => {}
        }
    }

    /// The name of a field that something reads.
    fn name(&mut self, e: &E) {
        match &e.k {
            Ek::Str(s) => self.fields.push(s.to_string()),
            _ => {
                self.others = true;
                self.expr(e);
            }
        }
    }

    fn expr(&mut self, e: &E) {
        let doc = |e: &E| matches!(&e.k, Ek::Name(n) if &**n == "doc");
        match &e.k {
            Ek::Str(s) => self.texts.push(s.to_string()),
            Ek::Name(_) => self.others |= doc(e),
            Ek::Dot(of, name, _) if doc(of) => self.fields.push(name.to_string()),
            Ek::Brace(of, name) if doc(of) => self.name(name),
            Ek::Call(of, name, args, _) if doc(of) => match (&**name, &args[..]) {
                ("get" | "containsKey", [f]) => self.name(f),
                (_, args) => {
                    self.others = true;
                    args.iter().for_each(|a| self.expr(a));
                }
            },
            // (`InternalQlScriptUtils.docValue(doc, 'f')`)
            Ek::Call(_, name, args, _) if &**name == "docValue" && args.first().is_some_and(doc) => {
                args[1..].iter().for_each(|a| self.name(a));
            }
            Ek::Own(name, args) => {
                let field = match (&**name, args.len()) {
                    ("field", 1) | ("$", 2) => Some(0),
                    ("randomScore", 2) => Some(1),
                    (
                        "cosineSimilarity" | "dotProduct" | "l1norm" | "l2norm" | "hamming" | "maxSimDotProduct"
                        | "maxSimInvHamming",
                        2,
                    ) => Some(1),
                    // (which has the numbers of the documents for its values)
                    ("randomScore", 1) => {
                        self.fields.push("_seq_no".into());
                        None
                    }
                    _ => None,
                };
                for (i, a) in args.iter().enumerate() {
                    match field == Some(i) {
                        true => self.name(a),
                        false => self.expr(a),
                    }
                }
            }
            Ek::Lambda(l) => self.block(&l.body),
            Ek::Dot(a, ..) | Ek::Un(_, a) | Ek::Step(a, ..) | Ek::Cast(_, a) | Ek::Is(a, _) => self.expr(a),
            Ek::Brace(a, b) | Ek::Bin(_, a, b) | Ek::Assign(a, _, b) => {
                self.expr(a);
                self.expr(b);
            }
            Ek::Tern(a, b, c) => [a, b, c].into_iter().for_each(|e| self.expr(e)),
            Ek::Call(of, _, args, _) => {
                self.expr(of);
                args.iter().for_each(|a| self.expr(a));
            }
            Ek::New(_, l) | Ek::List(l) | Ek::NewArray(_, l) | Ek::ArrayOf(_, l) => l.iter().for_each(|e| self.expr(e)),
            Ek::Map(l) => l.iter().for_each(|(k, v)| {
                self.expr(k);
                self.expr(v);
            }),
            Ek::Null | Ek::Bool(_) | Ek::Int(_) | Ek::Dec(_) | Ek::Regex(..) => {}
            Ek::Ref(of, _) => self.others |= &**of == "doc",
        }
    }
}

enum Flow {
    Next,
    Break,
    Continue,
    Return(V),
}

/// A script under way.
pub struct Run<'p> {
    p: &'p Program,
    /// the functions of the script, or of the one a lambda is from
    funcs: Rc<Vec<Func>>,
    /// the variables of the calls under way, those of the last one from `base` on
    vars: Vec<V>,
    base: usize,
    steps: u64,
    /// [`super::work`] of its own expressions
    worked: u64,
    /// steps the clock was not told of
    pace: usize,
    /// the long texts it goes over
    pub long: Vec<super::text::Long>,
    /// what the clock was when it was looked at
    seen: u32,
    limits: super::Limits,
    /// the lowest place on the stack where there is no need to ask
    floor: usize,
    /// where what went wrong went wrong first
    fail: u32,
    /// what the null-safe access under way is of
    it: V,
    pub mask: u64,
    pub kept: bool,
    /// the documents, or the one document: `doc`, `ctx`
    pub doc: V,
    /// the values of a runtime field so far
    pub emitted: Option<Shared<Vec<V>>>,
    /// what a stream has taken from a function and keeps, while an iterator over one is asked for more: see
    /// [`coll::on_iter`]
    pub keeps: Option<Vec<V>>,
    _counted: Counted,
}

type Args<'a> = &'a [V];

impl Run<'_> {
    /// Whether there is stack for one more level: see [`stack`].
    #[inline]
    fn stack(&self) -> EsResult<()> {
        if crate::painless::stack_at() < self.floor {
            return super::stack();
        }
        Ok(())
    }

    /// Before a method of the library, a call, a statement: whether the time of the script is over. How long the one before
    /// took does not matter, nor whether it was counted.
    #[inline]
    pub fn look(&mut self) {
        let now = crate::util::ticks();
        if self.seen != now {
            self.seen = now;
            crate::util::in_time();
        }
    }

    pub fn tick(&mut self) -> EsResult<()> {
        self.steps += 1;
        self.pace += 4;
        if self.pace >= 1 << 10 {
            crate::util::paced(std::mem::take(&mut self.pace));
        }
        self.look();
        // (one step can go over a large list or string: that counts too)
        let limits = &self.limits;
        if self.steps + (self.worked + WORK.get()) / WORK_PER_STEP > limits.steps {
            return Err(thrown("painless_error", super::ENDLESS));
        }
        let (large, all) = MADE.with(|m| m.get());
        if all > LOOK || large > limits.made {
            check_made()?;
        }
        Ok(())
    }

    fn block(&mut self, body: &[St]) -> EsResult<Flow> {
        for s in body {
            match self.stmt(s)? {
                Flow::Next => {}
                f => return Ok(f),
            }
        }
        Ok(Flow::Next)
    }

    fn truth(&mut self, x: &X) -> EsResult<bool> {
        match self.eval(x)? {
            V::Bool(b) => Ok(b),
            v => {
                self.fail = self.fail.min(x.at);
                self.truth_of(&v)
            }
        }
    }

    pub fn truth_of(&self, v: &V) -> EsResult<bool> {
        match call::convert(Conv::Def(Prim::Bool, false, false), v.clone(), &V::Null, self.kept)? {
            V::Bool(b) => Ok(b),
            _ => Ok(false),
        }
    }

    fn stmt(&mut self, s: &St) -> EsResult<Flow> {
        self.stack()?;
        self.tick()?;
        Ok(match &s.k {
            Stk::Expr(e) => {
                self.eval(e)?;
                Flow::Next
            }
            Stk::Let(slot, e) => {
                let v = self.eval(e)?;
                self.vars[self.base + *slot as usize] = v;
                Flow::Next
            }
            Stk::If(c, a, b) => match self.truth(c)? {
                true => self.block(a)?,
                false => self.block(b)?,
            },
            Stk::Block(b) => self.block(b)?,
            Stk::While(c, b, step, after) => {
                let mut first = *after;
                loop {
                    self.turn(s.at)?;
                    if let (Some(c), false) = (c, first) {
                        if !self.truth(c)? {
                            break;
                        }
                    }
                    first = false;
                    match self.block(b)? {
                        Flow::Break => break,
                        Flow::Return(v) => return Ok(Flow::Return(v)),
                        Flow::Next | Flow::Continue => {}
                    }
                    if let Some(st) = step {
                        self.eval(st)?;
                    }
                }
                Flow::Next
            }
            Stk::Each(slot, items, conv, b) => {
                let of = self.eval(items)?;
                let mut it = match coll::Iter::over(self, &of) {
                    Ok(it) => it,
                    Err(e) => return self.failed(items.at, e),
                };
                loop {
                    self.turn(s.at)?;
                    let v = match it.next(self) {
                        Ok(Some(v)) => v,
                        Ok(None) => break,
                        Err(e) => return self.failed(items.at, e),
                    };
                    let v = match conv {
                        Some(c) => match call::convert(*c, v, &V::Null, self.kept) {
                            Ok(v) => v,
                            Err(e) => return self.failed(items.at, e),
                        },
                        None => v,
                    };
                    self.vars[self.base + *slot as usize] = v;
                    match self.block(b)? {
                        Flow::Break => break,
                        Flow::Return(v) => return Ok(Flow::Return(v)),
                        Flow::Next | Flow::Continue => {}
                    }
                }
                Flow::Next
            }
            Stk::Return(e) => Flow::Return(match e {
                Some(e) => self.eval(e)?,
                None => V::Null,
            }),
            Stk::Break => Flow::Break,
            Stk::Continue => Flow::Continue,
            Stk::Throw(e) => {
                let v = self.eval(e)?;
                let V::Obj(o) = &v else {
                    return self.failed(
                        e.at,
                        thrown(
                            "null_pointer_exception",
                            format!("Cannot throw exception{}", self.held(e)),
                        ),
                    );
                };
                let o = o.borrow();
                match &*o {
                    // (where it was made)
                    Obj::Fail(e, at) => {
                        self.fail = *at;
                        return Err(e.clone());
                    }
                    o => return self.failed(s.at, call::class_cast_name(o.class_name(), "java.lang.Exception")),
                }
            }
            Stk::Try(b, traps) => {
                let e = match self.block(b) {
                    Ok(f) => return Ok(f),
                    Err(e) => e,
                };
                if class_of(&e.typ).is_none() {
                    return Err(e);
                }
                match traps.iter().find(|t| fault::is_a(&e.typ, t.0)) {
                    Some((_, slot, b)) => {
                        let at = std::mem::replace(&mut self.fail, NOWHERE);
                        self.vars[self.base + *slot as usize] = V::obj(Obj::Fail(e, at));
                        self.block(b)?
                    }
                    None => return Err(e),
                }
            }
        })
    }

    /// One more turn of a loop.
    fn turn(&mut self, at: u32) -> EsResult<()> {
        match self.tick() {
            Ok(()) => Ok(()),
            Err(e) => self.failed(at, e),
        }
    }

    /// Whether a value of no known type has a place `i`, whose type is `ty` where that is known.
    fn index(&mut self, v: &V, i: &V, ty: Ty, at: u32) -> EsResult<()> {
        if matches!(i, V::I32(_)) && !matches!(v, V::Null) {
            return Ok(());
        }
        match call::indexed(v, i, ty, self.kept) {
            Ok(()) => Ok(()),
            Err(e) => self.failed(at, e),
        }
    }

    /// Why a value that is null is, as Java tells it: ` because "<local2>" is null`.
    fn held(&self, x: &X) -> String {
        let called = |m: &Member| format!(" because the return value of \"{}\" is null", call::signature(m));
        match &x.k {
            Xk::Lit(_) => " because \"null\" is null".into(),
            Xk::Local(_, n) if n.param => format!(" because \"<parameter{}>\" is null", n.n),
            Xk::Local(_, n) => format!(" because \"<local{}>\" is null", n.n),
            Xk::Call(_, m, _) | Xk::Static(m, _) => called(m),
            Xk::Conv(Conv::Text(explicit), _) => format!(
                " because the return value of \"org.elasticsearch.painless.Def.defToString{}(Object)\" is null",
                if *explicit { "Explicit" } else { "Implicit" }
            ),
            Xk::Conv(_, a) | Xk::Here(a) => self.held(a),
            Xk::Own(i, _) => {
                let f = &self.funcs[*i as usize];
                let of: Vec<String> = f.params.iter().map(|p| call::told_type(*p)).collect();
                format!(
                    " because the return value of \"org.elasticsearch.painless.PainlessScript$Script.&{}({})\" is null",
                    f.name,
                    of.join(", ")
                )
            }
            _ => String::new(),
        }
    }

    fn failed<T>(&mut self, at: u32, e: EsError) -> EsResult<T> {
        if self.fail == NOWHERE {
            self.fail = at;
        }
        Err(e)
    }

    #[inline]
    fn eval(&mut self, x: &X) -> EsResult<V> {
        // (what most of the leaves of a script are)
        match &x.k {
            Xk::Local(slot, _) => return Ok(self.vars[self.base + *slot as usize].clone()),
            Xk::Lit(v) => return Ok(v.clone()),
            _ => {}
        }
        let out = self.value(x);
        if out.is_err() && self.fail == NOWHERE {
            self.fail = x.at;
        }
        out
    }

    fn all(&mut self, l: &[X]) -> EsResult<Vec<V>> {
        let mut out = Vec::with_capacity(l.len());
        for x in l {
            out.push(self.eval(x)?);
        }
        Ok(out)
    }

    /// Runs `f` with the arguments. (No list is made for one or none.)
    fn with<T>(&mut self, l: &[X], f: impl FnOnce(&mut Self, Args) -> EsResult<T>) -> EsResult<T> {
        match l {
            [] => f(self, &[]),
            [x] => {
                let one = [self.eval(x)?];
                f(self, &one)
            }
            [x, y] => {
                let two = [self.eval(x)?, self.eval(y)?];
                f(self, &two)
            }
            l => {
                let all = self.all(l)?;
                f(self, &all)
            }
        }
    }

    /// `doc['f'].value` where it is a value: what most scripts do most, without what is between.
    #[inline]
    fn first_value(&mut self, of: &X, name: &str) -> Option<V> {
        let (Xk::At(d, f, _) | Xk::MapAt(d, f)) = &of.k else {
            return None;
        };
        let (Xk::Local(slot, _), Xk::Lit(V::Str(f)), "value") = (&d.k, &f.k, name) else {
            return None;
        };
        let V::Doc(d) = &self.vars[self.base + *slot as usize] else {
            return None;
        };
        let v = d.0.usual(f)?;
        // (what it would have counted)
        self.worked += 1;
        Some(v)
    }

    fn value(&mut self, x: &X) -> EsResult<V> {
        self.stack()?;
        self.worked += 1;
        Ok(match &x.k {
            Xk::Lit(v) => v.clone(),
            Xk::Local(slot, _) => self.vars[self.base + *slot as usize].clone(),
            Xk::It => self.it.clone(),
            Xk::Here(a) => self.eval(a)?,
            Xk::Conv(c, a) => {
                let v = self.eval(a)?;
                if let (V::Null, Conv::To(p)) = (&v, c) {
                    let why = self.held(a);
                    let what = format!("Cannot invoke \"java.lang.{}Value()\"{why}", call::unboxing(*p));
                    return Err(thrown("null_pointer_exception", what));
                }
                call::convert(*c, v, &V::Null, self.kept)?
            }
            Xk::Math(op, n, a, b) => {
                let (a, b) = (self.eval(a)?, self.eval(b)?);
                num::math(*op, *n, &a, &b)?
            }
            Xk::Cat(a, b) => {
                let (a, b) = (self.eval(a)?, self.eval(b)?);
                num::joined(&a, &b)?
            }
            Xk::Neg(n, a) => num::negated(*n, &self.eval(a)?)?,
            Xk::Plus(a) => num::plus(&self.eval(a)?)?,
            Xk::Flip(_, a) => num::flipped(&self.eval(a)?)?,
            Xk::Not(a) => V::Bool(!self.truth(a)?),
            Xk::Cmp(rel, n, a, b) => {
                let (a, b) = (self.eval(a)?, self.eval(b)?);
                V::Bool(match n {
                    Some(n) => num::related(*rel, *n, &a, &b)?,
                    None => same(&a, &b)? == (*rel == Rel::Eq),
                })
            }
            Xk::Same(not, a, b) => {
                let (a, b) = (self.eval(a)?, self.eval(b)?);
                V::Bool(call::identical(&a, &b)? != *not)
            }
            Xk::And(a, b) => V::Bool(self.truth(a)? && self.truth(b)?),
            Xk::Or(a, b) => V::Bool(self.truth(a)? || self.truth(b)?),
            Xk::Tern(c, a, b) => match self.truth(c)? {
                true => self.eval(a)?,
                false => self.eval(b)?,
            },
            Xk::Elvis(a, b) => match self.eval(a)? {
                V::Null => self.eval(b)?,
                v => v,
            },
            Xk::Safe(of, inner) => match self.eval(of)? {
                V::Null => V::Null,
                v => {
                    let before = std::mem::replace(&mut self.it, v);
                    let out = self.eval(inner);
                    self.it = before;
                    out?
                }
            },
            Xk::List(l) => {
                copied(l.len())?;
                V::list(self.all(l)?)
            }
            Xk::Map(l) => {
                let entries = l.len() * 5;
                copied(entries)?;
                let mut m = Table::hashed();
                for (k, v) in l {
                    let key = self.eval(k)?.key()?;
                    m.insert(key, self.eval(v)?);
                }
                m.holds_counted(entries * std::mem::size_of::<V>() + 64);
                V::map(m)
            }
            Xk::Array(ty, sizes) => {
                let sizes = self.all(sizes)?;
                call::array(*ty, &sizes)?
            }
            Xk::ArrayOf(ty, l) => {
                copied(l.len())?;
                V::arr(self.all(l)?, *ty)
            }
            Xk::New(m, args) => {
                let at = x.at;
                self.with(args, |run, a| lib::made(run, m, a, at))?
            }
            Xk::Static(m, args) => self.with(args, |run, a| lib::fixed(run, m, a))?,
            Xk::Const(m) => lib::constant(m)?,
            Xk::Call(of, m, args) => {
                let v = self.eval(of)?;
                let var = matches!(of.k, Xk::Local(..));
                self.with(args, |run, a| match &v {
                    V::Null if m.name == "matcher" => Err(call::no_pattern()),
                    V::Null => Err(call::null_call(m, &run.held(of))),
                    v => lib::method(run, v, m, a, var),
                })?
            }
            Xk::CallDef(of, name, args, types, site) => {
                let v = self.eval(of)?;
                let var = matches!(of.k, Xk::Local(..));
                self.with(args, |run, a| call::by_name(run, &v, name, a, types, site, var))?
            }
            Xk::Get(of, name, site) => {
                if let Some(v) = self.first_value(of, name) {
                    return Ok(v);
                }
                let v = self.eval(of)?;
                call::get(self, &v, name, Some(site))?
            }
            Xk::At(of, i, ty) => {
                let (v, k) = (self.eval(of)?, self.eval(i)?);
                self.index(&v, &k, *ty, i.at)?;
                call::at(self, &v, &k)?
            }
            Xk::ArrayAt(of, i, _) | Xk::ListAt(of, i) | Xk::MapAt(of, i) => {
                let (v, k) = (self.eval(of)?, self.eval(i)?);
                if matches!(v, V::Null) {
                    let why = self.held(of);
                    return Err(match x.k {
                        Xk::MapAt(..) => thrown(
                            "null_pointer_exception",
                            format!("Cannot invoke \"java.util.Map.get(Object)\"{why}"),
                        ),
                        Xk::ListAt(..) => thrown(
                            "null_pointer_exception",
                            format!("Cannot invoke \"java.util.List.get(int)\"{why}"),
                        ),
                        Xk::ArrayAt(_, _, t) => thrown(
                            "null_pointer_exception",
                            format!("Cannot load from {} array{why}", call::array_kind(t)),
                        ),
                        _ => thrown("null_pointer_exception", NO_REASON),
                    });
                }
                call::at(self, &v, &k)?
            }
            Xk::Length(of) => match self.eval(of)? {
                V::Arr(l, _) => V::I32(l.borrow().len() as i32),
                _ => {
                    let why = self.held(of);
                    return Err(thrown(
                        "null_pointer_exception",
                        format!("Cannot read the array length{why}"),
                    ));
                }
            },
            Xk::Set(place, change, v) => self.set(place, change.as_ref(), v)?,
            Xk::Lambda(c, taken, class) => {
                made(64 + taken.len() * std::mem::size_of::<V>());
                let taken = taken
                    .iter()
                    .map(|(there, here)| (*here, self.vars[self.base + *there as usize].clone()))
                    .collect();
                V::fun(Fun::Closure {
                    code: c.clone(),
                    funcs: self.funcs.clone(),
                    taken,
                    class: *class,
                })
            }
            Xk::Ref(of, name, class) => V::fun(Fun::Method(*of, name.clone(), *class)),
            Xk::RefOf(of, name, class) => {
                let v = self.eval(of)?;
                if matches!(v, V::Null) {
                    return Err(thrown("null_pointer_exception", NO_REASON));
                }
                V::fun(Fun::Bound(v, name.clone(), *class))
            }
            Xk::RefOwn(i, name, class) => V::fun(Fun::Own(self.funcs.clone(), *i, name.clone(), *class)),
            Xk::Is(ty, a) => {
                let v = self.eval(a)?;
                V::Bool(match ty {
                    None => true,
                    _ if matches!(v, V::Null) => false,
                    Some(ty) => call::is(&v, *ty) || self.kept && call::was(&v, *ty),
                })
            }
            Xk::Pattern(re) => V::obj(Obj::Pattern(re.clone())),
            Xk::Find(whole, a, p) => {
                let (a, p) = (self.eval(a)?, self.eval(p)?);
                match (&a, &p) {
                    (V::Str(s), V::Obj(p)) => match &*p.borrow() {
                        Obj::Pattern(re) => {
                            let mut m = regex::Matcher::new(re.clone(), s)?;
                            V::Bool(if *whole { m.at_start(true)? } else { m.find()? })
                        }
                        _ => return Err(call::class_cast(&V::Obj(p.clone()), "java.util.regex.Pattern")),
                    },
                    (_, V::Null) => return Err(call::no_pattern()),
                    _ => return Err(call::no_text()),
                }
            }
            Xk::Own(i, args) => {
                let args = self.all(args)?;
                let funcs = self.funcs.clone();
                self.own(&funcs, *i, args)?
            }
            Xk::Host(name, args) => self.with(args, |run, a| host::call(run, name, a))?,
        })
    }

    /// Calls a function of the script.
    pub fn own(&mut self, funcs: &Rc<Vec<Func>>, i: u32, args: Vec<V>) -> EsResult<V> {
        let f = &funcs[i as usize];
        let n = args.len();
        self.within(
            funcs,
            f.slots,
            |vars, base| {
                args.into_iter().enumerate().for_each(|(i, v)| vars[base + i] = v);
                debug_assert_eq!(n, f.params.len());
            },
            &f.body,
        )
    }

    /// Runs a body with variables of its own.
    fn within(
        &mut self,
        funcs: &Rc<Vec<Func>>,
        slots: u32,
        fill: impl FnOnce(&mut [V], usize),
        body: &[St],
    ) -> EsResult<V> {
        self.stack()?;
        self.tick()?;
        let (base, top) = (self.base, self.vars.len());
        // (few are part of the step; those of functions within each other are there together)
        let many = Some(slots as usize).filter(|n| *n > 64);
        if let Some(n) = many {
            copied(n)?;
        }
        self.vars.resize(top + slots as usize, V::Null);
        fill(&mut self.vars, top);
        self.base = top;
        let before = match Rc::ptr_eq(&self.funcs, funcs) {
            true => None,
            false => Some(std::mem::replace(&mut self.funcs, funcs.clone())),
        };
        let it = std::mem::take(&mut self.it);
        let out = self.block(body);
        self.it = it;
        if let Some(f) = before {
            self.funcs = f;
        }
        self.base = base;
        self.vars.truncate(top);
        if let Some(n) = many {
            dropped(n);
        }
        Ok(match out? {
            Flow::Return(v) => v,
            _ => V::Null,
        })
    }

    /// Calls a function that is a value.
    pub fn call(&mut self, f: &V, args: Args) -> EsResult<V> {
        // (one may be made of others, each a call in a call)
        self.stack()?;
        let V::Fn(of) = f else {
            return Err(match f {
                V::Null => thrown("null_pointer_exception", NO_REASON),
                v => call::class_cast(v, "java.util.function.Function"),
            });
        };
        let of = of.borrow();
        match &*of {
            Fun::Closure { code, funcs, taken, .. } => {
                if code.params.len() != args.len() {
                    return Err(thrown(
                        "illegal_argument_exception",
                        format!(
                            "Incorrect number of parameters: a function of [{}] is given [{}]",
                            code.params.len(),
                            args.len()
                        ),
                    ));
                }
                let mut given: Vec<V> = Vec::new();
                for (v, ty) in args.iter().zip(&code.params) {
                    given.push(match ty.is_def() {
                        true => v.clone(),
                        false => call::fitted(v.clone(), *ty)?,
                    });
                }
                self.within(
                    funcs,
                    code.slots,
                    |vars, base| {
                        given.into_iter().enumerate().for_each(|(i, v)| vars[base + i] = v);
                        taken
                            .iter()
                            .for_each(|(slot, v)| vars[base + *slot as usize] = v.clone());
                    },
                    &code.body,
                )
            }
            Fun::Own(funcs, i, name, _) => {
                let f = &funcs[*i as usize];
                if f.params.len() != args.len() {
                    return Err(call::no_method(&V::Null, name, args.len()));
                }
                let mut given = Vec::with_capacity(args.len());
                for (v, ty) in args.iter().zip(&f.params) {
                    given.push(call::fitted(v.clone(), *ty)?);
                }
                self.own(funcs, *i, given)
            }
            f => {
                self.tick()?;
                call::java(self, f, args)
            }
        }
    }

    pub fn test(&mut self, f: &V, args: Args) -> EsResult<bool> {
        match self.call(f, args)? {
            V::Bool(b) => Ok(b),
            v if self.kept => self.truth_of(&v),
            v => call::fitted(v, table().of_prim(Prim::Bool)).map(|v| matches!(v, V::Bool(true))),
        }
    }

    pub fn int_of(&mut self, f: &V, args: Args) -> EsResult<i32> {
        match call::fitted(self.call(f, args)?, table().of_prim(Prim::Int))? {
            V::I32(i) => Ok(i),
            _ => Ok(0),
        }
    }

    fn changed(&mut self, c: &Change, old: &V, v: &X) -> EsResult<V> {
        let left = match c.before {
            Some(conv) => call::convert(conv, old.clone(), &V::Null, self.kept)?,
            None => old.clone(),
        };
        let right = self.eval(v)?;
        let new = match c.n {
            Some(n) => num::math(c.op, n, &left, &right),
            None => num::joined(&left, &right),
        };
        let new = match new {
            Ok(new) => new,
            Err(e) => return self.failed(v.at, e),
        };
        match c.after {
            Some(conv) => call::convert(conv, new, old, self.kept),
            None => Ok(new),
        }
    }

    /// `place = v`, `place op= v`.
    fn set(&mut self, place: &Place, change: Option<&Change>, v: &X) -> EsResult<V> {
        // what holds it, and where in it
        let (of, key, var) = match place {
            Place::Local(slot) => {
                let at = self.base + *slot as usize;
                // (`old` is let go before it is asked whether anything else has it)
                let (new, out) = match change {
                    None => {
                        let new = self.eval(v)?;
                        (new.clone(), new)
                    }
                    Some(c) => {
                        let old = self.vars[at].clone();
                        let new = self.changed(c, &old, v)?;
                        (new.clone(), if c.old { old } else { new })
                    }
                };
                replaced(std::mem::replace(&mut self.vars[at], new));
                return Ok(out);
            }
            Place::Def(of, name) => (self.eval(of)?, V::Str(name.clone()), matches!(of.k, Xk::Local(..))),
            Place::DefAt(of, i, _) | Place::Array(of, i, _) | Place::List(of, i) | Place::Map(of, i) => {
                (self.eval(of)?, self.eval(i)?, matches!(of.k, Xk::Local(..)))
            }
            Place::Bean(it, get, set) => {
                let of = self.eval(it)?;
                let none = matches!(of, V::Null);
                let old = match (change, get) {
                    (Some(_), Some(get)) if none => return Err(call::null_call(get, &self.held(it))),
                    (Some(_), Some(get)) => lib::method(self, &of, get, &[], false)?,
                    _ => V::Null,
                };
                let new = match change {
                    Some(c) => self.changed(c, &old, v)?,
                    None => self.eval(v)?,
                };
                if none {
                    return Err(call::null_call(set, &self.held(it)));
                }
                lib::method(self, &of, set, std::slice::from_ref(&new), false)?;
                return Ok(match change {
                    Some(c) if c.old => old,
                    _ => new,
                });
            }
        };
        let named = matches!(place, Place::Def(..));
        if let Place::DefAt(_, i, ty) = place {
            self.index(&of, &key, *ty, i.at)?;
        }
        // (the value is there before it is put, but what is changed is read first)
        let nowhere = |run: &Self| {
            let (x, what) = match (place, change.is_some()) {
                (Place::Map(x, _), true) => (x, "Cannot invoke \"java.util.Map.get(Object)\"".into()),
                (Place::Map(x, _), false) => (x, "Cannot invoke \"java.util.Map.put(Object, Object)\"".into()),
                (Place::List(x, _), true) => (x, "Cannot invoke \"java.util.List.get(int)\"".into()),
                (Place::List(x, _), false) => (x, "Cannot invoke \"java.util.List.set(int, Object)\"".into()),
                (Place::Array(x, _, t), true) => (x, format!("Cannot load from {} array", call::array_kind(*t))),
                (Place::Array(x, _, t), false) => (x, format!("Cannot store to {} array", call::array_kind(*t))),
                _ => return Ok(()),
            };
            Err(thrown("null_pointer_exception", format!("{what}{}", run.held(x))))
        };
        let none = matches!(of, V::Null);
        if none && change.is_some() {
            nowhere(self)?;
        }
        let old = match change {
            None => V::Null,
            Some(_) if named => call::get(self, &of, &key_name(&key), None)?,
            Some(_) => call::at(self, &of, &key)?,
        };
        let new = match change {
            Some(c) => self.changed(c, &old, v)?,
            None => self.eval(v)?,
        };
        if none {
            nowhere(self)?;
        }
        call::put(self, &of, &key, new.clone(), named, var)?;
        Ok(match change {
            Some(c) if c.old => old,
            Some(_) => {
                replaced(old);
                new
            }
            None => new,
        })
    }
}

fn key_name(k: &V) -> Rc<str> {
    match k {
        V::Str(s) => s.clone(),
        _ => Rc::from(""),
    }
}

/// The value of an operation on literals.
pub fn constant(x: &X) -> EsResult<V> {
    let lit = |x: &X| match &x.bare().k {
        Xk::Lit(v) => v.clone(),
        _ => V::Null,
    };
    let truth = |x: &X| matches!(x.k, Xk::Lit(V::Bool(true)));
    Ok(match &x.k {
        Xk::Conv(c, a) => call::convert(*c, lit(a), &V::Null, false)?,
        Xk::Neg(n, a) => num::negated(*n, &lit(a))?,
        Xk::Flip(_, a) => num::flipped(&lit(a))?,
        Xk::Not(a) => V::Bool(!truth(a)),
        Xk::Math(op, n, a, b) => num::math(*op, *n, &lit(a), &lit(b))?,
        Xk::Cat(a, b) => num::joined(&lit(a), &lit(b))?,
        Xk::Cmp(rel, Some(n), a, b) => V::Bool(num::related(*rel, *n, &lit(a), &lit(b))?),
        Xk::Cmp(rel, None, a, b) => V::Bool(same(&lit(a), &lit(b))? == (*rel == Rel::Eq)),
        Xk::And(a, b) => V::Bool(truth(a) && truth(b)),
        Xk::Or(a, b) => V::Bool(truth(a) || truth(b)),
        _ => V::Null,
    })
}

/// Whether `of::name` is a function of `n` arguments.
pub fn refers(of: Ty, name: &str, n: usize, mask: u64) -> bool {
    let t = table();
    match name {
        "new" if of.1 > 0 => n == 1,
        "new" => t.maker(of, n, mask).is_some(),
        _ => t.fixed(of, name, n, mask).is_some() || n > 0 && t.method(of, name, n - 1, mask).is_some(),
    }
}

/// The most values of a runtime field in one document (`AbstractFieldScript.MAX_VALUES` of Elasticsearch).
pub const MAX_EMITTED: usize = 100;

impl Program {
    /// Runs the script with the given variables (`ctx`, `params`, ...) and returns what it returned. The
    /// variables are shared with the caller: changes the script makes to `ctx` are seen in the map passed in.
    pub fn run(&self, vars: Vec<(&str, V)>) -> EsResult<V> {
        // (an error where a value is made: see `V::str`)
        crate::api::guarded_reading(|| self.run_with(vars, true))
    }

    /// [`Program::run`], where the result is only told of: it may be what is no JSON.
    #[cfg(test)]
    pub fn run_any(&self, vars: Vec<(&str, V)>) -> EsResult<V> {
        crate::api::guarded_reading(|| self.run_with(vars, false))
    }

    /// The text of what it gives, which is made by the run: an error of that is one of the script.
    pub fn run_text(&self, vars: Vec<(&str, V)>) -> EsResult<String> {
        crate::api::guarded_reading(|| {
            let text = match self.run_with(vars, false)? {
                V::Null => return Ok("null".to_string()),
                v => v.text(),
            };
            text.map_err(|e| self.explained(e, UNKNOWN))
        })
    }

    /// [`Program::run`] for one document of many. What the
    /// runs change together grows with them, so the caller looks at it once for all (see [`V::checked_json`]).
    pub fn run_on(&self, vars: Vec<(&str, V)>) -> EsResult<()> {
        crate::api::guarded_reading(|| self.run_with(vars, false)).map(drop)
    }

    pub fn body(&self) -> &[St] {
        &self.body
    }

    pub fn doc_reads(&self) -> DocReads {
        self.reads.clone()
    }

    pub fn context(&self) -> &'static Context {
        self.context
    }

    pub fn source(&self) -> &str {
        &self.src
    }

    /// The place of the variable `name`, if the program names it (or something in it needs it).
    pub fn name(&self, name: &str) -> Option<Name> {
        self.given.iter().find(|n| *n.0 == *name).map(|n| n.1)
    }

    fn begin(&self, vars: Vec<V>, doc: V) -> Run<'_> {
        Run {
            p: self,
            funcs: self.funcs.clone(),
            vars,
            base: 0,
            steps: 0,
            worked: 0,
            pace: 0,
            long: Vec::new(),
            seen: crate::util::ticks(),
            limits: limits(),
            floor: super::stack_floor(),
            fail: NOWHERE,
            it: V::Null,
            mask: self.mask,
            kept: self.kept,
            doc,
            emitted: None,
            keeps: None,
            _counted: Counted::new(),
        }
    }

    /// Runs the program for one row of many, with the variables `given`. What it makes is not looked at, and the caller
    /// guards the whole ([`crate::api::guarded_reading`]). `room` is kept from row to row.
    /// `doc`: the document of the row; `emitted`: where `emit` puts the values.
    pub fn step(
        &self,
        given: &[(Name, V)],
        doc: &V,
        room: &mut Vec<V>,
        emitted: Option<Shared<Vec<V>>>,
    ) -> EsResult<V> {
        let mut vars = std::mem::take(room);
        vars.clear();
        vars.resize(self.slots as usize, V::Null);
        for (at, v) in given {
            vars[*at as usize] = v.clone();
        }
        let mut run = self.begin(vars, doc.clone());
        run.emitted = emitted;
        let out = self.body_of(&mut run);
        crate::util::paced(run.pace);
        done(run.steps + (run.worked + WORK.get()) / WORK_PER_STEP);
        *room = run.vars;
        out
    }

    fn run_with(&self, vars: Vec<(&str, V)>, look: bool) -> EsResult<V> {
        // (a script may put something else in the variable: what the caller holds is looked at all the same)
        let given: Vec<V> = vars
            .iter()
            .filter(|(_, v)| look && v.home().is_some())
            .map(|(_, v)| v.clone())
            .collect();
        let (mut doc, mut emitted) = (V::Null, None);
        let mut slots = vec![V::Null; self.slots as usize];
        for (name, v) in vars {
            match (name, &v) {
                ("doc" | "ctx", _) => doc = v.clone(),
                (EMITTED, V::List(l)) => emitted = Some(l.clone()),
                _ => {}
            }
            if let Some(at) = self.name(name) {
                slots[at as usize] = v;
            }
        }
        let mut run = self.begin(slots, doc);
        run.emitted = emitted;
        let last = self.body_of(&mut run);
        crate::util::paced(run.pace);
        done(run.steps + (run.worked + WORK.get()) / WORK_PER_STEP);
        let last = last?;
        if !look {
            return Ok(last);
        }
        // what the caller reads back must be serializable: no self-references, bounded depth and size
        let most = limits().left;
        for v in &given {
            v.check(most)?;
        }
        let there = last.home();
        if there.is_some() && !given.iter().any(|g| g.home() == there) {
            last.check(most)?;
        }
        Ok(last)
    }

    fn body_of(&self, run: &mut Run) -> EsResult<V> {
        match run.block(&self.body) {
            Ok(Flow::Return(v)) => Ok(v),
            Ok(_) => Ok(match self.context.ret {
                "boolean" => V::Bool(false),
                "double" => V::Num(0.0),
                _ => V::Null,
            }),
            Err(e) => Err(self.explained(e, run.fail)),
        }
    }

    /// An exception with where it came from, as Elasticsearch says it.
    fn explained(&self, mut e: EsError, at: u32) -> EsError {
        let error = ["painless_error", "painless_explain_error", OVERFLOW].contains(&e.typ.as_str());
        let thrown = class_of(&e.typ).is_some() || error;
        if !thrown {
            return e;
        }
        let place = (at < UNKNOWN).then(|| {
            let next = self.starts.partition_point(|s| *s <= at);
            Shown {
                at,
                start: if next > 0 { self.starts[next - 1] } else { 0 },
                end: match self.starts.get(next) {
                    Some(s) => *s,
                    None => self.src.encode_utf16().count() as u32,
                },
            }
        });
        let mut cause = serde_json::json!({
            "type": e.typ,
            "reason": if e.reason == NO_REASON { J::Null } else { J::String(std::mem::take(&mut e.reason)) },
        });
        let (mut frames, mut told) = (Vec::new(), Vec::new());
        for (k, v) in e.extra {
            match v {
                J::Array(l) if k == fault::FRAMES => frames = l,
                v if matches!(k.as_str(), "to_string" | "java_class" | "painless_class") => {
                    told.push((k.to_string(), v))
                }
                v => cause[k] = v,
            }
        }
        let mut frames: Vec<&str> = frames.iter().filter_map(|f| f.as_str()).collect();
        if at == UNKNOWN {
            frames.push("<<< unknown portion of script >>>");
        }
        let root = e.inner.take();
        let mut e = script_error("runtime error", &self.src, cause, &frames, place);
        e.inner = root;
        // (what [`lib::explained`] says of a value)
        e.extra.splice(0..0, told);
        e
    }
}

/// What a script keeps from one run to the next: see [`Program::step`].
pub type Room = Vec<V>;

thread_local! {
    /// (the programs a thread ran last, see [`super::parsed`])
    pub static KNOWN: RefCell<std::collections::VecDeque<Rc<Program>>> = const { RefCell::new(std::collections::VecDeque::new()) };
}

impl Program {
    pub fn is(&self, src: &str, context: &'static Context, kept: bool) -> bool {
        *self.src == *src && std::ptr::eq(self.context, context) && self.kept == kept
    }

    pub fn len(&self) -> usize {
        self.src.len()
    }

    /// (the script it runs, for what is told of it)
    pub fn of<'r>(run: &Run<'r>) -> &'r Program {
        run.p
    }
}
