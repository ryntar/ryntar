//! Finds the types in a script, as Elasticsearch does: what cannot be is refused before anything runs, and what is known
//! needs no look when it does.
use std::rc::Rc;

use super::ast::*;
use super::context::{Context, HostFn};
use super::fault::Fault;
use super::ir::*;
use super::regex::Regex;
use super::types::{known, table, Known, Member, Prim, Table, Ty};
use super::V;

type R<X> = Result<X, Box<Fault>>;

struct Var {
    name: Rc<str>,
    slot: Slot,
    named: Named,
    /// how many numbers it takes
    wide: u16,
    ty: Ty,
    fixed: bool,
    /// the script reads or writes it
    used: bool,
}

/// The variables of a function or lambda that is being read.
struct Frame {
    vars: Vec<Var>,
    slots: u32,
    /// the first number of a variable of it for Java, see [`Named`]
    first: u16,
    /// for a lambda: the variables around it that it reads, there and here
    taken: Option<Vec<(Slot, Slot)>>,
    ret: Ret,
}

impl Frame {
    /// The number of the next variable.
    fn next(&self) -> u16 {
        let last = self.vars.iter().rev().find(|v| !v.fixed && v.wide > 0);
        last.map_or(self.first, |v| v.named.n + v.wide)
    }

    /// Those there are are the arguments. (Java numbers them from one, whatever they take; the counter comes after.)
    fn given(&mut self) {
        self.first = self.next() + 1;
        for (i, v) in self.vars.iter_mut().enumerate() {
            v.named = Named {
                n: i as u16 + 1,
                param: true,
                taken: false,
            };
            v.wide = 0;
        }
    }
}

#[derive(Clone, Copy)]
struct Ret {
    ty: Ty,
    /// as it is said when nothing is returned where something should be
    named: Ty,
}

/// What is known of a statement: whether everything after it is out of reach, and what it does to a loop around it.
#[derive(Clone, Copy, Default)]
struct Ends {
    /// nothing goes on after it
    all: bool,
    /// it leaves the function
    whole: bool,
    /// it leaves this turn of the loop
    turn: bool,
    breaks: bool,
    continues: bool,
    /// something in it leaves the function
    some: bool,
}

/// Where a statement is.
#[derive(Clone, Copy, Default)]
struct At {
    /// the last one: its value is returned
    last: bool,
    in_loop: bool,
    /// the last one of a loop
    last_of_loop: bool,
}

/// What a value should be.
#[derive(Clone, Copy, Default)]
struct Want {
    ty: Option<Ty>,
    explicit: bool,
    /// in places where Java boxes by itself: arguments and what is returned
    boxing: bool,
}

enum Got {
    Value(X, Ty),
    Type(Ty),
    /// the beginning of the name of a class
    Part(String),
}

pub struct Checked {
    pub body: Vec<St>,
    pub functions: Vec<Func>,
    pub slots: u32,
    /// the names of the context the script uses, with their places
    pub given: Vec<(Rc<str>, Slot)>,
    pub starts: Vec<u32>,
}

struct Checker<'a> {
    t: &'static Table,
    k: &'static Known,
    ctx: &'a Context,
    mask: u64,
    /// see [`super::compile_free`]
    free: bool,
    frames: Vec<Frame>,
    functions: Vec<(Rc<str>, Vec<Ty>, Ty)>,
    /// where statements begin
    starts: Vec<u32>,
    lambdas: u32,
    /// those the script has written
    texts: rdb_common::btree::BTreeSet<Rc<str>>,
}

pub fn check(script: &Script, ctx: &Context, free: bool) -> R<Checked> {
    let t = table();
    let mut c = Checker {
        t,
        k: known(),
        ctx,
        mask: ctx.mask(),
        free,
        frames: Vec::new(),
        functions: Vec::new(),
        starts: Vec::new(),
        lambdas: 0,
        texts: Default::default(),
    };
    for f in &script.functions {
        c.declared(f)?;
    }
    let mut functions = Vec::new();
    for (i, f) in script.functions.iter().enumerate() {
        functions.push(c.function(f, i)?);
    }
    if script.body.body.is_empty() {
        return Err(Fault::illegal(
            format!(
                "invalid function definition: found no statements for function [execute] with [{}] parameters",
                (ctx.name == "score") as u8
            ),
            0,
        ));
    }
    let ret = c.t.named(ctx.ret, u64::MAX).unwrap_or(Ty::DEF);
    c.frames.push(Frame {
        vars: Vec::new(),
        slots: 0,
        // (after the script itself and the counter of its loops)
        first: 2,
        taken: None,
        ret: Ret {
            ty: ret,
            named: if ret == c.k.object { Ty::DEF } else { ret },
        },
    });
    for (name, ty) in ctx.vars {
        let ty = if free {
            Ty::DEF
        } else {
            c.t.named(ty, u64::MAX).unwrap_or(Ty::DEF)
        };
        c.declare(&Rc::from(*name), ty, 0)?;
    }
    // (they are fetched into variables where the script uses them: how many is seen at the end)
    let theirs = c.frame().vars.len();
    c.frame().vars.iter_mut().for_each(|v| v.wide = 0);
    let (mut body, _) = c.block(
        &script.body,
        At {
            last: true,
            ..At::default()
        },
    )?;
    let frame = c.frames.pop().unwrap_or_else(|| Frame {
        vars: Vec::new(),
        slots: 0,
        first: 0,
        taken: None,
        ret: Ret { ty: ret, named: ret },
    });
    let given = frame.vars.into_iter().take(theirs).filter(|v| v.used);
    let given: Vec<_> = given.map(|v| (v.name, v.slot)).collect();
    super::place::settle(&mut body, given.len() as u16);
    c.starts.sort_unstable();
    c.starts.dedup();
    Ok(Checked {
        body,
        functions,
        slots: frame.slots,
        given,
        starts: c.starts,
    })
}

fn boxed(x: X) -> Box<X> {
    Box::new(x)
}

fn x(at: u32, k: Xk) -> X {
    X { at, k }
}

impl Checker<'_> {
    // -----------------------------------------------------------------------------------------------------
    // variables

    fn frame(&mut self) -> &mut Frame {
        // (there is one from the first function on)
        let last = self.frames.len() - 1;
        &mut self.frames[last]
    }

    fn declare(&mut self, name: &Rc<str>, ty: Ty, at: u32) -> R<Slot> {
        // (those around a lambda are there too)
        let mut there = false;
        for f in self.frames.iter().rev() {
            crate::util::paced(1 + f.vars.len());
            there |= f.vars.iter().any(|v| v.name == *name);
            if f.taken.is_none() {
                break;
            }
        }
        if there && !self.free {
            return Err(Fault::illegal(format!("variable [{name}] is already defined"), at));
        }
        let f = self.frame();
        let slot = f.slots;
        f.slots += 1;
        let named = Named {
            n: f.next(),
            ..Named::default()
        };
        f.vars.push(Var {
            name: name.clone(),
            slot,
            named,
            wide: matches!(ty.prim(), Some(Prim::Long | Prim::Double)) as u16 + 1,
            ty,
            fixed: false,
            used: false,
        });
        Ok(slot)
    }

    fn lookup(&mut self, name: &str) -> Option<(Slot, Ty, bool, Named)> {
        self.lookup_in(self.frames.len() - 1, name)
    }

    fn lookup_in(&mut self, i: usize, name: &str) -> Option<(Slot, Ty, bool, Named)> {
        crate::util::paced(1 + self.frames[i].vars.len());
        if let Some(v) = self.frames[i].vars.iter_mut().rev().find(|v| *v.name == *name) {
            v.used = true;
            return Some((v.slot, v.ty, v.fixed, v.named));
        }
        self.frames[i].taken.as_ref()?;
        let (outer, ty, ..) = self.lookup_in(i - 1, name)?;
        let f = &mut self.frames[i];
        let slot = f.slots;
        f.slots += 1;
        if let Some(t) = &mut f.taken {
            t.push((outer, slot));
        }
        let named = Named {
            n: f.taken.as_ref().map_or(0, Vec::len) as u16,
            param: true,
            taken: true,
        };
        // (before those of the blocks inside, which are taken off by their number)
        f.vars.insert(
            0,
            Var {
                name: name.into(),
                slot,
                named,
                wide: 0,
                ty,
                fixed: true,
                used: true,
            },
        );
        Some((slot, ty, true, named))
    }

    /// Forgets what was declared since there were `n` variables of its own.
    fn leave(&mut self, n: usize) {
        let f = self.frame();
        let taken = f
            .taken
            .as_ref()
            .map_or(0, |_| f.vars.iter().filter(|v| v.fixed).count());
        f.vars.truncate(n + taken);
    }

    fn own_vars(&mut self) -> usize {
        crate::util::paced(1 + self.frame().vars.len());
        self.frame().vars.iter().filter(|v| !v.fixed).count()
    }

    fn named_type(&self, name: &str) -> Option<Ty> {
        self.t.named(name, self.mask)
    }

    // -----------------------------------------------------------------------------------------------------
    // functions

    fn declared(&mut self, f: &Function) -> R<()> {
        let n = f.params.len();
        let bad = |what: String| Fault::illegal(format!("invalid function definition: {what}"), f.at);
        let ret = self.named_type(&f.ret).ok_or_else(|| {
            bad(format!(
                "return type [{}] not found for function [{}/{n}]",
                f.ret, f.name
            ))
        })?;
        crate::util::paced(1 + self.functions.len());
        let mut params = Vec::new();
        for (ty, _) in &f.params {
            let ty = self.named_type(ty);
            params.push(ty.ok_or_else(|| {
                let l: Vec<&str> = f.params.iter().map(|p| &*p.0).collect();
                bad(format!(
                    "parameter type [{}] not found for function [{}/{n}]",
                    l.join(", "),
                    f.name
                ))
            })?);
        }
        if self
            .functions
            .iter()
            .any(|(name, p, _)| *name == f.name && p.len() == n)
        {
            return Err(bad(format!("found duplicate function [{}/{n}].", f.name)));
        }
        self.functions.push((f.name.clone(), params, ret));
        Ok(())
    }

    fn function(&mut self, f: &Function, i: usize) -> R<Func> {
        let (_, params, ret) = self.functions[i].clone();
        let bad = |what: &str| {
            Fault::illegal(
                format!(
                    "invalid function definition: {what} function [{}] with [{}] parameters",
                    f.name,
                    params.len()
                ),
                f.at,
            )
        };
        self.starts.push(f.at);
        self.frames.push(Frame {
            vars: Vec::new(),
            slots: 0,
            // (after the script itself)
            first: 1,
            taken: None,
            ret: Ret { ty: ret, named: ret },
        });
        for ((_, name), ty) in f.params.iter().zip(&params) {
            self.declare(name, *ty, f.at)?;
        }
        self.frame().given();
        if f.body.body.is_empty() {
            return Err(bad("found no statements for"));
        }
        let void = ret.prim() == Some(Prim::Void);
        let body = self.block(
            &f.body,
            At {
                last: !void,
                ..At::default()
            },
        );
        // (what is wrong with the body itself is wrong with the function)
        let (mut body, ends) = body.map_err(|mut e| {
            if e.at == Some(f.body.at) && e.reason.starts_with("invalid block") {
                e.at = Some(f.at);
            }
            e
        })?;
        if !void && !ends.whole && !self.free {
            return Err(bad("not all paths provide a return value for"));
        }
        let slots = self.frames.pop().map_or(0, |f| f.slots);
        super::place::settle(&mut body, 0);
        Ok(Func {
            name: f.name.clone(),
            params,
            ret,
            slots,
            body,
        })
    }

    // -----------------------------------------------------------------------------------------------------
    // statements

    fn block(&mut self, b: &Block, at: At) -> R<(Vec<St>, Ends)> {
        let mine = self.own_vars();
        let mut out = Vec::with_capacity(b.body.len());
        let mut ends = Ends::default();
        for (i, s) in b.body.iter().enumerate() {
            if ends.all && !self.free {
                return Err(Fault::illegal("invalid block: unreachable statement", b.at));
            }
            let last = i + 1 == b.body.len();
            let at = At {
                last: at.last && last,
                in_loop: at.in_loop,
                last_of_loop: at.last_of_loop && last,
            };
            let e = self.statement(s, at, &mut out)?;
            ends = Ends {
                all: e.all,
                whole: e.whole,
                turn: e.turn,
                breaks: ends.breaks | e.breaks,
                continues: ends.continues | e.continues,
                some: ends.some | e.some,
            };
        }
        self.leave(mine);
        Ok((out, ends))
    }

    fn condition(&mut self, e: &E) -> R<X> {
        let bool = self.t.of_prim(Prim::Bool);
        self.as_type(e, bool, Want::default())
    }

    /// The value of a condition that is written there. (One that was worked out counts for no more than any other.)
    fn settled(c: &E) -> Option<bool> {
        match c.k {
            Ek::Bool(b) => Some(b),
            _ => None,
        }
    }

    fn statement(&mut self, s: &S, at: At, out: &mut Vec<St>) -> R<Ends> {
        let bad = |what: &str| Fault::illegal(what.to_string(), s.at);
        let strict = !self.free;
        if !matches!(s.k, Sk::Decl(..)) {
            self.starts.push(s.at);
        }
        let inside = At {
            last: false,
            in_loop: true,
            last_of_loop: true,
        };
        let mut push = |k: Stk| out.push(St { at: s.at, k });
        Ok(match &s.k {
            Sk::Block(b) => {
                let (b, ends) = self.block(b, at)?;
                push(Stk::Block(b));
                ends
            }
            Sk::If(c, a, b) => {
                let known = Self::settled(c).is_some();
                let c = self.condition(c)?;
                if strict && (known || a.body.is_empty()) {
                    return Err(bad("extraneous if block"));
                }
                let (a, x) = self.block(a, at)?;
                let (b, y) = match b {
                    Some(b) if strict && b.body.is_empty() => return Err(bad("extraneous else block")),
                    Some(b) => self.block(b, at)?,
                    None => (Vec::new(), Ends::default()),
                };
                push(Stk::If(c, a, b));
                Ends {
                    all: x.all && y.all,
                    whole: x.whole && y.whole,
                    turn: x.turn && y.turn,
                    breaks: x.breaks | y.breaks,
                    continues: x.continues | y.continues,
                    some: x.some | y.some,
                }
            }
            Sk::While(c, b) => {
                let known = Self::settled(c);
                let c = self.condition(c)?;
                let (b, ends) = self.looped(s.at, "while", Some(known), b.as_ref(), inside)?;
                push(Stk::While(Some(c), b, None, false));
                ends
            }
            Sk::Do(b, c) => {
                if strict && b.body.is_empty() {
                    return Err(bad("extraneous do-while loop"));
                }
                let (b, x) = self.block(b, inside)?;
                if strict && x.turn && !x.continues {
                    return Err(bad("extraneous do-while loop"));
                }
                let known = Self::settled(c);
                let c = self.condition(c)?;
                let forever = known == Some(true);
                if strict && known == Some(false) {
                    return Err(bad("extraneous do-while loop"));
                }
                if strict && forever && !x.some && !x.breaks {
                    return Err(bad("no paths escape from do-while loop"));
                }
                push(Stk::While(Some(c), b, None, true));
                let gone = forever && !x.breaks;
                Ends {
                    all: gone,
                    whole: gone,
                    some: x.some,
                    ..Ends::default()
                }
            }
            Sk::For(init, c, step, b) => {
                let mine = self.own_vars();
                let mut first = Vec::new();
                match init.as_deref() {
                    Some(S { at, k: Sk::Expr(e) }) => {
                        let e = self.discarded(e)?;
                        first.push(St {
                            at: *at,
                            k: Stk::Expr(e),
                        });
                    }
                    Some(d) => {
                        self.statement(d, At::default(), &mut first)?;
                    }
                    None => {}
                }
                let known = c.as_ref().map(Self::settled);
                let c = c.as_ref().map(|c| self.condition(c)).transpose()?;
                let step = step.as_ref().map(|e| self.discarded(e)).transpose()?;
                let (b, ends) = self.looped(s.at, "for", known, b.as_ref(), inside)?;
                self.leave(mine);
                first.push(St {
                    at: s.at,
                    k: Stk::While(c, b, step, false),
                });
                push(Stk::Block(first));
                ends
            }
            Sk::Each(ty, name, items, b) => {
                let (items, of) = self.value(items, Want::default())?;
                let bad_loop = |what: String| Fault::illegal(format!("invalid foreach loop: {what}"), s.at);
                let ty = self
                    .named_type(ty)
                    .ok_or_else(|| bad_loop(format!("type [{ty}] not found")))?;
                let ty = if self.free { Ty::DEF } else { ty };
                let item = if of.1 > 0 {
                    of.item()
                } else if of.is_def() || self.k.iterable.takes(of) {
                    Ty::DEF
                } else {
                    return Err(bad_loop(format!("cannot iterate over type [{}].", of.name())));
                };
                let conv = self.conversion(item, ty, true, true, items.at)?;
                let mine = self.own_vars();
                let slot = self.declare(name, ty, s.at)?;
                // (what goes over the items is a variable too)
                if let Some(v) = self.frame().vars.last_mut() {
                    v.wide += 1;
                }
                if strict && b.body.is_empty() {
                    return Err(bad("extraneous foreach loop"));
                }
                let (b, x) = self.block(b, inside)?;
                if strict && x.turn && !x.continues {
                    return Err(bad("extraneous foreach loop"));
                }
                self.leave(mine);
                push(Stk::Each(slot, items, conv, b));
                Ends {
                    some: x.some,
                    ..Ends::default()
                }
            }
            Sk::Decl(ty, vars) => {
                let known = self.named_type(ty);
                for (at, name, init) in vars {
                    self.starts.push(*at);
                    let ty = known.ok_or_else(|| {
                        Fault::illegal(format!("invalid declaration: cannot resolve type [{ty}]"), *at)
                    })?;
                    let init = match init {
                        Some(e) if self.free => {
                            let (e, _) = self.value(e, Want::default())?;
                            match ty.prim() {
                                Some(Prim::Float | Prim::Double) => {
                                    x(e.at, Xk::Conv(Conv::Def(Prim::Double, true, true), boxed(e)))
                                }
                                _ => e,
                            }
                        }
                        Some(e) => self.as_type(e, ty, Want::default())?,
                        None => x(*at, Xk::Lit(unset(ty))),
                    };
                    let slot = self.declare(name, if self.free { Ty::DEF } else { ty }, *at)?;
                    out.push(St {
                        at: *at,
                        k: Stk::Let(slot, init),
                    });
                }
                Ends::default()
            }
            Sk::Return(e) => {
                let ret = self.frame().ret;
                let void = ret.ty.prim() == Some(Prim::Void);
                let e = match e {
                    Some(e) => Some(self.as_type(
                        e,
                        ret.ty,
                        Want {
                            boxing: true,
                            ..Want::default()
                        },
                    )?),
                    None if !void && strict => {
                        return Err(Fault::cast(
                            format!("cannot cast from [{}] to [void]", ret.named.name()),
                            s.at,
                        ))
                    }
                    None => None,
                };
                push(Stk::Return(e));
                Ends {
                    all: true,
                    whole: true,
                    turn: true,
                    some: true,
                    ..Ends::default()
                }
            }
            Sk::Break => {
                if !at.in_loop {
                    return Err(bad("invalid break statement: not inside loop"));
                }
                push(Stk::Break);
                Ends {
                    all: true,
                    turn: true,
                    breaks: true,
                    ..Ends::default()
                }
            }
            Sk::Continue => {
                if !at.in_loop {
                    return Err(bad("invalid continue statement: not inside loop"));
                }
                if at.last_of_loop && strict {
                    return Err(bad("extraneous continue statement"));
                }
                push(Stk::Continue);
                Ends {
                    all: true,
                    turn: true,
                    continues: true,
                    ..Ends::default()
                }
            }
            Sk::Throw(e) => {
                let e = self.as_type(e, self.k.exception, Want::default())?;
                push(Stk::Throw(e));
                Ends {
                    all: true,
                    whole: true,
                    turn: true,
                    some: true,
                    ..Ends::default()
                }
            }
            Sk::Try(b, traps) => {
                if strict && b.body.is_empty() {
                    return Err(bad("extraneous try statement"));
                }
                let (body, mut ends) = self.block(b, at)?;
                let mut caught = Vec::new();
                for c in traps {
                    self.starts.push(c.at);
                    let class = self.named_type(&c.class).ok_or_else(|| {
                        Fault::illegal(
                            format!("invalid catch declaration: cannot resolve type [{}]", c.class),
                            c.at,
                        )
                    })?;
                    if class.is_def() || !self.k.exception.takes(class) {
                        return Err(Fault::cast(
                            format!("cannot cast from [{}] to [java.lang.Exception]", class.name()),
                            c.at,
                        ));
                    }
                    let mine = self.own_vars();
                    let slot = self.declare(&c.name, if self.free { Ty::DEF } else { class }, c.at)?;
                    let (b, x) = self.block(&c.body, at)?;
                    self.leave(mine);
                    caught.push((class, slot, b));
                    ends = Ends {
                        all: ends.all && x.all,
                        whole: ends.whole && x.whole,
                        turn: ends.turn && x.turn,
                        breaks: ends.breaks | x.breaks,
                        continues: ends.continues | x.continues,
                        some: ends.some | x.some,
                    };
                }
                push(Stk::Try(body, caught));
                ends
            }
            Sk::Expr(e) => {
                let ret = self.frame().ret.ty;
                let returned = at.last && ret.prim() != Some(Prim::Void);
                if !returned {
                    let e = self.discarded(e)?;
                    push(Stk::Expr(e));
                    return Ok(Ends::default());
                }
                let (v, ty) = self.value(e, Want::default())?;
                if ty.prim() == Some(Prim::Void) {
                    push(Stk::Expr(v));
                    return Ok(Ends::default());
                }
                if let (Ek::Null, Some(_), true) = (&e.k, ret.prim(), strict) {
                    let why = format!("Cannot cast from [java.lang.Object] to [{}].", ret.name());
                    return Err(Fault::cast(why, e.at));
                }
                let v = self.cast(v, ty, ret, false, true)?;
                push(Stk::Return(Some(v)));
                Ends {
                    all: true,
                    whole: true,
                    turn: true,
                    some: true,
                    ..Ends::default()
                }
            }
        })
    }

    /// The body of a `while` or `for`, whose condition was read.
    fn looped(
        &mut self,
        at: u32,
        what: &str,
        known: Option<Option<bool>>,
        b: Option<&Block>,
        inside: At,
    ) -> R<(Vec<St>, Ends)> {
        let forever = known.is_none_or(|k| k == Some(true));
        let known = known.flatten();
        let extraneous = || Fault::illegal(format!("extraneous {what} loop"), at);
        if known == Some(false) && !self.free {
            return Err(extraneous());
        }
        let stuck = || Fault::illegal(format!("no paths escape from {what} loop"), at);
        let Some(b) = b else {
            return match known == Some(true) && !self.free {
                true => Err(stuck()),
                false => Ok((Vec::new(), Ends::default())),
            };
        };
        let (body, x) = self.block(b, inside)?;
        if x.turn && !x.continues && !self.free {
            return Err(extraneous());
        }
        if known == Some(true) && !x.some && !x.breaks && !self.free {
            return Err(stuck());
        }
        let gone = forever && !x.breaks && x.some;
        Ok((
            body,
            Ends {
                all: gone,
                whole: gone,
                some: x.some,
                ..Ends::default()
            },
        ))
    }

    /// An expression that stands for what it does.
    fn discarded(&mut self, e: &E) -> R<X> {
        let (v, _) = self.value(e, Want::default())?;
        if !self.free
            && !matches!(
                e.k,
                Ek::Assign(..) | Ek::Step(..) | Ek::Call(..) | Ek::Own(..) | Ek::New(..)
            )
        {
            return Err(Fault::illegal(format!("not a statement: {}", unused(e)), e.at));
        }
        Ok(v)
    }

    // -----------------------------------------------------------------------------------------------------
    // casts

    /// How a value of type `from` becomes one of `to`; an error if it cannot.
    fn conversion(&self, from: Ty, to: Ty, explicit: bool, boxing: bool, at: u32) -> R<Option<Conv>> {
        if from == to {
            return Ok(None);
        }
        let no = || Fault::cast(format!("Cannot cast from [{}] to [{}].", from.name(), to.name()), at);
        let k = self.k;
        let unboxed = |t: Ty| k.boxes.iter().position(|b| *b == t && t != Ty::OTHER).map(|i| PRIMS[i]);
        let (a, b) = (from.prim(), to.prim());
        if a == Some(Prim::Void) || b == Some(Prim::Void) {
            return match self.free {
                true => Ok(None),
                false if to == k.object => Err(Fault::cast("Cannot cast from [void] to [def].", at)),
                false => Err(no()),
            };
        }
        if from.is_def() {
            return Ok(match (b, unboxed(to)) {
                (Some(p), _) => Some(Conv::Def(p, explicit, false)),
                (_, Some(p)) => Some(Conv::Def(p, explicit, true)),
                _ if to == k.string => Some(Conv::Text(explicit)),
                _ if to == k.object => None,
                _ => Some(Conv::Class(to)),
            });
        }
        if to.is_def() {
            return Ok(None);
        }
        if self.free {
            return Ok(None);
        }
        // (whether a number widens to another, or a letter to a number)
        let widens = |a: Prim, b: Prim| a > Prim::Bool && b > Prim::Bool && a < b && b != Prim::Char;
        match (a, b) {
            (Some(a), Some(b)) => {
                let numbers = a > Prim::Bool && b > Prim::Bool;
                match widens(a, b) || explicit && numbers {
                    true => Ok(Some(Conv::To(b))),
                    false => Err(no()),
                }
            }
            (Some(Prim::Char), None) if to == k.string && explicit => Ok(Some(Conv::Word)),
            (Some(a), None) if boxing => match unboxed(to) {
                Some(b) if a == b => Ok(None),
                Some(b) if widens(a, b) => Ok(Some(Conv::To(b))),
                Some(_) => Err(no()),
                None if to == k.object || to == k.number && a > Prim::Bool => Ok(None),
                None => Err(no()),
            },
            (Some(_), None) => Err(no()),
            (None, Some(Prim::Char)) if from == k.string && explicit => Ok(Some(Conv::Letter)),
            (None, Some(b)) => match unboxed(from).filter(|_| boxing) {
                Some(a) if a == b || widens(a, b) => Ok(Some(Conv::To(b))),
                _ => Err(no()),
            },
            (None, None) => {
                if to.takes(from) {
                    return Ok(None);
                }
                if let (Some(a), Some(b), true) = (unboxed(from), unboxed(to), boxing) {
                    if widens(a, b) {
                        return Ok(Some(Conv::To(b)));
                    }
                }
                match explicit && from.takes(to) {
                    true => Ok(Some(Conv::Class(to))),
                    false => Err(no()),
                }
            }
        }
    }

    fn cast(&self, v: X, from: Ty, to: Ty, explicit: bool, boxing: bool) -> R<X> {
        if let (Xk::Lit(V::Null), Some(_), false) = (&v.k, to.prim(), self.free) {
            return Err(Fault::illegal(
                format!("Cannot cast null to a primitive type [{}].", to.name()),
                v.at,
            ));
        }
        let conv = self.conversion(from, to, explicit, boxing, v.at)?;
        Ok(match conv {
            None if from == to || self.free => v,
            None => x(v.at, Xk::Here(boxed(v))),
            Some(c) => self.folded(x(v.at, Xk::Conv(c, boxed(v))))?,
        })
    }

    /// A side of an operator. (Those whose types are seen later are left as they are.)
    fn side(&self, v: X, from: Ty, to: Ty) -> R<X> {
        match to.is_def() && from.prim() != Some(Prim::Void) {
            true => Ok(v),
            false => self.cast(v, from, to, false, false),
        }
    }

    /// The value of `e` as one of `to`.
    fn as_type(&mut self, e: &E, to: Ty, mut want: Want) -> R<X> {
        want.ty = Some(to);
        let (v, from) = self.value(e, want)?;
        self.cast(v, from, to, want.explicit, want.boxing)
    }

    /// An operation on known values is one itself.
    fn folded(&self, e: X) -> R<X> {
        let lit = |x: &X| {
            matches!(
                x.bare().k,
                Xk::Lit(V::I32(_) | V::Int(_) | V::F32(_) | V::Num(_) | V::Bool(_) | V::Str(_))
            )
        };
        let all = match &e.k {
            Xk::Conv(Conv::To(_), a) => lit(a),
            Xk::Conv(Conv::Letter, a) if lit(a) => {
                return match super::run::constant(&e) {
                    Ok(v) => Ok(x(e.at, Xk::Lit(v))),
                    Err(_) => Err(Fault::cast(
                        "cannot cast java.lang.String with length not equal to one to char",
                        e.at,
                    )
                    .nowhere()),
                }
            }
            Xk::Neg(n, a) | Xk::Flip(n, a) => *n != N::Def && lit(a),
            Xk::Not(a) => lit(a),
            Xk::Math(_, n, a, b) => *n != N::Def && lit(a) && lit(b),
            Xk::Cat(a, b) => {
                let len = |x: &X| {
                    if let Xk::Lit(V::Str(s)) = &x.bare().k {
                        s.len()
                    } else {
                        0
                    }
                };
                lit(a) && lit(b) && len(a) + len(b) < 1 << 16
            }
            Xk::Cmp(_, n, a, b) => *n != Some(N::Def) && lit(a) && lit(b),
            Xk::And(a, b) | Xk::Or(a, b) => lit(a) && lit(b),
            _ => return Ok(e),
        };
        if !all {
            return Ok(e);
        }
        let at = e.at;
        match super::run::constant(&e) {
            Ok(v) => Ok(x(at, Xk::Lit(v))),
            Err(err) => Err(match err.typ.as_str() {
                "arithmetic_exception" => Fault::new("arithmetic_exception", err.reason, at),
                _ => Fault::cast(err.reason, at),
            }),
        }
    }

    // -----------------------------------------------------------------------------------------------------
    // expressions

    /// A value and its type.
    fn value(&mut self, e: &E, want: Want) -> R<(X, Ty)> {
        match self.any(e, want)? {
            Got::Value(v, t) => Ok((v, if self.free && !t.is_def() { Ty::DEF } else { t })),
            Got::Type(t) => Err(Fault::illegal(
                format!("value required: instead found unexpected type [{}]", t.name()),
                e.at,
            )),
            Got::Part(name) => Err(Fault::illegal(format!("cannot resolve symbol [{name}]"), e.at)),
        }
    }

    fn any(&mut self, e: &E, want: Want) -> R<Got> {
        let at = e.at;
        if super::stack_low() {
            return Err(Fault::illegal("the script is nested too deeply", at));
        }
        let t = self.t;
        let int = t.of_prim(Prim::Int);
        let bool = t.of_prim(Prim::Bool);
        let lit = |v: V, ty: Ty| Ok(Got::Value(x(at, Xk::Lit(v)), ty));
        let is = |k: Xk, ty: Ty| Ok(Got::Value(x(at, k), ty));
        match &e.k {
            // (of any class: that of what it is given to)
            Ek::Null => {
                let ty = want.ty.filter(|t| t.prim().is_none() && !self.free);
                lit(V::Null, ty.unwrap_or(self.k.object))
            }
            Ek::Bool(b) => lit(V::Bool(*b), bool),
            Ek::Str(s) => {
                // (one that is written twice is the same text: see `===`)
                let known = self.texts.get(s).cloned();
                let s = known.unwrap_or_else(|| {
                    self.texts.insert(s.clone());
                    s.clone()
                });
                lit(V::Str(s), self.k.string)
            }
            Ek::Int(s) => self.whole(s, false, want, at),
            Ek::Dec(s) => self.decimal(s, false, at),
            Ek::Regex(p, f) => {
                let r = Regex::new(p, f, true).map_err(|e| {
                    let first = e.lines().next().unwrap_or_default();
                    let plain = first.rfind(" near index").map_or(first, |i| &first[..i]);
                    Fault::illegal(
                        format!(
                            "invalid regular expression: could not compile regex constant [{p}] with flags [{f}]: {plain}"
                        ),
                        at + 1 + error_index(first),
                    )
                    .because("pattern_syntax_exception", Some(e.clone()))
                })?;
                is(Xk::Pattern(Rc::new(r)), self.k.pattern)
            }
            Ek::Name(name) => {
                if let Some((slot, ty, _, named)) = self.lookup(name) {
                    return is(Xk::Local(slot, named), ty);
                }
                Ok(match self.named_type(name) {
                    Some(ty) => Got::Type(ty),
                    None => Got::Part(name.to_string()),
                })
            }
            Ek::Dot(of, name, safe) => self.dot(at, of, name, *safe),
            Ek::Brace(of, i) => {
                let (v, ty) = self.value(of, Want::default())?;
                self.element(at, v, ty, i)
            }
            Ek::Call(of, name, args, safe) => self.call(at, of, name, args, *safe),
            Ek::Own(name, args) => self.own(at, name, args),
            Ek::List(l) => {
                let mut out = Vec::with_capacity(l.len());
                for e in l {
                    out.push(self.as_type(
                        e,
                        Ty::DEF,
                        Want {
                            boxing: true,
                            ..Want::default()
                        },
                    )?);
                }
                is(Xk::List(out), self.k.array_list)
            }
            Ek::Map(l) => {
                let mut out = Vec::with_capacity(l.len());
                let want = Want {
                    boxing: true,
                    ..Want::default()
                };
                for (k, v) in l {
                    out.push((self.as_type(k, Ty::DEF, want)?, self.as_type(v, Ty::DEF, want)?));
                }
                is(Xk::Map(out), self.k.hash_map)
            }
            Ek::New(name, args) => {
                let ty = self
                    .named_type(name)
                    .ok_or_else(|| Fault::illegal(format!("Not a type [{name}]."), at))?;
                let Some(m) = t.maker(ty, args.len(), self.mask) else {
                    return Err(Fault::illegal(
                        format!("constructor [{}, <init>/{}] not found", ty.name(), args.len()),
                        at,
                    ));
                };
                self.here(m, at)?;
                let args = self.arguments(args, m)?;
                is(Xk::New(m, args), ty)
            }
            Ek::NewArray(name, sizes) => {
                let ty = self
                    .named_type(name)
                    .ok_or_else(|| Fault::illegal(format!("Not a type [{name}]."), at))?;
                // (as many as Java has)
                if sizes.len() + ty.1 as usize > u8::MAX as usize {
                    return Err(Fault::illegal("an array has at most [255] dimensions", at));
                }
                let ty = Ty(ty.0, ty.1 + sizes.len() as u8);
                let sizes = sizes
                    .iter()
                    .map(|e| {
                        self.as_type(
                            e,
                            int,
                            Want {
                                boxing: true,
                                ..Want::default()
                            },
                        )
                    })
                    .collect::<R<_>>()?;
                is(Xk::Array(ty, sizes), ty)
            }
            Ek::ArrayOf(name, items) => {
                let ty = self
                    .named_type(name)
                    .ok_or_else(|| Fault::illegal(format!("Not a type [{name}]."), at))?;
                let items = items
                    .iter()
                    .map(|e| {
                        self.as_type(
                            e,
                            ty.item(),
                            Want {
                                boxing: true,
                                ..Want::default()
                            },
                        )
                    })
                    .collect::<R<_>>()?;
                is(Xk::ArrayOf(ty, items), ty)
            }
            Ek::Lambda(l) => self.lambda(at, l, want),
            Ek::Ref(of, name) => self.reference(at, of, name, want),
            Ek::Un(op, a) => self.unary(at, op, a, want),
            Ek::Bin("?:", a, b) => self.elvis(at, a, b, want),
            Ek::Bin(op, a, b) => self.binary(at, op, a, b),
            Ek::Tern(c, a, b) => {
                let c = self.condition(c)?;
                let (a, b, ty) = self.branches(a, b, want, at)?;
                is(Xk::Tern(boxed(c), boxed(a), boxed(b)), ty)
            }
            Ek::Assign(to, op, v) => self.assign(at, to, *op, Some(v), 1, false),
            Ek::Step(to, by, old) => self.assign(at, to, Some("+"), None, *by, *old),
            Ek::Cast(name, a) => {
                let ty = self
                    .named_type(name)
                    .ok_or_else(|| Fault::illegal(format!("cannot resolve type [{name}]"), at))?;
                let want = Want {
                    explicit: true,
                    ..Want::default()
                };
                if self.free {
                    let (v, _) = self.value(a, Want::default())?;
                    let conv = match (ty.prim(), name) {
                        (Some(p), _) => Some(Conv::Def(p, true, true)),
                        _ if ty == self.k.string => None,
                        _ => self.conversion(Ty::DEF, ty, true, true, at)?,
                    };
                    return Ok(Got::Value(
                        match conv {
                            Some(c) => x(v.at, Xk::Conv(c, boxed(v))),
                            None => v,
                        },
                        Ty::DEF,
                    ));
                }
                // (the place of a cast that fails is that of what is cast)
                let v = self.as_type(a, ty, want)?;
                Ok(Got::Value(v, ty))
            }
            Ek::Is(a, name) => {
                let ty = self
                    .named_type(name)
                    .ok_or_else(|| Fault::illegal(format!("Not a type [{name}]."), at))?;
                let (a, _) = self.value(a, Want::default())?;
                let ty = match ty.prim() {
                    Some(p) => self.k.boxes[p as usize],
                    None => ty,
                };
                is(Xk::Is((!ty.is_def()).then_some(ty), boxed(a)), bool)
            }
        }
    }

    fn whole(&mut self, s: &str, negative: bool, want: Want, at: u32) -> R<Got> {
        let t = self.t;
        let lit = |v: V, p: Prim| Ok(Got::Value(x(at, Xk::Lit(v)), t.of_prim(p)));
        let (digits, radix) = match s.as_bytes() {
            [b'0', b'x' | b'X', ..] => (&s[2..], 16),
            [b'0', _, ..] if s.as_bytes()[1].is_ascii_digit() => (&s[1..], 8),
            _ => (s, 10),
        };
        let sign = |d: &str| format!("{}{d}", if negative { "-" } else { "" });
        if radix == 10 && matches!(s.as_bytes().last(), Some(b'f' | b'F' | b'd' | b'D')) {
            return self.decimal(s, negative, at);
        }
        if let Some(d) = digits.strip_suffix(['l', 'L']) {
            return match i64::from_str_radix(&sign(d), radix) {
                Ok(n) => lit(V::Int(n), Prim::Long),
                Err(_) => Err(Fault::illegal(format!("Invalid long constant [{}L].", sign(d)), at)),
            };
        }
        let Ok(n) = i32::from_str_radix(&sign(digits), radix) else {
            if self.free {
                return match i64::from_str_radix(&sign(digits), radix) {
                    Ok(n) => lit(V::Int(n), Prim::Long),
                    Err(_) => Err(Fault::illegal(format!("bad number [{digits}]"), at)),
                };
            }
            let d = sign(digits);
            let long = i64::from_str_radix(&d, radix).is_ok();
            return Err(Fault::illegal(
                match long {
                    true => {
                        format!("Invalid int constant [{d}]. If you want a long constant then change it to [{d}L].")
                    }
                    false => format!("Invalid int constant [{d}]."),
                },
                at,
            ));
        };
        match want.ty.and_then(Ty::prim) {
            Some(Prim::Byte) if i8::try_from(n).is_ok() => lit(V::I8(n as i8), Prim::Byte),
            Some(Prim::Short) if i16::try_from(n).is_ok() => lit(V::I16(n as i16), Prim::Short),
            Some(Prim::Char) if u16::try_from(n).is_ok() => lit(V::Char(n as u16), Prim::Char),
            _ => lit(V::I32(n), Prim::Int),
        }
    }

    fn decimal(&mut self, s: &str, negative: bool, at: u32) -> R<Got> {
        let float = s.ends_with(['f', 'F']);
        let digits = s.trim_end_matches(['f', 'F', 'd', 'D']);
        let bad = || Fault::illegal(format!("Invalid double constant [{s}]."), at);
        let (v, p) = match float {
            true => {
                let n: f32 = digits.parse().map_err(|_| bad())?;
                (V::F32(if negative { -n } else { n }), Prim::Float)
            }
            false => {
                let n: f64 = digits.parse().map_err(|_| bad())?;
                (V::Num(if negative { -n } else { n }), Prim::Double)
            }
        };
        Ok(Got::Value(x(at, Xk::Lit(v)), self.t.of_prim(p)))
    }

    /// The type two values take when either may be the result.
    fn both(&self, a: Ty, b: Ty) -> Option<Ty> {
        if a == b {
            return Some(a);
        }
        if a.is_def() || b.is_def() {
            return Some(Ty::DEF);
        }
        match (a.prim(), b.prim()) {
            (Some(p), Some(q)) => {
                let least = p.min(q);
                let most = p.max(q);
                match (least, most) {
                    (Prim::Void | Prim::Bool, _) => Some(self.k.object),
                    (_, Prim::Long | Prim::Float | Prim::Double) => Some(self.t.of_prim(most)),
                    (Prim::Byte, Prim::Short) => None,
                    _ => Some(self.t.of_prim(Prim::Int)),
                }
            }
            _ => Some(self.k.object),
        }
    }

    fn branches(&mut self, a: &E, b: &E, want: Want, at: u32) -> R<(X, X, Ty)> {
        if let Some(ty) = want.ty.filter(|_| !self.free) {
            return Ok((self.as_type(a, ty, want)?, self.as_type(b, ty, want)?, ty));
        }
        let (a, ta) = self.value(a, Want::default())?;
        let (b, tb) = self.value(b, Want::default())?;
        let ty = self.both(ta, tb).ok_or_else(|| {
            Fault::cast(
                format!(
                    "cannot apply the conditional operator [?:] to the types [{}] and [{}]",
                    ta.name(),
                    tb.name()
                ),
                at,
            )
        })?;
        Ok((
            self.cast(a, ta, ty, false, false)?,
            self.cast(b, tb, ty, false, false)?,
            ty,
        ))
    }

    fn elvis(&mut self, at: u32, a: &E, b: &E, want: Want) -> R<Got> {
        let bad = |what: &str| Fault::illegal(format!("Extraneous elvis operator. {what}"), at);
        if !self.free {
            if want.ty.is_some_and(|t| t.prim().is_some()) {
                return Err(Fault::illegal("Elvis operator cannot return primitives", at));
            }
            match &a.k {
                Ek::Null => return Err(bad("LHS is null.")),
                Ek::Bool(_) | Ek::Int(_) | Ek::Dec(_) | Ek::Str(_) => return Err(bad("LHS is a constant.")),
                _ => {}
            }
            if matches!(b.k, Ek::Null) {
                return Err(bad("RHS is null."));
            }
        }
        let strict = !self.free;
        let (a, ta) = self.value(a, if strict { want } else { Want::default() })?;
        if ta.prim().is_some() && strict {
            return Err(Fault::illegal("Extraneous elvis operator. LHS is a primitive.", at));
        }
        let (a, b, ty) = match want.ty.filter(|_| strict) {
            Some(ty) => (
                self.cast(a, ta, ty, want.explicit, want.boxing)?,
                self.as_type(b, ty, want)?,
                ty,
            ),
            None => {
                let (b, tb) = self.value(b, Want::default())?;
                // (never of two numbers: the first is none)
                let ty = self.both(ta, tb).unwrap_or(self.k.object);
                (
                    self.cast(a, ta, ty, false, false)?,
                    self.cast(b, tb, ty, false, false)?,
                    ty,
                )
            }
        };
        Ok(Got::Value(x(at, Xk::Elvis(boxed(a), boxed(b))), ty))
    }

    /// The type numbers of these types are put together in; `decimal`: also those with a point.
    fn numeric(&self, a: Ty, b: Ty, decimal: bool) -> Option<N> {
        if a.is_def() || b.is_def() {
            return Some(N::Def);
        }
        let (a, b) = (a.prim(), b.prim());
        let has = |p: Prim| a == Some(p) || b == Some(p);
        if decimal && has(Prim::Double) {
            return Some(N::Double);
        }
        if decimal && has(Prim::Float) {
            return Some(N::Float);
        }
        if has(Prim::Long) {
            return Some(N::Long);
        }
        let small = has(Prim::Int) || has(Prim::Char) || has(Prim::Short) || has(Prim::Byte);
        small.then_some(N::Int)
    }

    fn type_of(&self, n: N) -> Ty {
        self.t.of_prim(match n {
            N::Int => Prim::Int,
            N::Long => Prim::Long,
            N::Float => Prim::Float,
            N::Double => Prim::Double,
            N::Bool => Prim::Bool,
            N::Def => return Ty::DEF,
        })
    }

    fn unary(&mut self, at: u32, op: &'static str, a: &E, want: Want) -> R<Got> {
        let is = |k: Xk, ty: Ty| Ok(Got::Value(x(at, k), ty));
        if op == "!" {
            let a = self.condition(a)?;
            let v = self.folded(x(at, Xk::Not(boxed(a))))?;
            return Ok(Got::Value(v, self.t.of_prim(Prim::Bool)));
        }
        if op == "-" {
            match &a.k {
                Ek::Int(s) => return self.whole(s, true, want, a.at),
                Ek::Dec(s) => return self.decimal(s, true, a.at),
                _ => {}
            }
        }
        let (a, ty) = self.value(a, Want::default())?;
        let Some(n) = self.numeric(ty, ty, op != "~") else {
            let what = match op {
                "-" => "subtraction operator [-]",
                "+" => "addition operator [+]",
                _ => "bitwise not operator [~]",
            };
            return Err(Fault::cast(
                format!("cannot apply the {what} to the type [{}]", ty.name()),
                at,
            ));
        };
        if n == N::Def {
            return match op {
                "-" => is(Xk::Neg(n, boxed(a)), ty),
                "+" => is(Xk::Plus(boxed(a)), ty),
                _ => is(Xk::Flip(n, boxed(a)), ty),
            };
        }
        let to = self.type_of(n);
        let a = self.cast(a, ty, to, false, false)?;
        let v = match op {
            "+" => return Ok(Got::Value(a, to)),
            "-" => x(at, Xk::Neg(n, boxed(a))),
            _ => x(at, Xk::Flip(n, boxed(a))),
        };
        Ok(Got::Value(self.folded(v)?, to))
    }

    fn binary(&mut self, at: u32, op: &'static str, a: &E, b: &E) -> R<Got> {
        let bool = self.t.of_prim(Prim::Bool);
        if let "&&" | "||" = op {
            let (a, b) = (self.condition(a)?, self.condition(b)?);
            let k = match op {
                "&&" => Xk::And(boxed(a), boxed(b)),
                _ => Xk::Or(boxed(a), boxed(b)),
            };
            return Ok(Got::Value(self.folded(x(at, k))?, bool));
        }
        if let "=~" | "==~" = op {
            let (a, ta) = self.value(a, Want::default())?;
            let (b, tb) = self.value(b, Want::default())?;
            let a = self.cast(a, ta, self.k.string, false, false)?;
            let b = self.cast(b, tb, self.k.pattern, false, false)?;
            return Ok(Got::Value(x(at, Xk::Find(op == "==~", boxed(a), boxed(b))), bool));
        }
        let nulls = matches!(a.k, Ek::Null) && matches!(b.k, Ek::Null);
        let (a, ta) = self.value(a, Want::default())?;
        let (b, tb) = self.value(b, Want::default())?;
        let refuse = |what: &str| {
            Fault::cast(
                format!(
                    "cannot apply the {what} operator [{op}] to the types [{}] and [{}]",
                    ta.name(),
                    tb.name()
                ),
                at,
            )
        };
        if let Some(op) = Op::of(op) {
            let (k, ty) = self.math(op, a, ta, b, tb, &refuse)?;
            return Ok(Got::Value(self.folded(x(at, k))?, ty));
        }
        let rel = match op {
            "==" | "===" => Rel::Eq,
            "!=" | "!==" => Rel::Ne,
            "<" => Rel::Lt,
            "<=" => Rel::Le,
            ">" => Rel::Gt,
            _ => Rel::Ge,
        };
        if matches!(rel, Rel::Eq | Rel::Ne) {
            if nulls && !self.free {
                return Err(Fault::illegal("extraneous comparison of [null] constants", at));
            }
            let same = op.len() == 3;
            let n = if ta.is_def() || tb.is_def() {
                Some(N::Def)
            } else if ta.prim().is_some() && tb.prim().is_some() {
                match ta == bool && tb == bool {
                    true => Some(N::Bool),
                    false => self.numeric(ta, tb, true),
                }
            } else {
                None
            };
            let to = n.map_or(self.k.object, |n| self.type_of(n));
            let (a, b) = (self.side(a, ta, to)?, self.side(b, tb, to)?);
            let twice = match (&a.bare().k, &b.bare().k) {
                // (what a variable has is itself)
                (Xk::Local(a, _), Xk::Local(b, _)) if a == b => Some(true),
                // (these are compared before the script is there, when they are not one yet)
                (Xk::Lit(V::Str(_)), Xk::Lit(V::Str(_))) => Some(false),
                _ => None,
            };
            let k = match (same, n) {
                (true, None | Some(N::Def)) if !self.free && twice.is_some() => {
                    Xk::Lit(V::Bool(twice == Some(rel == Rel::Eq)))
                }
                (true, None | Some(N::Def)) if !self.free => Xk::Same(rel == Rel::Ne, boxed(a), boxed(b)),
                _ => Xk::Cmp(rel, n, boxed(a), boxed(b)),
            };
            return Ok(Got::Value(self.folded(x(at, k))?, bool));
        }
        let Some(n) = self.numeric(ta, tb, true) else {
            return Err(refuse(match rel {
                Rel::Lt => "less than",
                Rel::Le => "less than or equals",
                Rel::Gt => "greater than",
                _ => "greater than or equals",
            }));
        };
        let to = self.type_of(n);
        let (a, b) = (self.side(a, ta, to)?, self.side(b, tb, to)?);
        Ok(Got::Value(
            self.folded(x(at, Xk::Cmp(rel, Some(n), boxed(a), boxed(b))))?,
            bool,
        ))
    }

    fn math(&self, op: Op, a: X, ta: Ty, b: X, tb: Ty, refuse: &dyn Fn(&str) -> Box<Fault>) -> R<(Xk, Ty)> {
        let k = self.k;
        if op == Op::Add && (ta == k.string || tb == k.string) {
            return Ok((Xk::Cat(boxed(a), boxed(b)), k.string));
        }
        let what = op_name(op);
        if let Op::Shl | Op::Shr | Op::Ushr = op {
            let (Some(n), Some(m)) = (self.numeric(ta, ta, false), self.numeric(tb, tb, false)) else {
                return Err(refuse(what));
            };
            if n == N::Def || m == N::Def {
                return Ok((Xk::Math(op, N::Def, boxed(a), boxed(b)), Ty::DEF));
            }
            let to = self.type_of(n);
            let a = self.cast(a, ta, to, false, false)?;
            let b = self.cast(b, tb, self.t.of_prim(Prim::Int), true, false)?;
            return Ok((Xk::Math(op, n, boxed(a), boxed(b)), to));
        }
        let bool = self.t.of_prim(Prim::Bool);
        let n = match op {
            Op::Xor if !ta.is_def() && !tb.is_def() && (ta == bool || tb == bool) => Some(N::Bool),
            Op::Xor | Op::And | Op::Or => self.numeric(ta, tb, false),
            _ => self.numeric(ta, tb, true),
        };
        let n = n.ok_or_else(|| refuse(what))?;
        let to = self.type_of(n);
        let (a, b) = (self.side(a, ta, to)?, self.side(b, tb, to)?);
        Ok((Xk::Math(op, n, boxed(a), boxed(b)), to))
    }

    // -----------------------------------------------------------------------------------------------------
    // what is read and called

    /// `x.name` of a value, or a class, or a part of its name.
    fn dot(&mut self, at: u32, of: &E, name: &Rc<str>, safe: bool) -> R<Got> {
        let t = self.t;
        let got = self.any(of, Want::default())?;
        let (v, ty) = match got {
            Got::Part(p) => {
                let whole = format!("{p}.{name}");
                return Ok(match self.named_type(&whole) {
                    Some(ty) => Got::Type(ty),
                    None => Got::Part(whole),
                });
            }
            Got::Type(ty) => {
                if safe {
                    return Err(Fault::illegal(
                        format!("cannot access static member [{name}] with null-safe operator"),
                        at,
                    ));
                }
                if let Some(m) = t.constant(ty, name) {
                    self.here(m, at)?;
                    return Ok(Got::Value(x(at, Xk::Const(m)), if self.free { Ty::DEF } else { m.ret }));
                }
                if let Some(inner) = self.named_type(&format!("{}.{name}", ty.name())) {
                    return Ok(Got::Type(inner));
                }
                return Err(Fault::illegal(format!("field [{}, {name}] not found", ty.name()), at));
            }
            Got::Value(v, ty) => (v, if self.free { Ty::DEF } else { ty }),
        };
        let (of, mut wrap) = (v, None);
        let of = if safe {
            self.nullable(ty, at)?;
            wrap = Some(of);
            x(at, Xk::It)
        } else {
            of
        };
        let (k, out) = self.member(at, of, ty, name)?;
        let v = match wrap {
            Some(of) => {
                self.result_nullable(out)?;
                x(at, Xk::Safe(boxed(of), boxed(x(at, k))))
            }
            None => x(at, k),
        };
        Ok(Got::Value(v, out))
    }

    fn nullable(&self, ty: Ty, at: u32) -> R<()> {
        match ty.prim() {
            Some(_) if !self.free => Err(Fault::illegal(
                "Illegal null safe operator: the value before it cannot be null",
                at,
            )),
            _ => Ok(()),
        }
    }

    fn result_nullable(&self, ty: Ty) -> R<()> {
        match ty.prim() {
            Some(_) if !self.free => Err(Fault::illegal("Result of null safe operator must be nullable", 0).nowhere()),
            _ => Ok(()),
        }
    }

    fn member(&mut self, at: u32, of: X, ty: Ty, name: &Rc<str>) -> R<(Xk, Ty)> {
        let t = self.t;
        let int = t.of_prim(Prim::Int);
        if ty.is_def() {
            return Ok((Xk::Get(boxed(of), name.clone(), Site::default()), Ty::DEF));
        }
        if ty.1 > 0 {
            return match &**name {
                "length" => Ok((Xk::Length(boxed(of)), int)),
                _ => Err(Fault::illegal(
                    format!("Field [{name}] does not exist for type [{}].", ty.name()),
                    at,
                )),
            };
        }
        if let Some(m) = t.getter(ty, name, self.mask) {
            return Ok((Xk::Call(boxed(of), m, vec![]), m.ret));
        }
        if self.k.map.takes(ty) {
            let key = x(at, Xk::Lit(V::Str(name.clone())));
            return Ok((Xk::MapAt(boxed(of), boxed(key)), Ty::DEF));
        }
        if self.k.list.takes(ty) {
            let i = list_index(name, at)?;
            return Ok((Xk::ListAt(boxed(of), boxed(i)), Ty::DEF));
        }
        if let Some(m) = ty.class().and_then(|c| c.fields.iter().find(|m| m.name == &**name)) {
            return Ok((Xk::Get(boxed(of), name.clone(), Site::default()), m.ret));
        }
        if t.setter(ty, name, self.mask).is_some() {
            return Err(Fault::illegal(
                format!("Illegal get shortcut on field [{name}] for type [{}].", ty.name()),
                at,
            ));
        }
        Err(Fault::illegal(format!("field [{}, {name}] not found", ty.name()), at))
    }

    fn element(&mut self, at: u32, of: X, ty: Ty, i: &E) -> R<Got> {
        let int = self.t.of_prim(Prim::Int);
        if ty.is_def() {
            let (i, ti) = self.value(i, Want::default())?;
            return Ok(Got::Value(x(at, Xk::At(boxed(of), boxed(i), ti)), Ty::DEF));
        }
        if ty.1 > 0 {
            let i = self.as_type(i, int, Want::default())?;
            return Ok(Got::Value(x(at, Xk::ArrayAt(boxed(of), boxed(i), ty)), ty.item()));
        }
        if self.k.map.takes(ty) {
            let i = self.as_type(i, Ty::DEF, Want::default())?;
            return Ok(Got::Value(x(at, Xk::MapAt(boxed(of), boxed(i))), Ty::DEF));
        }
        if self.k.list.takes(ty) {
            let i = self.as_type(i, int, Want::default())?;
            return Ok(Got::Value(x(at, Xk::ListAt(boxed(of), boxed(i))), Ty::DEF));
        }
        Err(Fault::illegal(
            format!("Illegal array access on type [{}].", ty.name()),
            at,
        ))
    }

    fn arguments(&mut self, args: &[E], m: &'static Member) -> R<Vec<X>> {
        let want = Want {
            boxing: true,
            ..Want::default()
        };
        args.iter()
            .zip(&m.params)
            .map(|(a, p)| self.as_type(a, *p, want))
            .collect()
    }

    /// An error where a script uses a class that is allowed and is not here. (One made before this was looked at keeps its
    /// other branches.)
    fn here(&self, m: &Member, at: u32) -> R<()> {
        if self.free || !self.t.absent(m) {
            return Ok(());
        }
        let e = super::lib::missing(m);
        Err(Fault::illegal(e.reason, at))
    }

    /// Arguments of a call by name, with their types.
    fn loose(&mut self, args: &[E]) -> R<(Vec<X>, Vec<Ty>)> {
        let (mut out, mut types) = (Vec::with_capacity(args.len()), Vec::with_capacity(args.len()));
        for a in args {
            let (v, ty) = self.value(a, Want::default())?;
            if ty.prim() == Some(Prim::Void) {
                return Err(Fault::cast("Cannot cast from [void] to [def].", a.at));
            }
            // (a null is of no type)
            types.push(if matches!(a.k, Ek::Null | Ek::Lambda(_) | Ek::Ref(..)) {
                Ty::DEF
            } else {
                ty
            });
            out.push(v);
        }
        Ok((out, types))
    }

    fn call(&mut self, at: u32, of: &E, name: &Rc<str>, args: &[E], safe: bool) -> R<Got> {
        let t = self.t;
        let n = args.len();
        let (v, ty) = match self.any(of, Want::default())? {
            Got::Part(p) => return Err(Fault::illegal(format!("cannot resolve symbol [{p}]"), at)),
            Got::Type(ty) => {
                if safe {
                    return Err(Fault::illegal(
                        format!("cannot access static member [{name}] with null-safe operator"),
                        at,
                    ));
                }
                if let Some(m) = t.fixed(ty, name, n, self.mask) {
                    self.here(m, at)?;
                    let args = self.arguments(args, m)?;
                    return Ok(Got::Value(x(at, Xk::Static(m, args)), m.ret));
                }
                if let Some(f) = super::lib::loose(&ty.name(), name).filter(|_| self.free) {
                    let (args, _) = self.loose(args)?;
                    return Ok(Got::Value(x(at, Xk::Host(f, args)), Ty::DEF));
                }
                return Err(Fault::illegal(
                    format!("static method [{}, {name}/{n}] not found", ty.name()),
                    at,
                ));
            }
            Got::Value(v, ty) => (v, if self.free { Ty::DEF } else { ty }),
        };
        let (of, mut wrap) = (v, None);
        let of = if safe {
            self.nullable(ty, at)?;
            wrap = Some(of);
            x(at, Xk::It)
        } else {
            of
        };
        let (k, out) = if ty.is_def() {
            // (what `field('f')` is may have what some field has)
            if let (Xk::Host("field", _), false) = (&of.k, self.free) {
                let field = t.full("org.elasticsearch.script.field.Field");
                if !t.below(field, name, n, self.mask) {
                    return Err(Fault::illegal(
                        format!("member method [{}, {name}/{n}] not found", field.name()),
                        at,
                    ));
                }
            }
            let (args, types) = self.loose(args)?;
            (
                Xk::CallDef(boxed(of), name.clone(), args, types, Site::default()),
                Ty::DEF,
            )
        } else {
            let class = match ty.prim() {
                Some(p) => self.k.boxes[p as usize],
                None => ty,
            };
            let Some(m) = t.method(class, name, n, self.mask).filter(|_| ty.1 == 0) else {
                return Err(Fault::illegal(
                    format!("member method [{}, {name}/{n}] not found", ty.name()),
                    at,
                ));
            };
            let args = self.arguments(args, m)?;
            (Xk::Call(boxed(of), m, args), m.ret)
        };
        let v = match wrap {
            Some(of) => {
                self.result_nullable(out)?;
                x(at, Xk::Safe(boxed(of), boxed(x(at, k))))
            }
            None => x(at, k),
        };
        Ok(Got::Value(v, out))
    }

    /// A call of a function of the script or of its context.
    fn own(&mut self, at: u32, name: &Rc<str>, args: &[E]) -> R<Got> {
        let n = args.len();
        let mine = self.functions.iter().position(|(f, p, _)| f == name && p.len() == n);
        if let Some(i) = mine {
            let (_, params, ret) = self.functions[i].clone();
            let want = Want {
                boxing: true,
                ..Want::default()
            };
            let args = args
                .iter()
                .zip(&params)
                .map(|(a, p)| self.as_type(a, *p, want))
                .collect::<R<_>>()?;
            return Ok(Got::Value(x(at, Xk::Own(i as u32, args)), ret));
        }
        if &**name == "$" && self.ctx.host("field", 1).is_none() {
            return Err(Fault::illegal(
                "invalid shortcut [$] for [field]; ensure [field] exists in this context",
                at,
            )
            .nowhere());
        }
        let Some(HostFn {
            name: known,
            params,
            ret,
            ..
        }) = self.ctx.host(name, n)
        else {
            return Err(Fault::illegal(
                format!("Unknown call [{name}] with [{n}] arguments."),
                at,
            ));
        };
        let of = |s: &str| self.t.named(s, u64::MAX).unwrap_or(Ty::DEF);
        let params: Vec<Ty> = params.iter().map(|p| of(p)).collect();
        let ret = of(ret);
        let want = Want {
            boxing: true,
            ..Want::default()
        };
        let args = args
            .iter()
            .zip(params)
            .map(|(a, p)| match self.free {
                true => self.value(a, Want::default()).map(|v| v.0),
                false => self.as_type(a, p, want),
            })
            .collect::<R<_>>()?;
        Ok(Got::Value(x(at, Xk::Host(known, args)), ret))
    }

    // -----------------------------------------------------------------------------------------------------
    // functions as values

    /// The interface a function is given to, and its method. (`None`: it is not known before the script runs.)
    fn interface(&self, want: Want, at: u32) -> R<Option<(Ty, &'static Member)>> {
        let Some(ty) = want.ty.filter(|_| !self.free) else {
            return Ok(None);
        };
        match self.t.function(ty) {
            Some(m) if !ty.is_def() => Ok(Some((ty, m))),
            _ => Err(Fault::illegal(
                format!("Cannot pass lambda to [{}], not a functional interface", ty.name()),
                at,
            )),
        }
    }

    fn lambda(&mut self, at: u32, l: &Lambda, want: Want) -> R<Got> {
        let of = self.interface(want, at)?;
        if let Some((ty, m)) = of {
            if m.params.len() != l.params.len() {
                return Err(Fault::illegal(
                    format!("Incorrect number of parameters for [{}] in [{}]", m.name, ty.name()),
                    at,
                )
                .nowhere());
            }
        }
        // (what is returned to one who wants nothing is let go)
        let ret = match of {
            Some((_, m)) if m.ret.prim() != Some(Prim::Void) && !m.ret.is_def() && m.ret != Ty::OTHER => m.ret,
            _ => Ty::DEF,
        };
        self.starts.push(at);
        self.frames.push(Frame {
            vars: Vec::new(),
            slots: 0,
            first: 0,
            taken: Some(Vec::new()),
            ret: Ret { ty: ret, named: ret },
        });
        let mut params = Vec::new();
        for (i, (ty, name)) in l.params.iter().enumerate() {
            let ty = match ty {
                Some(ty) => self
                    .named_type(ty)
                    .ok_or_else(|| Fault::illegal(format!("cannot resolve type [{ty}]"), at))?,
                None => of.map_or(Ty::DEF, |(_, m)| m.params[i]),
            };
            let ty = if self.free || ty == Ty::OTHER || ty == self.k.object {
                Ty::DEF
            } else {
                ty
            };
            params.push(ty);
            self.declare(name, ty, at)?;
        }
        self.frame().given();
        if l.body.body.is_empty() && !self.free {
            return Err(Fault::illegal("cannot generate empty lambda", at));
        }
        let (mut body, ends) = match (&l.body.body[..], l.short) {
            // (the value of an expression that has none is nothing)
            (
                [S {
                    at,
                    k: Sk::Return(Some(e)),
                }],
                true,
            ) => {
                let (v, ty) = self.value(e, Want::default().toward(ret))?;
                let k = match ty.prim() == Some(Prim::Void) && ret.is_def() {
                    true => Stk::Expr(v),
                    false => Stk::Return(Some(self.cast(v, ty, ret, false, true)?)),
                };
                let whole = Ends {
                    whole: true,
                    ..Ends::default()
                };
                (vec![St { at: *at, k }], whole)
            }
            _ => self.block(
                &l.body,
                At {
                    last: true,
                    ..At::default()
                },
            )?,
        };
        // (one that ends with a call of nothing is no function of a value)
        let void = body.last().is_none_or(|s| matches!(s.k, Stk::Expr(_)));
        if !ends.whole && !self.free && !(void && of.is_none_or(|(_, m)| m.ret.prim() == Some(Prim::Void))) {
            return Err(Fault::illegal("not all paths return a value for lambda", at));
        }
        let Some(frame) = self.frames.pop() else {
            return Err(Fault::illegal("a function outside of one", at));
        };
        let taken = frame.taken.unwrap_or_default();
        super::place::settle(&mut body, taken.len() as u16);
        self.lambdas += 1;
        let closure = Closure {
            n: self.lambdas - 1,
            params,
            slots: frame.slots,
            body,
            at,
        };
        let class = of.and_then(|(t, _)| t.class());
        Ok(Got::Value(
            x(at, Xk::Lambda(Rc::new(closure), taken, class)),
            of.map_or(Ty::DEF, |(t, _)| t),
        ))
    }

    fn reference(&mut self, at: u32, of: &TyName, name: &Rc<str>, want: Want) -> R<Got> {
        let to = self.interface(want, at)?;
        let class = to.and_then(|(t, _)| t.class());
        let ty = to.map_or(Ty::DEF, |(t, _)| t);
        let n = to.map(|(_, m)| m.params.len());
        let missing = |n: usize| {
            let (t, m) = to.map_or((Ty::DEF, "apply"), |(t, m)| (t, m.name));
            Fault::illegal(
                format!(
                    "function reference [{of}::{name}/{n}] matching [{}, {m}/{n}] not found",
                    t.name()
                ),
                at,
            )
        };
        if &**of == "this" {
            let found = self
                .functions
                .iter()
                .position(|(f, p, _)| f == name && n.is_none_or(|n| n == p.len()));
            let i = found.ok_or_else(|| missing(n.unwrap_or(1)))?;
            return Ok(Got::Value(x(at, Xk::RefOwn(i as u32, name.clone(), class)), ty));
        }
        if let Some((slot, var, _, named)) = self.lookup(of) {
            let v = boxed(x(at, Xk::Local(slot, named)));
            if let (Some(n), false) = (n, var.is_def()) {
                if self.t.method(var, name, n, self.mask).is_none() {
                    return Err(missing(n));
                }
            }
            return Ok(Got::Value(x(at, Xk::RefOf(v, name.clone(), class)), ty));
        }
        let Some(owner) = self.named_type(of) else {
            return Err(Fault::illegal(format!("variable [{of}] is not defined"), at));
        };
        if let Some(n) = n {
            if !super::run::refers(owner, name, n, self.mask) {
                return Err(missing(n));
            }
        }
        Ok(Got::Value(x(at, Xk::Ref(owner, name.clone(), class)), ty))
    }

    // -----------------------------------------------------------------------------------------------------
    // assignments

    /// Where a value is put, and the type of what is there.
    fn place(&mut self, e: &E) -> R<(Place, Ty)> {
        let at = e.at;
        let int = self.t.of_prim(Prim::Int);
        let no = |what: String| Fault::illegal(format!("invalid assignment: cannot assign a value to {what}"), at);
        Ok(match &e.k {
            Ek::Name(name) => match self.lookup(name) {
                Some((_, _, true, _)) => return Err(Fault::illegal(format!("Variable [{name}] is read-only."), at)),
                Some((slot, ty, ..)) => (Place::Local(slot), ty),
                None => return Err(Fault::illegal(format!("cannot resolve symbol [{name}]"), at)),
            },
            Ek::Brace(of, i) => {
                let (of, ty) = self.value(of, Want::default())?;
                match self.element(at, of, ty, i)? {
                    Got::Value(
                        X {
                            k: Xk::At(a, b, of), ..
                        },
                        t,
                    ) => (Place::DefAt(*a, *b, of), t),
                    Got::Value(
                        X {
                            k: Xk::ArrayAt(a, b, of),
                            ..
                        },
                        t,
                    ) => (Place::Array(*a, *b, of), t),
                    Got::Value(
                        X {
                            k: Xk::ListAt(a, b), ..
                        },
                        t,
                    ) => (Place::List(*a, *b), t),
                    Got::Value(X { k: Xk::MapAt(a, b), .. }, t) => (Place::Map(*a, *b), t),
                    _ => return Err(no("this expression".into())),
                }
            }
            Ek::Dot(of, name, safe) => {
                if *safe && !self.free {
                    return Err(no("null-safe expression".into()));
                }
                let (of, ty) = match self.any(of, Want::default())? {
                    Got::Value(v, t) => (v, if self.free { Ty::DEF } else { t }),
                    Got::Type(t) if self.t.constant(t, name).is_some() => {
                        return Err(no(format!("read-only field [{name}]")))
                    }
                    Got::Type(t) => return Err(Fault::illegal(format!("field [{}, {name}] not found", t.name()), at)),
                    Got::Part(p) => return Err(Fault::illegal(format!("cannot resolve symbol [{p}.{name}]"), at)),
                };
                if ty.is_def() {
                    return Ok((Place::Def(of, name.clone()), Ty::DEF));
                }
                if ty.1 > 0 {
                    return Err(match &**name {
                        "length" => Fault::illegal(
                            "invalid assignment: cannot assign a value write to read-only field [length] for an array.",
                            at,
                        ),
                        _ => Fault::illegal(format!("Field [{name}] does not exist for type [{}].", ty.name()), at),
                    });
                }
                let (get, set) = (self.t.getter(ty, name, self.mask), self.t.setter(ty, name, self.mask));
                if let Some(set) = set {
                    // (what a setter returns, as that of an entry of a map, makes it none)
                    if set.ret.prim() != Some(Prim::Void) {
                        return Err(Fault::illegal(
                            format!("Illegal set shortcut on field [{name}] for type [{}].", ty.name()),
                            at,
                        ));
                    }
                    return Ok((Place::Bean(of, get, set), set.params[0]));
                }
                if get.is_some() {
                    return Err(Fault::illegal(
                        format!("Illegal shortcut on field [{name}] for type [{}].", ty.name()),
                        at,
                    ));
                }
                if self.k.map.takes(ty) {
                    return Ok((Place::Map(of, x(at, Xk::Lit(V::Str(name.clone())))), Ty::DEF));
                }
                if self.k.list.takes(ty) {
                    let i = list_index(name, at)?;
                    debug_assert!(int.prim().is_some());
                    return Ok((Place::List(of, i), Ty::DEF));
                }
                return Err(Fault::illegal(format!("field [{}, {name}] not found", ty.name()), at));
            }
            _ => return Err(no(written(e))),
        })
    }

    /// `to = v`, `to op= v`, and `to += by` where there is no `v`.
    fn assign(&mut self, at: u32, to: &E, op: Option<&'static str>, v: Option<&E>, by: i32, old: bool) -> R<Got> {
        let (place, ty) = self.place(to)?;
        let place_at = to.at;
        let is = |p: Place, c: Option<Change>, v: X| {
            // (what is wrong with a value is wrong where it is put)
            let at = if matches!(p, Place::Local(_)) { at } else { place_at };
            Ok(Got::Value(x(at, Xk::Set(Box::new(p), c, boxed(v))), ty))
        };
        let Some(op) = op.and_then(Op::of) else {
            let v = match v {
                Some(v) => self.as_type(v, ty, Want::default())?,
                None => x(at, Xk::Lit(V::Null)),
            };
            return is(place, None, v);
        };
        let (v, tv) = match v {
            Some(v) => self.value(v, Want::default())?,
            None => (x(at, Xk::Lit(V::I32(by))), self.t.of_prim(Prim::Int)),
        };
        let refuse = || {
            Fault::cast(
                format!(
                    "cannot apply the {} operator [{}=] to the types [{}] and [{}]",
                    op_name(op),
                    op.sign(),
                    ty.name(),
                    tv.name()
                ),
                at,
            )
        };
        let string = self.k.string;
        if op == Op::Add && (ty == string || tv == string) && !self.free {
            let before = self.conversion(ty, string, false, false, to.at)?;
            let change = Change {
                op,
                n: None,
                before,
                after: self.conversion(string, ty, true, false, to.at)?,
                old,
            };
            return is(place, Some(change), v);
        }
        let bool = self.t.of_prim(Prim::Bool);
        let mut to_right = None;
        let n = match op {
            Op::Shl | Op::Shr | Op::Ushr => {
                let (Some(n), Some(m)) = (self.numeric(ty, ty, false), self.numeric(tv, tv, false)) else {
                    return Err(refuse());
                };
                match n == N::Def || m == N::Def {
                    true => N::Def,
                    false => {
                        to_right = Some(self.t.of_prim(Prim::Int));
                        n
                    }
                }
            }
            Op::And | Op::Or | Op::Xor if !ty.is_def() && !tv.is_def() && (ty == bool || tv == bool) => N::Bool,
            Op::And | Op::Or | Op::Xor => self.numeric(ty, tv, false).ok_or_else(refuse)?,
            _ => self.numeric(ty, tv, true).ok_or_else(refuse)?,
        };
        let shift = to_right.is_some();
        let middle = self.type_of(n);
        let v = self.cast(v, tv, to_right.unwrap_or(middle), shift, false)?;
        let change = Change {
            op,
            n: Some(n),
            before: self.conversion(ty, middle, false, false, to.at)?,
            after: match ty.is_def() {
                true => Some(Conv::Like),
                false => self.conversion(middle, ty, true, false, to.at)?,
            },
            old,
        };
        is(place, Some(change), v)
    }
}

impl Want {
    fn toward(mut self, ty: Ty) -> Want {
        self.ty = Some(ty);
        self.boxing = true;
        self
    }
}

const PRIMS: [Prim; 9] = [
    Prim::Void,
    Prim::Bool,
    Prim::Byte,
    Prim::Short,
    Prim::Char,
    Prim::Int,
    Prim::Long,
    Prim::Float,
    Prim::Double,
];

/// What a variable of a type holds that is given nothing.
pub fn unset(ty: Ty) -> V {
    match ty.prim() {
        Some(Prim::Bool) => V::Bool(false),
        Some(Prim::Byte) => V::I8(0),
        Some(Prim::Short) => V::I16(0),
        Some(Prim::Char) => V::Char(0),
        Some(Prim::Int) => V::I32(0),
        Some(Prim::Long) => V::Int(0),
        Some(Prim::Float) => V::F32(0.0),
        Some(Prim::Double) => V::Num(0.0),
        _ => V::Null,
    }
}

/// `l.0`
fn list_index(name: &str, at: u32) -> R<X> {
    match name.parse::<i32>() {
        Ok(i) => Ok(x(at, Xk::Lit(V::I32(i)))),
        Err(_) => Err(Fault::illegal(format!("invalid list index [{name}]"), at)
            .because("number_format_exception", Some(format!("For input string: \"{name}\"")))),
    }
}

/// Where in the pattern its error is.
fn error_index(e: &str) -> u32 {
    let n = e.rfind(" near index ").and_then(|i| e[i + 12..].trim().parse().ok());
    n.unwrap_or(0)
}

fn op_name(op: Op) -> &'static str {
    match op {
        Op::Add => "addition",
        Op::Sub => "subtraction",
        Op::Mul => "multiplication",
        Op::Div => "division",
        Op::Rem => "remainder",
        Op::And => "bitwise and",
        Op::Or => "bitwise or",
        Op::Xor => "bitwise xor",
        Op::Shl => "left shift",
        Op::Shr => "right shift",
        Op::Ushr => "unsigned shift",
    }
}

fn operation(op: &'static str) -> &'static str {
    match op {
        "&&" => "boolean and",
        "||" => "boolean or",
        "==" => "equals",
        "===" => "reference equals",
        "!=" => "not equals",
        "!==" => "reference not equals",
        "<" => "less than",
        "<=" => "less than or equals",
        ">" => "greater than",
        ">=" => "greater than or equals",
        "=~" => "find",
        "==~" => "match",
        "?:" => "elvis",
        _ => Op::of(op).map_or(op, op_name),
    }
}

/// An expression that nothing is done with.
fn unused(e: &E) -> String {
    let result = |what: &str| format!("result not used from {what}");
    match &e.k {
        Ek::Null => "null constant not used".into(),
        Ek::Bool(b) => format!("boolean constant [{b}] not used"),
        Ek::Int(s) => format!("numeric constant [{s}] not used"),
        Ek::Dec(s) => format!("decimal constant [{s}] not used"),
        Ek::Str(s) => format!("string constant [{s}] not used"),
        Ek::Regex(p, f) => format!("regex constant [{p}] with flags [{f}] not used"),
        Ek::Name(n) => format!("variable [{n}] not used"),
        Ek::Dot(..) => "result of dot operator [.] not used".into(),
        Ek::Brace(..) => "result of brace operator not used".into(),
        Ek::List(_) => result("list initializer"),
        Ek::Map(_) => result("map initializer"),
        Ek::NewArray(..) | Ek::ArrayOf(..) => result("new array"),
        Ek::Un("!", _) => result("boolean not operation [!]"),
        Ek::Un("~", _) => result("bitwise not operation [~]"),
        Ek::Un(op, _) => result(&format!("{} operation [{op}]", operation(op))),
        Ek::Tern(..) => result("conditional operation [?:]"),
        Ek::Bin(op, ..) => result(&format!("{} operation [{op}]", operation(op))),
        Ek::Cast(t, _) => result(&format!("explicit cast with target type [{t}]")),
        Ek::Is(_, t) => result(&format!("instanceof with target type [{t}]")),
        _ => result("this expression"),
    }
}

/// An expression nothing can be put in.
fn written(e: &E) -> String {
    match &e.k {
        Ek::Null => "null constant".into(),
        Ek::Bool(b) => format!("boolean constant [{b}]"),
        Ek::Int(s) => format!("numeric constant [{s}]"),
        Ek::Dec(s) => format!("decimal constant [{s}]"),
        Ek::Str(s) => format!("string constant [{s}]"),
        Ek::Regex(p, f) => format!("regex constant [{p}] with flags [{f}]"),
        Ek::Call(_, name, args, _) => format!("method call [{name}/{}]", args.len()),
        Ek::Own(name, args) => format!("function call [{name}/{}]", args.len()),
        Ek::New(t, args) => format!("new object with constructor [{t}/{}]", args.len()),
        Ek::List(_) => "list initializer".into(),
        Ek::Map(_) => "map initializer".into(),
        Ek::Un("!", _) => "boolean not operation [!]".into(),
        Ek::Un("~", _) => "bitwise not operation [~]".into(),
        Ek::Un(op, _) => format!("{} operation [{op}]", operation(op)),
        Ek::Tern(..) => "conditional operation [?:]".into(),
        Ek::Bin(op, ..) => format!("{} operation [{op}]", operation(op)),
        Ek::Cast(t, _) => format!("an explicit cast with target type [{t}]"),
        Ek::Is(_, t) => format!("instanceof with target type [{t}]"),
        _ => "this expression".into(),
    }
}
