//! What is found out only when a script runs: the class of a value, the method a name stands for, and whether a value is
//! what is wanted.
use std::rc::Rc;
use std::sync::OnceLock;

use super::fault::{thrown, thrown_in, NO_REASON};
use super::ir::{Closure, Conv, Func, Site};
use super::misc::Obj;
use super::run::Run;
use super::types::{table, Class, Member, Prim, Ty};
use super::*;

type Face = Option<&'static Class>;

/// A function that is a value, with the interface it is given as where that is known.
pub enum Fun {
    Closure {
        code: Rc<Closure>,
        funcs: Rc<Vec<Func>>,
        /// the variables around it, by their places in it
        taken: Vec<(u32, V)>,
        class: Face,
    },
    /// a function of the script
    Own(Rc<Vec<Func>>, u32, Rc<str>, Face),
    /// `String::length`
    Method(Ty, Rc<str>, Face),
    /// `x::length`
    Bound(V, Rc<str>, Face),
    /// `Comparator.naturalOrder()`, and `true`: the other way round
    Natural(bool),
    Reversed(V),
    /// by what a function makes of the values, in an order
    Keyed(V, Option<V>),
    Then(V, V),
    /// `true`: nulls come first
    Nulls(bool, Option<V>),
    /// the keys (`true`) or values of entries
    Entry(bool, Option<V>),
    /// `g(f(x))`
    Chain(V, V, Face),
    /// one after the other, of the same. (These keep what they are told to be: what they are made of may be made of
    /// others itself, and so on.)
    Both(V, V, Face),
    And(V, V, Face),
    Or(V, V, Face),
    Not(V, Face),
    Equal(V),
    Identity,
    /// `BinaryOperator.minBy`, and `true`: `maxBy`
    Best(bool, V),
    Matches(Rc<regex::Regex>),
}

impl std::fmt::Debug for Fun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("function")
    }
}

impl Fun {
    /// Shows `f` what it is made of. (Every kind is named here: one more has to say what it holds.)
    pub fn inner(&self, f: &mut dyn FnMut(&V)) {
        match self {
            Fun::Closure { taken, .. } => taken.iter().for_each(|t| f(&t.1)),
            Fun::Bound(a, ..) | Fun::Reversed(a) | Fun::Not(a, _) | Fun::Equal(a) | Fun::Best(_, a) => f(a),
            Fun::Then(a, b) | Fun::Chain(a, b, _) | Fun::Both(a, b, _) | Fun::And(a, b, _) | Fun::Or(a, b, _) => {
                f(a);
                f(b);
            }
            Fun::Keyed(a, b) => {
                f(a);
                b.iter().for_each(f);
            }
            Fun::Nulls(_, b) | Fun::Entry(_, b) => b.iter().for_each(f),
            Fun::Own(..) | Fun::Method(..) | Fun::Natural(_) | Fun::Identity | Fun::Matches(_) => {}
        }
    }

    pub fn face(&self) -> Face {
        match self {
            Fun::Closure { class, .. } => *class,
            Fun::Own(.., c) | Fun::Method(_, _, c) | Fun::Bound(_, _, c) => *c,
            Fun::Natural(_) | Fun::Reversed(_) | Fun::Keyed(..) | Fun::Then(..) | Fun::Nulls(..) | Fun::Entry(..) => {
                table().full("java.util.Comparator").class()
            }
            Fun::Equal(_) | Fun::Matches(_) => table().full("java.util.function.Predicate").class(),
            Fun::And(.., face) | Fun::Or(.., face) | Fun::Not(_, face) | Fun::Chain(.., face) | Fun::Both(.., face) => {
                *face
            }
            Fun::Identity => table().full("java.util.function.UnaryOperator").class(),
            Fun::Best(..) => table().full("java.util.function.BinaryOperator").class(),
        }
    }

    pub fn class_name(&self) -> String {
        "org.elasticsearch.painless.PainlessScript$Script$$Lambda".into()
    }
}

impl Holds for Fun {
    fn take_inner(&mut self) -> Vec<V> {
        let mut out = Vec::new();
        self.inner(&mut |v| {
            if v.is_container() {
                out.push(v.clone())
            }
        });
        // (what held them goes first, so that these are the last)
        *self = Fun::Identity;
        out
    }
}

// ---------------------------------------------------------------------------------------------------------
// classes

/// The places of the usual classes.
struct Usual {
    boxes: [Ty; 9],
    string: Ty,
    array_list: Ty,
    list: Ty,
    hash_map: Ty,
    linked_map: Ty,
    tree_map: Ty,
    map: Ty,
    ordered_map: Ty,
    hash_set: Ty,
    linked_set: Ty,
    tree_set: Ty,
    set: Ty,
    ordered_set: Ty,
    collection: Ty,
    entry: Ty,
    zoned: Ty,
    big: Ty,
    object: Ty,
}

fn usual() -> &'static Usual {
    static ALL: OnceLock<Usual> = OnceLock::new();
    ALL.get_or_init(|| {
        let t = |n: &str| table().full(n);
        Usual {
            boxes: types::known().boxes,
            string: t("java.lang.String"),
            array_list: t("java.util.ArrayList"),
            list: t("java.util.List"),
            hash_map: t("java.util.HashMap"),
            linked_map: t("java.util.LinkedHashMap"),
            tree_map: t("java.util.TreeMap"),
            map: t("java.util.Map"),
            ordered_map: t("java.util.NavigableMap"),
            hash_set: t("java.util.HashSet"),
            linked_set: t("java.util.LinkedHashSet"),
            tree_set: t("java.util.TreeSet"),
            set: t("java.util.Set"),
            ordered_set: t("java.util.NavigableSet"),
            collection: t("java.util.Collection"),
            entry: t("java.util.Map.Entry"),
            zoned: t("java.time.ZonedDateTime"),
            big: t("java.math.BigInteger"),
            object: t("java.lang.Object"),
        }
    })
}

/// The class whose methods a value has. (`null` is of `Object`.)
pub fn class(v: &V) -> Ty {
    let u = usual();
    let p = |p: Prim| u.boxes[p as usize];
    match v {
        V::Bool(_) => p(Prim::Bool),
        V::Int(_) => p(Prim::Long),
        V::I32(_) => p(Prim::Int),
        V::I16(_) => p(Prim::Short),
        V::I8(_) => p(Prim::Byte),
        V::Char(_) => p(Prim::Char),
        V::Num(_) => p(Prim::Double),
        V::F32(_) => p(Prim::Float),
        V::Big(_) => u.big,
        V::Str(_) => u.string,
        V::List(l) => match l.kind() {
            Kind::Usual => u.array_list,
            Kind::Fixed => u.list,
            _ => table().full(v.class_name()),
        },
        V::Map(m) => match (m.kind(), m.borrow().order()) {
            (Kind::Fixed, o) if o.is_sorted() => u.ordered_map,
            (Kind::Fixed, _) => u.map,
            (Kind::Usual, Order::Hash(_)) => u.hash_map,
            (Kind::Usual, Order::Put) => u.linked_map,
            (Kind::Usual, Order::Sorted | Order::Reversed) => u.tree_map,
            (Kind::Point, _) => table().full(POINT),
            _ => table().full(v.class_name()),
        },
        V::Set(s) => match (s.kind(), s.borrow().order()) {
            (Kind::Fixed, o) if o.is_sorted() => u.ordered_set,
            (Kind::Fixed, _) => u.set,
            (_, Order::Hash(_)) => u.hash_set,
            (_, Order::Put) => u.linked_set,
            (_, Order::Sorted | Order::Reversed) => u.tree_set,
        },
        V::View(_, Part::Values) => u.collection,
        V::View(m, Part::Keys) if m.borrow().order().is_sorted() => u.ordered_set,
        V::View(..) => u.set,
        V::Entry(_) => u.entry,
        V::Time(t) if matches!(**t, Time::Zoned(..)) => u.zoned,
        V::Doc(_) => u.map,
        V::Arr(_, t) => *t,
        V::Fn(f) => f
            .borrow()
            .face()
            .map_or(u.object, |c| table().full(&c.name.replace('$', "."))),
        V::Obj(o) => table().full(&o.borrow().class_name().replace('$', ".")),
        V::Null => u.object,
        v => match table().full(&v.class_name().replace('$', ".")) {
            Ty::OTHER => u.object,
            t => t,
        },
    }
}

pub fn is(v: &V, ty: Ty) -> bool {
    if ty.is_def() || ty == Ty::OTHER || ty == usual().object {
        return true;
    }
    if let V::Arr(_, t) = v {
        // (an array of objects is one of whatever these are)
        let (of, to) = (Ty(t.0, 0), Ty(ty.0, 0));
        let any = to.is_def() || to == usual().object;
        return *t == ty
            || match ty.1 {
                0 => false,
                n if n < t.1 => any,
                n if n > t.1 || of.prim().is_some() || to.prim().is_some() => false,
                _ => any || table().extends(of, to),
            };
    }
    if let (V::Fn(f), Some(c)) = (v, ty.class()) {
        let fits = |x: &'static Class| std::ptr::eq(x, c) || table().extends(table().full(x.name), ty);
        return c.fun.is_some() && f.borrow().face().is_none_or(fits);
    }
    table().extends(class(v), ty)
}

/// What `instanceof` said before 1.4, when there was one kind of whole number and one of fractions.
pub fn was(v: &V, ty: Ty) -> bool {
    let u = usual();
    let b = |p: Prim| u.boxes[p as usize];
    match v {
        V::Int(_) | V::I32(_) => ty == b(Prim::Int) || ty == b(Prim::Long),
        V::Num(_) => ty == b(Prim::Float),
        V::Map(_) => ty == u.hash_map,
        V::Set(_) => ty == u.hash_set,
        V::Vals(_) | V::View(..) => ty == u.array_list || ty == u.list,
        _ => false,
    }
}

fn cannot(from: &str, to: &str) -> EsError {
    // (also the loaders of the classes are told of)
    let java = |n: &str| n.starts_with("java.");
    let place = match (java(from), java(to)) {
        (true, true) => format!("{from} and {to} are in module java.base of loader 'bootstrap'"),
        _ => format!("{from} and {to} are in different modules"),
    };
    thrown(
        "class_cast_exception",
        format!("class {from} cannot be cast to class {to} ({place})"),
    )
}

/// `v` is none of a class.
pub fn class_cast(v: &V, to: &str) -> EsError {
    let from = match v {
        V::Arr(..) => v.array_name(),
        v => v.java_name(),
    };
    cannot(&from, to)
}

pub fn class_cast_name(from: &str, to: &str) -> EsError {
    cannot(from, to)
}

pub fn no_method(v: &V, name: &str, n: usize) -> EsError {
    let of = match v {
        V::Obj(o) => match &*o.borrow() {
            Obj::Stream(s) => s.shown().into(),
            _ => v.type_name(),
        },
        _ => v.type_name(),
    };
    thrown(
        "illegal_argument_exception",
        format!("dynamic method [{of}, {name}/{n}] not found"),
    )
}

/// A type as Java writes it where it tells of a null.
pub fn told_type(ty: Ty) -> String {
    let n = match ty {
        t if t.is_def() || t == Ty::OTHER => "java.lang.Object".into(),
        t => full_name(t),
    };
    match n.as_str() {
        "java.lang.Object" | "java.lang.String" => n["java.lang.".len()..].into(),
        _ => n,
    }
}

/// `Number.intValue`: what makes a primitive of a box.
pub fn unboxing(p: Prim) -> String {
    match p {
        Prim::Bool => "Boolean.boolean".into(),
        Prim::Char => "Character.char".into(),
        p => format!("Number.{}", num::NAMES[p as usize]),
    }
}

/// `=~` and `matcher` of a pattern that is null, and of a text that is.
pub fn no_pattern() -> EsError {
    let what = "Cannot invoke \"java.util.regex.Pattern.matcher(java.lang.CharSequence)\" because \"receiver\" is null";
    thrown("null_pointer_exception", what)
}

pub fn no_text() -> EsError {
    let what = "Cannot invoke \"java.lang.CharSequence.length()\" because \"wrapped\" is null";
    thrown("null_pointer_exception", what)
}

/// What Java calls an array by what is in it.
pub fn array_kind(ty: Ty) -> &'static str {
    match ty.item().prim() {
        Some(Prim::Byte | Prim::Bool) => "byte/boolean",
        Some(p) => num::NAMES[p as usize],
        None => "object",
    }
}

/// `java.util.Map.get(Object)`
pub fn signature(m: &Member) -> String {
    let params: Vec<String> = m.params.iter().map(|p| told_type(*p)).collect();
    format!("{}.{}({})", told_type(Ty(m.of, 0)), m.name, params.join(", "))
}

/// A method of a null; `why`: where that is from.
pub fn null_call(m: &Member, why: &str) -> EsError {
    thrown(
        "null_pointer_exception",
        format!("Cannot invoke \"{}\"{why}", signature(m)),
    )
}

fn null_def(name: &str) -> EsError {
    thrown(
        "null_pointer_exception",
        format!("cannot access method/field [{name}] from a null def reference"),
    )
}

/// `===`
pub fn identical(a: &V, b: &V) -> EsResult<bool> {
    // (Java keeps one object of each small number)
    let small = |i: i64| (-128..128).contains(&i);
    Ok(match (a, b) {
        (V::Null, V::Null) => true,
        (V::Bool(x), V::Bool(y)) => x == y,
        (V::I32(x), V::I32(y)) => x == y && small(*x as i64),
        (V::Int(x), V::Int(y)) => x == y && small(*x),
        (V::I16(x), V::I16(y)) => x == y && small(*x as i64),
        (V::I8(x), V::I8(y)) => x == y,
        (V::Char(x), V::Char(y)) => x == y && *x < 128,
        // (what a script has written is one text wherever it stands: see [`check`])
        (V::Str(x), V::Str(y)) => Rc::ptr_eq(x, y),
        (V::Doc(x), V::Doc(y)) => Rc::ptr_eq(x, y),
        (V::Vals(x), V::Vals(y)) => Rc::ptr_eq(&x.0, &y.0) && (x.1, x.2) == (y.1, y.2),
        (V::Time(x), V::Time(y)) => Rc::ptr_eq(x, y),
        (V::Fn(x), V::Fn(y)) => x.same(y),
        (V::View(..), _) | (_, V::View(..)) => false,
        _ => a.home().is_some() && a.home() == b.home(),
    })
}

// ---------------------------------------------------------------------------------------------------------
// values as those of a type

/// The value in another type; `old`: what it replaces.
#[inline]
pub fn convert(c: Conv, v: V, old: &V, kept: bool) -> EsResult<V> {
    match c {
        Conv::To(p) => match v {
            V::Null => Err(thrown("null_pointer_exception", NO_REASON)),
            v => Ok(num::to(p, &v)),
        },
        Conv::Def(p, explicit, nullable) => {
            let (from, wanted) = match (num::prim_of(&v), &v) {
                (Some(a), _) if a == p => return Ok(v),
                (Some(a), _) if num::widens(a, p) || explicit && a > Prim::Bool && p > Prim::Bool => {
                    return Ok(num::to(p, &v))
                }
                (_, V::Null) if nullable => return Ok(v),
                (_, V::Null) => {
                    return Err(thrown(
                        "null_pointer_exception",
                        "Cannot invoke \"Object.getClass()\" because \"value\" is null",
                    ))
                }
                (_, V::Str(s)) if (explicit || kept) && p > Prim::Bool => {
                    let mut units = s.encode_utf16();
                    match (units.next(), units.next()) {
                        (Some(c), None) if p == Prim::Char => return Ok(V::Char(c)),
                        (Some(c), None) if kept => return Ok(num::to(p, &V::Char(c))),
                        _ if kept && explicit => return Ok(v),
                        _ => {}
                    }
                    (v.type_name(), num::NAMES[p as usize])
                }
                (Some(a), _) if kept && a > Prim::Bool && p > Prim::Bool => return Ok(num::to(p, &v)),
                (None, V::Big(_)) if explicit || kept || p == Prim::Double => return Ok(num::to(p, &v)),
                (Some(a), _) => (num::NAMES[a as usize].to_string(), num::NAMES[p as usize]),
                _ => (v.type_name(), num::NAMES[p as usize]),
            };
            let how = match (p, explicit) {
                (Prim::Bool, _) => "cannot cast",
                (_, true) => "cannot explicitly cast",
                _ => "cannot implicitly cast",
            };
            Err(thrown(
                "class_cast_exception",
                format!("{how} def [{from}] to {wanted}"),
            ))
        }
        Conv::Text(explicit) => match v {
            V::Null | V::Str(_) => Ok(v),
            V::Char(_) if explicit => Ok(V::str(v.text()?)),
            v => {
                let from = match num::prim_of(&v) {
                    Some(p) => num::NAMES[p as usize].to_string(),
                    None => v.type_name(),
                };
                let how = if explicit { "explicitly" } else { "implicitly" };
                Err(thrown(
                    "class_cast_exception",
                    format!("cannot {how} cast def [{from}] to java.lang.String"),
                ))
            }
        },
        Conv::Class(ty) => match &v {
            V::Null => Ok(v),
            _ if is(&v, ty) => Ok(faced(v, ty)),
            _ if kept && was(&v, ty) => Ok(v),
            _ => Err(class_cast(&v, &full_name(ty))),
        },
        Conv::Letter => match &v {
            V::Str(s) => {
                let mut units = s.encode_utf16();
                match (units.next(), units.next()) {
                    (Some(c), None) => Ok(V::Char(c)),
                    _ => Err(thrown(
                        "class_cast_exception",
                        "Cannot cast [java.lang.String] with length not equal to one to [char].",
                    )),
                }
            }
            _ => Err(thrown("null_pointer_exception", NO_REASON)),
        },
        Conv::Word => Ok(V::str(v.text()?)),
        Conv::Like => {
            let of = match (num::prim_of(old), old) {
                (Some(Prim::Bool), _) | (None, _) => match old {
                    V::Str(_) if !matches!(v, V::Str(_)) => {
                        return convert(Conv::Text(false), v, &V::Null, kept);
                    }
                    _ => return Ok(v),
                },
                (Some(p), _) => p,
            };
            match num::prim_of(&v) {
                Some(p) if p == of => Ok(v),
                Some(_) => Ok(num::to(of, &v)),
                None => convert(Conv::Def(of, true, false), v, &V::Null, kept),
            }
        }
    }
}

fn full_name(ty: Ty) -> String {
    match ty.class() {
        Some(c) => c.name.into(),
        None => ty.name(),
    }
}

/// A function given as one of an interface.
fn faced(v: V, ty: Ty) -> V {
    let (V::Fn(f), Some(c)) = (&v, ty.class()) else {
        return v;
    };
    if f.borrow().face().is_some() || c.fun.is_none() {
        return v;
    }
    let f = match &*f.borrow() {
        Fun::Closure { code, funcs, taken, .. } => Fun::Closure {
            code: code.clone(),
            funcs: funcs.clone(),
            taken: taken.clone(),
            class: Some(c),
        },
        Fun::Own(a, b, n, _) => Fun::Own(a.clone(), *b, n.clone(), Some(c)),
        Fun::Method(a, n, _) => Fun::Method(*a, n.clone(), Some(c)),
        Fun::Bound(a, n, _) => Fun::Bound(a.clone(), n.clone(), Some(c)),
        _ => return v.clone(),
    };
    V::fun(f)
}

/// A value for a parameter of a type, as Java makes one of what it gets: a number may widen, nothing else changes.
#[inline]
pub fn fitted(v: V, ty: Ty) -> EsResult<V> {
    if ty.is_def() || ty == Ty::OTHER {
        return Ok(v);
    }
    if let Some(p) = ty.prim() {
        return match num::prim_of(&v) {
            Some(a) if a == p => Ok(v),
            Some(a) if num::widens(a, p) => Ok(num::to(p, &v)),
            a => Err(unboxed(a.is_some() || matches!(v, V::Big(_)), &v, p)),
        };
    }
    match &v {
        V::Null => Ok(v),
        _ if is(&v, ty) => Ok(faced(v, ty)),
        _ => Err(thrown(
            "class_cast_exception",
            format!("Cannot cast {} to {}", v.java_name(), full_name(ty)),
        )),
    }
}

/// What Java says of a value that is no primitive of the type it is to be.
fn unboxed(number: bool, v: &V, p: Prim) -> EsError {
    let to = full_name(types::known().boxes[p as usize]);
    match v {
        V::Null => {
            let what = match p {
                Prim::Void | Prim::Bool | Prim::Char => "int",
                p => num::NAMES[p as usize],
            };
            thrown(
                "null_pointer_exception",
                format!(
                    "Cannot invoke \"java.lang.Number.{what}Value()\" because the return value of \
                     \"sun.invoke.util.ValueConversions.primitiveConversion(sun.invoke.util.Wrapper, Object, boolean)\" is null"
                ),
            )
        }
        v if number => thrown("class_cast_exception", format!("Cannot cast {} to {to}", v.java_name())),
        v => class_cast(v, "java.lang.Number"),
    }
}

/// What a value is as the number of places a shift goes.
pub fn places(v: &V) -> EsResult<i64> {
    match fitted(v.clone(), table().of_prim(Prim::Long))? {
        V::Int(i) => Ok(i),
        _ => Ok(0),
    }
}

/// `v` as a number of the type it is put together with another in.
pub fn as_number(v: &V, p: Prim) -> EsError {
    unboxed(true, v, p)
}

/// Whether Java would take an argument whose type is known for a parameter without asking for its value.
fn may_be(of: Ty, param: Ty) -> bool {
    let boxed = |p: Prim| types::known().boxes[p as usize];
    match (of.prim(), param.prim()) {
        _ if of.is_def() || param.is_def() || param == Ty::OTHER => true,
        (Some(a), Some(b)) => num::widens(a, b),
        (Some(a), None) => param.takes(boxed(a)),
        (None, Some(b)) => {
            of == usual().object
                || (0..9).any(|i| of == types::known().boxes[i] && i > 0) && of.takes(of) && {
                    let a = types::known().boxes.iter().position(|x| *x == of).unwrap_or(0);
                    a == b as usize || (2..b as usize).contains(&a) && b != Prim::Char
                }
                || boxed(b) != of && of.takes(boxed(b))
        }
        (None, None) => true,
    }
}

// ---------------------------------------------------------------------------------------------------------
// members by name

/// `v.name(args)` where the type of `v` is not known.
pub fn by_name(run: &mut Run, v: &V, name: &Rc<str>, a: &[V], types: &[Ty], site: &Site, var: bool) -> EsResult<V> {
    if matches!(v, V::Null) {
        return Err(null_def(name));
    }
    // (what is done for every row of a segment)
    if let (V::Set(s), "add", [x]) = (v, &**name, a) {
        if s.kind() == Kind::Usual && !matches!(x, V::Fn(_)) {
            return coll::add(run, v, x.clone()).map(V::Bool);
        }
    }
    let ty = class(v);
    let m = match site.0.get() {
        Some((t, m)) if t == ty => m,
        _ => {
            let m = match ty.1 {
                0 => table().method(ty, name, a.len(), run.mask),
                _ => table().method(usual().object, name, a.len(), run.mask),
            };
            site.0.set(Some((ty, m)));
            m
        }
    };
    let Some(m) = m else {
        if let V::Fn(f) = v {
            if f.borrow().face().is_none() {
                return run.call(v, a);
            }
        }
        if run.kept {
            if let Some(v) = lib::kept(run, v, name, a)? {
                return Ok(v);
            }
        }
        return Err(no_method(v, name, a.len()));
    };
    // (what fits as it is needs no copy)
    let fits = |v: &V, p: Ty| match p.prim() {
        Some(p) => num::prim_of(v) == Some(p),
        None => {
            p.is_def()
                || p == Ty::OTHER
                || matches!(v, V::Null)
                || p == usual().string && matches!(v, V::Str(_))
                || p == usual().object
                    && matches!(
                        v,
                        V::Str(_) | V::Int(_) | V::I32(_) | V::Num(_) | V::Set(_) | V::List(_)
                    )
        }
    };
    let known = |t: &Ty, p: Ty| t.is_def() || may_be(*t, p);
    if !types.iter().zip(&m.params).all(|(t, p)| known(t, *p)) {
        return Err(wrong_type(m, types));
    }
    if !run.kept {
        for (x, p) in a.iter().zip(&m.params) {
            if let V::Fn(f) = x {
                refers(&f.borrow(), *p, run.mask)?;
            }
        }
    }
    if a.iter().zip(&m.params).all(|(v, p)| fits(v, *p)) {
        return lib::method(run, v, m, a, var);
    }
    let mut given = Vec::with_capacity(a.len());
    for (x, p) in a.iter().zip(&m.params) {
        given.push(match fitted(x.clone(), *p) {
            Ok(x) => x,
            Err(e) if run.kept => match lib::kept(run, v, name, a)? {
                Some(v) => return Ok(v),
                None => return Err(e),
            },
            Err(e) => return Err(e),
        });
    }
    lib::method(run, v, m, &given, var)
}

/// A function written as an argument of a call whose method is found only now has to be one of what is wanted there.
fn refers(f: &Fun, to: Ty, mask: u64) -> EsResult<()> {
    let short = |t: Ty| t.name().rsplit('.').next().unwrap_or_default().to_string();
    let (name, given) = match f {
        Fun::Closure { code, class: None, .. } => (format!("this::lambda$synthetic${}", code.n), code.params.len()),
        Fun::Own(funcs, i, name, None) => (format!("this::{name}"), funcs[*i as usize].params.len()),
        Fun::Method(t, name, None) => (format!("{}::{name}", short(*t)), usize::MAX),
        Fun::Bound(v, name, None) => (format!("{}::{name}", short(class(v))), usize::MAX),
        _ => return Ok(()),
    };
    let Some(m) = table().function(to).filter(|_| !to.is_def()) else {
        let to = if to == usual().object || to == Ty::OTHER {
            "def".into()
        } else {
            to.name()
        };
        return Err(thrown(
            "illegal_argument_exception",
            format!("cannot convert function reference [{name}] to a non-functional interface [{to}]"),
        ));
    };
    let n = m.params.len();
    let found = match f {
        Fun::Method(t, name, _) => super::run::refers(*t, name, n, mask),
        Fun::Bound(v, name, _) => table().method(class(v), name, n, mask).is_some(),
        _ => given == n,
    };
    let why = match f {
        Fun::Method(..) | Fun::Bound(..) => "",
        _ => " due to an incorrect number of arguments",
    };
    match found {
        true => Ok(()),
        false => Err(thrown(
            "illegal_argument_exception",
            format!(
                "function reference [{name}/{n}] matching [{}, {}/{n}] not found{why}",
                to.name(),
                m.name
            ),
        )),
    }
}

fn wrong_type(m: &Member, types: &[Ty]) -> EsError {
    let short = |t: Ty| {
        let n = if t.is_def() { "Object".into() } else { t.name() };
        n.rsplit('.').next().unwrap_or_default().to_string()
    };
    let list = |l: &[Ty]| l.iter().map(|t| short(*t)).collect::<Vec<_>>().join(",");
    let of = match short(Ty(m.of, 0)) {
        // (which has it from the class above)
        s if s == "LongDocValuesField" => "AbstractLongDocValuesField".into(),
        s => s,
    };
    let sep = if m.params.is_empty() { "" } else { "," };
    thrown(
        "wrong_method_type_exception",
        format!(
            "cannot convert MethodHandle({of}{sep}{}){} to (Object{sep}{})Object",
            list(&m.params),
            short(m.ret),
            list(types)
        ),
    )
}

/// `v.name`
/// `x.name`; `site`: where the getter of the class that came last is.
pub fn get(run: &mut Run, v: &V, name: &Rc<str>, site: Option<&Site>) -> EsResult<V> {
    match v {
        V::Null => return Err(null_def(name)),
        // (no map has such a getter but `isEmpty`)
        V::Map(m) if &**name != "empty" && !is_point(m) => return entry(m, &Key::Str(name.clone())),
        V::Doc(d) if &**name != "empty" => return doc_field(d, name),
        V::Arr(l, _) if &**name == "length" => return Ok(V::I32(l.borrow().len() as i32)),
        V::Arr(..) => return kept_get(run, v, name),
        // (`doc['n'].value` where `doc['n']` is a number: see [`crate::scriptdoc`])
        V::Num(_) if &**name == "value" && matches!(&run.doc, V::Doc(d) if d.0.plain()) => return Ok(v.clone()),
        _ => {}
    }
    let ty = class(v);
    let m = match site.and_then(|s| s.0.get()) {
        Some((t, m)) if t == ty => m,
        _ => {
            let m = table().getter(ty, name, run.mask);
            if let Some(s) = site {
                s.0.set(Some((ty, m)));
            }
            m
        }
    };
    if let Some(m) = m {
        return lib::method(run, v, m, &[], false);
    }
    match v {
        V::Map(m) => entry(m, &Key::Str(name.clone())),
        V::Doc(d) => doc_field(d, name),
        _ if is(v, usual().list) => match name.parse::<i32>() {
            Ok(i) => at(run, v, &V::I32(i)),
            Err(_) => match kept_get(run, v, name) {
                Ok(v) => Ok(v),
                Err(_) => Err(thrown(
                    "illegal_argument_exception",
                    format!("Illegal list shortcut value [{name}]."),
                )),
            },
        },
        _ => kept_get(run, v, name),
    }
}

fn is_point(m: &Shared<Table<V>>) -> bool {
    m.kind() == Kind::Point
}

fn kept_get(run: &mut Run, v: &V, name: &Rc<str>) -> EsResult<V> {
    if run.kept {
        if let Some(v) = lib::kept_get(v, name)? {
            return Ok(v);
        }
    }
    Err(thrown(
        "illegal_argument_exception",
        format!("dynamic getter [{}, {name}] not found", v.type_name()),
    ))
}

/// The value of `k` in the map `m`.
pub fn entry(m: &Shared<Table<V>>, k: &Key) -> EsResult<V> {
    let m = m.borrow();
    m.takes(k, false)?;
    Ok(m.at(k).cloned().unwrap_or(V::Null))
}

pub fn unseen(name: &str) -> EsError {
    EsError::unsupported(format!(
        "reading the field [{name}] through [doc] by a name that is neither in the script nor in its parameters"
    ))
}

pub fn unmapped(name: &str) -> EsError {
    thrown(
        "illegal_argument_exception",
        format!("No field found for [{name}] in mapping"),
    )
}

/// The field `name` of the row a script is at; an error where the mapping has no such one.
pub fn doc_field(d: &Rc<Doc>, name: &str) -> EsResult<V> {
    match d.0.field(name)? {
        Some(f) if d.0.plain() => Ok(d.0.value(f, 0)),
        Some(f) => Ok(V::Vals(Vals(d.clone(), f, Read::Doc))),
        None => Err(unmapped(name)),
    }
}

/// The place an index stands for: one below zero counts from the end.
pub fn index(i: i64, len: usize, array: bool) -> EsResult<usize> {
    let i = if i < 0 { i + len as i64 } else { i };
    if i < 0 || i as usize >= len {
        return Err(outside(i, len, array));
    }
    Ok(i as usize)
}

pub fn outside(i: i64, len: usize, array: bool) -> EsError {
    let what = format!("Index {i} out of bounds for length {len}");
    match array {
        true => thrown("array_index_out_of_bounds_exception", what),
        false => thrown_in(
            "index_out_of_bounds_exception",
            what,
            &[
                "java.base/jdk.internal.util.Preconditions.outOfBounds(Preconditions.java:100)",
                "java.base/jdk.internal.util.Preconditions.outOfBoundsCheckIndex(Preconditions.java:106)",
                "java.base/jdk.internal.util.Preconditions.checkIndex(Preconditions.java:302)",
                "java.base/java.util.Objects.checkIndex(Objects.java:365)",
                "java.base/java.util.ArrayList.get(ArrayList.java:428)",
            ],
        ),
    }
}

fn index_of(run: &Run, i: &V) -> EsResult<i64> {
    match i {
        V::I32(i) => Ok(*i as i64),
        V::Int(i) if run.kept => Ok(*i),
        V::Num(x) if run.kept && x.fract() == 0.0 => Ok(*x as i64),
        i => match fitted(i.clone(), table().of_prim(Prim::Int))? {
            V::I32(i) => Ok(i as i64),
            _ => Ok(0),
        },
    }
}

/// Whether `v` has places like `i`; `ty`: what is known of the type of `i`.
pub fn indexed(v: &V, i: &V, ty: Ty, kept: bool) -> EsResult<()> {
    let of = match v {
        V::Null => return Err(null_def("normalizeIndex")),
        V::Map(_) | V::Doc(_) => return Ok(()),
        V::Str(_) if kept => return Ok(()),
        V::List(_) | V::Vals(_) => "List".to_string(),
        V::Arr(_, t) => t.name().rsplit('.').next().unwrap_or_default().to_string(),
        v => return Err(no_array(v)),
    };
    let int = table().of_prim(Prim::Int);
    if kept || ty == int {
        return Ok(());
    }
    if !ty.is_def() && ty != usual().object && ty != types::known().boxes[Prim::Int as usize] {
        let n = ty.name();
        let n = n.rsplit('.').next().unwrap_or_default();
        return Err(thrown(
            "wrong_method_type_exception",
            format!("cannot convert MethodHandle({of},int)int to (Object,{n}){n}"),
        ));
    }
    fitted(i.clone(), int).map(drop)
}

/// `v[i]`
pub fn at(run: &mut Run, v: &V, i: &V) -> EsResult<V> {
    match v {
        V::Map(m) => entry(m, &i.key()?),
        V::List(l) => {
            let i = index_of(run, i)?;
            let l = l.borrow();
            Ok(l[index(i, l.len(), false)?].clone())
        }
        V::Arr(l, _) => {
            let i = index_of(run, i)?;
            let l = l.borrow();
            Ok(l[index(i, l.len(), true)?].clone())
        }
        V::Doc(d) => match i {
            V::Str(name) => doc_field(d, name),
            i => Err(fitted(i.clone(), usual().string).err().unwrap_or_else(|| unmapped(""))),
        },
        V::Vals(d) => {
            let i = index_of(run, i)?;
            let i = if i < 0 { i + d.len() as i64 } else { i };
            coll::doc_value(d, i)
        }
        V::Null => Err(thrown(
            "null_pointer_exception",
            "Cannot invoke \"Object.getClass()\" because \"value\" is null",
        )),
        V::Str(s) if run.kept => {
            work_checked(s.len() / PIECE)?;
            let chars: Vec<char> = s.chars().collect();
            let i = index_of(run, i)?;
            Ok(V::str(chars[index(i, chars.len(), false)?].to_string()))
        }
        v => Err(no_array(v)),
    }
}

fn no_array(v: &V) -> EsError {
    thrown(
        "illegal_argument_exception",
        format!(
            "Attempting to address a non-array-like type [{}] as an array.",
            v.type_name()
        ),
    )
}

/// `v[key] = x`, `v.name = x`; `var`: `v` is what a variable holds.
pub fn put(run: &mut Run, v: &V, key: &V, x: V, named: bool, var: bool) -> EsResult<()> {
    match v {
        V::Map(m) => {
            m.open()?;
            let key = key.key()?;
            grown_unless(m.borrow().len(), "map", || m.borrow().at(&key).is_some())?;
            m.borrow().takes(&key, true)?;
            host::ctx_put(run, m, &key, &x)?;
            let mut m = m.putting(v.alone(var), [&x])?;
            m.insert(key, x);
            Ok(())
        }
        V::List(_) | V::Arr(..) => {
            let i = match named {
                false => index_of(run, key)?,
                true => {
                    let V::Str(s) = key else { return Err(no_array(v)) };
                    match (v, s.parse::<i32>()) {
                        (V::List(_), Ok(i)) => i as i64,
                        (V::List(_), _) => {
                            return Err(thrown(
                                "illegal_argument_exception",
                                format!("Illegal list shortcut value [{s}]."),
                            ))
                        }
                        _ => return Err(no_setter(v, s)),
                    }
                }
            };
            match v {
                V::List(l) => {
                    l.open()?;
                    let i = index(i, l.borrow().len(), false)?;
                    let mut l = l.putting(v.alone(var), [&x])?;
                    l[i] = x;
                }
                V::Arr(l, ty) => {
                    let x = fitted(x, ty.item())?;
                    let i = index(i, l.borrow().len(), true)?;
                    let mut l = l.putting(v.alone(var), [&x])?;
                    l[i] = x;
                }
                _ => {}
            }
            Ok(())
        }
        V::Null if named => Err(null_def(&key.text()?)),
        V::Null => Err(thrown(
            "null_pointer_exception",
            "Cannot invoke \"Object.getClass()\" because \"value\" is null",
        )),
        V::Vals(_) => Err(thrown("unsupported_operation_exception", "doc values are unmodifiable")),
        V::Doc(_) => Err(thrown("unsupported_operation_exception", NO_REASON)),
        v if named => {
            let name = key.text()?;
            match table().setter(class(v), &name, run.mask) {
                Some(m) => {
                    let x = fitted(x, m.params[0])?;
                    lib::method(run, v, m, &[x], var).map(drop)
                }
                None => Err(no_setter(v, &name)),
            }
        }
        v => Err(no_array(v)),
    }
}

fn no_setter(v: &V, name: &str) -> EsError {
    thrown(
        "illegal_argument_exception",
        format!("dynamic setter [{}, {name}] not found", v.type_name()),
    )
}

/// `new int[2][3]`
pub fn array(ty: Ty, sizes: &[V]) -> EsResult<V> {
    super::stack()?;
    let n = sizes.first().and_then(num::int).unwrap_or(0);
    if let Some(n) = sizes.iter().filter_map(num::int).find(|n| *n < 0) {
        return Err(thrown("negative_array_size_exception", n.to_string()));
    }
    let n = n as usize;
    if n > limits().len {
        grown(n, "array")?;
    }
    copied(n)?;
    let mut out = Vec::with_capacity(n);
    match &sizes[1..] {
        [] => out.resize(n, check::unset(ty.item())),
        rest => {
            for _ in 0..n {
                out.push(array(ty.item(), rest)?);
            }
        }
    }
    Ok(V::arr(out, ty))
}

// ---------------------------------------------------------------------------------------------------------
// functions made by Java

/// The order two values have by a comparator; `None`: their own.
pub fn compared(run: &mut Run, by: Option<&V>, a: &V, b: &V) -> EsResult<std::cmp::Ordering> {
    match by {
        None | Some(V::Null) => natural_or_kept(run, a, b),
        // (only the order is asked for)
        Some(V::Fn(f)) if matches!(&*f.borrow(), Fun::Natural(_)) => match &*f.borrow() {
            Fun::Natural(true) => natural_or_kept(run, b, a),
            _ => natural_or_kept(run, a, b),
        },
        Some(f) => Ok(run.int_of(f, &[a.clone(), b.clone()])?.cmp(&0)),
    }
}

/// What a comparator says of the two: its own number, which is more than which of them comes first.
fn told(run: &mut Run, by: Option<&V>, a: &V, b: &V) -> EsResult<i32> {
    if let Some(f) = by.filter(|f| !matches!(f, V::Null)) {
        return run.int_of(f, &[a.clone(), b.clone()]);
    }
    let order = natural_or_kept(run, a, b)?;
    let (x, y) = match (a, b) {
        _ if order.is_eq() || run.kept => return Ok(order as i32),
        (V::Char(x), V::Char(y)) => (*x as i32, *y as i32),
        (V::I16(x), V::I16(y)) => (*x as i32, *y as i32),
        (V::I8(x), V::I8(y)) => (*x as i32, *y as i32),
        (V::Str(x), _) => {
            let n = text::call(run, x, "compareTo", std::slice::from_ref(b))?;
            return Ok(n.as_ref().and_then(num::int).unwrap_or(0) as i32);
        }
        (V::Time(t), _) => {
            let n = t.call("compareTo", std::slice::from_ref(b))?;
            return Ok(n.as_ref().and_then(num::int).unwrap_or(order as i64) as i32);
        }
        _ => return Ok(order as i32),
    };
    Ok(x - y)
}

fn natural_or_kept(run: &Run, a: &V, b: &V) -> EsResult<std::cmp::Ordering> {
    match run.kept {
        true => compare(a, b),
        false => natural(a, b),
    }
}

/// Calls what is neither a lambda nor a function of the script.
pub fn java(run: &mut Run, f: &Fun, a: &[V]) -> EsResult<V> {
    let pair = || match a {
        [x, y] => Ok((x, y)),
        _ => Err(no_method(&V::Null, "compare", a.len())),
    };
    Ok(match f {
        Fun::Method(ty, name, _) => return referred(run, *ty, name, a),
        Fun::Bound(v, name, _) => return by_name(run, v, name, a, &vec![Ty::DEF; a.len()], &Site::default(), false),
        Fun::Natural(back) => {
            let (x, y) = pair()?;
            V::I32(match back {
                true => told(run, None, y, x)?,
                false => told(run, None, x, y)?,
            })
        }
        Fun::Reversed(f) => {
            let (x, y) = pair()?;
            run.call(f, &[y.clone(), x.clone()])?
        }
        Fun::Keyed(key, by) => {
            let (x, y) = pair()?;
            let (x, y) = (
                run.call(key, std::slice::from_ref(x))?,
                run.call(key, std::slice::from_ref(y))?,
            );
            V::I32(told(run, by.as_ref(), &x, &y)?)
        }
        Fun::Then(f, g) => match run.int_of(f, a)? {
            0 => run.call(g, a)?,
            n => V::I32(n),
        },
        Fun::Nulls(first, by) => {
            let (x, y) = pair()?;
            let end = if *first { -1 } else { 1 };
            match (x, y) {
                (V::Null, V::Null) => V::I32(0),
                (V::Null, _) => V::I32(end),
                (_, V::Null) => V::I32(-end),
                _ => match by {
                    Some(f) => run.call(f, a)?,
                    None => V::I32(0),
                },
            }
        }
        Fun::Entry(keys, by) => {
            let (x, y) = pair()?;
            let part = |v: &V| match v {
                V::Entry(e) if *keys => Ok(e.borrow().key.clone()),
                V::Entry(e) => Ok(e.borrow().now()),
                v => Err(class_cast(v, "java.util.Map$Entry")),
            };
            V::I32(told(run, by.as_ref(), &part(x)?, &part(y)?)?)
        }
        Fun::Chain(f, g, _) => {
            let v = run.call(f, a)?;
            run.call(g, &[v])?
        }
        Fun::Both(f, g, _) => {
            run.call(f, a)?;
            run.call(g, a)?
        }
        Fun::And(f, g, _) => V::Bool(run.test(f, a)? && run.test(g, a)?),
        Fun::Or(f, g, _) => V::Bool(run.test(f, a)? || run.test(g, a)?),
        Fun::Not(f, _) => V::Bool(!run.test(f, a)?),
        Fun::Equal(v) => V::Bool(same(v, a.first().unwrap_or(&V::Null))?),
        Fun::Identity => a.first().cloned().unwrap_or(V::Null),
        Fun::Best(most, by) => {
            let (x, y) = pair()?;
            let o = compared(run, Some(by), x, y)?;
            match if *most { o.is_ge() } else { o.is_le() } {
                true => x.clone(),
                false => y.clone(),
            }
        }
        Fun::Matches(re) => {
            let s = a.first().filter(|s| !matches!(s, V::Null));
            let s = s.ok_or_else(no_text)?.text()?;
            V::Bool(regex::Matcher::new(re.clone(), &s)?.find()?)
        }
        Fun::Closure { .. } | Fun::Own(..) => V::Null,
    })
}

/// `Class::name` with its arguments.
fn referred(run: &mut Run, ty: Ty, name: &Rc<str>, a: &[V]) -> EsResult<V> {
    let t = table();
    let given = |a: &[V], m: &Member| -> EsResult<Vec<V>> {
        a.iter().zip(&m.params).map(|(v, p)| fitted(v.clone(), *p)).collect()
    };
    if &**name == "new" {
        if ty.1 > 0 {
            return array(
                ty,
                &[fitted(a.first().cloned().unwrap_or(V::Null), t.of_prim(Prim::Int))?],
            );
        }
        if let Some(m) = t.maker(ty, a.len(), run.mask) {
            return lib::made(run, m, &given(a, m)?, u32::MAX);
        }
    }
    if let Some(m) = t.fixed(ty, name, a.len(), run.mask) {
        return lib::fixed(run, m, &given(a, m)?);
    }
    if let [of, rest @ ..] = a {
        if matches!(of, V::Null) {
            return Err(thrown("null_pointer_exception", NO_REASON));
        }
        if let Some(m) = t.method(ty, name, rest.len(), run.mask) {
            if !is(of, ty) {
                return Err(class_cast(of, &full_name(ty)));
            }
            return lib::method(run, of, m, &given(rest, m)?, false);
        }
    }
    Err(thrown(
        "illegal_argument_exception",
        format!(
            "function reference [{}::{name}/{}] matching [java.util.function.Function, apply/1] not found",
            ty.name(),
            a.len()
        ),
    ))
}
