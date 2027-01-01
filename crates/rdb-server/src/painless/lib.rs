//! The methods and functions of Java's classes that a script may use: which of the modules has them, and those of the
//! small classes (numbers, `Math`, comparators and other functions).
use std::cmp::Ordering;

use super::call::Fun;
use super::fault::{thrown, NO_REASON};
use super::misc::{java_max, java_min, Obj};
use super::run::Run;
use super::types::{table, Class, Member, Prim};
use super::*;

pub fn class_of(m: &Member) -> &'static str {
    table().classes[m.of as usize].name
}

fn simple(class: &str) -> &str {
    class.rsplit('.').next().unwrap_or(class)
}

/// One that is allowed and is not here.
#[cold]
pub fn missing(m: &Member) -> EsError {
    EsError::unsupported(format!("[{}.{}] in a script", class_of(m).replace('$', "."), m.name))
}

/// The value as the type a method tells.
fn returned(v: V, m: &Member) -> V {
    match m.ret.prim() {
        Some(p) if p != Prim::Void && num::prim_of(&v) != Some(p) && !matches!(v, V::Null) => num::to(p, &v),
        _ => v,
    }
}

fn hash_keys<T>(t: &Table<T>) -> EsResult<i32> {
    t.all().try_fold(0i32, |h, (k, _)| {
        work_checked(1 + k.text_len() / PIECE)?;
        Ok(h.wrapping_add(k.java_hash()))
    })
}

/// `hashCode`, of a value and all that is in it.
pub fn hash(v: &V) -> EsResult<i32> {
    stack()?;
    let list = |l: &[V]| -> EsResult<i32> {
        l.iter()
            .try_fold(1i32, |h, x| Ok(h.wrapping_mul(31).wrapping_add(hash(x)?)))
    };
    work_checked(1 + v.text_len() / PIECE)?;
    Ok(match v {
        V::List(l) if matches!(l.kind(), Kind::ArrayDeque | Kind::Heap) => v.identity() as i32,
        V::List(l) => list(&l.borrow())?,
        V::Vals(d) if d.2 == Read::Doc => list(&d.list())?,
        V::Map(m) | V::View(m, Part::Entries) => {
            let m = m.borrow();
            let mut h = 0i32;
            for (k, x) in m.all() {
                work_checked(1 + k.text_len() / PIECE)?;
                h = h.wrapping_add(k.java_hash() ^ hash(x)?);
            }
            h
        }
        V::Set(s) => {
            let s = s.borrow();
            hash_keys(&s)?
        }
        V::View(m, Part::Keys) => {
            let m = m.borrow();
            hash_keys(&m)?
        }
        V::Entry(e) => {
            let e = e.borrow();
            hash(&e.key)? ^ hash(&e.value)?
        }
        V::Obj(o) => match &*o.borrow() {
            Obj::Optional(_, Some(x)) => hash(x)?,
            o if o.is_value() => o.java_hash(),
            _ => v.identity() as i32,
        },
        V::Arr(..) | V::Fn(_) | V::Doc(_) | V::Rng(_) | V::Vals(_) | V::View(_, Part::Values) => v.identity() as i32,
        v => v.key()?.java_hash(),
    })
}

/// An array of a class by its full name.
pub fn array_of(class: &str, l: Vec<V>) -> V {
    V::arr(l, table().full(class).array())
}

/// Calls the method `m` of `v`; its arguments are of the types it wants. `var`: `v` is what a variable holds.
pub fn method(run: &mut Run, v: &V, m: &Member, a: &[V], var: bool) -> EsResult<V> {
    run.look();
    // (what is done for every row of a segment is not looked for among all the names)
    match (v, m.name, a) {
        (V::Map(t), "get", [k]) if t.kind() == Kind::Usual => return Ok(returned(call::entry(t, &k.key()?)?, m)),
        (V::Set(s), "add", [x]) if s.kind() == Kind::Usual => return coll::add(run, v, x.clone()).map(V::Bool),
        _ => {}
    }
    match found(run, v, m, a, var)? {
        Some(v) => Ok(returned(v, m)),
        None => Err(missing(m)),
    }
}

fn found(run: &mut Run, v: &V, m: &Member, a: &[V], var: bool) -> EsResult<Option<V>> {
    let name = m.name;
    if matches!(v, V::Null) {
        return Err(call::null_call(m, ""));
    }
    // (every object has these, and none of its own: a stream is not used up by them)
    let of_all = matches!((name, a), ("equals", [_]) | ("hashCode" | "toString", []));
    let out = match v {
        V::Obj(_) if of_all => None,
        V::List(_) | V::Map(_) | V::Set(_) | V::Vals(_) | V::View(..) | V::Entry(_) => {
            coll::method(run, v, name, a, var)?
        }
        V::Str(s) => text::call(run, s, name, a)?,
        V::Time(t) => t.call(name, a)?,
        V::Obj(o) => misc::method(run, v, o, name, a)?,
        V::Doc(d) => on_doc(d, name, a)?,
        V::Rng(r) => on_random(r, name, a)?,
        V::Fn(f) => on_fun(run, v, f, m, a)?,
        V::Arr(..) => None,
        V::Char(c) => match (name, a) {
            ("charValue", []) => Some(v.clone()),
            ("compareTo", [V::Char(o)]) => Some(V::I32(*c as i32 - *o as i32)),
            _ => None,
        },
        v => on_number(v, name, a)?,
    };
    if out.is_some() {
        return Ok(out);
    }
    Ok(Some(match (name, a) {
        ("toString", []) => V::str(v.text()?),
        ("equals", [x]) => V::Bool(same(v, x)?),
        ("hashCode", []) => V::I32(hash(v)?),
        ("compareTo", [V::Null]) => return Err(thrown("null_pointer_exception", NO_REASON)),
        ("compareTo", [x]) => V::I32(match run.kept {
            true => compare(v, x)?,
            false => natural(v, x)?,
        } as i32),
        _ => return Ok(None),
    }))
}

fn on_number(v: &V, name: &str, a: &[V]) -> EsResult<Option<V>> {
    if let V::Big(u) = v {
        return misc::on_whole(&num::Whole::from(*u), name, a);
    }
    Ok(Some(match name {
        "intValue" => num::to(Prim::Int, v),
        "longValue" => num::to(Prim::Long, v),
        "doubleValue" => num::to(Prim::Double, v),
        "floatValue" => num::to(Prim::Float, v),
        "shortValue" => num::to(Prim::Short, v),
        "byteValue" => num::to(Prim::Byte, v),
        "booleanValue" => v.clone(),
        "isNaN" => V::Bool(as_f64(v).is_some_and(f64::is_nan)),
        "isInfinite" => V::Bool(as_f64(v).is_some_and(f64::is_infinite)),
        "compareTo" => match (v, &a[0]) {
            (V::Bool(x), V::Bool(y)) => V::I32(x.cmp(y) as i32),
            (V::I16(x), V::I16(y)) => V::I32(*x as i32 - *y as i32),
            (V::I8(x), V::I8(y)) => V::I32(*x as i32 - *y as i32),
            (V::Num(x), V::Num(y)) => V::I32(num::order(*x, *y) as i32),
            (V::F32(x), V::F32(y)) => V::I32(num::order(*x as f64, *y as f64) as i32),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    }))
}

/// `doc`, which is a map.
fn on_doc(d: &Rc<Doc>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let field = |k: &V| k.text();
    Ok(Some(match (name, a) {
        ("get", [k]) => call::doc_field(d, &field(k)?)?,
        ("containsKey", [k]) => V::Bool(d.0.has(&field(k)?)?),
        // (Java asks `get` first, which refuses a field that is not mapped)
        ("getOrDefault", [k, _]) => call::doc_field(d, &field(k)?)?,
        ("toString" | "hashCode" | "equals", _) => return Ok(None),
        _ => return Err(thrown("unsupported_operation_exception", NO_REASON)),
    }))
}

fn on_random(r: &Rc<JavaRandom>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let many = |of: ir::N, each: &dyn Fn() -> EsResult<V>| -> EsResult<Option<V>> {
        let n = a.first().and_then(num::int).unwrap_or(0);
        if n < 0 {
            return Err(thrown("illegal_argument_exception", "size must be non-negative"));
        }
        grown(n as usize, "list")?;
        copied(n as usize)?;
        Ok(Some(stream::of(of, (0..n).map(|_| each()).collect::<EsResult<_>>()?)))
    };
    let whole = |i: usize| a.get(i).and_then(num::int);
    match name {
        "ints" | "longs" | "doubles" => {
            let bounds = (a.get(1).and_then(as_f64), a.get(2).and_then(as_f64));
            let ends = whole(1).zip(whole(2));
            if let (Some(x), Some(y)) = bounds {
                if ends.map_or(x >= y, |(x, y)| x >= y) {
                    return Err(thrown(
                        "illegal_argument_exception",
                        "bound must be greater than origin",
                    ));
                }
            }
            match name {
                "doubles" => many(ir::N::Double, &|| {
                    let x = r.double();
                    Ok(V::Num(match bounds {
                        (Some(from), Some(to)) => match x * (to - from) + from {
                            x if x >= to => to.next_down(),
                            x => x,
                        },
                        _ => x,
                    }))
                }),
                "ints" => many(ir::N::Int, &|| {
                    Ok(V::I32(match ends {
                        Some((from, to)) => r.int_between(from as i32, to as i32),
                        None => r.next(32),
                    }))
                }),
                _ => many(ir::N::Long, &|| {
                    Ok(V::Int(match ends {
                        Some((from, to)) => r.long_between(from, to),
                        None => r.long(),
                    }))
                }),
            }
        }
        "nextBytes" => {
            let V::Arr(l, _) = &a[0] else { return Err(coll::null()) };
            let mut l = l.changing()?;
            work_checked(l.len())?;
            for four in l.chunks_mut(4) {
                let n = r.next(32).to_le_bytes();
                four.iter_mut().zip(n).for_each(|(x, b)| *x = V::I8(b as i8));
            }
            Ok(Some(V::Null))
        }
        _ => r.call(name, a),
    }
}

/// The methods of a functional interface: its own, which calls the function, and those Java gives it.
fn on_fun(run: &mut Run, v: &V, f: &Shared<Fun>, m: &Member, a: &[V]) -> EsResult<Option<V>> {
    let this = || v.clone();
    let some = |f: Fun| {
        super::made(64);
        Ok(Some(V::fun(f)))
    };
    let then = |g: V| match &*f.borrow() {
        // (two nulls are equal for what comes after it too)
        Fun::Nulls(first, by) => Fun::Nulls(
            *first,
            Some(match by {
                Some(by) => V::fun(Fun::Then(by.clone(), g)),
                None => g,
            }),
        ),
        _ => Fun::Then(v.clone(), g),
    };
    // (what is made of functions calls them within each other)
    stack()?;
    if a.iter().any(|x| matches!(x, V::Null)) && matches!(m.name, "andThen" | "compose" | "and" | "or") {
        return Err(coll::null());
    }
    match (m.name, a) {
        ("andThen", [g]) => match f.borrow().face() {
            face @ Some(Class {
                fun: Some("accept"), ..
            }) => some(Fun::Both(this(), g.clone(), face)),
            _ => some(Fun::Chain(this(), g.clone(), m.ret.class())),
        },
        ("compose", [g]) => some(Fun::Chain(g.clone(), this(), m.ret.class())),
        ("and", [g]) => some(Fun::And(this(), g.clone(), m.ret.class())),
        ("or", [g]) => some(Fun::Or(this(), g.clone(), m.ret.class())),
        ("negate", []) => some(Fun::Not(this(), m.ret.class())),
        ("reversed", []) => some(Fun::Reversed(this())),
        ("thenComparing", [g]) => some(then(g.clone())),
        ("thenComparing", [key, by]) => {
            let by = V::fun(Fun::Keyed(key.clone(), Some(by.clone())));
            some(then(by))
        }
        ("thenComparingInt" | "thenComparingLong" | "thenComparingDouble", [key]) => {
            let by = V::fun(Fun::Keyed(key.clone(), None));
            some(then(by))
        }
        ("equals" | "hashCode" | "toString", _) => Ok(None),
        _ => run.call(v, a).map(Some),
    }
}

/// `new Class(a)`
pub fn made(run: &mut Run, m: &Member, a: &[V], at: u32) -> EsResult<V> {
    let class = class_of(m);
    run.look();
    let out = match class {
        "java.util.Random" => Some(V::Rng(Rc::new(match a.first().and_then(num::int) {
            Some(seed) => JavaRandom::new(seed),
            None => JavaRandom::unseeded(),
        }))),
        "org.elasticsearch.common.geo.GeoPoint" => {
            let of = |i: usize| a.get(i).and_then(as_f64).unwrap_or(0.0);
            Some(host::point_of(of(0), of(1)))
        }
        "java.lang.String" => Some(V::str("")),
        _ => match coll::made_of(class, a)? {
            Some(v) => Some(v),
            None => misc::made_of(class, a, at)?,
        },
    };
    out.ok_or_else(|| missing(m))
}

/// `Class.name(a)`
pub fn fixed(run: &mut Run, m: &Member, a: &[V]) -> EsResult<V> {
    let class = class_of(m);
    let name = m.name;
    run.look();
    let out = match class {
        "java.lang.Math" | "java.lang.StrictMath" => math(name, a),
        "java.lang.Integer" | "java.lang.Long" | "java.lang.Short" | "java.lang.Byte" => whole(class, name, a)?,
        "java.lang.Double" | "java.lang.Float" => real(class, name, a)?,
        "java.lang.Boolean" => truth(name, a)?,
        "java.lang.Character" => text::letter(name, a)?,
        "java.lang.String" => text::fixed(name, a)?,
        "java.lang.System" => system(name, a)?,
        "java.util.Collections" | "java.util.Arrays" | "java.util.Objects" => coll::fixed(run, class, name, a)?,
        "java.util.stream.Collectors" | "java.util.stream.Collector" => stream::collectors(name, a)?,
        "java.util.Comparator" | "java.util.Map$Entry" => comparator(name, a),
        "java.util.function.Function" | "java.util.function.UnaryOperator" => Some(V::fun(Fun::Identity)),
        "java.util.function.Predicate" => Some(V::fun(Fun::Equal(a[0].clone()))),
        "java.util.function.BinaryOperator" => Some(V::fun(Fun::Best(name == "maxBy", a[0].clone()))),
        "org.elasticsearch.painless.api.Json" => json(name, a)?,
        "org.elasticsearch.painless.api.Debug" => return Err(explained(&a[0])),
        "org.elasticsearch.ingest.common.Processors" => host::processor(run, name, a)?,
        "org.elasticsearch.search.aggregations.pipeline.MovingFunctions" => host::moving(name, a)?,
        c if c.ends_with("ScriptUtils") => return sql_call(run, name, a),
        c if c.starts_with("java.util.stream.") => stream::fixed(class, name, a)?,
        c if c.starts_with("java.time.") => match Time::made(simple(class), name, a)? {
            Some(v) => Some(v),
            None => misc::fixed(class, name, a)?,
        },
        _ => misc::fixed(class, name, a)?,
    };
    match out {
        Some(v) => Ok(returned(v, m)),
        None => Err(missing(m)),
    }
}

/// The value of a constant of a class.
pub fn constant(m: &Member) -> EsResult<V> {
    let class = class_of(m);
    let of = |x: f64| match class {
        "java.lang.Float" => V::F32(x as f32),
        _ => V::Num(x),
    };
    let float = class == "java.lang.Float";
    let v = match (class, m.name) {
        ("java.lang.Math" | "java.lang.StrictMath", "E") => Some(V::Num(std::f64::consts::E)),
        ("java.lang.Math" | "java.lang.StrictMath", _) => Some(V::Num(std::f64::consts::PI)),
        ("java.lang.Boolean", n) => Some(V::Bool(n == "TRUE")),
        ("java.lang.Integer", "MAX_VALUE") => Some(V::I32(i32::MAX)),
        ("java.lang.Integer", "MIN_VALUE") => Some(V::I32(i32::MIN)),
        ("java.lang.Long", "MAX_VALUE") => Some(V::Int(i64::MAX)),
        ("java.lang.Long", "MIN_VALUE") => Some(V::Int(i64::MIN)),
        ("java.lang.Short", "MAX_VALUE") => Some(V::I16(i16::MAX)),
        ("java.lang.Short", "MIN_VALUE") => Some(V::I16(i16::MIN)),
        ("java.lang.Byte", "MAX_VALUE") => Some(V::I8(i8::MAX)),
        ("java.lang.Byte", "MIN_VALUE") => Some(V::I8(i8::MIN)),
        ("java.lang.Integer" | "java.lang.Float", "SIZE") => Some(V::I32(32)),
        ("java.lang.Long" | "java.lang.Double", "SIZE") => Some(V::I32(64)),
        ("java.lang.Short", "SIZE") => Some(V::I32(16)),
        ("java.lang.Byte", "SIZE") => Some(V::I32(8)),
        ("java.lang.Integer" | "java.lang.Float", "BYTES") => Some(V::I32(4)),
        ("java.lang.Long" | "java.lang.Double", "BYTES") => Some(V::I32(8)),
        ("java.lang.Short", "BYTES") => Some(V::I32(2)),
        ("java.lang.Byte", "BYTES") => Some(V::I32(1)),
        ("java.lang.Double" | "java.lang.Float", n) => match n {
            "NaN" => Some(of(f64::NAN)),
            "POSITIVE_INFINITY" => Some(of(f64::INFINITY)),
            "NEGATIVE_INFINITY" => Some(of(f64::NEG_INFINITY)),
            "MAX_VALUE" => Some(if float { V::F32(f32::MAX) } else { V::Num(f64::MAX) }),
            "MIN_VALUE" => Some(if float {
                V::F32(f32::from_bits(1))
            } else {
                V::Num(f64::from_bits(1))
            }),
            "MIN_NORMAL" => Some(if float {
                V::F32(f32::MIN_POSITIVE)
            } else {
                V::Num(f64::MIN_POSITIVE)
            }),
            "MAX_EXPONENT" => Some(V::I32(if float { 127 } else { 1023 })),
            "MIN_EXPONENT" => Some(V::I32(if float { -126 } else { -1022 })),
            _ => None,
        },
        ("java.lang.Character", n) => text::letter_constant(n, m.ret),
        ("java.util.Collections", n) => coll::empty(n),
        ("java.time.Year", n) => Some(V::I32(if n == "MAX_VALUE" { 999_999_999 } else { -999_999_999 })),
        ("org.elasticsearch.script.field.vectors.DenseVector", _) => Some(V::obj(Obj::Vector(Vec::new(), 0))),
        (c, n) => Time::constant(simple(c), n).or_else(|| misc::constant(c, n)),
    };
    v.ok_or_else(|| missing(m))
}

pub fn math(name: &str, a: &[V]) -> Option<V> {
    let x = as_f64(a.first().unwrap_or(&V::Null)).unwrap_or(f64::NAN);
    let y = as_f64(a.get(1).unwrap_or(&V::Null)).unwrap_or(f64::NAN);
    let next = |x: f64, up: bool| if up { x.next_up() } else { x.next_down() };
    Some(V::Num(match name {
        "max" => java_max(x, y),
        "min" => java_min(x, y),
        "abs" => x.abs(),
        "round" => return Some(V::Int((x + 0.5).floor() as i64).pick(x)),
        "floor" => x.floor(),
        "ceil" => x.ceil(),
        "sqrt" => x.sqrt(),
        "pow" => crate::script::java_pow(x, y),
        "log" => x.ln(),
        "log10" => x.log10(),
        "exp" => x.exp(),
        "rint" => x.round_ties_even(),
        "signum" => match x == 0.0 || x.is_nan() {
            true => x,
            false => x.signum(),
        },
        "atan2" => x.atan2(y),
        "hypot" => x.hypot(y),
        "copySign" => x.copysign(y),
        "IEEEremainder" => ieee_remainder(x, y),
        "nextUp" => next(x, true),
        "nextDown" => next(x, false),
        "nextAfter" => match num::order(x, y) {
            _ if x.is_nan() || y.is_nan() => f64::NAN,
            _ if x == y => y,
            o => next(x, o.is_lt()),
        },
        "ulp" => match x.is_finite() {
            true if x.abs() == f64::MAX => 2f64.powi(971),
            true => x.abs().next_up() - x.abs(),
            false => x.abs(),
        },
        "scalb" => {
            // (in steps, as a power of two may be out of range where the result is not)
            let mut n = y as i64;
            n = n.clamp(-2200, 2200);
            let mut out = x;
            while n != 0 {
                let step = n.clamp(-500, 500);
                out *= 2f64.powi(step as i32);
                n -= step;
            }
            out
        }
        "random" => JavaRandom::unseeded().double(),
        _ => crate::script::unary_math(name)?(x),
    }))
}

/// `Math.round`, exact for what has no fraction or half of one.
impl V {
    fn pick(self, x: f64) -> V {
        match x.fract() == 0.0 || x == 0.499_999_999_999_999_94 {
            true => V::Int(x as i64),
            false => self,
        }
    }
}

fn ieee_remainder(x: f64, y: f64) -> f64 {
    if x.is_nan() || y.is_nan() || x.is_infinite() || y == 0.0 {
        return f64::NAN;
    }
    if y.is_infinite() {
        return x;
    }
    let y = y.abs();
    let mut r = if (2.0 * y).is_finite() { x % (2.0 * y) } else { x };
    let sign = x;
    // (to the nearest multiple, an even one of two)
    if r.abs() * 2.0 > y {
        r -= y.copysign(r);
        if r.abs() * 2.0 >= y {
            r -= y.copysign(r);
        }
    }
    match r == 0.0 {
        true => 0f64.copysign(sign),
        false => r,
    }
}

fn whole(class: &str, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let (lo, hi, bits) = match class {
        "java.lang.Integer" => (i32::MIN as i64, i32::MAX as i64, 32u32),
        "java.lang.Long" => (i64::MIN, i64::MAX, 64),
        "java.lang.Short" => (i16::MIN as i64, i16::MAX as i64, 16),
        _ => (i8::MIN as i64, i8::MAX as i64, 8),
    };
    let int = |i: usize| a.get(i).and_then(num::int).unwrap_or(0);
    let (x, y) = (int(0), int(1));
    // the bits of its own width
    let u = |x: i64| {
        if bits == 64 {
            x as u64
        } else {
            x as u64 & ((1 << bits) - 1)
        }
    };
    let of = |n: i64| match bits {
        32 => V::I32(n as i32),
        64 => V::Int(n),
        16 => V::I16(n as i16),
        _ => V::I8(n as i8),
    };
    let radix = |i: usize| a.get(i).and_then(num::int).unwrap_or(10);
    let sign = |o: Ordering| V::I32(o as i32);
    Ok(Some(match name {
        "parseInt" | "parseLong" | "parseShort" | "parseByte" => of(text::whole(&a[0], radix(1), lo, hi)?),
        "valueOf" => match &a[0] {
            v @ (V::Str(_) | V::Null) => of(text::whole(v, radix(1), lo, hi)?),
            v => of(num::int(v).unwrap_or(0)),
        },
        "decode" => of(text::decoded(&a[0], lo, hi)?),
        "parseUnsignedInt" | "parseUnsignedLong" => {
            let s = a[0].text()?;
            let digits = s.strip_prefix('+').filter(|d| !d.starts_with('+')).unwrap_or(&s);
            let base = Some(radix(1)).filter(|r| (2..=36).contains(r));
            let n = base.and_then(|r| u64::from_str_radix(digits, r as u32).ok());
            match n.filter(|n| bits == 64 || *n >> bits == 0) {
                Some(n) => of(n as i64),
                None => return Err(thrown("number_format_exception", format!("For input string: \"{s}\""))),
            }
        }
        "compare" => match bits {
            16 | 8 => V::I32((x - y) as i32),
            _ => sign(x.cmp(&y)),
        },
        "compareUnsigned" => sign(u(x).cmp(&u(y))),
        "max" => of(x.max(y)),
        "min" => of(x.min(y)),
        "sum" => of(x.wrapping_add(y)),
        "signum" => V::I32(x.signum() as i32),
        "hashCode" => V::I32(match bits {
            64 => (x ^ ((x as u64) >> 32) as i64) as i32,
            _ => x as i32,
        }),
        "bitCount" => V::I32(u(x).count_ones() as i32),
        "highestOneBit" => match u(x) {
            0 => of(0),
            n => of((1u64 << (63 - n.leading_zeros())) as i64),
        },
        "lowestOneBit" => of((u(x) & u(x).wrapping_neg()) as i64),
        "numberOfLeadingZeros" => V::I32((u(x).leading_zeros() + bits) as i32 - 64),
        "numberOfTrailingZeros" => V::I32(u(x).trailing_zeros().min(bits) as i32),
        "reverse" => of((u(x).reverse_bits() >> (64 - bits)) as i64),
        "reverseBytes" => of((u(x).swap_bytes() >> (64 - bits)) as i64),
        "rotateLeft" | "rotateRight" => {
            let by = y.rem_euclid(bits as i64) as u32;
            let by = if name == "rotateLeft" { by } else { (bits - by) % bits };
            let n = u(x);
            of(match by {
                0 => n,
                by => n << by | n >> (bits - by),
            } as i64)
        }
        "divideUnsigned" | "remainderUnsigned" => {
            if y == 0 {
                return Err(num::by_zero());
            }
            of(match name {
                "divideUnsigned" => u(x) / u(y),
                _ => u(x) % u(y),
            } as i64)
        }
        "toBinaryString" => V::str(text::unsigned(u(x), 2)),
        "toHexString" => V::str(text::unsigned(u(x), 16)),
        "toOctalString" => V::str(text::unsigned(u(x), 8)),
        "toString" => V::str(match a.len() {
            2 => text::based(x, radix(1)),
            _ => x.to_string(),
        }),
        "toUnsignedString" => {
            let r = radix(1);
            V::str(text::unsigned(u(x), if (2..=36).contains(&r) { r as u64 } else { 10 }))
        }
        "toUnsignedInt" => V::I32(u(x) as i32),
        "toUnsignedLong" => V::Int(u(x) as i64),
        _ => return Ok(None),
    }))
}

fn real(class: &str, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let float = class == "java.lang.Float";
    let x = as_f64(a.first().unwrap_or(&V::Null)).unwrap_or(f64::NAN);
    let y = as_f64(a.get(1).unwrap_or(&V::Null)).unwrap_or(f64::NAN);
    let of = |x: f64| if float { V::F32(x as f32) } else { V::Num(x) };
    Ok(Some(match name {
        "parseDouble" => V::Num(text::double(&a[0])?),
        "parseFloat" => V::F32(match a[0].text()?.trim_matches(|c| c <= ' ').parse::<f32>() {
            Ok(x) if x.is_finite() => x,
            _ => text::double(&a[0])? as f32,
        }),
        "valueOf" => match &a[0] {
            v @ (V::Str(_) | V::Null) => of(text::double(v)?),
            _ => of(x),
        },
        "compare" => V::I32(num::order(x, y) as i32),
        "max" => of(java_max(x, y)),
        "min" => of(java_min(x, y)),
        "sum" => match float {
            true => V::F32(x as f32 + y as f32),
            false => V::Num(x + y),
        },
        "isNaN" => V::Bool(x.is_nan()),
        "isInfinite" => V::Bool(x.is_infinite()),
        "isFinite" => V::Bool(x.is_finite()),
        "hashCode" => V::I32(hash(&of(x))?),
        "toString" => V::str(of(x).text()?),
        "toHexString" => V::str(text::hex_text(x, float)),
        "doubleToLongBits" => V::Int(if x.is_nan() { f64::NAN } else { x }.to_bits() as i64),
        "doubleToRawLongBits" => V::Int(x.to_bits() as i64),
        "longBitsToDouble" => V::Num(f64::from_bits(a.first().and_then(num::int).unwrap_or(0) as u64)),
        "floatToIntBits" => V::I32(if x.is_nan() { f32::NAN } else { x as f32 }.to_bits() as i32),
        "floatToRawIntBits" => V::I32((x as f32).to_bits() as i32),
        "intBitsToFloat" => V::F32(f32::from_bits(a.first().and_then(num::int).unwrap_or(0) as u32)),
        _ => return Ok(None),
    }))
}

fn truth(name: &str, a: &[V]) -> EsResult<Option<V>> {
    let is = |i: usize| matches!(a.get(i), Some(V::Bool(true)));
    Ok(Some(match name {
        "compare" => V::I32(is(0).cmp(&is(1)) as i32),
        "hashCode" => V::I32(if is(0) { 1231 } else { 1237 }),
        "logicalAnd" => V::Bool(is(0) & is(1)),
        "logicalOr" => V::Bool(is(0) | is(1)),
        "logicalXor" => V::Bool(is(0) ^ is(1)),
        "parseBoolean" => V::Bool(matches!(&a[0], V::Str(s) if s.eq_ignore_ascii_case("true"))),
        "toString" => V::str(a[0].text()?),
        "valueOf" => a[0].clone(),
        _ => return Ok(None),
    }))
}

fn system(name: &str, a: &[V]) -> EsResult<Option<V>> {
    Ok(Some(match name {
        "currentTimeMillis" => V::Int(crate::util::now_ms() as i64),
        "nanoTime" => V::Int(crate::util::now_ms() as i64 * 1_000_000),
        "arraycopy" => {
            let (V::Arr(from, t), V::Arr(to, u)) = (&a[0], &a[2]) else {
                let (what, v) = match (&a[0], &a[2]) {
                    (V::Null, _) | (_, V::Null) => return Err(coll::null()),
                    (V::Arr(..), to) => ("destination", to),
                    (from, _) => ("source", from),
                };
                let why = format!("arraycopy: {what} type {} is not an array", v.java_name());
                return Err(thrown("array_store_exception", why));
            };
            let named = |t: &types::Ty| t.item().prim().map_or("object array", |p| num::NAMES[p as usize]);
            if t.item().prim() != u.item().prim() {
                let why = format!(
                    "arraycopy: type mismatch: can not copy {}[] into {}[]",
                    named(t),
                    named(u)
                );
                return Err(thrown("array_store_exception", why));
            }
            let int = |i: usize| num::int(&a[i]).unwrap_or(0);
            let (i, j, n) = (int(1), int(3), int(4));
            let (have, room) = (from.borrow().len() as i64, to.borrow().len() as i64);
            let (from_end, to_end) = (format!("{}[{have}]", named(t)), format!("{}[{room}]", named(u)));
            let why = match () {
                _ if i < 0 => format!("source index {i} out of bounds for {from_end}"),
                _ if j < 0 => format!("destination index {j} out of bounds for {to_end}"),
                _ if n < 0 => format!("length {n} is negative"),
                _ if i + n > have => format!("last source index {} out of bounds for {from_end}", i + n),
                _ if j + n > room => format!("last destination index {} out of bounds for {to_end}", j + n),
                _ => String::new(),
            };
            if !why.is_empty() {
                return Err(thrown(
                    "array_index_out_of_bounds_exception",
                    format!("arraycopy: {why}"),
                ));
            }
            copied(n as usize)?;
            let part = from.borrow()[i as usize..(i + n) as usize].to_vec();
            to.putting(false, &part)?[j as usize..(j + n) as usize].clone_from_slice(&part);
            V::Null
        }
        _ => return Ok(None),
    }))
}

fn comparator(name: &str, a: &[V]) -> Option<V> {
    let v = |i: usize| a[i].clone();
    Some(V::fun(match (name, a.len()) {
        ("naturalOrder", _) => Fun::Natural(false),
        ("reverseOrder", _) => Fun::Natural(true),
        ("comparing", 2) => Fun::Keyed(v(0), Some(v(1))),
        ("comparing" | "comparingInt" | "comparingLong" | "comparingDouble", _) => Fun::Keyed(v(0), None),
        ("nullsFirst" | "nullsLast", _) => Fun::Nulls(
            name == "nullsFirst",
            a.first().filter(|v| !matches!(v, V::Null)).cloned(),
        ),
        ("comparingByKey" | "comparingByValue", _) => Fun::Entry(name == "comparingByKey", a.first().cloned()),
        _ => return None,
    }))
}

/// `j` with the levels set in. (Those may take many times what the values do.)
fn pretty(j: &J) -> EsResult<String> {
    let text = j.to_string();
    let n = crate::pretty::len(text.as_bytes());
    work_checked(n / PIECE)?;
    check_len(n)?;
    let mut out = crate::pretty::pretty(text.as_bytes())?;
    // (the end of the line)
    out.pop();
    Ok(String::from_utf8(out).unwrap_or_default())
}

fn json(name: &str, a: &[V]) -> EsResult<Option<V>> {
    Ok(Some(match name {
        "load" => {
            let s = a[0].text()?;
            work_checked(s.len() / PIECE)?;
            let j: J = crate::jsonin::from_str(&s)
                .map_err(|e| thrown("illegal_argument_exception", format!("Unable to parse JSON: {e}")))?;
            V::read_json(&j)?
        }
        _ => {
            let j = a[0].checked_json()?;
            let s = match a.get(1) {
                Some(V::Bool(true)) => pretty(&j)?,
                _ => j.to_string(),
            };
            check_len(s.len())?;
            V::str(s)
        }
    }))
}

/// `Debug.explain`: the script ends, and says what the value is.
fn explained(v: &V) -> EsError {
    let mut e = thrown("painless_explain_error", NO_REASON);
    let (class, known) = match v {
        V::Null => ("null".into(), None),
        v => (v.java_name(), call::class(v).class()),
    };
    let text = match v {
        V::Null => "null".into(),
        v => v.text().unwrap_or_default(),
    };
    e.extra.push(("to_string".into(), J::String(text)));
    if !matches!(v, V::Null) {
        e.extra.push(("java_class".into(), J::String(class)));
        if let Some(c) = known {
            e.extra
                .push(("painless_class".into(), J::String(c.name.replace('$', "."))));
        }
    }
    e
}

/// A function of SQL and EQL; `docValue(doc, field)` is the only one that reads documents.
fn sql_call(run: &mut Run, name: &str, a: &[V]) -> EsResult<V> {
    match (name, a) {
        ("docValue", [V::Doc(d), f]) => {
            let f = f.text()?;
            if !d.0.has(&f)? {
                return Ok(V::Null);
            }
            match call::doc_field(d, &f)? {
                V::Vals(l) if l.len() == 0 => Ok(V::Null),
                V::Vals(l) => Ok(l.at(0)),
                v => Ok(v),
            }
        }
        ("multiValueDocValues", [V::Doc(d), f, test]) => {
            if let V::Vals(l) = call::doc_field(d, &f.text()?)? {
                for v in l.list() {
                    if run.test(test, &[v])? {
                        return Ok(V::Bool(true));
                    }
                }
            }
            Ok(V::Bool(false))
        }
        _ => {
            let plain: Vec<V> = a.iter().map(|v| v.clone().plain()).collect();
            sql::call(name, &plain)
        }
    }
}

// ---------------------------------------------------------------------------------------------------------
// what versions before 1.4 let a script do that Elasticsearch does not

/// A function they had: a stored script may use it.
pub fn loose(class: &str, name: &str) -> Option<&'static str> {
    Some(match (class.rsplit('.').next().unwrap_or(class), name) {
        ("List", "of") => "\u{2}list",
        ("Objects", "requireNonNullElse") => "\u{2}else",
        ("Integer", "sum") => "\u{2}sum",
        ("Integer" | "Long", "parseInt" | "parseLong" | "valueOf") => "\u{2}int",
        ("Double" | "Float", "parseDouble" | "parseFloat" | "valueOf") => "\u{2}double",
        ("Boolean", "parseBoolean") => "\u{2}bool",
        ("String", "join") => "\u{2}join",
        _ => return None,
    })
}

/// Calls one of [`loose`].
pub fn loosely(name: &str, a: &[V]) -> EsResult<Option<V>> {
    let first = a.first().unwrap_or(&V::Null);
    Ok(Some(match name {
        "\u{2}list" => {
            copied(a.len())?;
            V::list(a.to_vec())
        }
        "\u{2}else" => match a {
            [V::Null, d] => d.clone(),
            _ => first.clone(),
        },
        "\u{2}sum" => num::math(ir::Op::Add, ir::N::Long, first, a.get(1).unwrap_or(&V::Null))?,
        "\u{2}int" => match first {
            v @ V::Str(_) => V::Int(text::whole(v, 10, i64::MIN, i64::MAX)?),
            v => num::to(Prim::Long, v),
        },
        "\u{2}double" => match first {
            v @ V::Str(_) => V::Num(text::double(v)?),
            v => num::to(Prim::Double, v),
        },
        "\u{2}bool" => V::Bool(first.text()?.eq_ignore_ascii_case("true")),
        "\u{2}join" => {
            let sep = first.text()?;
            match a.get(1).map(V::items).transpose()?.flatten() {
                Some(l) => joined(l.iter(), &sep)?,
                None => joined(a[1.min(a.len())..].iter(), &sep)?,
            }
        }
        _ => return Ok(None),
    }))
}

/// A method they had, or took other arguments for; `None`: they had it not.
pub fn kept(run: &mut Run, v: &V, name: &str, a: &[V]) -> EsResult<Option<V>> {
    // a number for one of another type, a text for what is none
    if let Some(m) = table().method(call::class(v), name, a.len(), run.mask) {
        let string = types::known().string;
        let mut given = Vec::with_capacity(a.len());
        for (x, p) in a.iter().zip(&m.params) {
            given.push(match (p.prim(), x) {
                (Some(p), x) if p > Prim::Bool && num::prim_of(x).is_some_and(|q| q > Prim::Bool) => num::to(p, x),
                (None, x) if !matches!(x, V::Null) && (*p == string || p.name().ends_with("CharSequence")) => {
                    V::str(x.text()?)
                }
                _ => x.clone(),
            });
        }
        let fits = given.iter().zip(&m.params).all(|(v, p)| match p.prim() {
            Some(p) => num::prim_of(v) == Some(p),
            None => matches!(v, V::Null) || call::is(v, *p),
        });
        if fits {
            return method(run, v, m, &given, false).map(Some);
        }
    }
    Ok(Some(match (v, name, a) {
        (V::List(l), "length", []) => V::I32(l.borrow().len() as i32),
        (V::List(l), "getValue", []) => l.borrow().first().cloned().unwrap_or(V::Null),
        (V::List(_), "sort", []) => return coll::method(run, v, name, &[V::Null], false),
        (V::Set(_) | V::View(..) | V::Vals(_) | V::List(_), "join", []) => {
            joined(v.items()?.unwrap_or_default().iter(), "")?
        }
        (V::List(_) | V::Set(_) | V::View(..) | V::Vals(_), "anyMatch", [_]) => {
            return coll::method(run, v, "any", a, false)
        }
        (V::List(_) | V::Set(_) | V::View(..) | V::Vals(_), "allMatch", [_]) => {
            return coll::method(run, v, "every", a, false)
        }
        (V::View(..), "get", [i]) => {
            let l = V::list(v.items()?.unwrap_or_default());
            return coll::method(run, &l, "get", &[num::to(Prim::Int, i)], false);
        }
        (V::Vals(d), "get", [i, or]) => match num::int(i).and_then(|i| usize::try_from(i).ok()) {
            Some(i) if i < d.len() => d.at(i),
            _ => or.clone(),
        },
        (V::Str(s), "strip", []) => V::str(s.trim_matches(text::java_space)),
        (V::Str(s), "split", [sep]) => {
            let sep = sep.text()?;
            let n = match sep.is_empty() {
                true => s.chars().count() + 2,
                false => s.matches(sep.as_str()).count() + 1,
            };
            grown(n.saturating_sub(1), "list")?;
            copied(n * 3)?;
            V::list(s.split(sep.as_str()).map(V::str).collect())
        }
        (V::Bool(_) | V::Num(_) | V::Int(_) | V::I32(_), "intValue" | "longValue", []) => num::to(Prim::Long, v),
        _ => return Ok(None),
    }))
}

/// The same of what is read without a call.
pub fn kept_get(v: &V, name: &str) -> EsResult<Option<V>> {
    Ok(match (v, name) {
        (V::Str(s), "length") => Some(V::I32(text::len(s) as i32)),
        (V::List(_) | V::Set(_) | V::View(..) | V::Vals(_), "length" | "size") => Some(V::I32(v.count() as i32)),
        (V::List(l), "value") => Some(l.borrow().first().cloned().unwrap_or(V::Null)),
        _ => None,
    })
}
