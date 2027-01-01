//! Numbers: what operators do to them, how one becomes another, and whole numbers without an end (`BigInteger`).
use std::cmp::Ordering;

use super::fault::thrown;
use super::ir::{Op, Rel, N};
use super::types::Prim;
use super::{as_f64, check_len, work_checked, V};
use crate::error::{EsError, EsResult};

/// The value of a whole number or a letter.
#[inline]
pub fn int(v: &V) -> Option<i64> {
    Some(match v {
        V::I32(i) => *i as i64,
        V::Int(i) => *i,
        V::I16(i) => *i as i64,
        V::I8(i) => *i as i64,
        V::Char(c) => *c as i64,
        _ => return None,
    })
}

/// `Double.compare`.
pub fn order(a: f64, b: f64) -> Ordering {
    let one = |x: f64| if x.is_nan() { f64::NAN.abs() } else { x };
    one(a).total_cmp(&one(b))
}

/// `Float.toString`.
pub fn float_text(x: f32) -> String {
    crate::util_fmt::java_double_string(match x.is_finite() {
        true => x.to_string().parse().unwrap_or(x as f64),
        false => x as f64,
    })
}

fn rank(v: &V) -> Option<N> {
    Some(match v {
        V::I32(_) | V::I16(_) | V::I8(_) | V::Char(_) => N::Int,
        V::Int(_) => N::Long,
        V::F32(_) => N::Float,
        V::Num(_) | V::Big(_) => N::Double,
        _ => return None,
    })
}

/// The type two values of no known type are put together in.
fn wider(a: N, b: N) -> N {
    let at = |n: N| match n {
        N::Double => 3,
        N::Float => 2,
        N::Long => 1,
        _ => 0,
    };
    if at(a) >= at(b) {
        a
    } else {
        b
    }
}

fn i32_of(v: &V) -> i32 {
    int(v).unwrap_or(0) as i32
}

fn i64_of(v: &V) -> i64 {
    int(v).unwrap_or(0)
}

fn f64_of(v: &V) -> f64 {
    as_f64(v).unwrap_or(0.0)
}

fn f32_of(v: &V) -> f32 {
    match v {
        V::F32(x) => *x,
        V::Int(i) => *i as f32,
        v => f64_of(v) as f32,
    }
}

pub fn by_zero() -> EsError {
    thrown("arithmetic_exception", "/ by zero")
}

fn null(side: &str) -> EsError {
    thrown(
        "null_pointer_exception",
        format!("Cannot invoke \"Object.getClass()\" because \"{side}\" is null"),
    )
}

/// `a op b` of two numbers or truths, in the type `n`.
#[inline]
pub fn math(op: Op, n: N, a: &V, b: &V) -> EsResult<V> {
    Ok(match n {
        N::Int => {
            let (x, y) = (i32_of(a), i32_of(b));
            V::I32(match op {
                Op::Add => x.wrapping_add(y),
                Op::Sub => x.wrapping_sub(y),
                Op::Mul => x.wrapping_mul(y),
                Op::Div | Op::Rem if y == 0 => return Err(by_zero()),
                Op::Div => x.wrapping_div(y),
                Op::Rem => x.wrapping_rem(y),
                Op::And => x & y,
                Op::Or => x | y,
                Op::Xor => x ^ y,
                Op::Shl => x.wrapping_shl(y as u32),
                Op::Shr => x.wrapping_shr(y as u32),
                Op::Ushr => (x as u32).wrapping_shr(y as u32) as i32,
            })
        }
        N::Long => {
            let (x, y) = (i64_of(a), i64_of(b));
            V::Int(match op {
                Op::Add => x.wrapping_add(y),
                Op::Sub => x.wrapping_sub(y),
                Op::Mul => x.wrapping_mul(y),
                Op::Div | Op::Rem if y == 0 => return Err(by_zero()),
                Op::Div => x.wrapping_div(y),
                Op::Rem => x.wrapping_rem(y),
                Op::And => x & y,
                Op::Or => x | y,
                Op::Xor => x ^ y,
                Op::Shl => x.wrapping_shl(y as u32),
                Op::Shr => x.wrapping_shr(y as u32),
                Op::Ushr => (x as u64).wrapping_shr(y as u32) as i64,
            })
        }
        N::Float => {
            let (x, y) = (f32_of(a), f32_of(b));
            V::F32(match op {
                Op::Add => x + y,
                Op::Sub => x - y,
                Op::Mul => x * y,
                Op::Div => x / y,
                _ => x % y,
            })
        }
        N::Double => {
            let (x, y) = (f64_of(a), f64_of(b));
            V::Num(match op {
                Op::Add => x + y,
                Op::Sub => x - y,
                Op::Mul => x * y,
                Op::Div => x / y,
                _ => x % y,
            })
        }
        N::Bool => match (a, b) {
            (V::Bool(x), V::Bool(y)) => V::Bool(match op {
                Op::And => x & y,
                Op::Or => x | y,
                _ => x ^ y,
            }),
            _ => return dynamic(op, a, b),
        },
        N::Def => return dynamic(op, a, b),
    })
}

/// The same of values whose types are seen only now.
fn dynamic(op: Op, a: &V, b: &V) -> EsResult<V> {
    match (a, b) {
        (V::I32(_), V::I32(_)) => return math(op, N::Int, a, b),
        (V::Num(_), V::Num(_)) if matches!(op, Op::Add | Op::Sub | Op::Mul | Op::Div | Op::Rem) => {
            return math(op, N::Double, a, b)
        }
        _ => {}
    }
    if op == Op::Add && (matches!(a, V::Str(_)) || matches!(b, V::Str(_))) {
        return joined(a, b);
    }
    let whole = matches!(op, Op::And | Op::Or | Op::Xor);
    let shift = matches!(op, Op::Shl | Op::Shr | Op::Ushr);
    match (a, b) {
        (V::Null, _) | (_, V::Null) if whole => return Err(null("o")),
        (V::Null, _) if shift => return Err(null("args[0]")),
        (V::Null, _) => return Err(null("left")),
        (_, V::Null) if !shift => return Err(null("right")),
        _ => {}
    }
    let sign = op.sign();
    let of = |what: &str| cast(format!("Cannot apply [{sign}] operation to type [{what}]"));
    if let (V::Bool(_), V::Bool(_), false) = (a, b, shift) {
        return match whole {
            true => math(op, N::Bool, a, b),
            false => Err(of("boolean")),
        };
    }
    if shift {
        let by = super::call::places(b)?;
        let n = match (a, rank(a)) {
            (V::Bool(_), _) => return Err(of("boolean")),
            (_, Some(n @ (N::Int | N::Long))) => n,
            (V::F32(_), _) => return Err(of("float")),
            (_, Some(_)) => return Err(of("double")),
            _ => return Err(no_whole(a)),
        };
        return math(op, n, a, &V::Int(by));
    }
    if let (false, V::Obj(_), _) | (false, _, V::Obj(_)) = (whole, a, b) {
        if let Some((a, b)) = brought(a, b)? {
            return dynamic(op, &a, &b);
        }
    }
    let n = both(a, b, |a, b| match whole {
        true => no_whole(if rank(a).is_none() { a } else { b }),
        false => cast(format!(
            "Cannot apply [{sign}] operation to types [{}] and [{}].",
            a.java_name(),
            b.java_name()
        )),
    })?;
    match n {
        N::Float | N::Double if whole => Err(of("float")),
        n => math(op, n, a, b),
    }
}

fn cast(reason: String) -> EsError {
    thrown("class_cast_exception", reason)
}

fn no_whole(v: &V) -> EsError {
    cast(format!("Cannot convert [{}] to an integral value.", v.java_name()))
}

/// The type two values are put together in; `refuse`: what is said where one is no number.
fn both(a: &V, b: &V, refuse: impl Fn(&V, &V) -> EsError) -> EsResult<N> {
    let known = |n: N| match n {
        N::Int => Prim::Int,
        N::Long => Prim::Long,
        N::Float => Prim::Float,
        _ => Prim::Double,
    };
    match (rank(a), rank(b)) {
        (Some(x), Some(y)) => Ok(wider(x, y)),
        (Some(n), None) if matches!(b, V::Bool(_)) => Err(super::call::as_number(b, known(n))),
        (None, Some(n)) if matches!(a, V::Bool(_)) => Err(super::call::as_number(a, known(n))),
        _ => Err(refuse(a, b)),
    }
}

/// Two numbers of which one at least is a `BigInteger` or a `BigDecimal`, as Java brings them together: in the type of the
/// other one, or as an `int`, whatever is lost of them.
#[cold]
pub fn brought(a: &V, b: &V) -> EsResult<Option<(V, V)>> {
    use super::misc::Obj;
    let exact = |v: &V| match v {
        V::Obj(o) => matches!(&*o.borrow(), Obj::Whole(_) | Obj::Exact(_)),
        _ => false,
    };
    let n = match (exact(a), exact(b), rank(a), rank(b)) {
        (true, true, ..) => N::Int,
        (true, _, _, Some(n)) | (_, true, Some(n), _) => n,
        _ => return Ok(None),
    };
    let one = |v: &V| -> EsResult<V> {
        let V::Obj(o) = v else { return Ok(v.clone()) };
        let (low, double) = match &*o.borrow() {
            Obj::Whole(w) => (w.low(), w.double()),
            Obj::Exact(e) => (super::misc::low(e)?, e.double()),
            _ => (0, 0.0),
        };
        Ok(match n {
            N::Double => V::Num(double),
            N::Float => V::F32(double as f32),
            N::Long => V::Int(low),
            _ => V::I32(low as i32),
        })
    };
    Ok(Some((one(a)?, one(b)?)))
}

/// Two values as one text.
pub fn joined(a: &V, b: &V) -> EsResult<V> {
    check_len(a.text_len() + b.text_len())?;
    let before = super::so_far();
    let out = joined_text(a, b)?;
    // (the copies on the way to it are gone again)
    super::only(before, out.text_len() + super::STR);
    Ok(out)
}

fn joined_text(a: &V, b: &V) -> EsResult<V> {
    if let (V::Str(x), V::Str(y)) = (a, b) {
        // (copied as it is: many times faster than what looks at each character)
        work_checked((x.len() + y.len()) / (8 * super::PIECE))?;
        super::made(x.len() + y.len());
        super::check_made()?;
        let mut s = String::with_capacity(x.len() + y.len());
        s.push_str(x);
        s.push_str(y);
        return Ok(V::str(s));
    }
    let (x, y) = (a.text()?, b.text()?);
    check_len(x.len() + y.len())?;
    Ok(V::str(x + &y))
}

pub fn negated(n: N, a: &V) -> EsResult<V> {
    Ok(match (n, a) {
        (N::Def, V::Null) => return Err(null("args[0]")),
        (_, V::I32(i)) => V::I32(i.wrapping_neg()),
        (_, V::Int(i)) => V::Int(i.wrapping_neg()),
        (_, V::Num(x)) => V::Num(-x),
        (_, V::F32(x)) => V::F32(-x),
        (_, V::I16(_) | V::I8(_) | V::Char(_)) => V::I32(-i32_of(a)),
        (_, V::Big(u)) => V::Num(-(*u as f64)),
        _ => return Err(not_for("-", a)),
    })
}

fn not_for(op: &str, a: &V) -> EsError {
    cast(match a {
        V::Bool(_) => format!("Cannot apply [{op}] operation to type [boolean]"),
        a => format!("Cannot apply [{op}] operation to type [{}].", a.java_name()),
    })
}

pub fn plus(a: &V) -> EsResult<V> {
    Ok(match a {
        V::Null => return Err(null("args[0]")),
        V::I16(_) | V::I8(_) | V::Char(_) => V::I32(i32_of(a)),
        V::I32(_) | V::Int(_) | V::Num(_) | V::F32(_) | V::Big(_) => a.clone(),
        _ => return Err(not_for("+", a)),
    })
}

pub fn flipped(a: &V) -> EsResult<V> {
    Ok(match a {
        V::Null => return Err(null("args[0]")),
        V::Int(i) => V::Int(!i),
        V::I32(_) | V::I16(_) | V::I8(_) | V::Char(_) => V::I32(!i32_of(a)),
        V::Bool(_) => return Err(cast("Cannot apply not [~] to type [boolean]".into())),
        V::Num(_) => return Err(cast("Cannot apply not [~] to type [double]".into())),
        V::F32(_) => return Err(cast("Cannot apply not [~] to type [float]".into())),
        a => return Err(not_for("~", a)),
    })
}

/// `a rel b` of numbers; `n` is no `Def` where the types are known.
#[inline]
pub fn related(rel: Rel, n: N, a: &V, b: &V) -> EsResult<bool> {
    let holds = |o: Option<Ordering>| match (rel, o) {
        (Rel::Eq, o) => o == Some(Ordering::Equal),
        (Rel::Ne, o) => o != Some(Ordering::Equal),
        (_, None) => false,
        (Rel::Lt, Some(o)) => o.is_lt(),
        (Rel::Le, Some(o)) => o.is_le(),
        (Rel::Gt, Some(o)) => o.is_gt(),
        (Rel::Ge, Some(o)) => o.is_ge(),
    };
    Ok(match n {
        N::Int | N::Long => holds(Some(i64_of(a).cmp(&i64_of(b)))),
        N::Double => holds(f64_of(a).partial_cmp(&f64_of(b))),
        N::Float => holds(f32_of(a).partial_cmp(&f32_of(b))),
        N::Bool => holds(match (a, b) {
            (V::Bool(x), V::Bool(y)) => Some(x.cmp(y)),
            _ => None,
        }),
        N::Def => {
            match rel {
                Rel::Eq => return super::equal(a, b),
                Rel::Ne => return super::equal(a, b).map(|e| !e),
                _ => {}
            }
            match (a, b) {
                (V::Null, _) => return Err(null("left")),
                (_, V::Null) => return Err(null("right")),
                _ => {}
            }
            if let (V::Bool(_), V::Bool(_)) = (a, b) {
                return Err(cast(format!(
                    "Cannot apply [{}] operation to type [boolean]",
                    rel.sign()
                )));
            }
            if let (V::Obj(_), _) | (_, V::Obj(_)) = (a, b) {
                if let Some((a, b)) = brought(a, b)? {
                    return related(rel, n, &a, &b);
                }
            }
            let n = both(a, b, |a, b| {
                cast(format!(
                    "Cannot apply [{}] operation to types [{}] and [{}].",
                    rel.sign(),
                    a.java_name(),
                    b.java_name()
                ))
            })?;
            return related(rel, n, a, b);
        }
    })
}

/// A number or letter as one of another type.
#[inline]
pub fn to(p: Prim, v: &V) -> V {
    // (a fraction becomes an `int` first)
    let small = |v: &V| match int(v) {
        Some(i) => i,
        None => f64_of(v) as i32 as i64,
    };
    match p {
        Prim::Int => V::I32(match int(v) {
            Some(i) => i as i32,
            None => match v {
                V::Big(u) => *u as i32,
                v => f64_of(v) as i32,
            },
        }),
        Prim::Long => V::Int(match int(v) {
            Some(i) => i,
            None => match v {
                V::Big(u) => *u as i64,
                v => f64_of(v) as i64,
            },
        }),
        Prim::Double => V::Num(f64_of(v)),
        Prim::Float => V::F32(f32_of(v)),
        Prim::Byte => V::I8(small(v) as i8),
        Prim::Short => V::I16(small(v) as i16),
        Prim::Char => V::Char(small(v) as u16),
        Prim::Bool | Prim::Void => v.clone(),
    }
}

pub fn prim_of(v: &V) -> Option<Prim> {
    Some(match v {
        V::Bool(_) => Prim::Bool,
        V::I8(_) => Prim::Byte,
        V::I16(_) => Prim::Short,
        V::Char(_) => Prim::Char,
        V::I32(_) => Prim::Int,
        V::Int(_) => Prim::Long,
        V::F32(_) => Prim::Float,
        V::Num(_) => Prim::Double,
        _ => return None,
    })
}

pub const NAMES: [&str; 9] = [
    "void", "boolean", "byte", "short", "char", "int", "long", "float", "double",
];

/// Whether a value of type `a` is one of `b` without a cast.
pub fn widens(a: Prim, b: Prim) -> bool {
    a == b || a > Prim::Bool && b > Prim::Bool && a < b && b != Prim::Char
}

// ---------------------------------------------------------------------------------------------------------
// BigInteger

/// A whole number of any size: whether it is below zero, and its digits of 32 bits, the least first.
#[derive(Clone, Debug, PartialEq, Eq, Default, Hash)]
pub struct Whole {
    minus: bool,
    d: Vec<u32>,
}

/// The most digits of 32 bits one may have. (Java has 65536 times as many.)
const MOST: usize = 1 << 15;

fn too_long() -> EsError {
    thrown(
        "arithmetic_exception",
        format!(
            "a BigInteger of more than [{}] bits is not supported by this server",
            MOST * 32
        ),
    )
}

impl From<u64> for Whole {
    fn from(n: u64) -> Whole {
        Whole::of(false, vec![n as u32, (n >> 32) as u32])
    }
}

impl From<i64> for Whole {
    fn from(n: i64) -> Whole {
        Whole {
            minus: n < 0,
            ..Whole::from(n.unsigned_abs())
        }
    }
}

impl Whole {
    fn of(minus: bool, mut d: Vec<u32>) -> Whole {
        while d.last() == Some(&0) {
            d.pop();
        }
        Whole {
            minus: minus && !d.is_empty(),
            d,
        }
    }

    fn sized(self) -> EsResult<Whole> {
        work_checked(self.d.len())?;
        match self.d.len() > MOST {
            true => Err(too_long()),
            false => Ok(self),
        }
    }

    pub fn is_zero(&self) -> bool {
        self.d.is_empty()
    }

    pub fn sign(&self) -> i32 {
        match (self.d.is_empty(), self.minus) {
            (true, _) => 0,
            (_, true) => -1,
            _ => 1,
        }
    }

    pub fn neg(mut self) -> Whole {
        self.minus = !self.minus && !self.d.is_empty();
        self
    }

    pub fn abs(mut self) -> Whole {
        self.minus = false;
        self
    }

    fn sizes(a: &[u32], b: &[u32]) -> Ordering {
        a.len().cmp(&b.len()).then_with(|| a.iter().rev().cmp(b.iter().rev()))
    }

    fn sum(a: &[u32], b: &[u32]) -> Vec<u32> {
        let mut out = Vec::with_capacity(a.len().max(b.len()) + 1);
        let mut carry = 0u64;
        for i in 0..a.len().max(b.len()) {
            carry += *a.get(i).unwrap_or(&0) as u64 + *b.get(i).unwrap_or(&0) as u64;
            out.push(carry as u32);
            carry >>= 32;
        }
        out.push(carry as u32);
        out
    }

    /// `a - b`, where `a` is no less.
    fn rest(a: &[u32], b: &[u32]) -> Vec<u32> {
        let mut out = Vec::with_capacity(a.len());
        let mut less = 0i64;
        for i in 0..a.len() {
            let mut x = a[i] as i64 - *b.get(i).unwrap_or(&0) as i64 - less;
            less = (x < 0) as i64;
            x += less << 32;
            out.push(x as u32);
        }
        out
    }

    pub fn add(&self, o: &Whole) -> EsResult<Whole> {
        work_checked(1 + self.d.len().max(o.d.len()))?;
        if self.minus == o.minus {
            return Whole::of(self.minus, Whole::sum(&self.d, &o.d)).sized();
        }
        Ok(match Whole::sizes(&self.d, &o.d) {
            Ordering::Less => Whole::of(o.minus, Whole::rest(&o.d, &self.d)),
            _ => Whole::of(self.minus, Whole::rest(&self.d, &o.d)),
        })
    }

    pub fn sub(&self, o: &Whole) -> EsResult<Whole> {
        self.add(&o.clone().neg())
    }

    pub fn mul(&self, o: &Whole) -> EsResult<Whole> {
        work_checked(1 + self.d.len().saturating_mul(o.d.len()))?;
        if self.d.len() + o.d.len() > MOST + 1 {
            return Err(too_long());
        }
        let mut out = vec![0u32; self.d.len() + o.d.len()];
        for (i, x) in self.d.iter().enumerate() {
            let mut carry = 0u64;
            for (j, y) in o.d.iter().enumerate() {
                carry += *x as u64 * *y as u64 + out[i + j] as u64;
                out[i + j] = carry as u32;
                carry >>= 32;
            }
            out[i + o.d.len()] = carry as u32;
        }
        Ok(Whole::of(self.minus != o.minus, out))
    }

    /// Divides the digits by a small number: what is left.
    fn small(d: &mut [u32], by: u32) -> u32 {
        let mut rest = 0u64;
        for x in d.iter_mut().rev() {
            rest = rest << 32 | *x as u64;
            *x = (rest / by as u64) as u32;
            rest %= by as u64;
        }
        rest as u32
    }

    /// The quotient, cut off toward zero, and what is left.
    pub fn div(&self, o: &Whole) -> EsResult<(Whole, Whole)> {
        if o.is_zero() {
            return Err(thrown("arithmetic_exception", "BigInteger divide by zero"));
        }
        work_checked(1 + self.d.len() / super::PIECE)?;
        if Whole::sizes(&self.d, &o.d).is_lt() {
            return Ok((Whole::default(), self.clone()));
        }
        work_checked((self.d.len() - o.d.len() + 1).saturating_mul(o.d.len()))?;
        if let [by] = o.d[..] {
            let mut q = self.d.clone();
            let r = Whole::small(&mut q, by);
            return Ok((Whole::of(self.minus != o.minus, q), Whole::of(self.minus, vec![r])));
        }
        // (Knuth's algorithm D)
        let shift = o.d[o.d.len() - 1].leading_zeros();
        let (mut u, v) = (Whole::shifted(&self.d, shift), Whole::shifted(&o.d, shift));
        let n = o.d.len();
        let v = &v[..n];
        let m = u.len() - n;
        let mut q = vec![0u32; m];
        for j in (0..m).rev() {
            let top = (u[j + n] as u64) << 32 | u[j + n - 1] as u64;
            let (mut guess, mut rest) = (top / v[n - 1] as u64, top % v[n - 1] as u64);
            while guess >> 32 > 0 || guess * v[n - 2] as u64 > (rest << 32 | u[j + n - 2] as u64) {
                guess -= 1;
                rest += v[n - 1] as u64;
                if rest >> 32 > 0 {
                    break;
                }
            }
            let (mut less, mut carry) = (0i64, 0u64);
            for i in 0..n {
                carry += guess * v[i] as u64;
                let x = u[i + j] as i64 - less - (carry as u32) as i64;
                u[i + j] = x as u32;
                less = (x < 0) as i64;
                carry >>= 32;
            }
            let x = u[j + n] as i64 - less - carry as i64;
            u[j + n] = x as u32;
            if x < 0 {
                guess -= 1;
                let mut carry = 0u64;
                for i in 0..n {
                    carry += u[i + j] as u64 + v[i] as u64;
                    u[i + j] = carry as u32;
                    carry >>= 32;
                }
                u[j + n] = u[j + n].wrapping_add(carry as u32);
            }
            q[j] = guess as u32;
        }
        let mut r = Whole::of(false, u[..n].to_vec());
        r = r.shift(-(shift as i64))?;
        r.minus = self.minus && !r.d.is_empty();
        Ok((Whole::of(self.minus != o.minus, q), r))
    }

    /// The digits moved up by less than 32 bits, with one more.
    fn shifted(d: &[u32], by: u32) -> Vec<u32> {
        let mut out = Vec::with_capacity(d.len() + 1);
        let mut carry = 0u64;
        for x in d {
            carry |= (*x as u64) << by;
            out.push(carry as u32);
            carry >>= 32;
        }
        out.push(carry as u32);
        out
    }

    /// `shiftLeft`, or right where `by` is below zero (of a number that is not).
    pub fn shift(&self, by: i64) -> EsResult<Whole> {
        if self.d.is_empty() {
            return Ok(self.clone());
        }
        if by >= 0 {
            let whole = (by / 32) as usize;
            if whole + self.d.len() > MOST {
                return Err(too_long());
            }
            work_checked(1 + self.d.len() + whole / super::PIECE)?;
            let mut d = vec![0; whole];
            d.extend(Whole::shifted(&self.d, (by % 32) as u32));
            return Ok(Whole::of(self.minus, d));
        }
        let by = by.unsigned_abs();
        let (whole, bits) = ((by / 32) as usize, by % 32);
        if whole >= self.d.len() {
            return Ok(Whole::from(if self.minus { -1i64 } else { 0 }));
        }
        work_checked(1 + self.d.len())?;
        let d = &self.d[whole..];
        let out = (0..d.len())
            .map(|i| ((d[i] as u64 | (*d.get(i + 1).unwrap_or(&0) as u64) << 32) >> bits) as u32)
            .collect();
        let cut =
            self.minus && (self.d[..whole].iter().any(|x| *x > 0) || self.d[whole] as u64 & ((1 << bits) - 1) > 0);
        let out = Whole::of(self.minus, out);
        match cut {
            true => out.sub(&Whole::from(1u64)),
            false => Ok(out),
        }
    }

    pub fn pow(&self, n: u32) -> EsResult<Whole> {
        let (mut out, mut base, mut n) = (Whole::from(1u64), self.clone(), n);
        while n > 0 {
            if n & 1 == 1 {
                out = out.mul(&base)?;
            }
            n >>= 1;
            if n > 0 {
                base = base.mul(&base)?;
            }
        }
        Ok(out)
    }

    pub fn ten(n: u32) -> EsResult<Whole> {
        Whole::from(10u64).pow(n)
    }

    /// The bit `i` of its size.
    pub fn bit(&self, i: usize) -> bool {
        self.d.get(i / 32).is_some_and(|x| x >> (i % 32) & 1 == 1)
    }

    /// The bytes of its digits.
    pub fn size(&self) -> usize {
        4 * self.d.len()
    }

    pub fn bits(&self) -> usize {
        self.d
            .last()
            .map_or(0, |x| self.d.len() * 32 - x.leading_zeros() as usize)
    }

    pub fn order(&self, o: &Whole) -> Ordering {
        match (self.minus, o.minus) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (true, true) => Whole::sizes(&o.d, &self.d),
            _ => Whole::sizes(&self.d, &o.d),
        }
    }

    /// The low 64 bits.
    pub fn low(&self) -> i64 {
        let n = *self.d.first().unwrap_or(&0) as u64 | (*self.d.get(1).unwrap_or(&0) as u64) << 32;
        match self.minus {
            true => (n as i64).wrapping_neg(),
            false => n as i64,
        }
    }

    pub fn exact(&self) -> Option<i64> {
        (Whole::from(self.low()) == *self).then(|| self.low())
    }

    pub fn double(&self) -> f64 {
        self.text(10).parse().unwrap_or(f64::NAN)
    }

    /// A finite double without its fraction.
    pub fn of_double(x: f64) -> Whole {
        let bits = x.abs().trunc().to_bits();
        let exp = (bits >> 52) as i64 - 1075;
        let m = Whole::from(bits & ((1 << 52) - 1) | 1 << 52);
        let n = if x.abs() < 1.0 {
            Ok(Whole::default())
        } else {
            m.shift(exp)
        };
        let n = n.unwrap_or_default();
        if x < 0.0 {
            n.neg()
        } else {
            n
        }
    }

    pub fn parse(s: &str, radix: u32) -> Option<Whole> {
        let (minus, digits) = match s.as_bytes() {
            [b'-', ..] => (true, &s[1..]),
            [b'+', ..] => (false, &s[1..]),
            _ => (false, s),
        };
        if digits.is_empty() {
            return None;
        }
        // (a digit of a radix of 32 has 5 bits, one of 10 more than 3)
        if digits.trim_start_matches('0').len() > MOST * 32 / radix.ilog2().max(1) as usize {
            crate::memgov::raise(too_long());
        }
        super::must(work_checked(digits.len()));
        let mut d: Vec<u32> = Vec::new();
        for c in digits.chars() {
            let mut carry = c.to_digit(radix)? as u64;
            for x in d.iter_mut() {
                carry += *x as u64 * radix as u64;
                *x = carry as u32;
                carry >>= 32;
            }
            if carry > 0 {
                d.push(carry as u32);
            }
            super::must(work_checked(d.len()));
        }
        Some(Whole::of(minus, d))
    }

    pub fn text(&self, radix: u32) -> String {
        if self.d.is_empty() {
            return "0".into();
        }
        // (nine digits at once)
        let (mut chunk, mut n) = (radix, 1);
        while (chunk as u64) * (radix as u64) < 1 << 32 {
            chunk *= radix;
            n += 1;
        }
        // (a digit of base 2 is a character for each bit)
        super::wrote(self.d.len() * (32 / radix.max(2).ilog2() as usize + 1));
        let mut d = self.d.clone();
        let mut out: Vec<u8> = Vec::new();
        while !d.is_empty() {
            super::must(work_checked(d.len()));
            let mut r = Whole::small(&mut d, chunk);
            while d.last() == Some(&0) {
                d.pop();
            }
            for _ in 0..n {
                if d.is_empty() && r == 0 {
                    break;
                }
                out.push(char::from_digit(r % radix, radix).unwrap_or('0') as u8);
                r /= radix;
            }
        }
        if self.minus {
            out.push(b'-');
        }
        out.reverse();
        String::from_utf8(out).unwrap_or_default()
    }

    pub fn java_hash(&self) -> i32 {
        let h = self
            .d
            .iter()
            .rev()
            .fold(0i32, |h, x| h.wrapping_mul(31).wrapping_add(*x as i32));
        h.wrapping_mul(self.sign())
    }

    /// `a & b` and the like, on two's complement.
    pub fn bitwise(&self, o: &Whole, f: impl Fn(u32, u32) -> u32) -> Whole {
        let n = self.d.len().max(o.d.len()) + 1;
        super::must(work_checked(n));
        let two = |w: &Whole| {
            let mut d: Vec<u32> = w.d.clone();
            d.resize(n, 0);
            if w.minus {
                Whole::turned(&mut d);
            }
            d
        };
        let (a, b) = (two(self), two(o));
        let mut out: Vec<u32> = a.iter().zip(&b).map(|(x, y)| f(*x, *y)).collect();
        let minus = out[n - 1] >> 31 == 1;
        if minus {
            Whole::turned(&mut out);
        }
        Whole::of(minus, out)
    }

    fn turned(d: &mut [u32]) {
        let mut carry = 1u64;
        for x in d {
            carry += !*x as u64;
            *x = carry as u32;
            carry >>= 32;
        }
    }

    pub fn sqrt(&self) -> EsResult<Whole> {
        if self.minus {
            return Err(thrown("arithmetic_exception", "Negative BigInteger"));
        }
        if self.is_zero() {
            return Ok(Whole::default());
        }
        let mut x = Whole::from(1u64).shift(self.bits() as i64 / 2 + 1)?;
        loop {
            let y = x.add(&self.div(&x)?.0)?.shift(-1)?;
            if y.order(&x).is_ge() {
                return Ok(x);
            }
            x = y;
        }
    }

    pub fn gcd(&self, o: &Whole) -> EsResult<Whole> {
        let (mut a, mut b) = (self.clone().abs(), o.clone().abs());
        while !b.is_zero() {
            let r = a.div(&b)?.1;
            a = std::mem::replace(&mut b, r);
        }
        Ok(a)
    }

    /// The bytes of `toByteArray`.
    pub fn bytes(&self) -> Vec<u8> {
        super::must(work_checked(1 + self.d.len()));
        let mut d = self.d.clone();
        d.push(0);
        if self.minus {
            Whole::turned(&mut d);
        }
        let mut out: Vec<u8> = d.iter().rev().flat_map(|x| x.to_be_bytes()).collect();
        let more = |l: &[u8]| l.len() > 1 && (l[0] == 0 && l[1] < 128 || l[0] == 255 && l[1] > 127);
        // (at most four of the sign before the digits and the zeros of the highest)
        while more(&out) {
            out.remove(0);
        }
        out
    }

    pub fn of_bytes(b: &[u8]) -> Whole {
        super::must(work_checked(1 + b.len()));
        let minus = b.first().is_some_and(|x| *x > 127);
        let mut l: Vec<u8> = b.iter().rev().copied().collect();
        let fill = if minus { 255 } else { 0 };
        l.resize(b.len().div_ceil(4) * 4, fill);
        let mut d: Vec<u32> = l
            .chunks(4)
            .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect();
        if minus {
            Whole::turned(&mut d);
        }
        Whole::of(minus, d)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_numbers() {
        let n = |s: &str| Whole::parse(s, 10).unwrap();
        let (a, b) = (n("123456789012345678901234567890"), n("-987654321098765432109"));
        assert_eq!(a.add(&b).unwrap().text(10), "123456788024691357802469135781");
        assert_eq!(
            a.mul(&b).unwrap().text(10),
            "-121932631137021795226076817523485749121223746380010"
        );
        let (q, r) = a.div(&b).unwrap();
        assert_eq!(
            (q.text(10), r.text(10)),
            ("-124999998".into(), "850308642085140432108".into())
        );
        assert_eq!(q.mul(&b).unwrap().add(&r).unwrap(), a);
        assert_eq!(n("2").pow(100).unwrap().text(16), format!("1{}", "0".repeat(25)));
        assert_eq!(n("-5").shift(-1).unwrap().text(10), "-3");
        assert_eq!(n("-256").bytes(), [255, 0]);
        assert_eq!(Whole::of_bytes(&[255, 0]).text(10), "-256");
        assert_eq!(Whole::of_double(1e20).text(10), "100000000000000000000");
        assert_eq!(n("1000000").sqrt().unwrap().text(10), "1000");
        assert_eq!(n("-6").bitwise(&n("3"), |a, b| a & b).text(10), "2");
        assert_eq!(n("18446744073709551616").java_hash(), 961);
    }
}
