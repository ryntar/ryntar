//! `BigDecimal`: a whole number and how many of its digits are a fraction.
use std::cmp::Ordering;

use super::fault::thrown;
use super::num::Whole;
use crate::error::{EsError, EsResult};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exact {
    pub n: Whole,
    pub scale: i32,
}

pub const MODES: [&str; 8] = [
    "UP",
    "DOWN",
    "CEILING",
    "FLOOR",
    "HALF_UP",
    "HALF_DOWN",
    "HALF_EVEN",
    "UNNECESSARY",
];
pub const HALF_UP: u8 = 4;
pub const HALF_EVEN: u8 = 6;
const UNNECESSARY: u8 = 7;

fn needed() -> EsError {
    thrown("arithmetic_exception", "Rounding necessary")
}

/// `a / b` as a whole number, rounded.
fn quotient(a: &Whole, b: &Whole, mode: u8) -> EsResult<Whole> {
    let (q, r) = a.div(b)?;
    if r.is_zero() {
        return Ok(q);
    }
    let minus = a.sign() * b.sign() < 0;
    let twice = r.clone().abs().shift(1)?;
    let half = twice.order(&b.clone().abs());
    let odd = q.low() & 1 == 1;
    let up = match mode {
        0 => true,
        1 => false,
        2 => !minus,
        3 => minus,
        4 => half.is_ge(),
        5 => half.is_gt(),
        6 => half.is_gt() || half.is_eq() && odd,
        _ => return Err(needed()),
    };
    match up {
        true => q.add(&Whole::from(if minus { -1i64 } else { 1 })),
        false => Ok(q),
    }
}

/// `checkScale`
pub fn scale(s: i64) -> EsResult<i32> {
    i32::try_from(s).map_err(|_| thrown("arithmetic_exception", if s > 0 { "Underflow" } else { "Overflow" }))
}

/// The scale `s` for the digits `n`. (Zero takes the nearest there is.)
pub fn placed(n: &Whole, s: i64) -> EsResult<i32> {
    match n.is_zero() {
        true => Ok(s.clamp(i32::MIN as i64, i32::MAX as i64) as i32),
        false => scale(s),
    }
}

impl Exact {
    pub fn of(n: Whole, scale: i32) -> Exact {
        Exact { n, scale }
    }

    /// `new BigDecimal(text)`
    pub fn parse(s: &str) -> EsResult<Exact> {
        let bad = || thrown("number_format_exception", super::fault::NO_REASON);
        let (digits, exp) = match s.find(['e', 'E']) {
            Some(i) => {
                let exp = &s[i + 1..];
                let n = exp.strip_prefix(['-', '+']).unwrap_or(exp);
                if n.is_empty() || !n.bytes().all(|c| c.is_ascii_digit()) {
                    return Err(bad());
                }
                let n = n.trim_start_matches('0');
                if n.len() > 10 {
                    return Err(thrown("number_format_exception", "Too many nonzero exponent digits."));
                }
                let n = n.parse::<i64>().unwrap_or(0);
                (&s[..i], if exp.starts_with('-') { -n } else { n })
            }
            None => (s, 0),
        };
        let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
        let unsigned = whole.trim_start_matches(['-', '+']);
        if unsigned.len() + part.len() == 0 || whole.len() - unsigned.len() > 1 || part.starts_with(['-', '+']) {
            return Err(bad());
        }
        let n = Whole::parse(&format!("{whole}{part}"), 10).ok_or_else(bad)?;
        let scale = i32::try_from(part.len() as i64 - exp);
        Ok(Exact::of(
            n,
            scale.map_err(|_| thrown("number_format_exception", "Exponent overflow."))?,
        ))
    }

    /// `BigDecimal.valueOf(double)`
    pub fn of_double(x: f64) -> EsResult<Exact> {
        Exact::parse(&crate::util_fmt::java_double_string(x))
    }

    pub fn precision(&self) -> i64 {
        match self.n.is_zero() {
            true => 1,
            false => self.n.clone().abs().text(10).len() as i64,
        }
    }

    pub fn double(&self) -> f64 {
        format!("{}e{}", self.n.text(10), -(self.scale as i64))
            .parse()
            .unwrap_or(f64::NAN)
    }

    /// Both at the larger scale.
    fn level(&self, o: &Exact) -> EsResult<(Whole, Whole, i32)> {
        let to = self.scale.max(o.scale);
        Ok((self.at(to)?, o.at(to)?, to))
    }

    fn at(&self, to: i32) -> EsResult<Whole> {
        match to as i64 - self.scale as i64 {
            0 => Ok(self.n.clone()),
            _ if self.n.is_zero() => Ok(Whole::default()),
            by => self.n.mul(&Whole::ten(by.max(0) as u32)?),
        }
    }

    pub fn add(&self, o: &Exact) -> EsResult<Exact> {
        let (a, b, s) = self.level(o)?;
        Ok(Exact::of(a.add(&b)?, s))
    }

    pub fn neg(&self) -> Exact {
        Exact::of(self.n.clone().neg(), self.scale)
    }

    pub fn mul(&self, o: &Exact) -> EsResult<Exact> {
        let to = self.scale as i64 + o.scale as i64;
        Ok(Exact::of(self.n.mul(&o.n)?, placed(&self.n, to)?))
    }

    /// Rounded to so many digits (0: as many as there are).
    pub fn round(&self, digits: i64, mode: u8) -> EsResult<Exact> {
        let mut x = self.clone();
        // (what is rounded up may get one digit more)
        while digits > 0 && x.precision() > digits {
            let drop = x.precision() - digits;
            x = Exact::of(
                quotient(&x.n, &Whole::ten(drop as u32)?, mode)?,
                scale(x.scale as i64 - drop)?,
            );
        }
        Ok(x)
    }

    pub fn scaled(&self, to: i64, mode: u8) -> EsResult<Exact> {
        let to = scale(to)?;
        if to >= self.scale {
            return Ok(Exact::of(self.at(to)?, to));
        }
        let by = self.scale as i64 - to as i64;
        if by > self.precision() + 1 {
            // (all of it is less than half of the last place, and is rounded as any such number is)
            let least = Whole::from(self.n.sign() as i64);
            return Ok(Exact::of(quotient(&least, &Whole::from(100u64), mode)?, to));
        }
        Ok(Exact::of(quotient(&self.n, &Whole::ten(by as u32)?, mode)?, to))
    }

    fn zero(o: &Exact, this: &Exact) -> Option<EsError> {
        o.n.is_zero().then(|| match this.n.is_zero() {
            true => thrown("arithmetic_exception", "Division undefined"),
            false => thrown("arithmetic_exception", "Division by zero"),
        })
    }

    /// Without the zeros at its end, down to a scale.
    fn stripped(mut self, least: i64) -> EsResult<Exact> {
        let ten = Whole::from(10u64);
        while self.scale as i64 > least && !self.n.is_zero() {
            let (q, r) = self.n.div(&ten)?;
            if !r.is_zero() {
                break;
            }
            self = Exact::of(q, self.scale - 1);
        }
        Ok(self)
    }

    pub fn strip(&self) -> EsResult<Exact> {
        match self.n.is_zero() {
            true => Ok(Exact::of(Whole::default(), 0)),
            false => self.clone().stripped(i32::MIN as i64),
        }
    }

    /// `divide(o)`: exact, or an error; with digits: rounded to these.
    pub fn div(&self, o: &Exact, digits: i64, mode: u8) -> EsResult<Exact> {
        if let Some(e) = Exact::zero(o, self) {
            return Err(e);
        }
        let wanted = self.scale as i64 - o.scale as i64;
        if self.n.is_zero() {
            return Ok(Exact::of(Whole::default(), placed(&self.n, wanted)?));
        }
        let (places, mode) = match digits {
            0 => (self.precision() + (10 * o.precision() + 2) / 3, UNNECESSARY),
            d => (d, mode),
        };
        // (one digit more than wanted, and whether anything comes after it)
        let up = places + 3 + o.precision() - self.precision();
        let (a, b) = match up >= 0 {
            true => (self.n.mul(&Whole::ten(up as u32)?)?, o.n.clone()),
            false => (self.n.clone(), o.n.mul(&Whole::ten(-up as u32)?)?),
        };
        let (mut q, r) = a.div(&b)?;
        let mut s = wanted + up;
        if !r.is_zero() {
            if digits == 0 {
                return Err(thrown(
                    "arithmetic_exception",
                    "Non-terminating decimal expansion; no exact representable decimal result.",
                ));
            }
            let end = if a.sign() * b.sign() < 0 { -1i64 } else { 1 };
            q = q.mul(&Whole::from(10u64))?.add(&Whole::from(end))?;
            s += 1;
        }
        let all = Exact::of(q, scale(s)?);
        let out = all.round(if digits == 0 { 0 } else { places }, mode)?;
        match r.is_zero() && out.order(&all).is_eq() {
            true => {
                let out = out.stripped(wanted)?;
                match (out.scale as i64) < wanted {
                    // (as many places as the scales tell, if there is room for them)
                    true if digits == 0 => out.scaled(wanted, UNNECESSARY),
                    _ => Ok(out),
                }
            }
            false => Ok(out),
        }
    }

    /// `divideToIntegralValue` and `remainder`.
    pub fn whole_div(&self, o: &Exact) -> EsResult<(Exact, Exact)> {
        if let Some(e) = Exact::zero(o, self) {
            return Err(e);
        }
        let wanted = self.scale as i64 - o.scale as i64;
        // (of one that is less nothing is taken, however far the two are from each other)
        let less = self.n.is_zero() || self.size() < o.size();
        let q = match less {
            true => Exact::of(Whole::default(), 0),
            false => {
                let (a, b, _) = self.level(o)?;
                Exact::of(a.div(&b)?.0, 0)
            }
        };
        if less {
            let to = placed(&q.n, wanted)?;
            return Ok((Exact::of(q.n, to), self.clone()));
        }
        let q = match q.n.is_zero() {
            true => Exact::of(q.n, scale(wanted)?),
            false if wanted > 0 => q.scaled(wanted, UNNECESSARY)?,
            false => q.stripped(wanted)?,
        };
        let r = self.add(&q.mul(o)?.neg())?;
        Ok((q, r))
    }

    /// The same where the quotient may have so many digits (0: as many as it has).
    pub fn whole_div_to(&self, o: &Exact, digits: i64) -> EsResult<(Exact, Exact)> {
        let size = |e: &Exact| if e.n.sign() < 0 { e.neg() } else { e.clone() };
        if digits == 0 || o.n.is_zero() || size(self).order(&size(o)).is_lt() {
            return self.whole_div(o);
        }
        let wanted = self.scale as i64 - o.scale as i64;
        let q = self.div(o, digits, 1)?;
        let q = match q.scale {
            s if s < 0 => {
                let left = self.add(&q.mul(o)?.neg())?;
                if size(&left).order(&size(o)).is_ge() {
                    return Err(thrown("arithmetic_exception", "Division impossible"));
                }
                q
            }
            0 => q,
            _ => q.scaled(0, 1)?,
        };
        let (more, room) = (wanted - q.scale as i64, digits - q.precision());
        let q = match more > 0 && room > 0 {
            true => q.scaled(q.scale as i64 + more.min(room), UNNECESSARY)?,
            false => q.stripped(wanted)?,
        };
        let r = self.add(&q.mul(o)?.neg())?;
        Ok((q, r))
    }

    /// `pow(n, context)`: each step is rounded to a few digits more than those asked for.
    pub fn pow_to(&self, n: i64, digits: i64, mode: u8) -> EsResult<Exact> {
        let size = n.unsigned_abs();
        let more = size.to_string().len() as i64;
        if size > 999_999_999 || n != 0 && more > digits {
            return Err(thrown("arithmetic_exception", "Invalid operation"));
        }
        let one = Exact::of(Whole::from(1u64), 0);
        let (within, mut out) = (digits + more + 1, one.clone());
        for i in (0..u64::BITS - size.leading_zeros()).rev() {
            out = out.mul(&out)?.round(within, mode)?;
            if size >> i & 1 == 1 {
                out = out.mul(self)?.round(within, mode)?;
            }
        }
        if n < 0 {
            out = one.div(&out, within, mode)?;
        }
        match n {
            0 => Ok(out),
            _ => out.round(digits, mode),
        }
    }

    /// The place of its first digit.
    fn size(&self) -> i64 {
        self.precision() - self.scale as i64
    }

    pub fn order(&self, o: &Exact) -> Ordering {
        // (by their size first: to write one with the places of the other may take more than there is)
        let (a, b) = (self.n.sign(), o.n.sign());
        if a != b || a == 0 {
            return a.cmp(&b);
        }
        if self.size() != o.size() {
            let more = self.size().cmp(&o.size());
            return if a > 0 { more } else { more.reverse() };
        }
        match self.level(o) {
            Ok((a, b, _)) => a.order(&b),
            Err(_) => {
                // (or it was the last a script may do)
                super::must(super::work_checked(1));
                self.double().total_cmp(&o.double())
            }
        }
    }

    pub fn whole(&self, exact: bool) -> EsResult<Whole> {
        Ok(self.scaled(0, if exact { UNNECESSARY } else { 1 })?.n)
    }

    pub fn plain(&self) -> String {
        let digits = self.n.clone().abs().text(10);
        // (a zero has no more of them for a scale below it)
        let zeros = match self.n.is_zero() && self.scale <= 0 {
            true => 0,
            false => self.scale.unsigned_abs() as usize,
        };
        super::must(super::check_len(zeros.saturating_add(digits.len())));
        super::wrote(zeros);
        let sign = if self.n.sign() < 0 { "-" } else { "" };
        let s = self.scale;
        match s {
            _ if s <= 0 => match self.n.is_zero() {
                true => "0".into(),
                false => format!("{sign}{digits}{}", "0".repeat(s.unsigned_abs() as usize)),
            },
            _ if digits.len() > s as usize => {
                let (a, b) = digits.split_at(digits.len() - s as usize);
                format!("{sign}{a}.{b}")
            }
            _ => format!("{sign}0.{}{digits}", "0".repeat(s as usize - digits.len())),
        }
    }

    /// `toString`; `true`: `toEngineeringString`.
    pub fn text(&self, engineering: bool) -> String {
        let digits = self.n.clone().abs().text(10);
        let exp = digits.len() as i64 - 1 - self.scale as i64;
        if self.scale >= 0 && exp >= -6 {
            return self.plain();
        }
        let sign = if self.n.sign() < 0 { "-" } else { "" };
        let (mut head, mut exp) = (1, exp);
        let mut digits = digits;
        if engineering {
            let by = exp.rem_euclid(3);
            exp -= by;
            head = 1 + by as usize;
            if self.n.is_zero() {
                let zeros = match by {
                    0 => "",
                    1 => {
                        exp += 3;
                        "00"
                    }
                    _ => {
                        exp += 3;
                        "0"
                    }
                };
                digits += zeros;
                head = 1;
            }
            digits += &"0".repeat(head.saturating_sub(digits.len()));
        }
        let (a, b) = digits.split_at(head);
        let point = if b.is_empty() { String::new() } else { format!(".{b}") };
        match exp {
            0 => format!("{sign}{a}{point}"),
            e => format!("{sign}{a}{point}E{e:+}"),
        }
    }

    pub fn java_hash(&self) -> i32 {
        let n = &self.n;
        let h = match n.exact() {
            // (kept in a `long` there)
            Some(v) if v != i64::MIN => {
                let u = v.unsigned_abs();
                let t = ((u >> 32) as i32).wrapping_mul(31).wrapping_add(u as i32);
                let t = if v < 0 { t.wrapping_neg() } else { t };
                return t.wrapping_mul(31).wrapping_add(self.scale);
            }
            _ => n.java_hash(),
        };
        h.wrapping_mul(31).wrapping_add(self.scale)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals() {
        let d = |s: &str| Exact::parse(s).unwrap();
        let say = |e: EsResult<Exact>| e.map_or_else(|e| e.reason, |e| e.text(false));
        assert_eq!(say(d("1.10").add(&d("2.205"))), "3.305");
        assert_eq!(say(d("1").div(&d("8"), 0, HALF_UP)), "0.125");
        assert_eq!(say(d("6.00").div(&d("2"), 0, HALF_UP)), "3.00");
        assert_eq!(say(d("1").div(&d("3"), 5, HALF_UP)), "0.33333");
        assert_eq!(
            say(d("2").div(&d("3"), 34, HALF_EVEN)),
            "0.6666666666666666666666666666666667"
        );
        assert!(say(d("1").div(&d("3"), 0, HALF_UP)).starts_with("Non-terminating"));
        assert_eq!(say(d("2.345").scaled(2, HALF_UP)), "2.35");
        assert_eq!(say(d("2.345").scaled(2, HALF_EVEN)), "2.34");
        assert_eq!(say(d("2.345").scaled(2, UNNECESSARY)), "Rounding necessary");
        assert_eq!(d("1E+5").text(false), "1E+5");
        assert_eq!(d("12E+5").text(true), "1.2E+6");
        assert_eq!(d("1E+5").plain(), "100000");
        assert_eq!(d("0.0000001").text(false), "1E-7");
        assert_eq!(say(d("100").strip()), "1E+2");
        assert_eq!(say(d("7.5").whole_div(&d("2")).map(|x| x.1)), "1.5");
        assert_eq!(d("2.50").java_hash(), 250 * 31 + 2);
    }
}
