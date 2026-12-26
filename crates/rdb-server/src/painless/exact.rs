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

/// Java allows a scale of 32 bits; a script could write out as many zeros.
const SCALES: i64 = 100_000;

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

fn scale(s: i64) -> EsResult<i32> {
    if s.abs() > SCALES {
        return Err(thrown(
            "arithmetic_exception",
            if s > 0 { "Underflow" } else { "Overflow" },
        ));
    }
    Ok(s as i32)
}

impl Exact {
    pub fn of(n: Whole, scale: i32) -> Exact {
        Exact { n, scale }
    }

    /// `new BigDecimal(text)`
    pub fn parse(s: &str) -> EsResult<Exact> {
        let bad = || thrown("number_format_exception", super::fault::NO_REASON);
        let (digits, exp) = match s.find(['e', 'E']) {
            Some(i) => (&s[..i], s[i + 1..].parse::<i64>().map_err(|_| bad())?),
            None => (s, 0),
        };
        let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
        let unsigned = whole.trim_start_matches(['-', '+']);
        if unsigned.len() + part.len() == 0 || whole.len() - unsigned.len() > 1 || part.starts_with(['-', '+']) {
            return Err(bad());
        }
        let n = Whole::parse(&format!("{whole}{part}"), 10).ok_or_else(bad)?;
        Ok(Exact::of(n, scale(part.len() as i64 - exp)?))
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
        match to - self.scale {
            0 => Ok(self.n.clone()),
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
        Ok(Exact::of(self.n.mul(&o.n)?, scale(self.scale as i64 + o.scale as i64)?))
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
        let by = Whole::ten((self.scale - to) as u32)?;
        Ok(Exact::of(quotient(&self.n, &by, mode)?, to))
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
            false => self.clone().stripped(-SCALES),
        }
    }

    /// `divide(o)`: exact, or an error; with digits: rounded to these.
    pub fn div(&self, o: &Exact, digits: i64, mode: u8) -> EsResult<Exact> {
        if let Some(e) = Exact::zero(o, self) {
            return Err(e);
        }
        let wanted = self.scale as i64 - o.scale as i64;
        if self.n.is_zero() {
            return Ok(Exact::of(Whole::default(), scale(wanted)?));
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
        let out = Exact::of(q, scale(s)?).round(if digits == 0 { 0 } else { places }, mode)?;
        match r.is_zero() {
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
        let (a, b, _) = self.level(o)?;
        let q = Exact::of(a.div(&b)?.0, 0);
        let wanted = self.scale as i64 - o.scale as i64;
        let q = match q.n.is_zero() {
            true => Exact::of(q.n, scale(wanted)?),
            false if wanted > 0 => q.scaled(wanted, UNNECESSARY)?,
            false => q.stripped(wanted)?,
        };
        let r = self.add(&q.mul(o)?.neg())?;
        Ok((q, r))
    }

    pub fn order(&self, o: &Exact) -> Ordering {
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
        super::wrote(self.scale.unsigned_abs() as usize);
        let digits = self.n.clone().abs().text(10);
        let sign = if self.n.sign() < 0 { "-" } else { "" };
        let s = self.scale;
        match s {
            _ if s <= 0 => match self.n.is_zero() {
                true => "0".into(),
                false => format!("{sign}{digits}{}", "0".repeat(-s as usize)),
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
