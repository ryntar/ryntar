//! `String.format`.
use super::exact::{Exact, HALF_UP};
use super::fault::thrown;
use super::misc::Obj;
use super::num::Whole;
use super::*;

/// The most characters one place may take: Java has no limit, a script could ask for any number of them.
const WIDEST: usize = 100_000;

#[derive(Clone, Debug, Default)]
struct Spec {
    /// the argument, from 1 on; `None`: the next, `Some(0)`: the last one again
    index: Option<usize>,
    flags: String,
    width: Option<usize>,
    precision: Option<usize>,
    /// the letter of a date
    date: bool,
    conv: char,
    /// written in capitals
    upper: bool,
    text: String,
}

fn bad(typ: &str, reason: impl Into<String>) -> EsError {
    thrown(typ, reason)
}

impl Spec {
    fn has(&self, flag: char) -> bool {
        self.flags.contains(flag)
    }

    fn mismatch(&self, flag: char) -> EsError {
        bad(
            "format_flags_conversion_mismatch_exception",
            format!("Conversion = {}, Flags = {flag}", self.conv),
        )
    }

    /// Whether the letter takes what stands before it: this is known before there is a value.
    fn check(&self) -> EsResult<()> {
        let refuse = |flags: &str| match flags.chars().find(|f| self.has(*f)) {
            Some(f) => Err(self.mismatch(f)),
            None => Ok(()),
        };
        let flags = || {
            let all = "-#+ 0,(<".chars().filter(|f| self.has(*f)).collect::<String>();
            Err(bad("illegal_format_flags_exception", format!("Flags = '{all}'")))
        };
        let width = |needs: bool| match needs && self.width.is_none() {
            true => Err(bad("missing_format_width_exception", self.text.clone())),
            false => Ok(()),
        };
        let precise = || match self.precision {
            Some(p) => Err(bad("illegal_format_precision_exception", p.to_string())),
            None => Ok(()),
        };
        let conv = self.conv.to_ascii_lowercase();
        if self.date {
            precise()?;
            if !DATES.contains(self.conv) {
                return Err(bad(
                    "unknown_format_conversion_exception",
                    format!("Conversion = 't{}'", self.conv),
                ));
            }
            refuse("#+ 0,(")?;
            return width(self.has('-'));
        }
        match conv {
            'n' => {
                if let Some(w) = self.width {
                    return Err(bad("illegal_format_width_exception", w.to_string()));
                }
                precise()?;
                match self.flags.is_empty() {
                    true => Ok(()),
                    false => flags(),
                }
            }
            '%' => {
                precise()?;
                match self.flags.as_str() {
                    "" | "-" => width(self.has('-')),
                    _ => flags(),
                }
            }
            's' | 'b' | 'h' | 'c' => {
                if conv == 'c' {
                    precise()?;
                }
                if conv != 's' {
                    refuse("#")?;
                }
                if conv == 'c' {
                    refuse("+ 0,(")?;
                    return width(self.has('-'));
                }
                width(self.has('-'))?;
                refuse("+ 0,(")
            }
            _ => {
                width(self.has('-') || self.has('0'))?;
                if self.has('-') && self.has('0') || self.has('+') && self.has(' ') {
                    return flags();
                }
                match conv {
                    'd' | 'o' | 'x' => {
                        precise()?;
                        refuse(if conv == 'd' { "#" } else { "," })
                    }
                    'a' => refuse("(,"),
                    'e' => refuse(","),
                    'g' => refuse("#"),
                    _ => Ok(()),
                }
            }
        }
    }
}

/// The letters of a date.
const DATES: &str = "HIklMNLQpsSTzZaAbBCdehjmyYrRcDF";

fn spec(s: &str) -> EsResult<(Spec, usize)> {
    let b = s.as_bytes();
    let unknown = |i: usize| {
        let c = s[i.min(s.len())..].chars().next().unwrap_or('%');
        bad("unknown_format_conversion_exception", format!("Conversion = '{c}'"))
    };
    let mut i = 1;
    let mut out = Spec::default();
    let digits = |i: usize| b[i..].iter().take_while(|c| c.is_ascii_digit()).count();
    let n = digits(i);
    if n > 0 && b.get(i + n) == Some(&b'$') {
        let at = match s[i..i + n].parse::<i32>() {
            Ok(0) => "Illegal format argument index = 0",
            Err(_) => "Format argument index: (not representable as int)",
            Ok(at) => {
                out.index = Some(at as usize);
                ""
            }
        };
        if !at.is_empty() {
            return Err(bad("illegal_format_argument_index_exception", at));
        }
        i += n + 1;
    } else if b.get(i) == Some(&b'<') {
        out.index = Some(0);
        out.flags.push('<');
        i += 1;
    }
    while let Some(c) = b.get(i).filter(|c| b"-#+ 0,(<".contains(c)) {
        if out.flags.contains(*c as char) {
            return Err(bad(
                "duplicate_format_flags_exception",
                format!("Flags = '{}'", *c as char),
            ));
        }
        if *c == b'<' {
            out.index = Some(0);
        }
        out.flags.push(*c as char);
        i += 1;
    }
    let n = digits(i);
    if n > 0 {
        out.width = Some(s[i..i + n].parse().unwrap_or(usize::MAX));
        i += n;
    }
    if b.get(i) == Some(&b'.') {
        let n = digits(i + 1);
        if n == 0 {
            return Err(unknown(i));
        }
        out.precision = Some(s[i + 1..i + 1 + n].parse().unwrap_or(usize::MAX));
        i += 1 + n;
    }
    if matches!(b.get(i), Some(b't' | b'T')) {
        out.date = true;
        out.upper = b[i] == b'T';
        i += 1;
    }
    let Some(c) = s.get(i..).and_then(|r| r.chars().next()) else {
        return Err(bad("unknown_format_conversion_exception", "Conversion = '%'"));
    };
    if !out.date && !"bBhHsScCdoxXeEfgGaA%n".contains(c) {
        return Err(unknown(i));
    }
    out.conv = c;
    i += c.len_utf8();
    out.text = s[..i].to_string();
    if out.width.unwrap_or(0) > WIDEST || out.precision.unwrap_or(0) > WIDEST {
        return Err(err(format!("[{}] asks for more than [{WIDEST}] characters", out.text)));
    }
    out.upper |= !out.date && c.is_ascii_uppercase();
    out.check()?;
    Ok((out, i))
}

/// The text of a format with its arguments (an array).
pub fn format(f: &str, args: &V) -> EsResult<String> {
    let args: Vec<V> = match args {
        V::Null => vec![V::Null],
        v => v.items()?.unwrap_or_else(|| vec![v.clone()]),
    };
    // (all of it is read before any of it is written)
    let mut rest = f;
    while let Some(i) = rest.find('%') {
        work_checked(4)?;
        rest = &rest[i..];
        rest = &rest[spec(rest)?.1..];
    }
    let (mut out, mut rest) = (String::new(), f);
    let (mut next, mut last) = (0, None);
    while let Some(i) = rest.find('%') {
        work_checked(4)?;
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        let (s, n) = spec(rest)?;
        rest = &rest[n..];
        match s.conv {
            _ if s.date => {}
            'n' => {
                out.push('\n');
                continue;
            }
            '%' => {
                out.push_str(&padded("%".into(), &s));
                check_len(out.len())?;
                continue;
            }
            _ => {}
        }
        let at = match s.index {
            None => {
                next += 1;
                next - 1
            }
            Some(0) => last.unwrap_or(usize::MAX),
            Some(i) => i - 1,
        };
        let Some(v) = args.get(at) else {
            return Err(bad(
                "missing_format_argument_exception",
                format!("Format specifier '{}'", s.text),
            ));
        };
        last = Some(at);
        let one = place(&s, v)?;
        check_len(out.len() + one.len())?;
        made(one.len());
        check_made()?;
        out.push_str(&one);
    }
    out.push_str(rest);
    check_len(out.len())?;
    Ok(out)
}

fn padded(text: String, s: &Spec) -> String {
    let n = text::len(&text);
    wrote(s.width.unwrap_or(0));
    let fill = " ".repeat(s.width.unwrap_or(0).saturating_sub(n));
    match s.flags.contains('-') {
        true => text + &fill,
        false => fill + &text,
    }
}

fn place(s: &Spec, v: &V) -> EsResult<String> {
    let has = |c: char| s.has(c);
    let clash = || {
        bad(
            "illegal_format_conversion_exception",
            format!("{} != {}", s.conv, v.java_name()),
        )
    };
    if s.date {
        let text = match v {
            V::Null => "null".into(),
            _ => date(s.conv, v)?.ok_or_else(clash)?,
        };
        return Ok(padded(if s.upper { text.to_uppercase() } else { text }, s));
    }
    let conv = s.conv.to_ascii_lowercase();
    let text = match conv {
        's' | 'b' | 'h' | 'c' => {
            if has('#') {
                return Err(s.mismatch('#'));
            }
            let mut t = match (conv, v) {
                ('b', V::Null) => "false".to_string(),
                ('b', V::Bool(b)) => b.to_string(),
                ('b', _) => "true".into(),
                (_, V::Null) => "null".into(),
                ('h', v) => format!("{:x}", lib::hash(v)?),
                ('c', V::Num(_) | V::F32(_) | V::Int(_)) => return Err(clash()),
                ('c', v) => match num::int(v) {
                    Some(n) => char::from_u32(n as u32)
                        .map(String::from)
                        .ok_or_else(|| bad("illegal_format_code_point_exception", format!("Code point = 0x{n:x}")))?,
                    None => return Err(clash()),
                },
                (_, v) => v.text()?,
            };
            if let Some(p) = s.precision.filter(|p| *p < text::len(&t)) {
                t = text::part(&t, 0, p);
            }
            t
        }
        _ if matches!(v, V::Null) => "null".into(),
        'd' | 'o' | 'x' => {
            let big = match v {
                V::Big(u) => Some(Whole::from(*u)),
                V::Obj(o) => match &*o.borrow() {
                    Obj::Whole(w) => Some(w.clone()),
                    _ => None,
                },
                V::Char(_) => return Err(clash()),
                _ => None,
            };
            let n = num::int(v);
            if n.is_none() && big.is_none() {
                return Err(clash());
            }
            if conv == 'd' {
                let (minus, digits) = match (n, &big) {
                    (Some(n), _) => (n < 0, n.unsigned_abs().to_string()),
                    (_, Some(w)) => (w.sign() < 0, w.clone().abs().text(10)),
                    _ => return Err(clash()),
                };
                return Ok(padded(signed(s, minus, "", digits, ""), s));
            }
            // (the digits of a number of a fixed width have no sign)
            if let (Some(f), None) = ("( +".chars().find(|f| has(*f)), &big) {
                return Err(s.mismatch(f));
            }
            // (of the width of their type)
            let bits = match (v, n) {
                (V::I32(i), _) => *i as u32 as u64,
                (V::I16(i), _) => *i as u16 as u64,
                (V::I8(i), _) => *i as u8 as u64,
                (_, Some(n)) => n as u64,
                _ => 0,
            };
            let radix = if conv == 'x' { 16 } else { 8 };
            let (minus, digits) = match &big {
                Some(w) => (w.sign() < 0, w.clone().abs().text(radix)),
                None => (false, text::unsigned(bits, radix as u64)),
            };
            let lead = match (has('#'), conv) {
                (false, _) => "",
                (_, 'x') => "0x",
                _ => "0",
            };
            signed(s, minus, lead, digits, "")
        }
        _ => {
            let exact = match v {
                V::Obj(o) => match &*o.borrow() {
                    Obj::Exact(e) => Some(e.clone()),
                    _ => None,
                },
                _ => None,
            };
            let x = match (v, &exact) {
                (V::Num(x), _) => *x,
                (V::F32(x), _) => *x as f64,
                (_, Some(e)) if conv != 'a' => e.double(),
                _ => return Err(clash()),
            };
            if exact.is_none() && !x.is_finite() {
                let name = if x.is_nan() { "NaN" } else { "Infinity" };
                let t = match (x < 0.0, has('('), has('+')) {
                    (true, true, _) => format!("({name})"),
                    (true, ..) => format!("-{name}"),
                    (_, _, true) if !x.is_nan() => format!("+{name}"),
                    _ if !x.is_nan() && has(' ') => format!(" {name}"),
                    _ => name.to_string(),
                };
                let mut s = s.clone();
                s.flags.retain(|c| c != '0');
                return Ok(padded(if s.upper { t.to_uppercase() } else { t }, &s));
            }
            if conv == 'a' {
                let digits = hex_digits(x.abs(), s.precision);
                signed(s, x.is_sign_negative(), "0x", digits, "")
            } else {
                // (from the digits a `double` is printed with, as Java rounds them)
                let e = match (exact, v) {
                    (Some(e), _) => e,
                    (_, V::F32(x)) => Exact::of_double((*x as f64).abs())?,
                    _ => Exact::of_double(x.abs())?,
                };
                let minus = x.is_sign_negative();
                let p = s.precision.unwrap_or(6);
                let e = if e.n.sign() < 0 { e.neg() } else { e };
                let (digits, tail) = match conv {
                    'f' => (e.scaled(p as i64, HALF_UP)?.plain(), String::new()),
                    'e' => scientific(&e, p)?,
                    _ => {
                        let p = p.max(1);
                        let r = e.round(p as i64, HALF_UP)?;
                        let low = Exact::parse("0.0001")?;
                        let high = Exact::of(Whole::ten(p as u32)?, 0);
                        match r.n.is_zero() || r.order(&low).is_ge() && r.order(&high).is_lt() {
                            true => {
                                let whole = r.precision() - r.scale as i64;
                                let places = if r.n.is_zero() { p as i64 - 1 } else { p as i64 - whole };
                                (e.scaled(places.max(0), HALF_UP)?.plain(), String::new())
                            }
                            false => scientific(&e, p - 1)?,
                        }
                    }
                };
                let digits = if has('#') && !digits.contains('.') {
                    digits + "."
                } else {
                    digits
                };
                signed(s, minus, "", digits, &tail)
            }
        }
    };
    Ok(padded(if s.upper { text.to_uppercase() } else { text }, s))
}

/// The digits with one before the point, and the exponent.
fn scientific(e: &Exact, places: usize) -> EsResult<(String, String)> {
    if e.n.is_zero() {
        return Ok((Exact::of(Whole::default(), places as i32).plain(), "e+00".into()));
    }
    let r = e.round(places as i64 + 1, HALF_UP)?;
    let exp = r.precision() - 1 - r.scale as i64;
    let m = Exact::of(r.n.clone(), r.precision() as i32 - 1).scaled(places as i64, HALF_UP)?;
    Ok((
        m.plain(),
        format!("e{}{:02}", if exp < 0 { '-' } else { '+' }, exp.abs()),
    ))
}

/// The digits of a number that is not below zero as `%a` writes them, without the `0x`.
fn hex_digits(x: f64, places: Option<usize>) -> String {
    // (none are asked for: one is given)
    let places = places.map(|p| p.max(1));
    let text = |x: f64| text::hex_text(x, false)[2..].to_string();
    let Some(places) = places else { return text(x) };
    let out = match x == 0.0 || places >= 13 {
        true => text(x),
        false => {
            // (a number with fewer bits than others is rounded as one with all of them)
            let small = x < f64::MIN_POSITIVE;
            let up = if small { x * 2f64.powi(54) } else { x };
            let drop = 52 - 4 * places;
            let (kept, rest, half) = (up.to_bits() >> drop, up.to_bits() & ((1 << drop) - 1), 1 << (drop - 1));
            let more = rest > half || rest == half && kept & 1 == 1;
            let near = f64::from_bits((kept + more as u64) << drop);
            match near.is_infinite() {
                true => "1.0p1024".into(),
                false => {
                    let t = text(near);
                    let (digits, exp) = t.split_once('p').unwrap_or((&t, "0"));
                    let exp = exp.parse::<i32>().unwrap_or(0) - if small { 54 } else { 0 };
                    format!("{digits}p{exp}")
                }
            }
        }
    };
    let (digits, exp) = out.split_once('p').unwrap_or((&out, "0"));
    let there = digits.len().saturating_sub(2);
    wrote(places);
    format!("{digits}{}p{exp}", "0".repeat(places.saturating_sub(there)))
}

/// A number with its sign, what stands before its digits, groups of three and zeros.
fn signed(s: &Spec, minus: bool, lead: &str, digits: String, tail: &str) -> String {
    let has = |c: char| s.has(c);
    let (whole, part) = match digits.find('.') {
        Some(i) => digits.split_at(i),
        None => (&digits[..], ""),
    };
    let mut head = String::new();
    for (i, c) in whole.chars().enumerate() {
        if has(',') && i > 0 && (whole.len() - i) % 3 == 0 {
            head.push(',');
        }
        head.push(c);
    }
    let (before, after) = match (minus, has('(')) {
        (true, true) => ("(", ")"),
        (true, _) => ("-", ""),
        _ if has('+') => ("+", ""),
        _ if has(' ') => (" ", ""),
        _ => ("", ""),
    };
    let body = head + part + tail;
    let zeros = match has('0') {
        true => s
            .width
            .unwrap_or(0)
            .saturating_sub(body.len() + before.len() + lead.len() + after.len()),
        false => 0,
    };
    format!("{before}{lead}{}{body}{after}", "0".repeat(zeros))
}

/// The letters of the patterns of dates whose parts a letter of a format writes.
fn parts(conv: char) -> &'static str {
    match conv {
        'H' | 'k' => "H",
        'I' | 'l' => "h",
        'M' => "m",
        'S' | 'N' | 'L' => "s",
        'p' => "a",
        'z' => "x",
        'Z' => "z",
        'a' | 'A' => "E",
        'b' | 'h' | 'B' | 'm' => "M",
        'C' | 'Y' | 'y' => "y",
        'j' => "D",
        'd' | 'e' => "d",
        'R' => "Hm",
        'T' => "Hms",
        'r' => "hmsa",
        'D' => "Mdy",
        'F' => "yMd",
        'c' => "EMdHmszy",
        _ => "",
    }
}

/// `%tY` and the like; `None`: the value has no such part.
fn date(conv: char, v: &V) -> EsResult<Option<String>> {
    let (ms, rest, zone) = match v {
        V::Int(ms) => (*ms, 0, crate::tz::Zone::UTC),
        V::Obj(o) => match &*o.borrow() {
            Obj::Date(ms) => (*ms, 0, crate::tz::Zone::UTC),
            _ => return Ok(None),
        },
        V::Time(t) => {
            if matches!(conv, 's' | 'Q') && t.millis().is_none() || !t.has_all(parts(conv)) {
                return Ok(None);
            }
            match t.in_full() {
                Some(m) => m,
                None => return Ok(None),
            }
        }
        _ => return Ok(None),
    };
    let print = |p: &str| match crate::datefmt::items(p) {
        Ok(i) => crate::datefmt::print(&i, ms, &zone),
        Err(_) => String::new(),
    };
    Ok(Some(match conv {
        'H' => print("HH"),
        'I' => print("hh"),
        'k' => print("H"),
        'l' => print("h"),
        'M' => print("mm"),
        'S' => print("ss"),
        'L' => print("SSS"),
        'N' => print("SSS") + &format!("{rest:06}"),
        'p' => print("a").to_lowercase(),
        'z' => print("xx"),
        'Z' => print("z"),
        's' => ms.div_euclid(1000).to_string(),
        'Q' => ms.to_string(),
        'B' => print("MMMM"),
        'b' | 'h' => print("MMM"),
        'A' => print("EEEE"),
        'a' => print("EEE"),
        'C' => format!("{:02}", print("yyyy").parse::<i64>().unwrap_or(0) / 100),
        'Y' => print("yyyy").replace('+', ""),
        'y' => print("yy"),
        'j' => format!("{:03}", print("D").parse::<i64>().unwrap_or(0)),
        'm' => print("MM"),
        'd' => print("dd"),
        'e' => print("d"),
        'R' => print("HH:mm"),
        'T' => print("HH:mm:ss"),
        'r' => print("hh:mm:ss a"),
        'D' => print("MM/dd/yy"),
        'F' => print("yyyy-MM-dd").replace('+', ""),
        'c' => print("EEE MMM dd HH:mm:ss z ") + &print("yyyy").replace('+', ""),
        _ => return Ok(None),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_as_java() {
        let of = |f: &str, a: Vec<V>| match format(f, &V::list(a)) {
            Ok(s) => s,
            Err(e) if e.reason == super::super::fault::NO_REASON => e.typ,
            Err(e) => e.reason,
        };
        let x = |x: f64| vec![V::Num(x)];
        let i = |i: i32| vec![V::I32(i)];
        for (f, a, out) in [
            ("%.2f", x(1.005), "1.01"),
            ("%.0f", x(0.5), "1"),
            ("%f", x(-0.0), "-0.000000"),
            ("%,.1f", x(1234567.89), "1,234,567.9"),
            ("%e", x(12345.678), "1.234568e+04"),
            ("%g", x(12345.678), "12345.7"),
            ("%g", x(0.00001), "1.00000e-05"),
            ("%08.2f|", x(-3.25159), "-0003.25|"),
            ("%5d|%-5d|", vec![V::I32(42), V::I32(7)], "   42|7    |"),
            ("%05d", i(-42), "-0042"),
            ("%,d", i(1234567), "1,234,567"),
            ("%(d", i(-5), "(5)"),
            ("%x %X", vec![V::I32(-1), V::I32(255)], "ffffffff FF"),
            ("%#o", i(8), "010"),
            ("%2$s %1$s %<s", vec![V::str("a"), V::str("b")], "b a a"),
            ("%.3s|%5s|", vec![V::str("abcdef"), V::str("x")], "abc|    x|"),
            ("%b %c %%", vec![V::Null, V::Char(65)], "false A %"),
            ("%d", x(1.0), "d != java.lang.Double"),
            ("%s", vec![], "Format specifier '%s'"),
            ("%q", i(1), "Conversion = 'q'"),
            ("%-d", i(1), "%-d"),
            ("%tF", vec![V::Int(0)], "1970-01-01"),
        ] {
            assert_eq!(of(f, a), out, "{f}");
        }
    }
}
