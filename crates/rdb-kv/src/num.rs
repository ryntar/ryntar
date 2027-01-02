//! Numbers as Redis reads and writes them: strict integers (`string2ll`), doubles (`strtod` without spaces),
//! the shortest form of a double in replies (`fpconv_dtoa`) and the fixed form of `INCRBYFLOAT`.

/// An integer as Redis accepts it: an optional `-`, digits, no leading zero, no `+`, no spaces, within i64.
pub fn parse_i64(b: &[u8]) -> Option<i64> {
    if b.is_empty() || b.len() > 20 {
        return None;
    }
    let (neg, d) = if b[0] == b'-' { (true, &b[1..]) } else { (false, b) };
    if d.is_empty() || (d[0] == b'0' && (d.len() > 1 || neg)) {
        return None;
    }
    let mut v: i64 = 0;
    for &c in d {
        if !c.is_ascii_digit() {
            return None;
        }
        let x = (c - b'0') as i64;
        v = if neg {
            v.checked_mul(10)?.checked_sub(x)?
        } else {
            v.checked_mul(10)?.checked_add(x)?
        };
    }
    Some(v)
}

thread_local! {
    static RECORDS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the command that runs on this thread now is a record of a journal or of a primary: a number that an earlier
/// version accepted is read as that version read it, or the record would be lost.
pub fn reads_records(yes: bool) {
    RECORDS.with(|r| r.set(yes));
}

/// See [`reads_records`]: what an earlier version read must be read again.
pub fn of_record() -> bool {
    RECORDS.with(|r| r.get())
}

/// A double as Redis accepts it: what `strtod` reads, whole, without spaces; NaN is refused.
pub fn parse_f64(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    if s.is_empty() || s.starts_with(|c: char| c.is_whitespace()) || s.ends_with(|c: char| c.is_whitespace()) {
        return None;
    }
    let t = match RECORDS.with(|r| r.get()) {
        true => s.trim_start_matches(['+', '-']),
        false => s.strip_prefix(['+', '-']).unwrap_or(s),
    };
    if t.eq_ignore_ascii_case("inf") || t.eq_ignore_ascii_case("infinity") {
        return Some(match s.starts_with('-') {
            true => f64::NEG_INFINITY,
            false => f64::INFINITY,
        });
    }
    let v: f64 = s.parse().ok()?;
    // (ERANGE of `strtod`: digits too large for a double, or so small that nothing is left of them)
    let zero = || {
        t.bytes()
            .take_while(|c| !matches!(c, b'e' | b'E'))
            .all(|c| matches!(c, b'0' | b'.'))
    };
    if !v.is_finite() || v == 0.0 && !zero() {
        return RECORDS.with(|r| r.get()).then_some(v).filter(|v| !v.is_nan());
    }
    Some(v)
}

/// The end of a range of scores: as `strtod` reads it, which Redis asks for nothing but that all of it is read. So spaces
/// before the number are passed, what is too large is infinite, what is too small is 0, and no text at all is 0, too.
pub fn parse_bound(b: &[u8]) -> Option<f64> {
    if b.is_empty() {
        return Some(0.0);
    }
    let t = after_spaces(b);
    let plain = || std::str::from_utf8(t).ok()?.parse::<f64>().ok();
    parse_f64(t).or_else(plain).filter(|v| !v.is_nan())
}

/// `b` from the first byte on that `isspace` of C says no to.
pub fn after_spaces(b: &[u8]) -> &[u8] {
    let n = b.iter().take_while(|c| matches!(c, b' ' | 9..=13)).count();
    &b[n..]
}

/// The shortest digits of `x` (> 0, finite) and the power of ten of the last one: `x = digits * 10^k`.
fn shortest(x: f64) -> (Vec<u8>, i32) {
    let e = format!("{x:e}");
    let (m, exp) = e.split_once('e').unwrap_or((&e, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let digits: Vec<u8> = m.bytes().filter(|c| c.is_ascii_digit()).collect();
    let k = exp - (digits.len() as i32 - 1);
    (digits, k)
}

/// A double in a reply (`ZSCORE`, RESP3 doubles), as `fpconv_dtoa` of Redis writes it.
pub fn fmt_f64(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if x == 0.0 {
        return if x.is_sign_negative() { "-0".into() } else { "0".into() };
    }
    // (integers print as integers, as d2string does through double2ll)
    if x.fract() == 0.0 && x.abs() <= (i64::MAX / 2) as f64 {
        return (x as i64).to_string();
    }
    let neg = x < 0.0;
    let (digits, k) = shortest(x.abs());
    let nd = digits.len() as i32;
    let exp = (k + nd - 1).abs();
    let mut s = String::new();
    if neg {
        s.push('-');
    }
    let ds = std::str::from_utf8(&digits).unwrap_or("0");
    if k >= 0 && exp < nd + 7 {
        s.push_str(ds);
        for _ in 0..k {
            s.push('0');
        }
        return s;
    }
    if k < 0 && (k > -7 || exp < 4) {
        let offset = nd - k.abs();
        if offset <= 0 {
            s.push_str("0.");
            for _ in 0..(-offset) {
                s.push('0');
            }
            s.push_str(ds);
        } else {
            s.push_str(&ds[..offset as usize]);
            s.push('.');
            s.push_str(&ds[offset as usize..]);
        }
        return s;
    }
    let nd2 = nd.min(18 - neg as i32) as usize;
    s.push_str(&ds[..1]);
    if nd2 > 1 {
        s.push('.');
        s.push_str(&ds[1..nd2]);
    }
    s.push('e');
    s.push(if k + nd - 1 < 0 { '-' } else { '+' });
    s.push_str(&exp.to_string());
    s
}

/// A double as `INCRBYFLOAT` and `HINCRBYFLOAT` store it: fixed notation, at most 17 decimals, no trailing zeros.
pub fn fmt_human(x: f64) -> String {
    if x == 0.0 {
        return "0".into();
    }
    let (digits, k) = shortest(x.abs());
    let ds = std::str::from_utf8(&digits).unwrap_or("0");
    let mut s = String::new();
    if x < 0.0 {
        s.push('-');
    }
    if k >= 0 {
        s.push_str(ds);
        for _ in 0..k {
            s.push('0');
        }
        return s;
    }
    let dec = (-k) as usize;
    if dec > 17 {
        // past 17 decimals Redis rounds (`%.17Lf`)
        let r = format!("{x:.17}");
        let r = r.trim_end_matches('0').trim_end_matches('.');
        return if r == "-0" || r.is_empty() {
            "0".into()
        } else {
            r.to_string()
        };
    }
    let nd = digits.len();
    if nd <= dec {
        s.push_str("0.");
        for _ in 0..(dec - nd) {
            s.push('0');
        }
        s.push_str(ds);
    } else {
        s.push_str(&ds[..nd - dec]);
        s.push('.');
        s.push_str(&ds[nd - dec..]);
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doubles_are_read_as_strtod_reads_them() {
        for (x, want) in [
            ("inf", f64::INFINITY),
            ("+Infinity", f64::INFINITY),
            ("-INF", f64::NEG_INFINITY),
            ("-0", 0.0),
            ("0e5", 0.0),
            ("+1.5e2", 150.0),
            ("5e-324", 5e-324),
        ] {
            assert_eq!(parse_f64(x.as_bytes()), Some(want), "{x}");
        }
        let bad = [
            "--inf",
            "+-inf",
            "-+infinity",
            "nan",
            "-nan",
            "1e400",
            "-1e400",
            "1e-400",
            "0x10",
            "",
            " 1",
        ];
        for x in bad {
            assert_eq!(parse_f64(x.as_bytes()), None, "{x}");
        }
        // (the journal of an earlier version has them as they were sent)
        reads_records(true);
        assert_eq!(parse_f64(b"--inf"), Some(f64::NEG_INFINITY));
        assert_eq!(parse_f64(b"1e400"), Some(f64::INFINITY));
        assert_eq!(parse_f64(b"1e-400"), Some(0.0));
        assert_eq!(parse_f64(b"nan"), None);
        reads_records(false);
    }

    #[test]
    fn ends_of_ranges_are_read_as_strtod_reads_them() {
        for (x, want) in [
            ("1.5", 1.5),
            (" \t5", 5.0),
            ("", 0.0),
            ("1e400", f64::INFINITY),
            ("-1e400", f64::NEG_INFINITY),
            ("1e-400", 0.0),
            ("-inf", f64::NEG_INFINITY),
        ] {
            assert_eq!(parse_bound(x.as_bytes()), Some(want), "{x:?}");
        }
        for x in ["5 ", " ", "nan", "1x", "--1"] {
            assert_eq!(parse_bound(x.as_bytes()), None, "{x:?}");
        }
    }

    #[test]
    fn integers_are_read_strictly() {
        assert_eq!(parse_i64(b"0"), Some(0));
        assert_eq!(parse_i64(b"-12"), Some(-12));
        assert_eq!(parse_i64(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_i64(b"-9223372036854775808"), Some(i64::MIN));
        for bad in [
            &b""[..],
            b"01",
            b"+1",
            b" 1",
            b"1 ",
            b"-0",
            b"9223372036854775808",
            b"1a",
            b"-",
        ] {
            assert_eq!(parse_i64(bad), None, "{:?}", std::str::from_utf8(bad));
        }
    }

    #[test]
    fn doubles_print_in_their_shortest_form() {
        assert_eq!(fmt_f64(1.5), "1.5");
        assert_eq!(fmt_f64(3.0), "3");
        assert_eq!(fmt_f64(-2.25), "-2.25");
        assert_eq!(fmt_f64(0.1), "0.1");
        assert_eq!(fmt_f64(100.0), "100");
        assert_eq!(fmt_f64(0.0), "0");
        assert_eq!(fmt_f64(-0.0), "-0");
        assert_eq!(fmt_f64(f64::INFINITY), "inf");
        assert_eq!(fmt_human(10.5 + 0.1), "10.6");
        assert_eq!(fmt_human(5000.0), "5000");
        assert_eq!(fmt_human(-0.5), "-0.5");
    }
}
