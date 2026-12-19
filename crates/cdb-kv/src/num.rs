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

/// A double as Redis accepts it: what `strtod` reads, whole, without spaces; NaN is refused.
pub fn parse_f64(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    if s.is_empty() || s.starts_with(|c: char| c.is_whitespace()) || s.ends_with(|c: char| c.is_whitespace()) {
        return None;
    }
    let l = s.to_ascii_lowercase();
    let t = l.trim_start_matches(['+', '-']);
    if t.starts_with("nan") {
        return None;
    }
    let v: f64 = match t {
        "inf" | "infinity" => {
            if l.starts_with('-') {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            }
        }
        _ => {
            if t.starts_with("0x") {
                return None;
            }
            s.parse().ok()?
        }
    };
    if v.is_nan() {
        None
    } else {
        Some(v)
    }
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
    // (integers print as integers, as d2string does through double2ll: -0 is 0)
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
        assert_eq!(fmt_f64(f64::INFINITY), "inf");
        assert_eq!(fmt_human(10.5 + 0.1), "10.6");
        assert_eq!(fmt_human(5000.0), "5000");
        assert_eq!(fmt_human(-0.5), "-0.5");
    }
}
