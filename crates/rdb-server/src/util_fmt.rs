//! Value formatting as in ES.

/// Epoch milliseconds → `strict_date_optional_time` (UTC, with milliseconds), like ES's key_as_string.
pub fn date_string(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let milli = ms.rem_euclid(1000);
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    // (Java: a year of more than four digits and one before the year 0 have their sign before all of the digits)
    let sign = match y {
        ..0 => "-",
        0..10_000 => "",
        _ => "+",
    };
    let y = y.unsigned_abs();
    format!(
        "{sign}{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{milli:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Epoch days → (year, month 1..12, day).
pub fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// (year, month, day) → epoch days.
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Start of a calendar period of `months` months (1 — month, 3 — quarter, 12 — year), UTC, in ms.
pub fn month_floor(ms: i64, months: u32) -> i64 {
    let (y, m, _) = civil_from_days(ms.div_euclid(86_400_000));
    let idx = y * 12 + (m - 1);
    let idx = idx - idx.rem_euclid(months as i64);
    days_from_civil(idx.div_euclid(12), idx.rem_euclid(12) + 1, 1).saturating_mul(86_400_000)
}

/// Shift by `months` months from the period start.
pub fn add_months(ms: i64, months: u32) -> i64 {
    let (y, m, _) = civil_from_days(ms.div_euclid(86_400_000));
    let idx = y * 12 + (m - 1) + months as i64;
    days_from_civil(idx.div_euclid(12), idx.rem_euclid(12) + 1, 1).saturating_mul(86_400_000)
}

/// A double the way Elasticsearch writes it in a response. Its JSON generator (Jackson) prints a `double` with
/// Java's `Double.toString`: the shortest decimal that reads back as the same double, of at least two significant
/// digits (when one digit would do, the two-digit decimal closest to the exact value: `4.9E-324`, not `5.0E-324`);
/// of two such decimals equally close, the one ending in an even digit. Laid out plainly from 10^-3 up to 10^7
/// (`0.001`, `9999999.0`, at least one fraction digit) and in scientific notation outside (`1.0E7`,
/// `1.314331886E9`, `9.9E-4`). NaN and the infinities as Java prints them (never valid JSON numbers: callers keep
/// them out of a response).
pub fn java_double(d: f64, out: &mut String) {
    use std::fmt::Write;
    if !d.is_finite() {
        out.push_str(if d.is_nan() {
            "NaN"
        } else if d > 0.0 {
            "Infinity"
        } else {
            "-Infinity"
        });
        return;
    }
    if d.is_sign_negative() {
        out.push('-');
    }
    let a = d.abs();
    if a == 0.0 {
        out.push_str("0.0");
        return;
    }
    // (an integer below 2^53 is exact: its digits are the shortest decimal; the usual keys, counts and sums)
    if a.fract() == 0.0 && a < 9_007_199_254_740_992.0 {
        if a < 1e7 {
            let _ = write!(out, "{}.0", a as u64);
        } else {
            let mut buf = (a as u64).to_string();
            let exp = buf.len() as i32 - 1;
            while buf.len() > 1 && buf.ends_with('0') {
                buf.pop();
            }
            layout(&buf, exp, a, out);
        }
        return;
    }
    // The shortest digits; then the decimal of that many digits (at least two) closest to the exact value,
    // ties to even (Rust's precision formatting): Java's choice whenever it still reads back as `a` (it may
    // not next to a power of two, where the gap below is half the gap above: then the shortest stands).
    let shortest = format!("{a:e}");
    let (m, _) = shortest.split_once('e').unwrap_or((&shortest, "0"));
    let n = m.bytes().filter(u8::is_ascii_digit).count();
    let p = n.max(2) - 1;
    let closest = format!("{a:.p$e}");
    let pick = if closest.parse::<f64>() == Ok(a) {
        &closest
    } else {
        &shortest
    };
    let (m, e) = pick.split_once('e').unwrap_or((pick, "0"));
    let mut digits: String = m.chars().filter(char::is_ascii_digit).collect();
    while digits.len() > 1 && digits.ends_with('0') {
        digits.pop();
    }
    layout(&digits, e.parse().unwrap_or(0), a, out);
}

/// A number as Java's `Double.parseDouble` reads it.
pub fn parse_java_double(s: &str) -> Option<f64> {
    let s = s.trim();
    let plain = s.strip_prefix(['+', '-']).unwrap_or(s);
    if !matches!(plain, "NaN" | "Infinity") && !plain.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        // (Rust knows more names of infinity)
        return None;
    }
    match plain.ends_with(['f', 'F', 'd', 'D']) {
        true => s[..s.len() - 1].parse().ok(),
        false => s.parse().ok(),
    }
}

/// A double as a response has it: what is no number by its name.
pub fn double_json(x: f64) -> serde_json::Value {
    match x.is_finite() {
        true => x.into(),
        false => java_double_string(x).into(),
    }
}

/// The double that [`double_json`] wrote, or any other number of a request or a response.
pub fn json_double(v: &serde_json::Value) -> Option<f64> {
    match v.as_str() {
        None => v.as_f64(),
        Some("NaN") => Some(f64::NAN),
        Some("Infinity") => Some(f64::INFINITY),
        Some("-Infinity") => Some(f64::NEG_INFINITY),
        Some(_) => None,
    }
}

/// [`java_double`] as a new string: a double turned into text by Elasticsearch (`String.valueOf(double)`), as in
/// the keys of range buckets, of keyed histograms and of keyed percentiles.
pub fn java_double_string(d: f64) -> String {
    let mut s = String::with_capacity(24);
    java_double(d, &mut s);
    s
}

/// A float as Java turns it into text (`String.valueOf(float)`).
pub fn java_float_string(x: f32) -> String {
    java_double_string(if x.is_finite() { float_digits(x) } else { x.into() })
}

/// The whole part of a decimal number in a text (`-12.5e3`), exactly: a double has 53 bits. `None`: no such text, or
/// more than any integer type holds.
pub fn whole_part(s: &str) -> Option<i128> {
    let (number, exp) = match s.split_once(['e', 'E']) {
        Some((n, e)) => (n, e.parse::<i64>().ok()?),
        None => (s, 0),
    };
    let below = number.starts_with('-');
    let (whole, part) = {
        let n = number.strip_prefix(['-', '+']).unwrap_or(number);
        n.split_once('.').unwrap_or((n, ""))
    };
    let digits = || whole.bytes().chain(part.bytes());
    if digits().next().is_none() || !digits().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let zeros = digits().take_while(|d| *d == b'0').count();
    if zeros == whole.len() + part.len() {
        return Some(0);
    }
    // (the digits before the point, which the exponent moves, but the zeros they begin with)
    let n = (whole.len() as i64).saturating_add(exp).saturating_sub(zeros as i64);
    // (more than an `i128` has)
    if n > 39 {
        return None;
    }
    let n = digits()
        .skip(zeros)
        .chain(std::iter::repeat(b'0'))
        .take(n.max(0) as usize)
        .try_fold(0i128, |n, d| n.checked_mul(10)?.checked_add(i128::from(d - b'0')))?;
    Some(if below { -n } else { n })
}

/// The whole part of a number in a text as a long, if it is one.
pub fn long_part(s: &str) -> Option<i64> {
    s.parse().ok().or_else(|| i64::try_from(whole_part(s)?).ok())
}

/// `digits` (no trailing zeros) × 10^(`exp` - digits + 1), laid out as `Double.toString` does for `a`.
fn layout(digits: &str, exp: i32, a: f64, out: &mut String) {
    if (1e-3..1e7).contains(&a) {
        if exp >= 0 {
            let int_len = exp as usize + 1;
            if digits.len() > int_len {
                out.push_str(&digits[..int_len]);
                out.push('.');
                out.push_str(&digits[int_len..]);
            } else {
                out.push_str(digits);
                out.push_str(&"0".repeat(int_len - digits.len()));
                out.push_str(".0");
            }
        } else {
            out.push_str("0.");
            out.push_str(&"0".repeat((-exp - 1) as usize));
            out.push_str(digits);
        }
    } else {
        out.push_str(&digits[..1]);
        out.push('.');
        out.push_str(if digits.len() > 1 { &digits[1..] } else { "0" });
        out.push('E');
        let _ = std::fmt::Write::write_fmt(out, format_args!("{exp}"));
    }
}

/// serde_json's compact output with the doubles of [`java_double`]: what a response body is written with.
#[derive(Clone, Copy, Default)]
pub struct EsFormatter;

impl serde_json::ser::Formatter for EsFormatter {
    fn write_f64<W: ?Sized + std::io::Write>(&mut self, w: &mut W, value: f64) -> std::io::Result<()> {
        let mut s = String::with_capacity(24);
        java_double(value, &mut s);
        w.write_all(s.as_bytes())
    }
    fn write_f32<W: ?Sized + std::io::Write>(&mut self, w: &mut W, value: f32) -> std::io::Result<()> {
        // (a float is written by the digits of its own shortest form, as Java's `Float.toString` does)
        let v = float_digits(value);
        self.write_f64(w, v)
    }
    /// (a control character without a short escape has its digits in upper case)
    fn write_char_escape<W: ?Sized + std::io::Write>(
        &mut self,
        w: &mut W,
        escape: serde_json::ser::CharEscape,
    ) -> std::io::Result<()> {
        use serde_json::ser::{CharEscape, CompactFormatter};
        match escape {
            CharEscape::AsciiControl(b) => write!(w, "\\u{b:04X}"),
            other => CompactFormatter.write_char_escape(w, other),
        }
    }
    /// A character beyond the BMP is written as its two UTF-16 units, escaped (`\uD83D\uDE00`), any other as it
    /// is: Jackson's `UTF8JsonGenerator` does so for every Java string and field name (`_outputMultiByteChar`),
    /// and Elasticsearch leaves its `COMBINE_UNICODE_SURROGATES_IN_UTF8` off. Not so where Elasticsearch copies
    /// bytes: a whole `_source` (see `util::raw_mark`).
    fn write_string_fragment<W: ?Sized + std::io::Write>(&mut self, w: &mut W, fragment: &str) -> std::io::Result<()> {
        // (the first byte of such a character, and of no other)
        let wide = |b: &u8| *b >= 0xF0;
        let mut rest = fragment;
        while let Some(at) = rest.as_bytes().iter().position(wide) {
            let (before, from) = rest.split_at(at);
            w.write_all(before.as_bytes())?;
            let Some(c) = from.chars().next() else { break };
            let mut units = [0u16; 2];
            for u in c.encode_utf16(&mut units) {
                write!(w, "\\u{u:04X}")?;
            }
            rest = &from[c.len_utf8()..];
        }
        w.write_all(rest.as_bytes())
    }
}

/// `serde_json::to_vec` with [`EsFormatter`].
pub fn to_vec<T: serde::Serialize + ?Sized>(v: &T) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    let _ = to_writer(&mut out, v);
    out
}

/// `serde_json::to_writer` with [`EsFormatter`].
pub fn to_writer<W: std::io::Write, T: serde::Serialize + ?Sized>(w: W, v: &T) -> serde_json::Result<()> {
    let mut ser = serde_json::Serializer::with_formatter(w, EsFormatter);
    v.serialize(&mut ser)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_whole_part_of_a_number_in_a_text() {
        for (text, is) in [
            ("0.1e12", Some(100_000_000_000)),
            ("0.0001e20", Some(10_000_000_000_000_000)),
            ("-12.5e3", Some(-12_500)),
            ("12.99", Some(12)),
            ("0.05e1", Some(0)),
            ("125e-1", Some(12)),
            ("007", Some(7)),
            ("0e999999999999", Some(0)),
            ("0.000", Some(0)),
            ("1e-999999999999", Some(0)),
            ("9007199254740993.0", Some(9_007_199_254_740_993)),
            ("1e38", Some(10i128.pow(38))),
            ("1e39", None),
            ("1e999999999999", None),
            (".", None),
            ("1e", None),
            ("x", None),
        ] {
            assert_eq!(whole_part(text), is, "{text}");
        }
        assert_eq!(long_part("0.0001e30"), None);
    }

    fn jd(d: f64) -> String {
        let mut s = String::new();
        java_double(d, &mut s);
        s
    }

    #[test]
    fn strings_as_jackson_writes_them() {
        for (text, want) in [
            ("a", r#""a""#),
            ("\n\u{1f}", r#""\n\u001F""#),
            ("\u{1F600}", r#""\uD83D\uDE00""#),
            (
                "x\u{1F600}\"\u{1F468}\u{200D}\u{1F469}\u{FF5E}y",
                "\"x\\uD83D\\uDE00\\\"\\uD83D\\uDC68\u{200D}\\uD83D\\uDC69\u{FF5E}y\"",
            ),
            ("\u{10FFFF}\u{FFFF}\u{e9}", "\"\\uDBFF\\uDFFF\u{FFFF}\u{e9}\""),
        ] {
            assert_eq!(String::from_utf8(to_vec(text)).unwrap(), want);
        }
        // field names too
        assert_eq!(to_vec(&serde_json::json!({"\u{1F600}": 1})), br#"{"\uD83D\uDE00":1}"#);
    }

    #[test]
    fn java_double_layout() {
        for (d, want) in [
            (1314331886.0, "1.314331886E9"),
            (19274244.0, "1.9274244E7"),
            (1e7, "1.0E7"),
            (9999999.0, "9999999.0"),
            (9999999.999, "9999999.999"),
            (0.001, "0.001"),
            (0.00099, "9.9E-4"),
            (100.0, "100.0"),
            (0.1, "0.1"),
            (-0.0, "-0.0"),
            (0.0, "0.0"),
            (-12345678.9, "-1.23456789E7"),
            (1974150122960.0, "1.97415012296E12"),
            (5e-324, "4.9E-324"),
            (1e23, "1.0E23"),
            (2f64.powi(63), "9.223372036854776E18"),
            (f64::MAX, "1.7976931348623157E308"),
            (559.4413324451501, "559.4413324451501"),
            (-1.5e-7, "-1.5E-7"),
        ] {
            assert_eq!(jd(d), want, "{d:?}");
        }
    }

    /// Expected texts printed by `Double.toString` of the JDK that ES 9.5.7 bundles (27.0.1): the cases above,
    /// every double of a 743k sample whose correctly rounded shortest decimal does not read back, ties of two
    /// shortest decimals, one-digit shortest forms and random doubles.
    #[test]
    fn java_double_matches_the_jdk() {
        let cases: &[(u64, &str)] = &[
            (0x41d395c73b800000, "1.314331886E9"),
            (0x417261a040000000, "1.9274244E7"),
            (0x416312d000000000, "1.0E7"),
            (0x416312cffff7ced9, "9999999.999"),
            (0x3f50624dd2f1a9fc, "0.001"),
            (0x3f50385c67dfe32a, "9.9E-4"),
            (0x01a56e1fc2f8f359, "1.0E-300"),
            (0x0000000000000001, "4.9E-324"),
            (0x44b52d02c7e14af6, "1.0E23"),
            (0x3f60624dd2f1a9fc, "0.002"),
            (0x4480f0cf064dd592, "1.0E22"),
            (0x441ac53a7e04bcda, "1.2345678901234568E20"),
            (0x3fb999999999999a, "0.1"),
            (0x4059000000000000, "100.0"),
            (0x4341c37937e08000, "1.0E16"),
            (0x43e0000000000000, "9.223372036854776E18"),
            (0x7fefffffffffffff, "1.7976931348623157E308"),
            (0x0010000000000000, "2.2250738585072014E-308"),
            (0x3f50624cc010eb79, "9.99999E-4"),
            (0x416312cfe0000000, "9999999.0"),
            (0x3f5205bc01a36e2f, "0.0011"),
            (0x405edd2f1a9fbe77, "123.456"),
            (0xbe8421f5f40d8376, "-1.5E-7"),
            (0xc1678c29dccccccd, "-1.23456789E7"),
            (0x41b6f15033828f5c, "3.8491345951E8"),
            (0x3f1a36e2eb1c432d, "1.0E-4"),
            (0x0000000000000009, "4.4E-323"),
            (0x444b1ae4d6e2ef50, "1.0E21"),
            (0x3ee4f8b588e368f1, "1.0E-5"),
            (0x3f0a36e2eb1c432d, "5.0E-5"),
            (0x3e70000000000000, "5.960464477539063E-8"),
            (0x4580000000000000, "6.189700196426902E26"),
            (0x41016bbf7f800000, "142711.93725585938"),
            (0xc0fd6f48ad000000, "-120564.54223632812"),
            (0x3f4be80000000000, "8.516311645507812E-4"),
            (0x3f44080000000000, "6.113052368164062E-4"),
            (0x3f28900000000000, "1.8739700317382812E-4"),
            (0x410ab278ee800000, "218703.11645507812"),
            (0xc101005fee800000, "-139275.99145507812"),
            (0xc10abc44f7800000, "-219016.62084960938"),
            (0xc0fee721dd000000, "-126578.11645507812"),
            (0x3f25b00000000000, "1.6546249389648438E-4"),
            (0xc0fcc07d5d000000, "-117767.83520507812"),
            (0x40f7170a81000000, "94576.65649414062"),
            (0x41099ac615800000, "209752.76049804688"),
            (0xc10d3e9b84800000, "-239571.43969726562"),
            (0x3f2a300000000000, "1.9979476928710938E-4"),
            (0xc100b06d33800000, "-136717.65014648438"),
            (0xc1022435f4800000, "-148614.74438476562"),
            (0xc0f4ddb55d000000, "-85467.33520507812"),
            (0x4103c01dc8800000, "161795.72290039062"),
            (0x3f59b40000000000, "0.0015687942504882812"),
            (0x3f45e80000000000, "6.685256958007812E-4"),
            (0x4107a81a7b800000, "193795.31030273438"),
            (0xc0fd02d267000000, "-118829.15014648438"),
            (0x41009ca0cc800000, "136084.09985351562"),
            (0x3f27100000000000, "1.7595291137695312E-4"),
            (0x3f2c100000000000, "2.1409988403320312E-4"),
            (0x430af6c4220837b6, "9.487089549329828E14"),
            (0x3efe400000000000, "2.8848648071289062E-5"),
            (0xc106a3bd34800000, "-185463.65063476562"),
            (0xc109eb8b0b800000, "-212337.38061523438"),
            (0x3f15200000000000, "8.058547973632812E-5"),
            (0x3f43c80000000000, "6.036758422851562E-4"),
            (0x40fa96f35b000000, "108911.20971679688"),
            (0xc108ce918d800000, "-203218.19409179688"),
            (0x41094921a0800000, "207140.20336914062"),
            (0x3f5bc40000000000, "0.0016946792602539062"),
            (0xc1025a5de1800000, "-150347.73510742188"),
            (0xc105e7e1f7800000, "-179452.24584960938"),
            (0xc109aa4a9d800000, "-210249.32690429688"),
            (0x41083e2d3a800000, "198597.65356445312"),
            (0x4102607e64800000, "150543.79907226562"),
            (0x410094b852800000, "135831.04028320312"),
            (0x42e8688c5f3bb864, "2.1469848573485112E14"),
            (0x3f569c0000000000, "0.0013799667358398438"),
            (0xc0f6557419000000, "-91479.25610351562"),
            (0x3ef6c00000000000, "2.1696090698242188E-5"),
            (0x4102d3e632800000, "154236.77465820312"),
            (0xc105a7f9ec800000, "-177407.24047851562"),
            (0x3f1e200000000000, "1.1491775512695312E-4"),
            (0xc10c84b4d3800000, "-233622.60327148438"),
            (0x40f09335fd000000, "67891.37426757812"),
            (0xc0f3680c6d000000, "-79488.77661132812"),
            (0x4105c3cf45800000, "178297.90893554688"),
            (0x410c926cd9800000, "234061.60620117188"),
            (0x41093ae27d800000, "206684.31127929688"),
            (0x4103e4f33f800000, "162974.40600585938"),
            (0xc101c17d47800000, "-145455.65991210938"),
            (0xc10294d3f1800000, "-152218.49291992188"),
            (0x3ecb000000000000, "3.2186508178710938E-6"),
            (0xc103dda755800000, "-162740.91674804688"),
            (0x40b3880000000000, "5000.0"),
            (0x4044000000000000, "40.0"),
            (0x408f400000000000, "1000.0"),
            (0x0000000000000012, "8.9E-323"),
            (0x4022000000000000, "9.0"),
            (0x4010000000000000, "4.0"),
            (0x4051800000000000, "70.0"),
            (0x4018000000000000, "6.0"),
            (0x4020000000000000, "8.0"),
            (0x4079000000000000, "400.0"),
            (0x40af400000000000, "4000.0"),
            (0x4069000000000000, "200.0"),
            (0x4024000000000000, "10.0"),
            (0x0000000000000589, "7.0E-321"),
            (0x4054000000000000, "80.0"),
            (0x409f400000000000, "2000.0"),
            (0x0000000000000653, "8.0E-321"),
            (0x3fe0000000000000, "0.5"),
            (0x403e000000000000, "30.0"),
            (0x4072c00000000000, "300.0"),
            (0x408c200000000000, "900.0"),
            (0x4085e00000000000, "700.0"),
            (0x000000000000000a, "4.9E-323"),
            (0x4000000000000000, "2.0"),
            (0x40b7700000000000, "6000.0"),
            (0x415e848000000000, "8000000.0"),
            (0x1ab228693cf857df, "4.375897741684779E-180"),
            (0x425f3e9ace97c000, "5.36777275999E11"),
            (0x42c4600000000000, "4.4805098831872E13"),
            (0x421eac0000000000, "3.2933675008E10"),
            (0x417b600000000000, "2.8704768E7"),
            (0xc145466407ae147b, "-2788552.06"),
            (0x43d2500000000000, "5.278218763278221E18"),
            (0xa5e0f5a3443954a6, "-3.131738172037487E-126"),
            (0x85d3501c46b8107b, "-1.3299406149046339E-280"),
            (0x3f01a00000000000, "3.361701965332031E-5"),
            (0xa300a3526f77d7c6, "-4.366088499152322E-140"),
            (0x2a9ba2279b3ecd31, "1.92777386676985E-103"),
            (0xff96116670643a5b, "-3.8741637688311134E306"),
            (0x4058b40000000000, "98.8125"),
            (0x409ab80000000000, "1710.0"),
            (0x69973767578d508f, "4.442755294024859E200"),
            (0x424cea447b598000, "2.48378881715E11"),
            (0x3f68900000000000, "0.00299835205078125"),
            (0xc2489dbda3db8000, "-2.11451332535E11"),
            (0x419c680000000000, "1.19144448E8"),
            (0xc25b5eb0edea0000, "-4.70211082152E11"),
            (0xc268ce0dcf63a000, "-8.52289813277E11"),
            (0xb1ada2806dfec539, "-2.1469038915784944E-69"),
            (0x4443500000000000, "7.125054898470314E20"),
            (0x408ef00000000000, "990.0"),
            (0x428f200000000000, "4.277787426816E12"),
            (0xa0c9074f622ede29, "-9.557580367176843E-151"),
            (0xc2684f2e25f42000, "-8.35261116321E11"),
            (0x3f708c0000000000, "0.004039764404296875"),
            (0xd01ee94414fd8a5e, "-8.948179653275393E77"),
            (0x3fa8100000000000, "0.0469970703125"),
            (0x4101f80000000000, "147200.0"),
            (0xb15493162257ca4a, "-4.657914519146729E-71"),
            (0xc1075a3d64000000, "-191303.673828125"),
            (0xaeee016a69c4f216, "-1.2356415488428712E-82"),
            (0x3e2b000000000000, "3.14321368932724E-9"),
            (0xc10b37bf7ced9168, "-222967.936"),
            (0x4159a00000000000, "6717440.0"),
            (0x40d3c40000000000, "20240.0"),
            (0x5e4d0bd39521a5e8, "1.8134984827366853E146"),
            (0x3f25e40000000000, "1.6701221466064453E-4"),
            (0xc106e9b7c49ba5e3, "-187702.971"),
            (0x3e4e800000000000, "1.4202669262886047E-8"),
            (0x426700d38dd72000, "7.90384897721E11"),
            (0x425b6d3308da0000, "4.71184712552E11"),
            (0x41663de64999999a, "1.16611063E7"),
            (0x7a1a32936affbc9a, "1.4860617651130808E280"),
            (0x4037c00000000000, "23.75"),
            (0x402b800000000000, "13.75"),
            (0x431b740000000000, "1.931841930002432E15"),
            (0x4296400000000000, "6.116033429504E12"),
            (0xc17220b840000000, "-1.9008388E7"),
            (0xc1560d7eb5c28f5c, "-5780986.84"),
            (0x424e100000000000, "2.58234908672E11"),
            (0xb2761d6dbcabab1e, "-1.3124628754905768E-65"),
            (0x3fad045a7a0f12ca, "0.05667383899666374"),
            (0x435bc00000000000, "3.1243722414882816E16"),
            (0x192c98d39eec3515, "2.0538696038618014E-187"),
            (0x40b6140000000000, "5652.0"),
            (0x41c9600000000000, "8.51443712E8"),
            (0xfd29d2bbbb113d25, "-8.246230026230772E294"),
            (0x1c9cb47a76ad1b4e, "7.427795298907246E-171"),
            (0x40ba900000000000, "6800.0"),
            (0xed2855fde8c09381, "-6.711419638966982E217"),
            (0xa194bc696231b039, "-6.486743918392047E-147"),
            (0x44bc640000000000, "1.3407093592772102E23"),
            (0xa9e5ab85e864499c, "-7.381603273287467E-107"),
            (0x666a1ced998f9ef3, "2.219137066325583E185"),
            (0x6874ee61887c6283, "1.5279559417666195E195"),
            (0x410ca30fb6000000, "234593.9638671875"),
            (0x4c4e7ee3ce4a9d83, "3.828487650705456E59"),
            (0xb4f5eba3695fbf17, "-1.4303769002167615E-53"),
            (0x46b06a53e78e80eb, "3.329427060755724E32"),
            (0x672d3987d8af0df1, "1.0172736442065766E189"),
            (0xf72e0cd46d4429a7, "-1.2111901963395449E266"),
            (0x4321b80000000000, "2.493692371795968E15"),
            (0xf8601d9790b7f2ff, "-6.811024121117884E271"),
            (0xc244c7751e200000, "-1.78491374656E11"),
            (0x41377ec2f3333333, "1539778.95"),
            (0x0b0752a21aed7c00, "1.5532956209540616E-255"),
            (0xa0beff3a096333c6, "-5.9183624550743314E-151"),
            (0xb611a77beb042db4, "-3.0198793723831374E-48"),
            (0x0447697b0813218c, "4.8047776674941224E-288"),
            (0x3fe5000000000000, "0.65625"),
            (0xa9df638efe4a226b, "-5.346107136420647E-107"),
            (0x4421480000000000, "1.593913980118966E20"),
            (0x9c8aa34d2c931dee, "-3.4464533175004377E-171"),
            (0x43ea4c0000000000, "1.515911634572909E19"),
            (0x4103fa66c6000000, "163660.8466796875"),
            (0xc17fb3e020000000, "-3.3242626E7"),
            (0x425e745f2a264000, "5.23205650585E11"),
            (0x3ec4400000000000, "2.4139881134033203E-6"),
            (0x3e0a100000000000, "7.585185812786222E-10"),
            (0x61ebfe977b8a5e3d, "5.0377934982320985E163"),
            (0xef04a908117beb21, "-6.117908001361934E226"),
            (0xc150807c7ccccccd, "-4325873.95"),
            (0x410be70e42000000, "228577.7822265625"),
            (0x4198704af4924925, "1.0250310114285715E8"),
            (0xc235fbad75050000, "-9.4416762117E10"),
            (0x8ceed2417cf26f2e, "-2.2040664224443446E-246"),
        ];
        for &(bits, want) in cases {
            assert_eq!(jd(f64::from_bits(bits)), want, "{bits:#018x}");
        }
    }

    #[test]
    fn formatter_writes_doubles_as_java() {
        let mut v = Vec::new();
        to_writer(
            &mut v,
            &serde_json::json!({"a": 1314331886.0, "b": [1, 2.5, 1e-5], "c": "x"}),
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(v).unwrap(),
            r#"{"a":1.314331886E9,"b":[1,2.5,1.0E-5],"c":"x"}"#
        );
    }

    #[test]
    fn calendar() {
        // 2025-05-17T10:00:00Z
        let t = days_from_civil(2025, 5, 17) * 86_400_000 + 36_000_000;
        assert_eq!(date_string(month_floor(t, 1)), "2025-05-01T00:00:00.000Z");
        assert_eq!(date_string(month_floor(t, 3)), "2025-04-01T00:00:00.000Z");
        assert_eq!(date_string(month_floor(t, 12)), "2025-01-01T00:00:00.000Z");
        assert_eq!(
            date_string(add_months(month_floor(t, 1), 8)),
            "2026-01-01T00:00:00.000Z"
        );
        assert_eq!(civil_from_days(0), (1970, 1, 1));
    }
}

/// The number whose digits are those Java prints a float by: the fewest that name it, two at least, and of two such
/// as near to it the even one (18516.8125 is 18516.812).
pub(crate) fn float_digits(x: f32) -> f64 {
    if x == 0.0 || !x.is_finite() {
        return x as f64;
    }
    let short = format!("{x:e}");
    let digits = short
        .bytes()
        .take_while(|b| *b != b'e')
        .filter(u8::is_ascii_digit)
        .count();
    let even = format!("{x:.n$e}", n = digits.max(2) - 1);
    let text = if even.parse::<f32>() == Ok(x) { even } else { short };
    text.parse().unwrap_or(x as f64)
}

#[cfg(test)]
#[test]
fn digits_of_a_float() {
    for (x, d) in [
        (18516.0 + 13.0 / 16.0, 18516.812),
        (4517.0 + 17.0 / 32.0, 4517.5312),
        (6.0 + 253.0 / 256.0, 6.9882812),
        (73.0 / 512.0, 0.14257812),
        (1.1, 1.1),
        (-0.3, -0.3),
        (16777216.0, 16777216.0),
        (f32::MAX, 3.4028235e38),
    ] {
        assert_eq!(float_digits(x), d);
    }
    // a subnormal has two digits: 8.4E-45, not 8E-45
    assert_eq!(float_digits(f32::from_bits(6)), 8.4e-45);
}
