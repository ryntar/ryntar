//! Java's `DecimalFormat` with the symbols of `Locale.ROOT` and HALF_EVEN rounding: how Elasticsearch prints a
//! number by a `format` pattern (`DocValueFormat.Decimal`). The pattern rules and the digit handling follow
//! `java.text.DecimalFormat.applyPattern` / `subformat` and `java.text.DigitList`.

use std::cmp::Ordering;

#[derive(Debug, Clone, PartialEq)]
pub struct DecFmt {
    pos_prefix: String,
    pos_suffix: String,
    neg_prefix: String,
    neg_suffix: String,
    multiplier: i64,
    min_int: usize,
    max_int: usize,
    min_frac: usize,
    max_frac: usize,
    grouping: usize,
    always_point: bool,
    /// minimum exponent digits, with scientific notation
    exp: Option<usize>,
}

/// the largest integer and fraction digit counts Java uses for a `double`
const DOUBLE_INT: usize = 309;
const DOUBLE_FRAC: usize = 340;

impl DecFmt {
    pub fn parse(pattern: &str) -> Result<DecFmt, String> {
        crate::datemath::format_length(pattern)?;
        let malformed = || format!("Malformed pattern \"{pattern}\"");
        if pattern.is_empty() {
            return Ok(DecFmt {
                pos_prefix: String::new(),
                pos_suffix: String::new(),
                neg_prefix: "-".into(),
                neg_suffix: String::new(),
                multiplier: 1,
                min_int: 0,
                max_int: usize::MAX,
                min_frac: 0,
                max_frac: usize::MAX,
                // the constructor's grouping, which an empty pattern keeps
                grouping: 3,
                always_point: false,
                exp: None,
            });
        }
        let chars: Vec<char> = pattern.chars().collect();
        let mut out: Option<DecFmt> = None;
        let mut pos = 0;
        // j = 1: the positive subpattern, then 0: the negative one
        for j in [1, 0] {
            if pos >= chars.len() {
                break;
            }
            let mut in_quote = false;
            let mut prefix = String::new();
            let mut suffix = String::new();
            let (mut left, mut zeros, mut right) = (0usize, 0usize, 0usize);
            let mut grouping: i64 = -1;
            let mut decimal_pos: i64 = -1;
            let mut multiplier = 1i64;
            let mut exp: Option<usize> = None;
            let mut phase = 0;
            let mut ended = false;
            while pos < chars.len() {
                let ch = chars[pos];
                match phase {
                    0 | 2 => {
                        let affix = if phase == 0 { &mut prefix } else { &mut suffix };
                        if in_quote {
                            if ch == '\'' {
                                if chars.get(pos + 1) == Some(&'\'') {
                                    pos += 1;
                                    affix.push('\'');
                                } else {
                                    in_quote = false;
                                }
                            } else {
                                affix.push(ch);
                            }
                            pos += 1;
                            continue;
                        }
                        if phase == 0 && matches!(ch, '#' | '0' | ',' | '.') {
                            phase = 1;
                            continue;
                        }
                        match ch {
                            '\'' => {
                                if chars.get(pos + 1) == Some(&'\'') {
                                    pos += 1;
                                    affix.push('\'');
                                } else {
                                    in_quote = true;
                                }
                            }
                            ';' => {
                                if phase == 0 || j == 0 {
                                    return Err(format!("Unquoted special character ';' in pattern \"{pattern}\""));
                                }
                                pos += 1;
                                ended = true;
                                break;
                            }
                            '%' | '\u{2030}' => {
                                if multiplier != 1 {
                                    return Err(format!(
                                        "Too many percent/per mille characters in pattern \"{pattern}\""
                                    ));
                                }
                                multiplier = if ch == '%' { 100 } else { 1000 };
                                affix.push(ch);
                            }
                            '\u{a4}' => {
                                if chars.get(pos + 1) == Some(&'\u{a4}') {
                                    return Err("the international currency sign [¤¤] in a [format]".into());
                                }
                                affix.push(ch);
                            }
                            _ => affix.push(ch),
                        }
                        pos += 1;
                    }
                    _ => {
                        match ch {
                            '#' => {
                                if zeros > 0 {
                                    right += 1;
                                } else {
                                    left += 1;
                                }
                                if grouping >= 0 && decimal_pos < 0 {
                                    grouping += 1;
                                }
                            }
                            '0' => {
                                if right > 0 {
                                    return Err(format!("Unexpected '0' in pattern \"{pattern}\""));
                                }
                                zeros += 1;
                                if grouping >= 0 && decimal_pos < 0 {
                                    grouping += 1;
                                }
                            }
                            ',' => grouping = 0,
                            '.' => {
                                if decimal_pos >= 0 {
                                    return Err(format!("Multiple decimal separators in pattern \"{pattern}\""));
                                }
                                decimal_pos = (left + zeros + right) as i64;
                            }
                            'E' => {
                                if exp.is_some() {
                                    return Err(format!("Multiple exponential symbols in pattern \"{pattern}\""));
                                }
                                pos += 1;
                                let mut n = 0;
                                while chars.get(pos) == Some(&'0') {
                                    n += 1;
                                    pos += 1;
                                }
                                if left + zeros < 1 || n < 1 {
                                    return Err(format!("Malformed exponential pattern \"{pattern}\""));
                                }
                                exp = Some(n);
                                phase = 2;
                                continue;
                            }
                            _ => {
                                phase = 2;
                                continue;
                            }
                        }
                        pos += 1;
                    }
                }
            }
            let _ = ended;
            // "##.###" is "#0.###", ".###" is ".0##"
            if zeros == 0 && left > 0 && decimal_pos >= 0 {
                let mut n = decimal_pos as usize;
                if n == 0 {
                    n += 1;
                }
                right = left - n;
                left = n - 1;
                zeros = 1;
            }
            if (decimal_pos < 0 && right > 0)
                || (decimal_pos >= 0 && (decimal_pos < left as i64 || decimal_pos > (left + zeros) as i64))
                || grouping == 0
                || in_quote
            {
                return Err(malformed());
            }
            if j == 1 {
                let total = left + zeros + right;
                let eff = if decimal_pos >= 0 { decimal_pos as usize } else { total };
                let min_int = eff - left;
                out = Some(DecFmt {
                    neg_prefix: format!("-{prefix}"),
                    neg_suffix: suffix.clone(),
                    pos_prefix: prefix,
                    pos_suffix: suffix,
                    multiplier,
                    min_int,
                    max_int: if exp.is_some() { left + min_int } else { usize::MAX },
                    min_frac: if decimal_pos >= 0 {
                        left + zeros - decimal_pos as usize
                    } else {
                        0
                    },
                    max_frac: if decimal_pos >= 0 {
                        total - decimal_pos as usize
                    } else {
                        0
                    },
                    grouping: if grouping > 0 { grouping as usize } else { 0 },
                    always_point: decimal_pos == 0 || decimal_pos == total as i64,
                    exp,
                });
            } else if let Some(f) = out.as_mut() {
                // (the same as for the positive numbers: the sign tells them apart)
                let same = prefix == f.pos_prefix && suffix == f.pos_suffix;
                f.neg_prefix = if same { format!("-{prefix}") } else { prefix };
                f.neg_suffix = suffix;
            }
        }
        out.ok_or_else(malformed)
    }

    /// The number a text begins with, as `DecimalFormat.parse` reads it: with the prefix and the suffix of the pattern,
    /// the separators of thousands left out if it has them; what follows does not matter.
    pub fn read(&self, text: &str) -> Option<f64> {
        let one = |prefix: &str, suffix: &str| -> Option<f64> {
            let text = text.strip_prefix(prefix)?;
            if text.starts_with("NaN") {
                return Some(f64::NAN);
            }
            let (mut digits, mut point, mut any, mut end) = (String::new(), false, false, 0);
            for (i, c) in text.char_indices() {
                match c {
                    '0'..='9' => {
                        digits.push(c);
                        any = true;
                    }
                    '.' if !point => {
                        digits.push(c);
                        point = true;
                    }
                    ',' if self.grouping > 0 && !point => {}
                    'E' if any => {
                        let rest = &text[i + 1..];
                        let sign = rest.starts_with('-') as usize;
                        let n = rest[sign..].bytes().take_while(u8::is_ascii_digit).count();
                        if n > 0 {
                            digits.push('E');
                            digits.push_str(&rest[..sign + n]);
                            end = i + 1 + sign + n;
                        }
                        break;
                    }
                    _ => break,
                }
                end = i + 1;
            }
            (any && text[end..].starts_with(suffix)).then_some(())?;
            Some(digits.parse::<f64>().ok()? / self.multiplier as f64)
        };
        let below = || one(&self.neg_prefix, &self.neg_suffix).map(|x| -x);
        one(&self.pos_prefix, &self.pos_suffix).or_else(below)
    }

    pub fn f64(&self, x: f64) -> String {
        if x.is_nan() {
            return "NaN".into();
        }
        let negative = x < 0.0 || (x == 0.0 && x.is_sign_negative());
        let mut x = x;
        if self.multiplier != 1 {
            x *= self.multiplier as f64;
        }
        let (prefix, suffix) = self.affixes(negative);
        if x.is_infinite() {
            return format!("{prefix}\u{221e}{suffix}");
        }
        let x = x.abs();
        let max_frac = self.max_frac.min(DOUBLE_FRAC);
        let max_int = self.max_int.min(DOUBLE_INT);
        let digits = Digits::of_f64(
            x,
            if self.exp.is_some() {
                max_int + max_frac
            } else {
                max_frac
            },
            self.exp.is_none(),
        );
        format!("{prefix}{}{suffix}", self.body(digits, false, max_int, max_frac))
    }

    pub fn i64(&self, v: i64) -> String {
        let v = v as i128 * self.multiplier as i128;
        let (prefix, suffix) = self.affixes(v < 0);
        let max_frac = self.max_frac.min(DOUBLE_FRAC);
        let max_int = self.max_int.min(DOUBLE_INT);
        let mut d = Digits::exact(&v.unsigned_abs().to_string());
        if self.exp.is_some() {
            d.round(max_int + max_frac);
        }
        format!("{prefix}{}{suffix}", self.body(d, true, max_int, max_frac))
    }

    fn affixes(&self, negative: bool) -> (&str, &str) {
        if negative {
            (&self.neg_prefix, &self.neg_suffix)
        } else {
            (&self.pos_prefix, &self.pos_suffix)
        }
    }

    fn body(&self, d: Digits, integer: bool, max_int: usize, max_frac: usize) -> String {
        let mut r = String::new();
        let digit = |i: usize| d.digits[i] as char;
        if let Some(min_exp) = self.exp {
            let mut exponent = d.decimal_at;
            let repeat = max_int as i64;
            let mut min_int = self.min_int as i64;
            if repeat > 1 && repeat > min_int {
                exponent = if exponent >= 1 {
                    ((exponent - 1) / repeat) * repeat
                } else {
                    ((exponent - repeat) / repeat) * repeat
                };
                min_int = 1;
            } else {
                exponent -= min_int;
            }
            let mut minimum = self.min_int as i64 + self.min_frac as i64;
            let int_digits = if d.is_zero() { min_int } else { d.decimal_at - exponent };
            if minimum < int_digits {
                minimum = int_digits;
            }
            let total = (d.digits.len() as i64).max(minimum);
            for i in 0..total {
                if i == int_digits {
                    r.push('.');
                }
                r.push(if (i as usize) < d.digits.len() {
                    digit(i as usize)
                } else {
                    '0'
                });
            }
            if self.always_point && total == int_digits {
                r.push('.');
            }
            if d.is_zero() {
                exponent = 0;
            }
            r.push('E');
            if exponent < 0 {
                r.push('-');
            }
            let e = exponent.unsigned_abs().to_string();
            for _ in e.len()..min_exp {
                r.push('0');
            }
            r.push_str(&e);
            return r;
        }
        let decimal_at = d.decimal_at;
        let count = d.digits.len();
        let mut n = self.min_int as i64;
        let mut index = 0usize;
        if decimal_at > 0 && n < decimal_at {
            n = decimal_at;
        }
        if n > max_int as i64 {
            n = max_int as i64;
            index = (decimal_at - n).max(0) as usize;
        }
        let before = r.len();
        let mut i = n - 1;
        while i >= 0 {
            if i < decimal_at && index < count {
                r.push(digit(index));
                index += 1;
            } else {
                r.push('0');
            }
            if self.grouping != 0 && i > 0 && i % self.grouping as i64 == 0 {
                r.push(',');
            }
            i -= 1;
        }
        let fraction = self.min_frac > 0 || (!integer && index < count);
        if !fraction && r.len() == before {
            r.push('0');
        }
        if self.always_point || fraction {
            r.push('.');
        }
        for i in 0..max_frac {
            if i >= self.min_frac && (integer || index >= count) {
                break;
            }
            if -1 - (i as i64) > decimal_at - 1 {
                r.push('0');
                continue;
            }
            if !integer && index < count {
                r.push(digit(index));
                index += 1;
            } else {
                r.push('0');
            }
        }
        r
    }
}

/// What the digits of a number are to its value.
#[derive(Clone, Copy, Debug)]
enum Exact {
    /// all of it
    Digits,
    /// the shortest ones of this value, with the place of their point
    Of(f64, i64),
}

/// `java.text.DigitList`: significant digits without leading or trailing zeros, the point after `decimal_at`
struct Digits {
    digits: Vec<u8>,
    decimal_at: i64,
    /// the value against the digits: Less when the digits were rounded up, Equal when exact
    exact: Exact,
}

impl Digits {
    fn exact(s: &str) -> Digits {
        let t = s.trim_start_matches('0');
        let decimal_at = t.len() as i64;
        let t = t.trim_end_matches('0');
        Digits {
            digits: t.as_bytes().to_vec(),
            decimal_at,
            exact: Exact::Digits,
        }
    }

    fn is_zero(&self) -> bool {
        self.digits.is_empty()
    }

    fn of_f64(x: f64, maximum: usize, fixed: bool) -> Digits {
        if x == 0.0 {
            return Digits {
                digits: vec![],
                decimal_at: 0,
                exact: Exact::Digits,
            };
        }
        let (mut digits, mut decimal_at) = sci(&format!("{x:e}"));
        // of two shortest candidates at an exact tie, Java's FloatingDecimal takes the even one
        if digits.len() == 1 {
            // Java writes at least two digits: the two-digit decimal nearest the value (4.9E-324, not 5E-324)
            (digits, decimal_at) = sci(&format!("{x:.1e}"));
        } else {
            let n = digits.len() - 1;
            let alt = format!("{x:.n$e}");
            if alt.parse::<f64>() == Ok(x) {
                (digits, decimal_at) = sci(&alt);
            }
        }
        let mut d = Digits {
            digits,
            decimal_at,
            exact: Exact::Of(x, decimal_at),
        };
        if fixed {
            let max = maximum as i64;
            if -d.decimal_at > max {
                d.digits.clear();
                d.decimal_at = 0;
                return d;
            }
            if -d.decimal_at == max {
                if d.round_up(0) {
                    d.digits = vec![b'1'];
                    d.decimal_at += 1;
                } else {
                    d.digits.clear();
                    d.decimal_at = 0;
                }
                return d;
            }
            d.round((max + d.decimal_at) as usize);
        } else {
            d.round(maximum);
        }
        d
    }

    fn round(&mut self, maximum: usize) {
        if maximum >= self.digits.len() {
            return;
        }
        let mut m = maximum as i64;
        if self.round_up(maximum) {
            loop {
                m -= 1;
                if m < 0 {
                    self.digits[0] = b'1';
                    self.decimal_at += 1;
                    m = 0;
                    break;
                }
                self.digits[m as usize] += 1;
                if self.digits[m as usize] <= b'9' {
                    break;
                }
            }
            m += 1;
        }
        self.digits.truncate(m as usize);
        while self.digits.len() > 1 && self.digits.last() == Some(&b'0') {
            self.digits.pop();
        }
        if self.digits == b"0" {
            self.digits.clear();
        }
    }

    /// HALF_EVEN, ties decided by the exact binary value as Java's FloatingDecimal flags do
    fn round_up(&self, at: usize) -> bool {
        let d = self.digits[at];
        if d > b'5' {
            return true;
        }
        if d < b'5' {
            return false;
        }
        if at + 1 < self.digits.len() {
            return true;
        }
        // (all digits of the value: only for the rare tie, they take a hundred times longer to print)
        let ord = match self.exact {
            Exact::Digits => Ordering::Equal,
            Exact::Of(x, decimal_at) => {
                let (exact, exact_at) = sci(&format!("{x:.800e}"));
                exact_at.cmp(&decimal_at).then_with(|| cmp_digits(&exact, &self.digits))
            }
        };
        match ord {
            Ordering::Less => false,
            Ordering::Greater => true,
            Ordering::Equal => at > 0 && (self.digits[at - 1] - b'0') % 2 == 1,
        }
    }
}

/// "6.1722e2" → ([6,1,7,2,2], 3) without trailing zeros
fn sci(s: &str) -> (Vec<u8>, i64) {
    let (m, e) = s.split_once('e').unwrap_or((s, "0"));
    let e: i64 = e.parse().unwrap_or(0);
    let mut digits: Vec<u8> = m.bytes().filter(|b| b.is_ascii_digit()).collect();
    while digits.len() > 1 && digits.last() == Some(&b'0') {
        digits.pop();
    }
    (digits, e + 1)
}

fn cmp_digits(a: &[u8], b: &[u8]) -> Ordering {
    let n = a.len().max(b.len());
    for i in 0..n {
        let x = a.get(i).copied().unwrap_or(b'0');
        let y = b.get(i).copied().unwrap_or(b'0');
        if x != y {
            return x.cmp(&y);
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    use super::DecFmt;

    fn f(p: &str, x: f64) -> String {
        DecFmt::parse(p).unwrap().f64(x)
    }

    /// Recorded from the bounds of a `range` aggregation of Elasticsearch 9.5.7.
    #[test]
    fn reads_what_it_writes() {
        for (pattern, text, want) in [
            ("#,#", "1,5", Some(15.0)),
            ("#,#", "15x", Some(15.0)),
            ("#,#", "x", None),
            ("#,#", "-1,5", Some(-15.0)),
            ("#,#", "1 5", Some(1.0)),
            ("$#,##0.00", "$1,500.5", Some(1500.5)),
            ("$#,##0.00", "1500", None),
            ("$#,##0.00", "-$3", Some(-3.0)),
            ("0.0%", "50%x", Some(0.5)),
            ("0.0%", "50", None),
            ("#", "1e3", Some(1.0)),
            ("#.##'kg'", "5kg", Some(5.0)),
            ("yyyy", "2026", None),
        ] {
            assert_eq!(DecFmt::parse(pattern).unwrap().read(text), want, "{pattern} {text}");
        }
    }

    #[test]
    fn java_cases() {
        assert_eq!(f("#,##0.00", 1234.5678), "1,234.57");
        assert_eq!(f("0.0E0", 617.2214), "6.2E2");
        assert_eq!(f("#.#%", -1000.0), "-100000%");
        assert_eq!(f("0.00", 0.125), "0.12");
        assert_eq!(f("0.00", 0.375), "0.38");
        assert_eq!(f("0", 2.5), "2");
        assert_eq!(f("0", 3.5), "4");
        assert_eq!(f("0.00000000000000000000", 0.3), "0.30000000000000000000");
        assert_eq!(f("0.00", -0.001), "-0.00");
        assert_eq!(f("#.##", 0.5), "0.5");
        assert_eq!(f("#.##", 0.0), "0");
        assert_eq!(f("#.#", 0.04), "0");
        assert_eq!(f("bad{", 0.3), "bad{0");
        assert_eq!(f("bad{", 1234.5678), "bad{1235");
        assert_eq!(f("0.", 12.0), "12.");
        assert_eq!(f("#,##,###", 1234567.0), "1,234,567");
        assert_eq!(f("#,###;(#)", -1234567.0), "(1,234,567)");
        assert_eq!(f("0.0E0", 0.001234), "1.2E-3");
        assert_eq!(f("00.0E00", 123456.0), "12.3E04");
        assert_eq!(f("##0.##E0", 123456.0), "123.46E3");
        assert_eq!(f("0%", 0.05), "5%");
        assert_eq!(f("'#'0", 1.5), "#2");
        assert_eq!(f("0.0", 1.15), "1.1");
        assert_eq!(f("0.0", 1.25), "1.2");
        assert_eq!(f("0", 1e20), "100000000000000000000");
        assert_eq!(f("0.0\u{2030}", 1.2), "1200.0\u{2030}");
        assert_eq!(f("\u{a4}0", 1.0), "\u{a4}1");
        assert_eq!(f("", 5.0), "5");
        assert_eq!(f("0.0", -0.0), "-0.0");
        assert_eq!(DecFmt::parse("0000").unwrap().i64(3), "0003");
        assert_eq!(DecFmt::parse("$#,##0").unwrap().i64(1000000), "$1,000,000");
        assert!(DecFmt::parse("0.0.0").is_err());
        assert!(DecFmt::parse("#0#").is_err());
    }
}
