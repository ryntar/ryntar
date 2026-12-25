//! `version` fields: software versions ordered by Semantic Versioning precedence. A value is stored as a
//! key whose byte order is that precedence and which decodes back to the value:
//!
//! - a valid version: `1`, then each number of the main part as its digit count (`0`..`25` as a letter
//!   `a`..`z`) and its digits, separated by `.`, and `$`; then `-` and the pre-release identifiers (numeric ones as
//!   `\x01` + count + digits, others as `\x02` + text), or `~` without a pre-release, which sorts after it;
//!   then `+` and the build metadata when present;
//! - anything else: `2` and the text as it is, after all valid versions (as Elasticsearch orders them).

/// The key of a version.
pub fn key(v: &str) -> String {
    valid_key(v).unwrap_or_else(|| format!("2{v}"))
}

/// The key that versions before 1.3.2 gave a version with a number of more than nine digits: that of a text that is no
/// version. Documents have it until they are indexed again.
pub fn old_key(v: &str) -> Option<String> {
    let long = v.split(|c: char| !c.is_ascii_digit()).any(|n| n.len() > 9);
    (long && valid_key(v).is_some()).then(|| format!("2{v}"))
}

fn number(n: &str, out: &mut String) -> Option<()> {
    if n.is_empty() || n.len() > 25 || !n.bytes().all(|b| b.is_ascii_digit()) || (n.len() > 1 && n.starts_with('0')) {
        return None;
    }
    out.push((b'a' + n.len() as u8) as char);
    out.push_str(n);
    Some(())
}

fn valid_key(v: &str) -> Option<String> {
    let (rest, build) = match v.split_once('+') {
        Some((r, b)) => (r, Some(b)),
        None => (v, None),
    };
    let (main, pre) = match rest.split_once('-') {
        Some((m, p)) => (m, Some(p)),
        None => (rest, None),
    };
    let ident = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
    let mut out = String::from("1");
    for (i, n) in main.split('.').enumerate() {
        if i > 0 {
            out.push('.');
        }
        number(n, &mut out)?;
    }
    // (the end of the main part sorts before `.`: `2.0` < `2.0.0`)
    out.push('$');
    match pre {
        Some(p) => {
            out.push('-');
            for (i, id) in p.split('.').enumerate() {
                if !ident(id) {
                    return None;
                }
                if i > 0 {
                    out.push('.');
                }
                if id.bytes().all(|b| b.is_ascii_digit()) {
                    out.push('\x01');
                    number(id, &mut out)?;
                } else {
                    out.push('\x02');
                    out.push_str(id);
                }
            }
        }
        None => out.push('~'),
    }
    if let Some(b) = build {
        if !b.split('.').all(ident) {
            return None;
        }
        out.push('+');
        out.push_str(b);
    }
    Some(out)
}

/// The version a key stands for.
pub fn text(k: &str) -> String {
    if let Some(raw) = k.strip_prefix('2') {
        return raw.to_string();
    }
    let Some(body) = k.strip_prefix('1') else {
        return k.to_string();
    };
    let (body, build) = match body.split_once('+') {
        Some((b, x)) => (b, Some(x)),
        None => (body, None),
    };
    let mut out = String::new();
    let mut chars = body.chars().peekable();
    // a number: count letter, then that many digits
    let read_num = |chars: &mut std::iter::Peekable<std::str::Chars>, out: &mut String| {
        if let Some(c) = chars.next() {
            let n = (c as u8).saturating_sub(b'a') as usize;
            for _ in 0..n {
                if let Some(d) = chars.next() {
                    out.push(d);
                }
            }
        }
    };
    let mut in_pre = false;
    while let Some(&c) = chars.peek() {
        match c {
            '.' => {
                out.push('.');
                chars.next();
            }
            '~' | '$' => {
                chars.next();
            }
            '-' if !in_pre => {
                out.push('-');
                in_pre = true;
                chars.next();
            }
            '\x01' => {
                chars.next();
                read_num(&mut chars, &mut out);
            }
            '\x02' => {
                chars.next();
                while let Some(&d) = chars.peek() {
                    if d == '.' {
                        break;
                    }
                    out.push(d);
                    chars.next();
                }
            }
            _ if in_pre => {
                out.push(c);
                chars.next();
            }
            _ => read_num(&mut chars, &mut out),
        }
    }
    if let Some(b) = build {
        out.push('+');
        out.push_str(b);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{key, text};

    #[test]
    fn round_trip_and_order() {
        let ordered = [
            "1.0.0-alpha",
            "1.0.0-alpha.1",
            "1.0.0-alpha.beta",
            "1.0.0-beta",
            "1.0.0-beta.2",
            "1.0.0-beta.11",
            "1.0.0-rc.1",
            "1.0.0",
            "1.2.0",
            "1.10.0",
            "2.0",
            "2.0.0",
            "10.0.0+build.5",
            "abc",
            "not.a.version",
        ];
        for v in ordered {
            assert_eq!(text(&key(v)), v);
        }
        for w in ordered.windows(2) {
            assert!(key(w[0]) < key(w[1]), "{} < {}", w[0], w[1]);
        }
    }
}
