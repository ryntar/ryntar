//! Glob patterns of `KEYS`, `SCAN MATCH` and `PSUBSCRIBE`, as Redis matches them (`stringmatchlen`).

pub fn matches(pat: &[u8], s: &[u8]) -> bool {
    m(pat, s, false, 0, &mut false)
}

pub fn matches_nocase(pat: &[u8], s: &[u8]) -> bool {
    m(pat, s, true, 0, &mut false)
}

fn eq(a: u8, b: u8, nocase: bool) -> bool {
    if nocase {
        a.eq_ignore_ascii_case(&b)
    } else {
        a == b
    }
}

/// `skip`: the rest of the pattern after a star matched nowhere in the rest of the string, so no earlier star
/// needs to try longer matches (`skipLongerMatches` of Redis: patterns of many stars stay linear).
fn m(mut p: &[u8], mut s: &[u8], nocase: bool, depth: u32, skip: &mut bool) -> bool {
    // (a pattern of many stars could take exponential time; Redis bounds the nesting the same way)
    if depth > 1000 {
        return false;
    }
    while !p.is_empty() {
        match p[0] {
            b'*' => {
                while p.len() > 1 && p[1] == b'*' {
                    p = &p[1..];
                }
                if p.len() == 1 {
                    return true;
                }
                for i in 0..=s.len() {
                    if m(&p[1..], &s[i..], nocase, depth + 1, skip) {
                        return true;
                    }
                    if *skip {
                        return false;
                    }
                }
                *skip = true;
                return false;
            }
            b'?' => {
                if s.is_empty() {
                    return false;
                }
                s = &s[1..];
            }
            b'[' => {
                if s.is_empty() {
                    return false;
                }
                p = &p[1..];
                let not = !p.is_empty() && p[0] == b'^';
                if not {
                    p = &p[1..];
                }
                let mut hit = false;
                loop {
                    if p.is_empty() {
                        break;
                    }
                    if p[0] == b'\\' && p.len() >= 2 {
                        p = &p[1..];
                        if p[0] == s[0] {
                            hit = true;
                        }
                    } else if p[0] == b']' {
                        break;
                    } else if p.len() >= 3 && p[1] == b'-' {
                        let (mut a, mut b) = (p[0], p[2]);
                        if a > b {
                            std::mem::swap(&mut a, &mut b);
                        }
                        let c = if nocase { s[0].to_ascii_lowercase() } else { s[0] };
                        let (a2, b2) = if nocase {
                            (a.to_ascii_lowercase(), b.to_ascii_lowercase())
                        } else {
                            (a, b)
                        };
                        if c >= a2 && c <= b2 {
                            hit = true;
                        }
                        p = &p[2..];
                    } else if eq(p[0], s[0], nocase) {
                        hit = true;
                    }
                    p = &p[1..];
                }
                if not {
                    hit = !hit;
                }
                if !hit {
                    return false;
                }
                s = &s[1..];
                if p.is_empty() {
                    // (an unclosed class ends the pattern)
                    return s.is_empty();
                }
            }
            b'\\' if p.len() >= 2 => {
                p = &p[1..];
                if s.is_empty() || !eq(p[0], s[0], nocase) {
                    return false;
                }
                s = &s[1..];
            }
            c => {
                if s.is_empty() || !eq(c, s[0], nocase) {
                    return false;
                }
                s = &s[1..];
            }
        }
        p = &p[1..];
    }
    s.is_empty()
}

#[cfg(test)]
mod tests {
    use super::matches;

    #[test]
    fn globs_match_as_in_redis() {
        assert!(matches(b"*", b""));
        assert!(matches(b"h?llo", b"hello"));
        assert!(matches(b"h*llo", b"heeeello"));
        assert!(matches(b"h[ae]llo", b"hallo"));
        assert!(!matches(b"h[^e]llo", b"hello"));
        assert!(matches(b"h[a-b]llo", b"hbllo"));
        assert!(matches(b"user:*", b"user:42"));
        assert!(!matches(b"user:*", b"users"));
        assert!(matches(b"a\\*b", b"a*b"));
        assert!(!matches(b"a\\*b", b"axb"));
    }
}
