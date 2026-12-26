//! Glob patterns of `KEYS`, `SCAN MATCH` and `PSUBSCRIBE`, as Redis matches them (`stringmatchlen`).
use std::borrow::Cow;

pub fn matches(pat: &[u8], s: &[u8]) -> bool {
    m(pat, s, false)
}

pub fn matches_nocase(pat: &[u8], s: &[u8]) -> bool {
    m(pat, s, true)
}

fn eq(a: u8, b: u8, nocase: bool) -> bool {
    if nocase {
        a.eq_ignore_ascii_case(&b)
    } else {
        a == b
    }
}

/// One item of a pattern (a character, `?`, a class, an escaped character) against one byte: whether it matches, and the
/// bytes of the item.
fn item(p: &[u8], c: u8, nocase: bool) -> (bool, usize) {
    match p[0] {
        b'?' => (true, 1),
        b'[' => class(p, c, nocase),
        b'\\' if p.len() >= 2 => (eq(p[1], c, nocase), 2),
        x => (eq(x, c, nocase), 1),
    }
}

/// [`item`] of a class, which begins `p`. One that is not closed takes the rest of the pattern.
fn class(p: &[u8], c: u8, nocase: bool) -> (bool, usize) {
    let not = p.get(1) == Some(&b'^');
    let mut i = if not { 2 } else { 1 };
    let mut hit = false;
    while i < p.len() && p[i] != b']' {
        if p[i] == b'\\' && i + 1 < p.len() {
            hit |= p[i + 1] == c;
            i += 2;
        } else if i + 2 < p.len() && p[i + 1] == b'-' {
            let low = |x: u8| if nocase { x.to_ascii_lowercase() } else { x };
            let (a, b) = (p[i].min(p[i + 2]), p[i].max(p[i + 2]));
            hit |= (low(a)..=low(b)).contains(&low(c));
            i += 3;
        } else {
            hit |= eq(p[i], c, nocase);
            i += 1;
        }
    }
    (hit != not, (i + 1).min(p.len()))
}

/// The part of a pattern up to its next star.
struct Part<'a> {
    p: &'a [u8],
    /// The items of it: each matches one byte.
    items: usize,
    /// Its text, when it has nothing but text.
    text: Option<Cow<'a, [u8]>>,
}

/// The first part of `p`, and the rest from its star on.
fn part(p: &[u8]) -> (Part<'_>, &[u8]) {
    let (mut i, mut items, mut plain, mut escaped) = (0, 0, true, false);
    while i < p.len() && p[i] != b'*' {
        match p[i] {
            b'?' | b'[' => plain = false,
            b'\\' if i + 1 < p.len() => escaped = true,
            _ => {}
        }
        i += item(&p[i..], 0, false).1;
        items += 1;
    }
    let (p, rest) = p.split_at(i);
    let text = plain.then(|| {
        if !escaped {
            return Cow::Borrowed(p);
        }
        let mut t = Vec::with_capacity(items);
        let mut i = 0;
        while i < p.len() {
            let n = item(&p[i..], 0, false).1;
            t.push(p[i + n - 1]);
            i += n;
        }
        Cow::Owned(t)
    });
    (Part { p, items, text }, rest)
}

impl Part<'_> {
    /// Whether it matches the first bytes of `s`.
    fn begins(&self, s: &[u8], nocase: bool) -> bool {
        if self.items > s.len() {
            return false;
        }
        let mut p = self.p;
        s[..self.items].iter().all(|c| {
            let (hit, n) = item(p, *c, nocase);
            p = &p[n..];
            hit
        })
    }

    /// The first place in `s` where it matches.
    fn find(&self, s: &[u8], nocase: bool) -> Option<usize> {
        match &self.text {
            Some(t) if !nocase => memchr::memmem::find(s, t),
            _ => (0..=s.len().checked_sub(self.items)?).find(|i| self.begins(&s[*i..], nocase)),
        }
    }
}

/// Every item but the star takes one byte. So the part after the last star can only match the end of the string, and of the
/// places where one between two stars matches the first is as good as any: no star is tried again, however many there are,
/// and a long text is looked for in one pass.
fn m(p: &[u8], mut s: &[u8], nocase: bool) -> bool {
    let (first, mut rest) = part(p);
    if !first.begins(s, nocase) {
        return false;
    }
    s = &s[first.items..];
    if rest.is_empty() {
        return s.is_empty();
    }
    loop {
        let stars = rest.iter().take_while(|c| **c == b'*').count();
        let (next, more) = part(&rest[stars..]);
        if more.is_empty() {
            return s
                .len()
                .checked_sub(next.items)
                .is_some_and(|at| next.begins(&s[at..], nocase));
        }
        let Some(at) = next.find(s, nocase) else {
            return false;
        };
        s = &s[at + next.items..];
        rest = more;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// The same answers as Redis gives, for every short pattern over a few characters.
    #[test]
    fn the_answers_are_those_of_stringmatchlen() {
        let of = |mut n: usize, letters: &[u8]| {
            let mut v = Vec::new();
            while n > 0 {
                v.push(letters[(n - 1) % letters.len()]);
                n = (n - 1) / letters.len();
            }
            v
        };
        let texts: Vec<Vec<u8>> = (0..121).map(|n| of(n, b"abA")).collect();
        for n in 0..70_000 {
            let p = of(n, b"ab*?[]^\\-");
            for s in &texts {
                for nocase in [false, true] {
                    assert_eq!(
                        m(&p, s, nocase),
                        redis(&p, s, nocase, 0, &mut false),
                        "{} {} {nocase}",
                        String::from_utf8_lossy(&p),
                        String::from_utf8_lossy(s)
                    );
                }
            }
        }
    }

    #[test]
    fn a_long_text_after_a_star_is_found_in_one_pass() {
        let t = std::time::Instant::now();
        let s = vec![b'a'; 2_000_000];
        let long = vec![b'a'; 1_000_000];
        assert!(!matches(&[b"*", &long[..], b"b"].concat(), &s));
        assert!(!matches(&[b"*", &long[..], b"b*"].concat(), &s));
        assert!(matches(&[b"*", &long[..], b"*a"].concat(), &s));
        assert!(!matches(&b"*a".repeat(500_000)[..], b"aaaa"));
        assert!(t.elapsed() < std::time::Duration::from_secs(5));
    }

    /// `stringmatchlen` of Redis, step by step. `skip`: the rest of the pattern after a star matched nowhere in the rest of the string, so no earlier star
    /// needs to try longer matches (`skipLongerMatches` of Redis: patterns of many stars stay linear).
    fn redis(mut p: &[u8], mut s: &[u8], nocase: bool, depth: u32, skip: &mut bool) -> bool {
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
                        if redis(&p[1..], &s[i..], nocase, depth + 1, skip) {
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
}
