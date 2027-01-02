//! Glob patterns of `KEYS`, `SCAN MATCH` and `PSUBSCRIBE`, as Redis matches them (`stringmatchlen`).
use std::borrow::Cow;

/// For a short text, or a pattern that the server itself has.
pub fn matches(pat: &[u8], s: &[u8]) -> bool {
    Work::default().matches(pat, s)
}

/// What the matches of one command may take. Nearly all need a few steps for a byte of the text, which are not counted:
/// only a long part with `?` or classes in it, held against a long text that it nearly matches everywhere, needs as many as
/// the one is long times the other, and holds up whoever waits for the command.
pub struct Work {
    left: usize,
}

/// (well below a second)
const STEPS: usize = 1 << 28;
/// The steps for a byte of the text that are not counted.
const FREE: usize = 32;

impl Default for Work {
    fn default() -> Work {
        Work { left: STEPS }
    }
}

impl Work {
    /// Whether `s` matches. False as well once [`Work::done`] is an error.
    pub fn matches(&mut self, pat: &[u8], s: &[u8]) -> bool {
        self.run(pat, s, false)
    }

    pub fn matches_nocase(&mut self, pat: &[u8], s: &[u8]) -> bool {
        self.run(pat, s, true)
    }

    fn run(&mut self, pat: &[u8], s: &[u8], nocase: bool) -> bool {
        if self.left == 0 {
            return false;
        }
        let mut steps = s.len().saturating_mul(FREE).saturating_add(self.left);
        let hit = m(pat, s, nocase, &mut steps);
        self.left = self.left.min(steps);
        hit && self.left > 0
    }

    /// An error if the matches took more than they may: what they said is not the answer then.
    pub fn done(&self) -> Result<(), crate::resp::Reply> {
        match self.left {
            0 => Err(crate::resp::Reply::err(
                "ERR the pattern takes too long to match against names this long",
            )),
            _ => Ok(()),
        }
    }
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

/// The first part of `p`, and the rest from its star on. None: it is longer than the `most` bytes there are, and matches
/// none of them. (A pattern may be as long as a request, and is held against one name after another.)
fn part(p: &[u8], most: usize) -> Option<(Part<'_>, &[u8])> {
    let (mut i, mut items, mut plain, mut escaped) = (0, 0, true, false);
    while i < p.len() && p[i] != b'*' {
        if items == most {
            return None;
        }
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
    Some((Part { p, items, text }, rest))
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

    /// [`Part::begins`], with the bytes of the pattern it looks at taken off `steps`. None: they are used up.
    fn tried(&self, s: &[u8], nocase: bool, steps: &mut usize) -> Option<bool> {
        let (mut p, mut took) = (self.p, 1);
        let hit = s[..self.items].iter().all(|c| {
            let (hit, n) = item(p, *c, nocase);
            p = &p[n..];
            took += n;
            hit
        });
        *steps = steps.saturating_sub(took);
        (*steps > 0).then_some(hit)
    }

    /// The longest run of plain characters in it, and the items before that.
    fn run(&self) -> (usize, &[u8]) {
        let (mut best, mut at, mut items) = ((0, &self.p[..0]), 0, 0);
        let mut begun = (0, 0);
        while at < self.p.len() {
            let n = item(&self.p[at..], 0, false).1;
            if matches!(self.p[at], b'?' | b'[') || n > 1 {
                begun = (at + n, items + 1);
            } else if at + 1 - begun.0 > best.1.len() {
                best = (begun.1, &self.p[begun.0..=at]);
            }
            at += n;
            items += 1;
        }
        best
    }

    /// The first place in `s` where it matches. None as well when `steps` are used up.
    fn find(&self, s: &[u8], nocase: bool, steps: &mut usize) -> Option<usize> {
        if let (Some(t), false) = (&self.text, nocase) {
            return memchr::memmem::find(s, t);
        }
        let last = s.len().checked_sub(self.items)?;
        // (only where its longest text is can it be)
        let (before, text) = if nocase { (0, &[][..]) } else { self.run() };
        let text = (!text.is_empty()).then(|| memchr::memmem::Finder::new(text));
        let mut i = 0;
        while i <= last {
            if let Some(t) = &text {
                i += t.find(&s[i + before..])?;
                if i > last {
                    return None;
                }
            }
            if self.tried(&s[i..], nocase, steps)? {
                return Some(i);
            }
            i += 1;
        }
        None
    }
}

/// Every item but the star takes one byte. So the part after the last star can only match the end of the string, and of the
/// places where one between two stars matches the first is as good as any: no star is tried again, however many there are,
/// and a long text is looked for in one pass.
fn m(p: &[u8], mut s: &[u8], nocase: bool, steps: &mut usize) -> bool {
    let Some((first, mut rest)) = part(p, s.len()) else {
        return false;
    };
    if !first.begins(s, nocase) {
        return false;
    }
    s = &s[first.items..];
    if rest.is_empty() {
        return s.is_empty();
    }
    loop {
        let stars = rest.iter().take_while(|c| **c == b'*').count();
        let Some((next, more)) = part(&rest[stars..], s.len()) else {
            return false;
        };
        if more.is_empty() {
            return s
                .len()
                .checked_sub(next.items)
                .is_some_and(|at| next.begins(&s[at..], nocase));
        }
        let Some(at) = next.find(s, nocase, steps) else {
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

    #[test]
    fn no_more_of_a_pattern_is_read_than_may_match() {
        // (an item of a pattern is a byte at least, and a name this short has places for three)
        let long = [b"*".as_slice(), &vec![b'a'; 1 << 20]].concat();
        assert!(part(&long[1..], 3).is_none());
        assert_eq!(part(b"abc*d", 3).unwrap().1, b"*d");
        assert!(!matches(&long, b"aaa"));
        assert!(!matches(&long[1..], b"aaa"));
        assert!(matches(b"aaa***", b"aaa"));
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
                        m(&p, s, nocase, &mut { usize::MAX }),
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

    /// What would take a step for each byte of the one and each of the other ends, and says so.
    #[test]
    fn a_pattern_cannot_take_for_ever() {
        let s = vec![b'a'; 1_000_000];
        let long = vec![b'a'; 500_000];
        // (found by its text)
        let mut w = Work::default();
        assert!(!w.matches(&[b"*?", &long[..], b"b*"].concat(), &s));
        assert!(w.matches(&[b"*?", &long[..], b"*"].concat(), &s));
        assert!(w.done().is_ok());
        for hard in [
            b"[a]".repeat(100_000),
            [b"[", &long[..], b"]"].concat(),
            b"?a".repeat(200_000),
        ] {
            let mut w = Work::default();
            assert!(!w.matches(&[b"*", &hard[..], b"[b]*"].concat(), &s));
            assert!(w.done().is_err());
        }
        // (many short names use nothing up)
        let mut w = Work::default();
        for _ in 0..100_000 {
            assert!(!w.matches(b"*?[a-c]a[^b]?x*", b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"));
        }
        assert!(w.left == STEPS);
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
