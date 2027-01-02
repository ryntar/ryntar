//! `String`, `StringBuilder`, `Character`, and the numbers texts are read as.
use std::cmp::Ordering;
use std::rc::Rc;

use super::fault::{thrown, thrown_in, NO_REASON};
use super::misc::Obj;
use super::numerals::NUMERALS;
use super::regex::Matcher;
use super::run::Run;
use super::table::text_hash;
use super::types::{table, Ty};
use super::*;

/// `String.compareTo`, by units of UTF-16.
pub fn order(a: &str, b: &str) -> Ordering {
    // (the bytes have the order of the characters; only those beyond 16 bits stand elsewhere)
    let far = |s: &str| s.bytes().any(|b| b >= 0xEE);
    match far(a) || far(b) {
        false => a.cmp(b),
        true => a.encode_utf16().cmp(b.encode_utf16()),
    }
}

/// The digit a character is, by `Character.digit` for ten.
pub fn digit_of(c: u32) -> Option<u32> {
    let c = char::from_u32(c)?;
    if c.is_ascii() {
        return c.to_digit(10);
    }
    use unicode_general_category::{get_general_category as category, GeneralCategory as G};
    if category(c) != G::DecimalNumber {
        return None;
    }
    // (the digits of mathematics stand five times ten in a row)
    if let 0x1D7CE..=0x1D7FF = c as u32 {
        return Some((c as u32 - 0x1D7CE) % 10);
    }
    // (ten digits stand one after the other)
    let mut first = c as u32;
    while c as u32 - first < 9 && char::from_u32(first - 1).is_some_and(|b| category(b) == G::DecimalNumber) {
        first -= 1;
    }
    Some((c as u32 - first) % 10)
}

/// The digit a character is, by `Character.digit` for the radix 36.
fn digit_or_letter(c: char) -> Option<u32> {
    match c {
        // (letters of full width count too)
        '\u{FF21}'..='\u{FF3A}' => Some(c as u32 - 0xFF21 + 10),
        '\u{FF41}'..='\u{FF5A}' => Some(c as u32 - 0xFF41 + 10),
        c => c.to_digit(36).or_else(|| digit_of(c as u32)),
    }
}

pub fn units(s: &str) -> Vec<u16> {
    s.encode_utf16().collect()
}

/// `length()`
pub fn len(s: &str) -> usize {
    match s.is_ascii() {
        true => s.len(),
        false => s.encode_utf16().count(),
    }
}

/// What a run remembers of a long text it asked something of: a script goes over one letter by letter, and what is asked
/// of it (`length()`, `charAt(i)`) must not go over the whole each time.
pub struct Long {
    of: std::rc::Weak<str>,
    /// how many bytes the text has
    len: usize,
    /// `None`: all of it is ASCII
    units: Option<Vec<u16>>,
}

/// From so many bytes on it is remembered.
const LONG: usize = 256;

/// How many texts of a run are.
const LONGS: usize = 4;

impl Long {
    /// What it takes: the room of the text is not let go as long as it is known of.
    fn takes(&self) -> usize {
        self.len + self.units.as_ref().map_or(0, |u| 2 * u.len())
    }

    fn of<'r>(run: &'r mut Run, s: &Rc<str>) -> EsResult<&'r Long> {
        // (one that is only known of keeps its place: no other text is there)
        let there = run.long.iter().position(|l| std::ptr::eq(l.of.as_ptr(), Rc::as_ptr(s)));
        let i = match there {
            Some(i) => i,
            None => {
                work_checked(s.len() / PIECE)?;
                let units = match s.is_ascii() {
                    true => None,
                    false => {
                        made(2 * s.len());
                        check_made()?;
                        let u = units(s);
                        dropped_bytes(2 * (s.len() - u.len()));
                        Some(u)
                    }
                };
                if run.long.len() == LONGS {
                    let old = run.long.remove(0);
                    dropped_bytes(old.takes());
                }
                made(s.len());
                run.long.push(Long {
                    of: Rc::downgrade(s),
                    len: s.len(),
                    units,
                });
                run.long.len() - 1
            }
        };
        Ok(&run.long[i])
    }
}

/// The methods of a long text that ask for a small part of it.
fn on_long(run: &mut Run, s: &Rc<str>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    let known = Long::of(run, s)?;
    let len = known.units.as_ref().map_or(s.len(), Vec::len);
    Ok(Some(match name {
        "length" => V::I32(len as i32),
        "charAt" => {
            let i = int(a, 0);
            let at = usize::try_from(i)
                .ok()
                .filter(|i| *i < len)
                .ok_or_else(|| outside(i, len))?;
            V::Char(match &known.units {
                Some(u) => u[at],
                None => s.as_bytes()[at] as u16,
            })
        }
        "substring" | "subSequence" => {
            let to = if a.len() > 1 { int(a, 1) } else { len as i64 };
            let (from, to) = range(int(a, 0), to, len)?;
            work_checked((to - from) / PIECE)?;
            V::str(match &known.units {
                Some(u) => String::from_utf16_lossy(&u[from..to]),
                None => s[from..to].to_string(),
            })
        }
        _ => match (&known.units, name) {
            (Some(u), _) => return point(u, name, a),
            // (the character at a place is there or just before)
            (None, "codePointAt" | "codePointBefore") => {
                let i = int(a, 0) - (name == "codePointBefore") as i64;
                let at = usize::try_from(i)
                    .ok()
                    .filter(|i| *i < len)
                    .ok_or_else(|| outside(i, len))?;
                V::I32(s.as_bytes()[at] as i32)
            }
            _ => return Ok(None),
        },
    }))
}

/// A part, by units.
pub fn part(s: &str, from: usize, to: usize) -> String {
    match s.is_ascii() {
        true => s[from..to].to_string(),
        false => String::from_utf16_lossy(&units(s)[from..to]),
    }
}

pub fn said(u: &[u16]) -> V {
    V::str(String::from_utf16_lossy(u))
}

fn int(a: &[V], i: usize) -> i64 {
    a.get(i).and_then(num::int).unwrap_or(0)
}

fn null(what: &str) -> EsError {
    thrown("null_pointer_exception", what)
}

/// The text of an argument that is a `CharSequence`.
pub fn seq(a: &[V], i: usize) -> EsResult<Rc<str>> {
    match a.get(i) {
        Some(V::Str(s)) => {
            work_checked(s.len() / PIECE)?;
            Ok(s.clone())
        }
        None | Some(V::Null) => Err(null(NO_REASON)),
        Some(v) => Ok(v.text()?.into()),
    }
}

fn outside(i: i64, len: usize) -> EsError {
    thrown_in(
        "string_index_out_of_bounds_exception",
        format!("Index {i} out of bounds for length {len}"),
        &[
            "java.base/jdk.internal.util.Preconditions$1.apply(Preconditions.java:55)",
            "java.base/jdk.internal.util.Preconditions$1.apply(Preconditions.java:52)",
            "java.base/jdk.internal.util.Preconditions$4.apply(Preconditions.java:213)",
            "java.base/jdk.internal.util.Preconditions$4.apply(Preconditions.java:210)",
        ],
    )
}

fn range(from: i64, to: i64, len: usize) -> EsResult<(usize, usize)> {
    match from < 0 || to < from || to > len as i64 {
        true => Err(thrown(
            "string_index_out_of_bounds_exception",
            format!("Range [{from}, {to}) out of bounds for length {len}"),
        )),
        false => Ok((from as usize, to as usize)),
    }
}

/// The place of `t` in `s` from the unit `from` on.
fn find(s: &str, t: &str, from: i64) -> i64 {
    let from = from.max(0) as usize;
    if s.is_ascii() {
        return match from > s.len() {
            true if t.is_empty() => s.len() as i64,
            true => -1,
            false => s[from..].find(t).map_or(-1, |i| (i + from) as i64),
        };
    }
    let (s, t) = (units(s), units(t));
    find_units(&s, &t, from)
}

fn find_units(s: &[u16], t: &[u16], from: usize) -> i64 {
    let from = from.min(s.len());
    if t.is_empty() {
        return from as i64;
    }
    first(s.len() - from, t.len(), |i| s[from + i], |i| t[i]).map_or(-1, |i| (from + i) as i64)
}

fn find_last(s: &[u16], t: &[u16], from: i64) -> i64 {
    if from < 0 || t.len() > s.len() {
        return -1;
    }
    let last = (s.len() - t.len()).min(from as usize);
    if t.is_empty() {
        return last as i64;
    }
    // (the first one from the end, of both read backwards)
    let end = last + t.len();
    first(end, t.len(), |i| s[end - 1 - i], |i| t[t.len() - 1 - i]).map_or(-1, |i| (last - i) as i64)
}

/// The first place where the `m` units of `t` are among the `n` of `s`, each of which is looked at once (Knuth, Morris
/// and Pratt): one unit after the other at every place would be `n * m` of them.
fn first(n: usize, m: usize, s: impl Fn(usize) -> u16, t: impl Fn(usize) -> u16) -> Option<usize> {
    if m > n {
        return None;
    }
    must(work_checked(1 + (n + m) / PIECE));
    // how much of the beginning of `t` is also the end of its first units
    let mut again = vec![0u32; m];
    let mut k = 0;
    for i in 1..m {
        while k > 0 && t(i) != t(k) {
            k = again[k - 1] as usize;
        }
        k += (t(i) == t(k)) as usize;
        again[i] = k as u32;
    }
    k = 0;
    for i in 0..n {
        while k > 0 && s(i) != t(k) {
            k = again[k - 1] as usize;
        }
        k += (s(i) == t(k)) as usize;
        if k == m {
            return Some(i + 1 - m);
        }
    }
    None
}

/// One of the `CharSequence`: the methods a text and a `StringBuilder` have both, on units.
fn point(s: &[u16], name: &str, a: &[V]) -> EsResult<Option<V>> {
    let at = |i: i64| match i >= 0 && (i as usize) < s.len() {
        true => Ok(i as usize),
        false => Err(outside(i, s.len())),
    };
    let points = |u: &[u16]| char::decode_utf16(u.iter().copied()).count();
    Ok(Some(match name {
        "codePointAt" => {
            let i = at(int(a, 0))?;
            let one = char::decode_utf16(s[i..].iter().copied().take(2)).next();
            V::I32(one.and_then(Result::ok).map_or(s[i] as i32, |c| c as i32))
        }
        "codePointBefore" => {
            let i = at(int(a, 0) - 1)?;
            let pair = i > 0 && (0xDC00..0xE000).contains(&s[i]) && (0xD800..0xDC00).contains(&s[i - 1]);
            let from = if pair { i - 1 } else { i };
            let one = char::decode_utf16(s[from..=i].iter().copied()).next();
            V::I32(one.and_then(Result::ok).map_or(s[i] as i32, |c| c as i32))
        }
        "codePointCount" => {
            let (from, to) = (int(a, 0), int(a, 1));
            if from < 0 || from > to || to > s.len() as i64 {
                return Err(thrown("index_out_of_bounds_exception", NO_REASON));
            }
            work_checked((to - from) as usize / PIECE)?;
            V::I32(points(&s[from as usize..to as usize]) as i32)
        }
        "offsetByCodePoints" => {
            let (mut i, mut n) = (int(a, 0), int(a, 1));
            let pair =
                |i: usize| i + 1 < s.len() && (0xD800..0xDC00).contains(&s[i]) && (0xDC00..0xE000).contains(&s[i + 1]);
            let bad = || thrown("index_out_of_bounds_exception", NO_REASON);
            if i < 0 || i > s.len() as i64 {
                return Err(bad());
            }
            work_checked(n.unsigned_abs().min(s.len() as u64) as usize / PIECE)?;
            while n > 0 {
                if i >= s.len() as i64 {
                    return Err(bad());
                }
                i += if pair(i as usize) { 2 } else { 1 };
                n -= 1;
            }
            while n < 0 {
                if i <= 0 {
                    return Err(bad());
                }
                i -= if i >= 2 && pair(i as usize - 2) { 2 } else { 1 };
                n += 1;
            }
            V::I32(i as i32)
        }
        "getChars" => {
            let (from, to) = range(int(a, 0), int(a, 1), s.len())?;
            let Some(V::Arr(l, _)) = a.get(2) else {
                return Err(null(NO_REASON));
            };
            let start = int(a, 3);
            work_checked((to - from) / PIECE)?;
            let mut l = l.changing()?;
            if start < 0 || start as usize + to - from > l.len() {
                let n = l.len();
                return Err(thrown(
                    "array_index_out_of_bounds_exception",
                    format!("offset {start}, count {}, length {n}", to - from),
                ));
            }
            for (i, c) in s[from..to].iter().enumerate() {
                l[start as usize + i] = V::Char(*c);
            }
            V::Null
        }
        "chars" | "codePoints" => {
            copied(s.len())?;
            let l: Vec<V> = match name {
                "chars" => s.iter().map(|c| V::I32(*c as i32)).collect(),
                _ => char::decode_utf16(s.iter().copied())
                    .map(|c| V::I32(c.map_or_else(|e| e.unpaired_surrogate() as i32, |c| c as i32)))
                    .collect(),
            };
            stream::of(ir::N::Int, l)
        }
        _ => return Ok(None),
    }))
}

/// A method of a text.
pub fn call(run: &mut Run, s: &Rc<str>, name: &str, a: &[V]) -> EsResult<Option<V>> {
    if s.len() >= LONG {
        let part = matches!(
            name,
            "length" | "charAt" | "substring" | "subSequence" | "codePointAt" | "codePointBefore"
        );
        if part {
            if let Some(v) = on_long(run, s, name, a)? {
                return Ok(Some(v));
            }
        }
        if name != "isEmpty" {
            work_checked(s.len() / PIECE)?;
        }
    }
    let flag = |b: bool| Ok(Some(V::Bool(b)));
    let whole = |i: i64| Ok(Some(V::I32(i as i32)));
    Ok(Some(match name {
        "length" => return whole(len(s) as i64),
        "isEmpty" => return flag(s.is_empty()),
        "charAt" => {
            let i = int(a, 0);
            let c = match s.is_ascii() {
                true => usize::try_from(i)
                    .ok()
                    .and_then(|i| s.as_bytes().get(i))
                    .map(|b| *b as u16),
                false => usize::try_from(i).ok().and_then(|i| s.encode_utf16().nth(i)),
            };
            V::Char(c.ok_or_else(|| outside(i, len(s)))?)
        }
        "substring" | "subSequence" => {
            let n = len(s);
            let to = if a.len() > 1 { int(a, 1) } else { n as i64 };
            let (from, to) = range(int(a, 0), to, n)?;
            V::str(part(s, from, to))
        }
        "toLowerCase" | "toUpperCase" => {
            made(s.len());
            check_made()?;
            let new = match name {
                "toLowerCase" => s.to_lowercase(),
                _ => s.to_uppercase(),
            };
            // (a character may become three; the text of a document may be longer than a script makes one)
            if new.len() > s.len() {
                check_len(new.len())?;
            }
            dropped_bytes(s.len());
            V::str(new)
        }
        "trim" => V::str(s.trim_matches(|c| c <= ' ')),
        "contains" => return flag(s.contains(&*seq(a, 0)?)),
        "startsWith" => {
            let t = seq(a, 0)?;
            match a.len() {
                1 => return flag(s.starts_with(&*t)),
                _ => {
                    let i = int(a, 1);
                    let u = units(s);
                    return flag(i >= 0 && i as usize <= u.len() && u[i as usize..].starts_with(&units(&t)));
                }
            }
        }
        "endsWith" => return flag(s.ends_with(&*seq(a, 0)?)),
        "contentEquals" => return flag(**s == *seq(a, 0)?),
        "equalsIgnoreCase" => match a.first() {
            Some(V::Null) => return flag(false),
            _ => {
                let t = seq(a, 0)?;
                // (each letter is looked up)
                work_checked((s.len() + t.len()) / 4)?;
                return flag(folded(s).eq(folded(&t)));
            }
        },
        "compareTo" | "compareToIgnoreCase" => {
            let t = seq(a, 0)?;
            if name != "compareTo" {
                work_checked((s.len() + t.len()) / 4)?;
            }
            let apart = |x: Vec<u16>, y: Vec<u16>| match x.iter().zip(&y).find(|(x, y)| x != y) {
                Some((x, y)) => *x as i64 - *y as i64,
                None => x.len() as i64 - y.len() as i64,
            };
            return whole(match name {
                "compareTo" => apart(units(s), units(&t)),
                _ => apart(folded(s).collect(), folded(&t).collect()),
            });
        }
        "concat" => {
            let t = seq(a, 0)?;
            check_len(s.len() + t.len())?;
            V::str(s.to_string() + &t)
        }
        "indexOf" => return whole(find(s, &seq(a, 0)?, int(a, 1))),
        "lastIndexOf" => {
            let from = if a.len() > 1 { int(a, 1) } else { i64::MAX };
            return whole(find_last(&units(s), &units(&seq(a, 0)?), from));
        }
        "regionMatches" => {
            let (fold, a) = match a.len() {
                5 => (matches!(a[0], V::Bool(true)), &a[1..]),
                _ => (false, a),
            };
            let t = units(&seq(a, 1)?);
            let s = units(s);
            let (i, j, n) = (int(a, 0), int(a, 2), int(a, 3));
            if i < 0 || j < 0 || i + n > s.len() as i64 || j + n > t.len() as i64 {
                return flag(false);
            }
            if n <= 0 {
                return flag(true);
            }
            let x = String::from_utf16_lossy(&s[i as usize..(i + n) as usize]);
            let y = String::from_utf16_lossy(&t[j as usize..(j + n) as usize]);
            return flag(x == y || fold && folded(&x).eq(folded(&y)));
        }
        "replace" => {
            let (t, with) = (seq(a, 0)?, seq(a, 1)?);
            // the result size is known before building it: an empty needle matches between every char
            let hits = match t.is_empty() {
                true => s.chars().count() + 1,
                false => s.matches(&*t).count(),
            };
            check_len((s.len() - hits * t.len()).saturating_add(hits.saturating_mul(with.len())))?;
            V::str(s.replace(&*t, &with))
        }
        "splitOnToken" => {
            let token = match a.first() {
                Some(V::Null) => "".into(),
                _ => seq(a, 0)?,
            };
            let most = if a.len() > 1 { int(a, 1) } else { 0 };
            let string = types::known().string.array();
            if s.is_empty() || token.is_empty() || s.len() < token.len() {
                return Ok(Some(V::arr(vec![V::Str(s.clone())], string)));
            }
            let n = s.matches(&*token).count() + 1;
            grown(n - 1, "list")?;
            // (each a string of its own)
            copied(n * 3)?;
            let parts: Vec<V> = match most > 0 {
                true => s.splitn(most as usize, &*token).map(V::str).collect(),
                false => s.split(&*token).map(V::str).collect(),
            };
            V::arr(parts, string)
        }
        "replaceAll" | "replaceFirst" => replaced(run, s, a, name == "replaceFirst")?,
        "toCharArray" => {
            let u = units(s);
            copied(u.len())?;
            V::arr(
                u.into_iter().map(V::Char).collect(),
                table().of_prim(types::Prim::Char).array(),
            )
        }
        "hashCode" => V::I32(text_hash(s)),
        "encodeBase64" => {
            use base64::Engine;
            check_len(s.len() / 3 * 4)?;
            V::str(base64::engine::general_purpose::STANDARD.encode(s.as_bytes()))
        }
        "decodeBase64" => V::str(String::from_utf8_lossy(&misc::unbase64(s, false, false)?)),
        "sha1" => V::str(hex(&<sha1::Sha1 as sha1::Digest>::digest(s.as_bytes()))),
        "sha256" => V::str(hex(&<sha2::Sha256 as sha2::Digest>::digest(s.as_bytes()))),
        "sha512" => V::str(hex(&<sha2::Sha512 as sha2::Digest>::digest(s.as_bytes()))),
        name => return point(&units(s), name, a),
    }))
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

/// The units as Java compares them where case does not matter: each character made upper case, then lower.
fn folded(s: &str) -> impl Iterator<Item = u16> + '_ {
    s.chars().flat_map(|c| {
        let c = match c.is_ascii() {
            true => c.to_ascii_lowercase(),
            false => small(capital(c)),
        };
        let mut two = [0; 2];
        let n = c.encode_utf16(&mut two).len();
        two.into_iter().take(n)
    })
}

pub fn upper(u: u16) -> u16 {
    unit(u, capital)
}

pub fn lower(u: u16) -> u16 {
    unit(u, small)
}

fn unit(u: u16, f: fn(char) -> char) -> u16 {
    let c = char::from_u32(u as u32).map(f);
    c.and_then(|c| u16::try_from(c as u32).ok()).unwrap_or(u)
}

/// The one capital letter of a small one: where a text gets two letters, a character has one of its own or stays.
fn capital(c: char) -> char {
    let n = c as u32;
    let other = match n {
        0x1F80..=0x1F87 | 0x1F90..=0x1F97 | 0x1FA0..=0x1FA7 => n + 8,
        0x1FB3 | 0x1FC3 | 0x1FF3 => n + 9,
        _ => return only(c.to_uppercase()).unwrap_or(c),
    };
    char::from_u32(other).unwrap_or(c)
}

fn small(c: char) -> char {
    match c {
        'İ' => 'i',
        c => only(c.to_lowercase()).unwrap_or(c),
    }
}

/// The letter that begins a word: that of two letters in one is not their capital.
fn title(u: u16) -> u16 {
    match u {
        0x1C4..=0x1CC => 0x1C5 + (u - 0x1C4) / 3 * 3,
        0x1F1..=0x1F3 => 0x1F2,
        0x10D0..=0x10FA | 0x10FD..=0x10FF => u,
        u => upper(u),
    }
}

fn only(mut l: impl Iterator<Item = char>) -> Option<char> {
    l.next().filter(|_| l.next().is_none())
}

/// `replaceAll(pattern, function)`: the function makes the text that comes for each match.
fn replaced(run: &mut Run, s: &str, a: &[V], first: bool) -> EsResult<V> {
    let Some(V::Obj(p)) = a.first() else {
        return Err(null(NO_REASON));
    };
    let Obj::Pattern(re) = &*p.borrow() else {
        return Err(call::class_cast(&a[0], "java.util.regex.Pattern"));
    };
    let m = Shared::new(Obj::Matcher(Matcher::new(re.clone(), s)?));
    let (mut out, mut end) = (String::new(), 0);
    loop {
        run.tick()?;
        let (there, (from, to), before) = {
            let mut o = m.changing()?;
            let Obj::Matcher(m) = &mut *o else { break };
            match m.find()? {
                true => {
                    let g = m.group(0)?.unwrap_or_default();
                    if g.0 < end {
                        return Err(thrown("illegal_state_exception", "No match available"));
                    }
                    (true, g, m.piece(end, g.0))
                }
                false => (false, (0, 0), m.piece(end, m.text.len())),
            }
        };
        out.push_str(&before);
        if there {
            out.push_str(&match run.call(&a[1], &[V::Obj(m.clone())])? {
                V::Null => return Err(null("Cannot invoke \"String.length()\" because \"s\" is null")),
                v => v.text()?,
            });
        }
        check_len(out.len())?;
        if !there {
            break;
        }
        end = to;
        let _ = from;
        if first {
            if let Obj::Matcher(m) = &*m.borrow() {
                out.push_str(&m.piece(end, m.text.len()));
            }
            break;
        }
    }
    check_len(out.len())?;
    Ok(V::str(out))
}

/// `String.valueOf(x)`, `sb.append(x)`: letters in an array are a text.
pub fn valued(v: &V) -> EsResult<String> {
    match v {
        V::Arr(l, t) if *t == table().of_prim(types::Prim::Char).array() => {
            let l = l.borrow();
            work_checked(l.len())?;
            let u: Vec<u16> = l.iter().filter_map(num::int).map(|c| c as u16).collect();
            Ok(String::from_utf16_lossy(&u))
        }
        v => v.text(),
    }
}

/// The functions of `String`.
pub fn fixed(name: &str, a: &[V]) -> EsResult<Option<V>> {
    Ok(Some(match (name, a) {
        ("valueOf", [v]) => match v {
            V::Str(_) => v.clone(),
            v => V::str(valued(v)?),
        },
        ("copyValueOf", [v]) => V::str(valued(v)?),
        ("copyValueOf", [v, ..]) => {
            let u = units(&valued(v)?);
            let (from, to) = range(int(a, 1), int(a, 1) + int(a, 2), u.len())?;
            said(&u[from..to])
        }
        ("join", [_, l]) => {
            let sep = seq(a, 0)?;
            match l.items()? {
                Some(l) => {
                    if let Some(v) = l.iter().find(|v| !matches!(v, V::Str(_) | V::Null | V::Obj(_))) {
                        return Err(call::class_cast(v, "java.lang.CharSequence"));
                    }
                    joined(l.iter(), &sep)?
                }
                None => return Err(null(NO_REASON)),
            }
        }
        ("format", [f, l]) => V::str(format::format(&seq(std::slice::from_ref(f), 0)?, l)?),
        ("format", [_, _, l]) => V::str(format::format(&seq(a, 1)?, l)?),
        _ => return Ok(None),
    }))
}

/// A method of a `StringBuilder`; `this`: itself.
pub fn build(of: &Shared<Obj>, name: &str, a: &[V], this: &V) -> EsResult<Option<V>> {
    // (what is added may be the builder itself)
    let given: Option<Vec<u16>> = match name {
        "append" if a.len() == 1 => Some(units(&valued(&a[0])?)),
        "append" => {
            let u = units(&match &a[0] {
                V::Null => "null".into(),
                _ => seq(a, 0)?,
            });
            let (from, to) = (int(a, 1), int(a, 2));
            if from < 0 || from > to || to > u.len() as i64 {
                return Err(thrown(
                    "index_out_of_bounds_exception",
                    format!("Range [{from}, {to}) out of bounds for length {}", u.len()),
                ));
            }
            Some(u[from as usize..to as usize].to_vec())
        }
        "insert" => Some(units(&valued(&a[1])?)),
        "replace" => Some(units(&seq(a, 2)?)),
        "indexOf" | "lastIndexOf" => Some(units(&seq(a, 0)?)),
        _ => None,
    };
    let mut o = of.changing()?;
    let Obj::Text(u, _) = &mut *o else { return Ok(None) };
    if let Some(g) = &given {
        check_len(u.len() + g.len())?;
        made(g.len() * 2);
        check_made()?;
    }
    let g = given.unwrap_or_default();
    let n = u.len();
    let bad = |i: i64| thrown("string_index_out_of_bounds_exception", format!("index {i},length {n}"));
    match name {
        "append" => u.extend(g),
        "appendCodePoint" => {
            check_len(u.len() + 2)?;
            made(4);
            check_made()?;
            let c = int(a, 0) as u32;
            match char::from_u32(c) {
                Some(c) => u.extend(c.encode_utf16(&mut [0; 2]).iter()),
                None if c < 0x10000 => u.push(c as u16),
                None => {
                    return Err(thrown(
                        "illegal_argument_exception",
                        format!("Not a valid Unicode code point: 0x{c:X}"),
                    ))
                }
            }
        }
        "insert" => {
            let i = int(a, 0);
            if i < 0 || i as usize > n {
                return Err(thrown(
                    "string_index_out_of_bounds_exception",
                    format!("offset {i}, length {n}"),
                ));
            }
            work_checked((n - i as usize) / PIECE)?;
            u.splice(i as usize..i as usize, g);
        }
        "delete" | "replace" => {
            let (from, to) = (int(a, 0), int(a, 1).min(n as i64));
            if from < 0 || from > to {
                return Err(thrown(
                    "string_index_out_of_bounds_exception",
                    format!("Range [{from}, {to}) out of bounds for length {n}"),
                ));
            }
            work_checked((n - from as usize) / PIECE)?;
            u.splice(from as usize..to as usize, g);
        }
        "deleteCharAt" => {
            let i = int(a, 0);
            if i < 0 || i as usize >= n {
                return Err(bad(i));
            }
            work_checked((n - i as usize) / PIECE)?;
            u.remove(i as usize);
        }
        "reverse" => {
            work_checked(n / PIECE)?;
            u.reverse();
            // (a pair stays one)
            let mut i = 0;
            while i + 1 < n {
                if (0xDC00..0xE000).contains(&u[i]) && (0xD800..0xDC00).contains(&u[i + 1]) {
                    u.swap(i, i + 1);
                    i += 1;
                }
                i += 1;
            }
        }
        "setCharAt" => {
            let i = int(a, 0);
            if i < 0 || i as usize >= n {
                return Err(bad(i));
            }
            u[i as usize] = int(a, 1) as u16;
            return Ok(Some(V::Null));
        }
        "setLength" => {
            let to = int(a, 0);
            if to < 0 {
                return Err(thrown(
                    "string_index_out_of_bounds_exception",
                    format!("String index out of range: {to}"),
                ));
            }
            check_len(to as usize)?;
            made((to as usize).saturating_sub(n) * 2);
            check_made()?;
            u.resize(to as usize, 0);
            return Ok(Some(V::Null));
        }
        "length" => return Ok(Some(V::I32(n as i32))),
        "capacity" => return Ok(Some(V::I32(n.max(16) as i32))),
        "charAt" => {
            let i = int(a, 0);
            return match usize::try_from(i).ok().and_then(|i| u.get(i)) {
                Some(c) => Ok(Some(V::Char(*c))),
                None => Err(bad(i)),
            };
        }
        "substring" | "subSequence" => {
            let to = if a.len() > 1 { int(a, 1) } else { n as i64 };
            let (from, to) = range(int(a, 0), to, n)?;
            work_checked((to - from) / PIECE)?;
            return Ok(Some(said(&u[from..to])));
        }
        "indexOf" => return Ok(Some(V::I32(find_units(u, &g, int(a, 1).max(0) as usize) as i32))),
        "lastIndexOf" => {
            let from = if a.len() > 1 { int(a, 1) } else { i64::MAX };
            return Ok(Some(V::I32(find_last(u, &g, from) as i32)));
        }
        name => return point(u, name, a),
    }
    drop(o);
    Ok(Some(this.clone()))
}

// ---------------------------------------------------------------------------------------------------------
// numbers

fn unread(s: &str, radix: u32) -> EsError {
    let under = if radix == 10 {
        String::new()
    } else {
        format!(" under radix {radix}")
    };
    thrown_in(
        "number_format_exception",
        format!("For input string: \"{s}\"{under}"),
        &["java.base/java.lang.NumberFormatException.forInputString(NumberFormatException.java:67)"],
    )
}

/// `Integer.parseInt` and the like: a whole number from `lo` to `hi`.
pub fn whole(s: &V, radix: i64, lo: i64, hi: i64) -> EsResult<i64> {
    let s = match s {
        V::Null => return Err(thrown("number_format_exception", "Cannot parse null string")),
        s => s.text()?,
    };
    if !(2..=36).contains(&radix) {
        let (what, end) = if radix < 2 {
            ("less", "MIN_RADIX")
        } else {
            ("greater", "MAX_RADIX")
        };
        return Err(thrown(
            "number_format_exception",
            format!("radix {radix} {what} than Character.{end}"),
        ));
    }
    let radix = radix as u32;
    let (minus, digits) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, &s[..]),
    };
    let mut n: i128 = 0;
    if digits.is_empty() {
        return Err(unread(&s, radix));
    }
    for c in digits.chars() {
        // (it goes by units: a character of two is none)
        let d = Some(c).filter(|c| c.len_utf16() == 1).and_then(digit_or_letter);
        let d = d.filter(|d| *d < radix);
        n = n * radix as i128 + d.ok_or_else(|| unread(&s, radix))? as i128;
        if n > 1 << 64 {
            return Err(unread(&s, radix));
        }
    }
    let n = if minus { -n } else { n };
    if n < lo as i128 || n > hi as i128 {
        return Err(match hi {
            // (these are read as an `int` first)
            127 | 32767 if n >= i32::MIN as i128 && n <= i32::MAX as i128 => thrown(
                "number_format_exception",
                format!("Value out of range. Value:\"{s}\" Radix:{radix}"),
            ),
            _ => unread(&s, radix),
        });
    }
    Ok(n as i64)
}

/// `Integer.decode`: with `0x`, `#` or `0` before it.
pub fn decoded(v: &V, lo: i64, hi: i64) -> EsResult<i64> {
    if matches!(v, V::Null) {
        return Err(null("Cannot invoke \"String.isEmpty()\" because \"nm\" is null"));
    }
    let s = v.text()?;
    if matches!(hi, 127 | 32767) {
        // (read as an `int` first)
        let n = decoded(v, i32::MIN as i64, i32::MAX as i64)?;
        return match (lo..=hi).contains(&n) {
            true => Ok(n),
            false => Err(thrown(
                "number_format_exception",
                format!("Value {n} out of range from input {s}"),
            )),
        };
    }
    if s.is_empty() {
        return Err(thrown("number_format_exception", "Zero length string"));
    }
    let (minus, rest) = match s.as_bytes()[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, &s[..]),
    };
    let (radix, digits) = match rest {
        r if r.starts_with("0x") || r.starts_with("0X") => (16, &r[2..]),
        r if r.starts_with('#') => (16, &r[1..]),
        r if r.starts_with('0') && r.len() > 1 => (8, &r[1..]),
        r => (10, r),
    };
    if digits.starts_with(['-', '+']) {
        return Err(thrown("number_format_exception", "Sign character in wrong position"));
    }
    let sign = if minus { "-" } else { "" };
    whole(&V::str(format!("{sign}{digits}")), radix, lo, hi)
}

/// `Double.parseDouble`
pub fn double(v: &V) -> EsResult<f64> {
    let s = match v {
        V::Null => return Err(null("Cannot invoke \"String.length()\" because \"in\" is null")),
        v => v.text()?,
    };
    let t = s.trim_matches(|c| c <= ' ');
    if t.is_empty() {
        return Err(thrown("number_format_exception", "empty String"));
    }
    let (minus, body) = match t.as_bytes()[0] {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let sign = |x: f64| if minus { -x } else { x };
    match body {
        "NaN" => return Ok(f64::NAN),
        "Infinity" => return Ok(sign(f64::INFINITY)),
        _ => {}
    }
    // (said as soon as the second one is there, whatever comes after it)
    let mut points = body.splitn(3, '.');
    let whole = |p: Option<&str>| p.is_some_and(|p| p.bytes().all(|b| b.is_ascii_digit()));
    let two = whole(points.next()) && whole(points.next()) && points.next().is_some();
    let bad = || match two {
        true => thrown("number_format_exception", "multiple points"),
        false => unread(&s, 10),
    };
    if body.starts_with("0x") || body.starts_with("0X") {
        return hex_double(&body[2..]).map(sign).ok_or_else(bad);
    }
    let digits = body.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(body);
    let plain = |c: char| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '+' | '-');
    match digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') && digits.chars().all(plain) {
        true => digits.parse().map(sign).map_err(|_| bad()),
        false => Err(bad()),
    }
}

fn hex_double(s: &str) -> Option<f64> {
    let s = s.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(s);
    let (digits, exp) = s.split_once(['p', 'P'])?;
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty() && part.is_empty() {
        return None;
    }
    let size = exp.strip_prefix(['+', '-']).unwrap_or(exp);
    if size.is_empty() || !size.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // (beyond this all is nothing or without end, whatever the digits)
    let size = size.parse().unwrap_or(i64::MAX).min(1 << 40);
    let mut e = if exp.starts_with('-') { -size } else { size } - 4 * part.len() as i64;
    // the first digits, and in the last bit whether anything is after them
    let (mut m, mut more) = (0u64, false);
    for c in whole.chars().chain(part.chars()) {
        let d = c.to_digit(16)? as u64;
        if m >> 60 == 0 {
            m = m << 4 | d;
        } else {
            more |= d > 0;
            e += 4;
        }
    }
    if m == 0 {
        return Some(0.0);
    }
    m |= more as u64;
    let bits = 64 - m.leading_zeros() as i64;
    let top = e + bits - 1;
    // (so many bits a number of that size has)
    let kept = (top + 1075).min(53);
    if top > 1023 || kept < 0 {
        return Some(if top > 0 { f64::INFINITY } else { 0.0 });
    }
    let off = bits - kept;
    if off > 0 {
        let (rest, half) = (m as u128 & ((1u128 << off) - 1), 1u128 << (off - 1));
        m = (m as u128 >> off) as u64;
        m += (rest > half || rest == half && m & 1 == 1) as u64;
        e += off;
    }
    // (in two steps: the power itself may be too small for a number)
    let two = |n: i64| f64::from_bits(((1023 + n) as u64) << 52);
    Some(m as f64 * two(e / 2) * two(e - e / 2))
}

/// `Integer.toString(n, radix)`
pub fn based(n: i64, radix: i64) -> String {
    let radix = if (2..=36).contains(&radix) { radix as u64 } else { 10 };
    let s = unsigned(n.unsigned_abs(), radix);
    if n < 0 {
        format!("-{s}")
    } else {
        s
    }
}

pub fn unsigned(mut n: u64, radix: u64) -> String {
    let mut out = Vec::new();
    loop {
        out.push(char::from_digit((n % radix) as u32, radix as u32).unwrap_or('0'));
        n /= radix;
        if n == 0 {
            break;
        }
    }
    out.iter().rev().collect()
}

/// `Double.toHexString`
pub fn hex_text(x: f64, single: bool) -> String {
    if !x.is_finite() {
        return crate::util_fmt::java_double_string(x);
    }
    let bits = x.to_bits();
    let sign = if x.is_sign_negative() { "-" } else { "" };
    let (exp, frac) = ((bits >> 52 & 0x7ff) as i64, bits & ((1 << 52) - 1));
    if exp == 0 && frac == 0 {
        return format!("{sign}0x0.0p0");
    }
    let (head, exp, frac) = match (exp, single && x.abs() < f32::MIN_POSITIVE as f64) {
        (_, true) => {
            let m = (x.abs() / 2f64.powi(-126) * (1u64 << 52) as f64) as u64;
            (0, -126, m)
        }
        (0, _) => (0, -1022, frac),
        _ => (1, exp - 1023, frac),
    };
    let digits = format!("{frac:013x}");
    let digits = digits.trim_end_matches('0');
    format!("{sign}0x{head}.{}p{exp}", if digits.is_empty() { "0" } else { digits })
}

// ---------------------------------------------------------------------------------------------------------
// letters

/// The functions of `Character`.
pub fn letter(name: &str, a: &[V]) -> EsResult<Option<V>> {
    use unicode_general_category::{get_general_category as category, GeneralCategory as G};
    let n = int(a, 0);
    let c = char::from_u32(n as u32);
    let of = c.map(category).unwrap_or(match (0xD800..0xE000).contains(&n) {
        true => G::Surrogate,
        false => G::Unassigned,
    });
    let kind = || match of {
        G::UppercaseLetter => 1,
        G::LowercaseLetter => 2,
        G::TitlecaseLetter => 3,
        G::ModifierLetter => 4,
        G::OtherLetter => 5,
        G::NonspacingMark => 6,
        G::EnclosingMark => 7,
        G::SpacingMark => 8,
        G::DecimalNumber => 9,
        G::LetterNumber => 10,
        G::OtherNumber => 11,
        G::SpaceSeparator => 12,
        G::LineSeparator => 13,
        G::ParagraphSeparator => 14,
        G::Control => 15,
        G::Format => 16,
        G::PrivateUse => 18,
        G::Surrogate => 19,
        G::DashPunctuation => 20,
        G::OpenPunctuation => 21,
        G::ClosePunctuation => 22,
        G::ConnectorPunctuation => 23,
        G::OtherPunctuation => 24,
        G::MathSymbol => 25,
        G::CurrencySymbol => 26,
        G::ModifierSymbol => 27,
        G::OtherSymbol => 28,
        G::InitialPunctuation => 29,
        G::FinalPunctuation => 30,
        _ => 0,
    };
    let is_letter = matches!(kind(), 1..=5);
    let ignorable = matches!(n, 0..=8 | 0xE..=0x1B | 0x7F..=0x9F) || of == G::Format;
    let digit = |c: i64, radix: i64| -> i64 {
        let d = char::from_u32(c as u32).and_then(digit_or_letter);
        d.map(i64::from)
            .filter(|d| *d < radix && (2..=36).contains(&radix))
            .unwrap_or(-1)
    };
    let flag = |b: bool| Ok(Some(V::Bool(b)));
    Ok(Some(match name {
        "isDigit" => return flag(kind() == 9),
        "isLetter" => return flag(is_letter),
        "isLetterOrDigit" => return flag(is_letter || kind() == 9),
        "isAlphabetic" => return flag(c.is_some_and(char::is_alphabetic)),
        "isUpperCase" => return flag(c.is_some_and(char::is_uppercase)),
        "isLowerCase" => return flag(c.is_some_and(char::is_lowercase)),
        "isTitleCase" => return flag(kind() == 3),
        "isWhitespace" => {
            let space = matches!(kind(), 12..=14) && !matches!(n, 0xA0 | 0x2007 | 0x202F);
            return flag(space || matches!(n, 9..=13 | 0x1C..=0x1F));
        }
        "isSpaceChar" => return flag(matches!(kind(), 12..=14)),
        "isISOControl" => return flag(matches!(n, 0..=0x1F | 0x7F..=0x9F)),
        "isDefined" => return flag(kind() != 0),
        "isIdentifierIgnorable" => return flag(ignorable),
        "isJavaIdentifierStart" => return flag(is_letter || matches!(kind(), 10 | 23 | 26)),
        "isJavaIdentifierPart" => return flag(is_letter || matches!(kind(), 6 | 8 | 9 | 10 | 23 | 26) || ignorable),
        "isUnicodeIdentifierStart" => return flag(is_letter || kind() == 10),
        "isUnicodeIdentifierPart" => return flag(is_letter || matches!(kind(), 6 | 8 | 9 | 10 | 23) || ignorable),
        "isBmpCodePoint" => return flag((0..0x10000).contains(&n)),
        "isValidCodePoint" => return flag((0..0x110000).contains(&n)),
        "isSupplementaryCodePoint" => return flag((0x10000..0x110000).contains(&n)),
        "isSurrogate" => return flag((0xD800..0xE000).contains(&n)),
        "isHighSurrogate" => return flag((0xD800..0xDC00).contains(&n)),
        "isLowSurrogate" => return flag((0xDC00..0xE000).contains(&n)),
        "isSurrogatePair" => return flag((0xD800..0xDC00).contains(&n) && (0xDC00..0xE000).contains(&int(a, 1))),
        "isIdeographic" => {
            return flag(
                matches!(n, 0x3005..=0x3007 | 0x3021..=0x3029 | 0x3038..=0x303A | 0x3400..=0x4DBF
                | 0x4E00..=0x9FFF | 0xF900..=0xFAD9 | 0x17000..=0x18CFF | 0x1B170..=0x1B2FB | 0x20000..=0x323AF),
            )
        }
        "getType" => V::I32(kind()),
        "getNumericValue" => {
            let row = NUMERALS.partition_point(|r| r.0 as i64 <= n);
            let row = row.checked_sub(1).map(|i| NUMERALS[i]);
            V::I32(match row.filter(|r| n < (r.0 + r.1) as i64) {
                Some((from, _, v, step)) => v + (n - from as i64) as i32 * step,
                None => digit(n, 36) as i32,
            })
        }
        "digit" => V::I32(digit(n, int(a, 1)) as i32),
        "forDigit" => V::Char(match (n, int(a, 1)) {
            (d, r) if (2..=36).contains(&r) && (0..r).contains(&d) => {
                char::from_digit(d as u32, r as u32).unwrap_or('\0') as u16
            }
            _ => 0,
        }),
        "charCount" => V::I32(1 + (n >= 0x10000) as i32),
        "compare" => V::I32((n - int(a, 1)) as i32),
        "hashCode" => V::I32(n as i32),
        "toLowerCase" => V::Char(lower(n as u16)),
        "toUpperCase" => V::Char(upper(n as u16)),
        "toTitleCase" => V::Char(title(n as u16)),
        "toString" => V::str(a[0].text()?),
        "valueOf" => a[0].clone(),
        "reverseBytes" => V::Char((n as u16).swap_bytes()),
        "highSurrogate" => V::Char((((n - 0x10000) >> 10) as u16).wrapping_add(0xD800)),
        "lowSurrogate" => V::Char((n & 0x3ff) as u16 + 0xDC00),
        "toCodePoint" => V::I32((((n - 0xD800) << 10) + (int(a, 1) - 0xDC00) + 0x10000) as i32),
        "toChars" if a.len() == 1 => match c {
            Some(c) => {
                let l = c.encode_utf16(&mut [0; 2]).iter().map(|u| V::Char(*u)).collect();
                V::arr(l, table().of_prim(types::Prim::Char).array())
            }
            None => {
                return Err(thrown(
                    "illegal_argument_exception",
                    format!("Not a valid Unicode code point: 0x{:X}", n as u32),
                ))
            }
        },
        "codePointAt" | "codePointBefore" | "codePointCount" | "offsetByCodePoints" if a.len() <= 3 => {
            let text = match &a[0] {
                V::Arr(..) => return Ok(None),
                _ => seq(a, 0)?,
            };
            return point(&units(&text), name, &a[1..]);
        }
        _ => return Ok(None),
    }))
}

/// The constants of `Character`.
pub fn letter_constant(name: &str, ty: Ty) -> Option<V> {
    let n: i64 = match name {
        "BYTES" => 2,
        "SIZE" => 16,
        "MIN_VALUE" | "MIN_CODE_POINT" | "UNASSIGNED" => 0,
        "MAX_VALUE" => 0xFFFF,
        "MAX_CODE_POINT" => 0x10FFFF,
        "MIN_RADIX" => 2,
        "MAX_RADIX" => 36,
        "MIN_SUPPLEMENTARY_CODE_POINT" => 0x10000,
        "MIN_HIGH_SURROGATE" | "MIN_SURROGATE" => 0xD800,
        "MAX_HIGH_SURROGATE" => 0xDBFF,
        "MIN_LOW_SURROGATE" => 0xDC00,
        "MAX_LOW_SURROGATE" | "MAX_SURROGATE" => 0xDFFF,
        name => {
            const KINDS: [&str; 31] = [
                "UNASSIGNED",
                "UPPERCASE_LETTER",
                "LOWERCASE_LETTER",
                "TITLECASE_LETTER",
                "MODIFIER_LETTER",
                "OTHER_LETTER",
                "NON_SPACING_MARK",
                "ENCLOSING_MARK",
                "COMBINING_SPACING_MARK",
                "DECIMAL_DIGIT_NUMBER",
                "LETTER_NUMBER",
                "OTHER_NUMBER",
                "SPACE_SEPARATOR",
                "LINE_SEPARATOR",
                "PARAGRAPH_SEPARATOR",
                "CONTROL",
                "FORMAT",
                "",
                "PRIVATE_USE",
                "SURROGATE",
                "DASH_PUNCTUATION",
                "START_PUNCTUATION",
                "END_PUNCTUATION",
                "CONNECTOR_PUNCTUATION",
                "OTHER_PUNCTUATION",
                "MATH_SYMBOL",
                "CURRENCY_SYMBOL",
                "MODIFIER_SYMBOL",
                "OTHER_SYMBOL",
                "INITIAL_QUOTE_PUNCTUATION",
                "FINAL_QUOTE_PUNCTUATION",
            ];
            const WAYS: [&str; 19] = [
                "LEFT_TO_RIGHT",
                "RIGHT_TO_LEFT",
                "RIGHT_TO_LEFT_ARABIC",
                "EUROPEAN_NUMBER",
                "EUROPEAN_NUMBER_SEPARATOR",
                "EUROPEAN_NUMBER_TERMINATOR",
                "ARABIC_NUMBER",
                "COMMON_NUMBER_SEPARATOR",
                "NONSPACING_MARK",
                "BOUNDARY_NEUTRAL",
                "PARAGRAPH_SEPARATOR",
                "SEGMENT_SEPARATOR",
                "WHITESPACE",
                "OTHER_NEUTRALS",
                "LEFT_TO_RIGHT_EMBEDDING",
                "LEFT_TO_RIGHT_OVERRIDE",
                "RIGHT_TO_LEFT_EMBEDDING",
                "RIGHT_TO_LEFT_OVERRIDE",
                "POP_DIRECTIONAL_FORMAT",
            ];
            let at = |l: &[&str], n: &str| l.iter().position(|k| *k == n).map(|i| i as i64);
            match name.strip_prefix("DIRECTIONALITY_") {
                Some("UNDEFINED") => -1,
                Some(way) => at(&WAYS, way)?,
                None => at(&KINDS, name)?,
            }
        }
    };
    Some(num::to(ty.prim()?, &V::Int(n)))
}

/// `Character.isWhitespace` of Java.
pub fn java_space(c: char) -> bool {
    matches!(c, '\u{1c}'..='\u{1f}') || c.is_whitespace() && !matches!(c, '\u{85}' | '\u{a0}' | '\u{2007}' | '\u{202f}')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_read_as_by_java() {
        let int = |s: &str| whole(&V::str(s), 10, i32::MIN as i64, i32::MAX as i64);
        assert_eq!(int("-2147483648").unwrap(), i32::MIN as i64);
        for bad in ["2147483648", " 1", "", "-", "1.0", "0x1"] {
            assert_eq!(int(bad).unwrap_err().reason, format!("For input string: \"{bad}\""));
        }
        assert_eq!(
            decoded(&V::str("-0x1F"), i32::MIN as i64, i32::MAX as i64).unwrap(),
            -31
        );
        for (s, x) in [
            (" 1.5 ", 1.5),
            ("1e3f", 1000.0),
            ("-Infinity", f64::NEG_INFINITY),
            ("0x1.8p1", 3.0),
            (".5", 0.5),
        ] {
            assert_eq!(double(&V::str(s)).unwrap(), x);
        }
        for bad in ["inf", "nan", "1,5", "e5", "infinity"] {
            assert!(double(&V::str(bad)).is_err(), "{bad}");
        }
        assert_eq!(hex_text(1.0, false), "0x1.0p0");
        assert_eq!(hex_text(-0.1, false), "-0x1.999999999999ap-4");
        assert_eq!(order("\u{FF61}", "\u{10000}"), Ordering::Greater);
    }

    #[test]
    fn a_text_is_found_where_each_place_would_tell() {
        let mut seed = 7u32;
        let mut any = |n: u32| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (seed >> 16) % n
        };
        for _ in 0..20_000 {
            let (n, m, of) = (any(12), any(5), 1 + any(3));
            let s: Vec<u16> = (0..n).map(|_| 97 + any(of) as u16).collect();
            let t: Vec<u16> = (0..m).map(|_| 97 + any(of) as u16).collect();
            let from = any(14) as usize;
            let at = |i: &usize| s[*i..].starts_with(&t);
            let first = (from.min(s.len())..=s.len()).find(at).map_or(-1, |i| i as i64);
            let last = (0..=from.min(s.len())).rev().find(at).map_or(-1, |i| i as i64);
            assert_eq!(find_units(&s, &t, from), first, "{t:?} in {s:?} from {from}");
            assert_eq!(find_last(&s, &t, from as i64), last, "{t:?} in {s:?} before {from}");
        }
        assert_eq!(find_last(&[97], &[97], -1), -1);
    }

    #[test]
    fn no_step_of_a_script_goes_on_for_long() {
        let long = "String s = 'é'; for (int i = 0; i < 20; i++) { s += s } String t = s + 'b'; s += s; ";
        let big = "BigInteger b = BigInteger.ONE.shiftLeft(1000000).subtract(BigInteger.ONE); ";
        for (set, one, want) in [
            (long, "s.indexOf(t)", Some("-1")),
            (long, "s.lastIndexOf(t)", Some("-1")),
            (long, "s.lastIndexOf('b' + s.substring(1))", Some("-1")),
            (long, "new StringBuilder(s).indexOf(t)", Some("-1")),
            (long, "new StringBuilder(s).lastIndexOf(t)", Some("-1")),
            (long, "s.contains(t)", Some("false")),
            (long, "s.replace(t, '').length()", Some("2097152")),
            (long, "s.splitOnToken(t).length", Some("1")),
            (long, "new StringTokenizer(s, t).countTokens()", Some("0")),
            (big, "b.modPow(b, BigInteger.ONE)", Some("0")),
            (big, "BigInteger.TEN.modPow(b, BigInteger.valueOf(7))", None),
            (big, "BigInteger.ONE.modPow(b, b)", None),
            (big, "BigInteger.ZERO.modPow(b, BigInteger.TEN)", None),
            (big, "b.modPow(b, b.add(BigInteger.TEN))", None),
            (big, "b.gcd(b.shiftRight(7))", None),
            (big, "b.toString().length()", None),
            (big, "new BigDecimal(b.toString()).precision()", None),
            ("def l = []; for (int i = 0; i < 100000; i++) { l.add(0) } def m = new ArrayList(l); m.set(99999, 1); l.addAll(l); ",
                "Collections.indexOfSubList(l, m)", None),
        ] {
            let t = std::time::Instant::now();
            let out = tried(&format!("{set}return {one}")).and_then(|p| p.run_any(vec![]));
            match (&out, want) {
                (Ok(v), Some(w)) => assert_eq!(v.text().unwrap_or_default(), w, "{one}"),
                (Err(e), None) => assert!(super::super::said(e).contains("maximum number"), "{one}: {}", super::super::said(e)),
                (Ok(_), None) => {}
                (Err(e), _) => panic!("{one}: {}", super::super::said(e)),
            }
            // (a debug build, with others beside it)
            assert!(t.elapsed().as_secs() < 60, "{one}: {:?}", t.elapsed());
        }
    }
}
