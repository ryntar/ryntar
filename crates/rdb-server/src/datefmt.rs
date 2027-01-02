//! Patterns of dates as `java.time.format.DateTimeFormatter` reads and prints them, in English.
use crate::datemath::{days_from_civil, Unit};
use crate::tz::Zone;
use std::cell::RefCell;
use std::rc::Rc;

const DAY: i64 = 86_400_000;

/// A part of a pattern.
#[derive(Debug, PartialEq)]
pub enum Item {
    Text(String),
    /// a letter, how often it stands there, and the width it is padded to with spaces (`0`: it is not)
    Field(char, usize, usize),
    /// a part that may be left out begins, and which one comes after it
    Open(usize),
    /// ... and ends
    Close,
}

/// What named formats print and no letter of a pattern does: the year, the week and the day of the ISO calendar.
pub const ISO_YEAR: char = '\u{e000}';
pub const ISO_WEEK: char = '\u{e001}';
pub const ISO_DAY: char = '\u{e002}';

/// The parts of a pattern, or why it is none.
pub fn items(pattern: &str) -> Result<Vec<Item>, String> {
    // (it is gone through for every value)
    crate::datemath::format_length(pattern)?;
    let p: Vec<char> = pattern.chars().collect();
    let mut out: Vec<Item> = Vec::new();
    let text = |out: &mut Vec<Item>, c: char| match out.last_mut() {
        Some(Item::Text(t)) => t.push(c),
        _ => out.push(Item::Text(c.into())),
    };
    let run = |i: usize| p[i..].iter().take_while(|c| **c == p[i]).count();
    let mut i = 0;
    let mut open: Vec<usize> = Vec::new();
    while i < p.len() {
        match p[i] {
            c if c.is_ascii_alphabetic() || (ISO_YEAR..=ISO_DAY).contains(&c) => {
                let (mut c, mut n, mut pad) = (c, run(i), 0);
                i += n;
                if c == 'p' {
                    if !p.get(i).is_some_and(|c| c.is_ascii_alphabetic()) {
                        return Err(format!(
                            "Pad letter 'p' must be followed by valid pad pattern: {pattern}"
                        ));
                    }
                    (c, pad, n) = (p[i], n, run(i));
                    i += n;
                }
                check(c, n)?;
                out.push(Item::Field(c, n, pad));
            }
            '\'' => {
                i += 1;
                if p.get(i) == Some(&'\'') && p.get(i + 1) != Some(&'\'') {
                    text(&mut out, '\'');
                    i += 1;
                    continue;
                }
                loop {
                    match (p.get(i), p.get(i + 1)) {
                        (None, _) => return Err(format!("Pattern ends with an incomplete string literal: {pattern}")),
                        (Some('\''), Some('\'')) => {
                            text(&mut out, '\'');
                            i += 2;
                        }
                        (Some('\''), _) => break,
                        (Some(c), _) => {
                            text(&mut out, *c);
                            i += 1;
                        }
                    }
                }
                i += 1;
            }
            '[' => {
                open.push(out.len());
                out.push(Item::Open(0));
                i += 1;
            }
            ']' => {
                let from = open
                    .pop()
                    .ok_or("Pattern invalid as it contains ] without previous [")?;
                out.push(Item::Close);
                out[from] = Item::Open(out.len());
                i += 1;
            }
            c @ ('{' | '}' | '#') => return Err(format!("Pattern includes reserved character: '{c}'")),
            c => {
                text(&mut out, c);
                i += 1;
            }
        }
    }
    // (one that is not closed goes to the end)
    for from in open {
        out[from] = Item::Open(out.len());
    }
    Ok(out)
}

/// Whether a letter may stand there `n` times.
fn check(c: char, n: usize) -> Result<(), String> {
    let most = match c {
        'S' if n > 9 => return Err(format!("Minimum width must be from 0 to 9 inclusive but was {n}")),
        'y' | 'u' | 'n' | 'N' | 'A' | 'g' | 'Y' if n > 19 => {
            return Err(format!("The minimum width must be from 1 to 19 inclusive but was {n}"))
        }
        'V' if n != 2 => return Err("Pattern letter count must be 2: V".into()),
        'O' if n != 1 && n != 4 => return Err("Pattern letter count must be 1 or 4: O".into()),
        'v' if n != 1 && n != 4 => return Err("Wrong number of pattern letters: v".into()),
        'B' if !matches!(n, 1 | 4 | 5) => return Err("Wrong number of pattern letters: B".into()),
        'c' if n == 2 => return Err("Invalid pattern \"cc\"".into()),
        'S' | 'y' | 'u' | 'n' | 'N' | 'A' | 'g' | 'V' | 'O' | 'v' | 'B' | 'Y' => usize::MAX,
        'a' | 'W' | 'F' => 1,
        'd' | 'H' | 'h' | 'm' | 's' | 'k' | 'K' | 'w' => 2,
        'D' => 3,
        'z' => 4,
        'M' | 'L' | 'Q' | 'q' | 'E' | 'e' | 'c' | 'G' | 'X' | 'x' | 'Z' => 5,
        ISO_YEAR..=ISO_DAY => usize::MAX,
        _ => return Err(format!("Unknown pattern letter: {c}")),
    };
    match n > most {
        true => Err(format!("Too many pattern letters: {c}")),
        false => Ok(()),
    }
}

pub const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
pub const DAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];

/// A year of at least `width` digits; one that has more gets a sign.
pub fn wide(year: i64, width: usize) -> String {
    let digits = format!("{:0width$}", year.unsigned_abs());
    match year {
        y if y < 0 => format!("-{digits}"),
        _ if digits.len() > width => format!("+{digits}"),
        _ => digits,
    }
}

/// Prints an instant by the parts of a pattern, in a zone.
pub fn print(items: &[Item], utc: i64, zone: &Zone) -> String {
    print_nanos(items, utc, 0, zone)
}

/// [`print`] with `rest`: the nanoseconds after the millisecond.
pub fn print_nanos(items: &[Item], utc: i64, rest: u32, zone: &Zone) -> String {
    let rest = i64::from(rest);
    let local = zone.to_local(utc);
    let (y, mo, d, in_day) = crate::datemath::civil_of(local);
    let day = local.div_euclid(DAY);
    let (h, mi, s, ms) = (
        in_day / 3_600_000,
        in_day / 60_000 % 60,
        in_day / 1000 % 60,
        in_day % 1000,
    );
    // (1970-01-01 was a Thursday; Monday is 0)
    let of_week = |day: i64| (day + 3).rem_euclid(7);
    let off = zone.offset_at(utc);
    let (sign, abs) = (if off < 0 { '-' } else { '+' }, off.abs());
    let (oh, om, os) = (abs / 3_600_000, abs / 60_000 % 60, abs / 1000 % 60);
    let mut out = String::new();
    for item in items {
        let (c, n, pad) = match item {
            Item::Text(t) => {
                out.push_str(t);
                continue;
            }
            Item::Field(c, n, pad) => (*c, *n, *pad),
            Item::Open(_) | Item::Close => continue,
        };
        let num = |v: i64| format!("{v:0n$}");
        let year = |v: i64| match n {
            2 => format!("{:02}", v.rem_euclid(100)),
            1 => v.to_string(),
            3 if v < 0 => format!("-{:03}", -v),
            3 => num(v),
            n => wide(v, n),
        };
        // a name in short, whole, or as one letter
        let name = |full: &str| match n {
            4 => full.to_string(),
            5 => full[..1].to_string(),
            _ => full[..3].to_string(),
        };
        // (`long`: with the seconds, if there are any; what is left of less is nought, and that has no minus)
        let offset = |colon: bool, short: bool, long: bool| {
            let sign = if long || oh + om > 0 { sign } else { '+' };
            let c = if colon { ":" } else { "" };
            match (short && om == 0, long && os > 0) {
                (true, _) => format!("{sign}{oh:02}"),
                (_, true) => format!("{sign}{oh:02}{c}{om:02}{c}{os:02}"),
                _ => format!("{sign}{oh:02}{c}{om:02}"),
            }
        };
        let quarter = (mo - 1) / 3;
        let part = match c {
            'u' => year(y),
            'y' => year(if y > 0 { y } else { 1 - y }),
            'Y' => year(part_of_day(c, day)),
            'G' => match (y > 0, n) {
                (true, 4) => "Anno Domini".into(),
                (false, 4) => "Before Christ".into(),
                (true, 5) => "A".into(),
                (false, 5) => "B".into(),
                (ad, _) => if ad { "AD" } else { "BC" }.into(),
            },
            'M' | 'L' if n > 2 => name(MONTHS[mo as usize - 1]),
            'M' | 'L' => num(mo),
            'Q' | 'q' => match n {
                1 | 2 => num(quarter + 1),
                3 => format!("Q{}", quarter + 1),
                4 => format!("{} quarter", ["1st", "2nd", "3rd", "4th"][quarter as usize]),
                _ => (quarter + 1).to_string(),
            },
            'w' | 'W' | 'F' | 'D' => num(part_of_day(c, day)),
            'g' => num(day + 40_587),
            'd' => num(d),
            'e' | 'c' if n < 3 => num(part_of_day('e', day)),
            'E' | 'e' | 'c' => name(DAYS[of_week(day) as usize]),
            'a' => if h < 12 { "AM" } else { "PM" }.into(),
            'B' => PERIODS[period(h, mi)].into(),
            'H' => num(h),
            'k' => num(if h == 0 { 24 } else { h }),
            'K' => num(h % 12),
            'h' => num(if h % 12 == 0 { 12 } else { h % 12 }),
            'm' => num(mi),
            's' => num(s),
            'S' => format!("{ms:03}{rest:06}")[..n].to_string(),
            'n' => num(ms * 1_000_000 + rest),
            'A' => num(in_day),
            'N' => num(in_day * 1_000_000 + rest),
            'X' if off == 0 || (n < 4 && abs < 60_000) => "Z".into(),
            'X' | 'x' => offset(n == 3 || n == 5, n == 1, n > 3),
            'Z' if n < 4 => offset(false, false, false),
            'Z' if n == 5 && off == 0 => "Z".into(),
            'Z' if n == 5 => offset(true, false, true),
            'O' | 'Z' if off == 0 => "GMT".into(),
            'O' if n == 1 => {
                let minutes = if om + os > 0 {
                    format!(":{om:02}")
                } else {
                    String::new()
                };
                let seconds = if os > 0 { format!(":{os:02}") } else { String::new() };
                format!("GMT{sign}{oh}{minutes}{seconds}")
            }
            'O' | 'Z' => format!("GMT{}", offset(true, false, true)),
            'z' | 'v' | 'V' => zone_name(c, n, utc, zone),
            ISO_YEAR..=ISO_DAY => {
                // (the year of a week is that of its Thursday)
                let thursday = day - of_week(day) + 3;
                let (year, ..) = crate::datemath::civil_from_days(thursday);
                match c {
                    ISO_YEAR => wide(year, 4),
                    ISO_WEEK => format!("{:02}", (thursday - days_from_civil(year, 1, 1)) / 7 + 1),
                    _ => (of_week(day) + 1).to_string(),
                }
            }
            _ => String::new(),
        };
        out.extend(std::iter::repeat_n(' ', pad.saturating_sub(part.len())));
        out.push_str(&part);
    }
    out
}

/// The name of a zone. (Whole names, and those of zones without letters of their own, are not known here.)
fn zone_name(c: char, n: usize, utc: i64, zone: &Zone) -> String {
    match (zone, c, zone.letters(utc)) {
        (Zone::Named(id, _), 'V', _) => id.to_string(),
        (Zone::Named(..), 'z', Some(letters)) if n < 4 => letters,
        (Zone::Named(id, _), ..) => crate::memgov::raise(crate::error::EsError::unsupported(format!(
            "the name of the time zone [{id}] in a date format (letter [{c}]): use XXX, O or VV"
        ))),
        (Zone::Fixed(_), ..) => zone.offset_text(utc),
    }
}

/// The parts of a pattern. (The few last used are kept: a pattern is asked for with every value.)
pub fn parts(pattern: &str) -> Result<Rc<[Item]>, String> {
    const KEPT: usize = 8;
    thread_local! {
        static LAST: RefCell<Vec<(String, Rc<[Item]>)>> = const { RefCell::new(Vec::new()) };
    }
    let known = LAST.with_borrow(|l| l.iter().find(|p| p.0 == pattern).map(|p| p.1.clone()));
    if let Some(known) = known {
        return Ok(known);
    }
    let made: Rc<[Item]> = items(pattern)?.into();
    LAST.with_borrow_mut(|l| {
        if l.len() == KEPT {
            l.remove(0);
        }
        l.push((pattern.to_string(), made.clone()));
    });
    Ok(made)
}

/// How a text is read.
#[derive(Clone, Copy, PartialEq)]
pub enum Widths {
    /// as the pattern says
    Exact,
    /// for the named formats: a fraction of any length, and any way to write an offset
    Named,
    /// as `Named`, and numbers may leave out the zeros before them
    Lenient,
}

/// What a text says about an instant.
#[derive(Clone, Default)]
struct Read {
    at: usize,
    /// the values of the letters, each once
    said: Vec<(char, i64)>,
    zone: Option<Zone>,
}

impl Read {
    fn of(&self, c: char) -> Option<i64> {
        self.said.iter().find(|s| s.0 == c).map(|s| s.1)
    }

    /// `None`: the text says something else in another place.
    fn say(&mut self, c: char, v: i64) -> Option<()> {
        match self.of(c) {
            Some(was) => (was == v).then_some(()),
            None => {
                self.said.push((c, v));
                Some(())
            }
        }
    }
}

/// How many digits a number may have, and which sign.
#[derive(Clone, Copy)]
struct Width {
    least: usize,
    most: usize,
    sign: Sign,
}

#[derive(Clone, Copy, PartialEq)]
enum Sign {
    Never,
    /// `-` only
    Minus,
    /// `+` where there are more digits than the least number of them
    Wide,
}

fn width(c: char, n: usize, how: Widths) -> Option<Width> {
    let w = |least, most, sign| Some(Width { least, most, sign });
    let fixed = |n| match how {
        Widths::Lenient => w(1, n, Sign::Never),
        _ => w(n, n, Sign::Never),
    };
    match c {
        'y' | 'u' | 'Y' | ISO_YEAR if how == Widths::Lenient => w(1, 9, Sign::Minus),
        ISO_YEAR => w(4, 10, Sign::Wide),
        'y' | 'u' | 'Y' => match n {
            2 => w(2, 2, Sign::Never),
            1 | 3 => w(n, 19, Sign::Minus),
            _ => w(n, 19, Sign::Wide),
        },
        'n' | 'N' | 'A' => w(n, 19, Sign::Never),
        'g' => w(n, 19, Sign::Minus),
        'D' if n == 2 => w(2, 3, Sign::Never),
        'D' if n == 3 => fixed(3),
        'w' | 'W' | 'e' | 'c' if n < 3 => w(n, 2, Sign::Never),
        ISO_WEEK => fixed(2),
        ISO_DAY | 'F' => fixed(1),
        'S' if how != Widths::Exact => w(1, 9, Sign::Never),
        'S' => fixed(n),
        'D' | 'M' | 'L' | 'Q' | 'q' | 'd' | 'H' | 'h' | 'k' | 'K' | 'm' | 's' => match n {
            1 => w(1, 19, Sign::Minus),
            2 => fixed(2),
            _ => None,
        },
        _ => None,
    }
}

/// The text of a number of this width; `after`: the digits that belong to the numbers right behind it.
fn number(s: &str, w: Width, after: usize) -> Option<(i64, usize)> {
    let signed = s.starts_with(['+', '-']);
    let minus = s.starts_with('-');
    if signed && (w.sign == Sign::Never || (!minus && w.sign != Sign::Wide)) {
        return None;
    }
    let digits = &s.as_bytes()[usize::from(signed)..];
    let there = digits.iter().take_while(|c| c.is_ascii_digit()).count();
    let n = match w.least == w.most {
        true => w.least,
        false => there.min(w.most + after).saturating_sub(after).clamp(w.least, w.most),
    };
    if there < n || (w.sign == Sign::Wide && !minus && signed != (n > w.least)) {
        return None;
    }
    let len = usize::from(signed) + n;
    let v: i64 = s[usize::from(signed)..len].parse().ok()?;
    (!minus || v != 0).then_some((if minus { -v } else { v }, len))
}

/// The one of `names` a text begins with, the last of those that are the same: whole, in short, or as one letter.
fn name_in(s: &str, names: &[&str], n: usize) -> Option<(i64, usize)> {
    let len = |name: &str| match n {
        4 => name.len(),
        5 => 1,
        _ => 3,
    };
    let is = |name: &&str| s.starts_with(&name[..len(name)]);
    let i = names.iter().rposition(is)?;
    Some((i as i64, len(names[i])))
}

const PERIODS: [&str; 6] = [
    "midnight",
    "in the morning",
    "noon",
    "in the afternoon",
    "in the evening",
    "at night",
];

fn period(h: i64, mi: i64) -> usize {
    match (h, mi) {
        (0, 0) => 0,
        (12, 0) => 2,
        (0..12, _) => 1,
        (12..18, _) => 3,
        (18..21, _) => 4,
        _ => 5,
    }
}

/// An offset as the letter writes it: milliseconds, and the length of its text.
fn offset(s: &str, c: char, n: usize) -> Option<(i64, usize)> {
    let z = matches!(c, 'X') || (c == 'Z' && n == 5);
    if z && s.starts_with('Z') {
        return Some((0, 1));
    }
    let gmt = c == 'O' || (c == 'Z' && n == 4);
    let from = if gmt { s.strip_prefix("GMT").map(|_| 3)? } else { 0 };
    let sign = match s.as_bytes().get(from) {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return gmt.then_some((0, from)),
    };
    let b = s.as_bytes();
    let mut at = from + 1;
    let mut two = |colon: bool, one: bool| -> Option<i64> {
        let i = at + usize::from(colon);
        let digit = |i: usize| b.get(i).filter(|c| c.is_ascii_digit()).map(|c| i64::from(c - b'0'));
        if colon && b.get(at) != Some(&b':') {
            return None;
        }
        let (v, end) = match (digit(i)?, digit(i + 1)) {
            (a, Some(b)) => (a * 10 + b, i + 2),
            (a, None) if one => (a, i + 1),
            _ => return None,
        };
        at = end;
        Some(v)
    };
    let short = c == 'O' && n == 1;
    let colon = gmt || (c == 'Z' && n == 5) || (c != 'Z' && (n == 3 || n == 5));
    let h = two(false, short)?;
    // whether the minutes must be there, and whether there may be seconds
    let needs = !short && !(matches!(c, 'X' | 'x') && n == 1);
    let seconds = gmt || (n >= 4 && c != 'Z') || (c == 'Z' && n == 5);
    let m = match two(colon, false) {
        None if needs => return None,
        m => m,
    };
    let sec = m.filter(|_| seconds).and_then(|_| two(colon, false)).unwrap_or(0);
    let m = m.unwrap_or(0);
    let ms = (h * 3600 + m * 60 + sec) * 1000;
    (m < 60 && sec < 60 && ms <= 18 * 3_600_000).then_some((sign * ms, at))
}

/// The zone whose whole English name a text begins with, and how long that name is.
fn whole_name(s: &str) -> Option<(&'static str, usize)> {
    const ENDS: [(char, &str); 4] = [
        ('S', " Standard Time"),
        ('D', " Daylight Time"),
        ('U', " Summer Time"),
        ('T', " Time"),
    ];
    let lines = include_str!("zonenames.txt").lines().filter(|l| !l.starts_with('#'));
    let found = lines.filter_map(|l| {
        let mut parts = l.split('\t');
        let (place, kinds, id) = (parts.next()?, parts.next()?, parts.next()?);
        let rest = s.strip_prefix(place)?;
        let end = ENDS.iter().find(|(k, e)| kinds.contains(*k) && rest.starts_with(e))?;
        Some((id, place.len() + end.1.len()))
    });
    found.max_by_key(|f| f.1)
}

/// A zone at the start of a text: the length of its name, too.
fn zone_in(s: &str, c: char, n: usize, how: Widths) -> Option<(Zone, usize)> {
    if how != Widths::Exact {
        // (`Z`, or an offset with or without colons, minutes, seconds)
        let part =
            |(i, c): &(usize, char)| c.is_ascii_digit() || *c == ':' || (*i == 0 && matches!(c, '+' | '-' | 'Z'));
        let len = s.char_indices().take_while(part).count();
        return Some((Zone::written(&s[..len])?, len));
    }
    if !matches!(c, 'z' | 'v' | 'V') {
        return offset(s, c, n).map(|(ms, len)| (Zone::Fixed(ms), len));
    }
    // (four letters: the whole name, or that of the place)
    let whole = n == 4 && c != 'V';
    if whole {
        if let Some((id, len)) = whole_name(s) {
            return Some((Zone::parse(id)?, len));
        }
    }
    let part = |c: char| c.is_ascii_alphanumeric() || matches!(c, '/' | '_' | '+' | '-' | ':');
    let len = s.find(|c| !part(c)).unwrap_or(s.len());
    let name = &s[..len];
    let zone = match c == 'V' || name.starts_with(['+', '-']) {
        // (Java has no short names here, and an offset has its colon)
        true if name.starts_with(['+', '-']) && !name.contains(':') => return None,
        true => Zone::written(name),
        // (`EST` and the like are short ones)
        false if whole && matches!(name, "EST" | "MST" | "HST") => None,
        false if whole && !matches!(name, "UTC" | "GMT" | "UT" | "Z") => Zone::parse(name),
        false => crate::datemath::zone_of(name),
    }?;
    // (names are told by their case)
    let own = match &zone {
        Zone::Named(id, tz) => tz.iana_name().is_none_or(|n| !n.eq_ignore_ascii_case(id) || n == &**id),
        Zone::Fixed(_) => true,
    };
    own.then_some((zone, len))
}

/// Reads one part at the place `r` is at.
fn read_item(item: &Item, after: usize, s: &str, r: &mut Read, how: Widths) -> Option<()> {
    let (c, n, pad) = match item {
        Item::Open(_) | Item::Close => return Some(()),
        Item::Text(t) => {
            r.at += s[r.at..].starts_with(t.as_str()).then_some(t.len())?;
            return Some(());
        }
        Item::Field(c, n, pad) => (*c, *n, *pad),
    };
    let mut rest = &s[r.at..];
    if pad > 0 {
        // (a padded part has its width, whatever is in it)
        rest = rest.get(..pad)?;
        let blank = rest.len() - rest.trim_start_matches(' ').len();
        rest = &rest[blank..];
        r.at += blank;
    }
    // (letters that say the same are one)
    let c = match c {
        'L' => 'M',
        'q' => 'Q',
        'E' | 'c' => 'e',
        c => c,
    };
    let len = if let Some(w) = width(c, n, how) {
        let (v, len) = number(rest, w, after)?;
        match c {
            'y' | 'u' | 'Y' if n == 2 && how != Widths::Lenient => r.say(c, 2000 + v)?,
            'S' => r.say('n', format!("{:0<9}", &rest[..len]).parse().ok()?)?,
            _ => r.say(c, v)?,
        }
        len
    } else {
        match c {
            'M' => {
                let (v, len) = name_in(rest, &MONTHS, n)?;
                r.say(c, v + 1)?;
                len
            }
            'e' => {
                let (v, len) = name_in(rest, &DAYS, n)?;
                // (a week begins with its Sunday)
                r.say(c, (v + 1) % 7 + 1)?;
                len
            }
            'Q' => {
                let (v, len) = match n {
                    3 => name_in(rest, &["Q1", "Q2", "Q3", "Q4"], 4)?,
                    4 => name_in(rest, &["1st quarter", "2nd quarter", "3rd quarter", "4th quarter"], 4)?,
                    _ => name_in(rest, &["1", "2", "3", "4"], 4)?,
                };
                r.say(c, v + 1)?;
                len
            }
            'G' => {
                let names = match n {
                    4 => ["Before Christ", "Anno Domini"],
                    5 => ["B", "A"],
                    _ => ["BC", "AD"],
                };
                let (v, len) = name_in(rest, &names, 4)?;
                r.say(c, v)?;
                len
            }
            'a' => {
                let (v, len) = name_in(rest, &["AM", "PM"], 4)?;
                r.say(c, v)?;
                len
            }
            'B' => {
                let (v, len) = name_in(rest, &PERIODS, 4)?;
                r.say(c, v)?;
                len
            }
            _ => {
                let (zone, len) = zone_in(rest, c, n, how)?;
                r.zone = Some(zone);
                len
            }
        }
    };
    r.at += len;
    (pad == 0 || len == rest.len()).then_some(())
}

/// What a text says that was read by a pattern: milliseconds of the wall clock, its zone, and the smallest part that was
/// given.
pub struct Moment {
    pub local: i64,
    /// the nanoseconds after the millisecond
    pub rest: u32,
    pub zone: Option<Zone>,
    pub unit: Unit,
    /// how exactly the text says the day, with the year it is in
    pub day: Option<Unit>,
    /// whether it has a time of the day
    pub clock: bool,
    /// Whether the day of the week, the quarter and the like that the text says besides are those of its day. Java
    /// refuses a text where they are not; the date formats of Elasticsearch do not look at them.
    pub agrees: bool,
}

/// The parts of a date that follow from its day, as a text that tells the day says them.
fn said_besides(r: &Read) -> Option<Vec<(char, i64)>> {
    let whole = r.of('D').is_some() || (r.of('M').is_some() && r.of('d').is_some()) || r.of('g').is_some();
    if !whole {
        return None;
    }
    let parts = ['e', 'Q', 'D', 'F', 'W', 'w', 'Y'];
    Some(parts.iter().filter_map(|c| Some((*c, r.of(*c)?))).collect())
}

/// The number of a day for a letter of a pattern, by the calendar of the United States where that matters.
fn part_of_day(c: char, day: i64) -> i64 {
    // days since the Sunday a week begins with (1970-01-01 was a Thursday)
    let since_sunday = |day: i64| (day + 4).rem_euclid(7);
    let (y, mo, d, _) = crate::datemath::civil_of(day * DAY);
    let first = days_from_civil(y, 1, 1);
    let next = days_from_civil(y + 1, 1, 1);
    let next_year = next - since_sunday(next) <= day;
    match c {
        'Y' => y + i64::from(next_year),
        'Q' => (mo - 1) / 3 + 1,
        'w' if next_year => 1,
        'w' => (day - first + since_sunday(first)) / 7 + 1,
        'W' => (d - 1 + since_sunday(day - d + 1)) / 7 + 1,
        'F' => (d - 1) / 7 + 1,
        'D' => day - first + 1,
        _ => since_sunday(day) + 1,
    }
}

/// Reads a whole text; `year`: the one of a text that has none.
pub fn parse(items: &[Item], s: &str, how: Widths, year: i64) -> Option<Moment> {
    let mut r = Read::default();
    // the optional parts it is in: where each ends, and what was read before
    let mut open: Vec<(usize, Read)> = Vec::new();
    let mut i = 0;
    crate::util::paced(1 + items.len() / 16);
    while i < items.len() {
        match &items[i] {
            Item::Open(end) => open.push((*end, r.clone())),
            Item::Close => drop(open.pop()),
            item => {
                let fixed = |i: &Item| match i {
                    Item::Field(c, n, 0) => width(*c, *n, how).filter(|w| w.least == w.most).map(|w| w.most),
                    _ => None,
                };
                // (what has a width of its own does not ask: each run of such parts is looked at once)
                let after = match fixed(item) {
                    None if matches!(item, Item::Field(..)) => items[i + 1..].iter().map_while(fixed).sum(),
                    _ => 0,
                };
                if read_item(item, after, s, &mut r, how).is_none() {
                    // (a part that is not there is left out)
                    (i, r) = open.pop()?;
                    continue;
                }
            }
        }
        i += 1;
    }
    (r.at == s.len()).then(|| moment(&r, year)).flatten()
}

fn within(v: Option<i64>, least: i64, most: i64) -> Option<()> {
    v.is_none_or(|v| (least..=most).contains(&v)).then_some(())
}

fn moment(r: &Read, default_year: i64) -> Option<Moment> {
    for (c, least, most) in [
        ('y', 1, i64::MAX),
        ('M', 1, 12),
        ('d', 1, 31),
        ('D', 1, 366),
        ('H', 0, 23),
        ('k', 1, 24),
        ('h', 1, 12),
        ('K', 0, 11),
        ('m', 0, 59),
        ('s', 0, 59),
        ('n', 0, 999_999_999),
        ('A', 0, DAY - 1),
        ('N', 0, DAY * 1_000_000 - 1),
        ('w', 1, 53),
        ('e', 1, 7),
        (ISO_WEEK, 1, 53),
        (ISO_DAY, 1, 7),
    ] {
        within(r.of(c), least, most)?;
    }
    let mut unit = Unit::Year;
    // the day
    let years = |y: i64| (y.abs() < 290_000_000).then_some(y);
    let first = |y: i64| days_from_civil(y, 1, 1);
    let of_era = r.of('y').map(|y| if r.of('G') == Some(0) { 1 - y } else { y });
    let year = match (r.of('u'), of_era) {
        (Some(a), Some(b)) if a != b => return None,
        (a, b) => a.or(b),
    };
    let date = |y: i64, m: i64, d: i64| {
        let day = days_from_civil(y, m, d);
        let (_, month, _, _) = crate::datemath::civil_of(day * DAY);
        (month == m).then_some(day)
    };
    // the first day of a week and of its year, whose first week has `most` days of the year before at the most
    let week = |y: i64, week: Option<i64>, day: Option<i64>, begins: i64, most: i64| {
        let one = |y: i64| {
            let start = first(y);
            let into = (start + 3 - begins).rem_euclid(7);
            start - into + if into > most { 7 } else { 0 }
        };
        let day_of = day.filter(|_| week.is_some());
        let at = one(y) + (week.unwrap_or(1) - 1) * 7 + day_of.map_or(0, |d| d - 1);
        // (a week too many is that of the next year, unless its day is given)
        (day_of.is_none() || at < one(y + 1)).then_some(at)
    };
    let day = if let Some(g) = r.of('g') {
        unit = Unit::Day;
        years(g / 366)?;
        Some(g - 40_587)
    } else if let Some(y) = r.of(ISO_YEAR) {
        unit = Unit::Day;
        Some(week(years(y)?, r.of(ISO_WEEK), r.of(ISO_DAY), 0, 3)?)
    } else if let (Some(y), None) = (r.of('Y'), year) {
        unit = Unit::Day;
        Some(week(years(y)?, r.of('w'), r.of('e'), 6, 6)?)
    } else if year.is_some() || r.of('M').is_some() {
        let y = years(year.unwrap_or(default_year))?;
        Some(match (r.of('M'), r.of('d'), r.of('D')) {
            (Some(m), Some(d), _) => {
                unit = Unit::Day;
                date(y, m, d)?
            }
            (_, _, Some(n)) if year.is_some() => {
                unit = Unit::Day;
                (first(y) + n - 1 < first(y + 1)).then_some(first(y) + n - 1)?
            }
            (Some(m), ..) => {
                unit = Unit::Month;
                date(y, m, 1)?
            }
            _ => first(y),
        })
    } else {
        None
    };
    let whole = match (r.of('g'), r.of(ISO_YEAR), r.of('Y').filter(|_| year.is_none())) {
        (Some(_), ..) => true,
        (_, Some(_), _) => r.of(ISO_WEEK).is_some() && r.of(ISO_DAY).is_some(),
        (.., Some(_)) => r.of('w').is_some() && r.of('e').is_some(),
        _ => year.is_some(),
    };
    let exact = (day.is_some() && whole).then_some(unit);
    // the time of the day
    let half = r.of('a');
    let from_twelve = |h: i64| match (half, r.of('B')) {
        (Some(a), _) => Some(h + 12 * a),
        (_, Some(b)) => {
            let fits = |h: &i64| period(*h, r.of('m').unwrap_or(0)) == b as usize;
            Some([h, h + 12].into_iter().find(fits).unwrap_or(h))
        }
        _ => None,
    };
    let hour = match (r.of('H'), r.of('k'), r.of('K'), r.of('h')) {
        (Some(h), ..) => Some(h),
        (_, Some(k), ..) => Some(k % 24),
        (_, _, Some(h), _) => from_twelve(h),
        (.., Some(h)) => from_twelve(h % 12),
        _ => None,
    };
    if let Some(h) = hour {
        if half.is_some_and(|a| a != h / 12)
            || (r.of('H').is_some()
                && r.of('B')
                    .is_some_and(|b| b as usize != period(h, r.of('m').unwrap_or(0))))
        {
            return None;
        }
        // (an hour that is said twice is the same one)
        let twelve = r.of('h').map(|h| h % 12);
        let other = |v: Option<i64>, is: i64| v.is_some_and(|v| v != is);
        if other(r.of('k').map(|k| k % 24), h) || other(r.of('K'), h % 12) || other(twelve, h % 12) {
            return None;
        }
    }
    let (mi, sec, nano) = (r.of('m'), r.of('s'), r.of('n'));
    // (and so are the parts of a time that is also told as one number)
    for (whole, second) in [(r.of('A'), 1000), (r.of('N'), 1_000_000_000)] {
        let Some(t) = whole else { continue };
        let of_second = nano.map(|n| n / (1_000_000_000 / second));
        let said = [
            (hour, t / second / 3600),
            (mi, t / second / 60 % 60),
            (sec, t / second % 60),
            (of_second, t % second),
            (r.of('A').map(|a| a * (second / 1000)), t - t % (second / 1000)),
        ];
        if said.iter().any(|(v, is)| v.is_some_and(|v| v != *is)) {
            return None;
        }
    }
    let time = if let Some(ms) = r.of('A').or_else(|| r.of('N').map(|n| n / 1_000_000)) {
        unit = Unit::Milli;
        Some(ms)
    } else {
        // (without what is larger, the smaller parts are not looked at)
        let gap = (mi.is_none() && (sec.is_some() || nano.is_some())) || (sec.is_none() && nano.is_some());
        hour.filter(|_| !gap).map(|h| {
            unit = match (mi, sec, nano) {
                (.., Some(_)) => Unit::Milli,
                (_, Some(_), _) => Unit::Second,
                (Some(_), ..) => Unit::Minute,
                _ => Unit::Hour,
            };
            ((h * 60 + mi.unwrap_or(0)) * 60 + sec.unwrap_or(0)) * 1000 + nano.unwrap_or(0) / 1_000_000
        })
    };
    if day.is_none() && time.is_none() {
        return None;
    }
    let day = day.unwrap_or_else(|| first(default_year));
    Some(Moment {
        agrees: said_besides(r).is_none_or(|said| said.iter().all(|(c, v)| part_of_day(*c, day) == *v)),
        local: day.checked_mul(DAY)?.checked_add(time.unwrap_or(0))?,
        rest: match (r.of('A'), r.of('N')) {
            (Some(_), _) => 0,
            (_, Some(n)) => n.rem_euclid(1_000_000) as u32,
            _ => nano
                .filter(|_| time.is_some())
                .map_or(0, |n| n.rem_euclid(1_000_000) as u32),
        },
        zone: r.zone.clone(),
        unit,
        day: exact,
        clock: time.is_some(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Printed by Elasticsearch 9.5.7.
    #[test]
    fn a_pattern_is_no_longer_than_a_format() {
        assert!(items(&"Y".repeat(19)).is_ok());
        assert!(items(&"Y".repeat(20)).unwrap_err().contains("from 1 to 19"));
        assert!(items(&"HHmm".repeat(1000)).is_ok());
        assert!(items(&"HHmm".repeat(1100)).unwrap_err().contains("longer"));
        // (a number of any width leaves the digits of those behind it)
        let p = parts("yyyyMMdd").unwrap();
        assert!(parse(&p, "20240506", Widths::Exact, 1970).is_some());
    }

    /// What Painless of Elasticsearch 9.5.7 prints.
    #[test]
    fn the_seconds_of_an_offset_are_printed() {
        let all = [
            "X", "XX", "XXX", "XXXX", "XXXXX", "x", "xxxx", "xxxxx", "Z", "ZZZZ", "ZZZZZ", "O", "OOOO",
        ];
        for (offset, want) in [
            (
                10_815_000,
                "+03 +0300 +03:00 +030015 +03:00:15 +03 +030015 +03:00:15 +0300 GMT+03:00:15 +03:00:15 GMT+3:00:15 GMT+03:00:15",
            ),
            (
                10_800_000,
                "+03 +0300 +03:00 +0300 +03:00 +03 +0300 +03:00 +0300 GMT+03:00 +03:00 GMT+3 GMT+03:00",
            ),
            (
                -15_000,
                "Z Z Z -000015 -00:00:15 +00 -000015 -00:00:15 +0000 GMT-00:00:15 -00:00:15 GMT-0:00:15 GMT-00:00:15",
            ),
        ] {
            let got = all.map(|p| print(&items(p).unwrap(), 0, &Zone::Fixed(offset)));
            assert_eq!(got.join(" "), want);
        }
    }

    /// Asked of Elasticsearch 9.5.7: a date format refuses a time that is said twice and differs, and does not look at
    /// the day of the week, the quarter and the like; `LocalDate.parse` does.
    #[test]
    fn what_a_text_says_twice() {
        let read = |p: &str, s: &str| parse(&items(p).unwrap(), s, Widths::Exact, 1970).map(|m| m.agrees);
        for (p, s, want) in [
            ("EEE, dd MMM yyyy", "Mon, 10 Feb 2026", Some(false)),
            ("EEE, dd MMM yyyy", "Tue, 10 Feb 2026", Some(true)),
            ("yyyy-MM-dd Q", "2026-02-10 3", Some(false)),
            ("yyyy-MM-dd Q", "2026-02-10 1", Some(true)),
            ("yyyy-MM-dd D", "2026-02-10 42", Some(false)),
            ("yyyy-MM-dd D", "2026-02-10 41", Some(true)),
            ("yyyy-MM-dd F", "2026-02-10 3", Some(false)),
            ("yyyy-MM-dd W", "2026-02-10 5", Some(false)),
            ("yyyy-MM-dd W", "2026-02-10 2", Some(true)),
            ("yyyy-MM-dd w", "2026-02-10 9", Some(false)),
            ("yyyy-MM-dd w", "2026-02-10 7", Some(true)),
            ("yyyy-MM-dd e", "2026-02-10 1", Some(false)),
            ("yyyy-MM-dd Y", "2026-02-10 2025", Some(false)),
            ("yyyy-MM EEE", "2026-02 Mon", Some(true)),
            ("yyyy-MM-dd HH h", "2026-02-10 13 1", Some(true)),
            ("yyyy-MM-dd HH h", "2026-02-10 13 2", None),
            ("yyyy-MM-dd HH k", "2026-02-10 13 12", None),
            ("yyyy-MM-dd HH K", "2026-02-10 13 2", None),
            ("yyyy-MM-dd HH:mm A", "2026-02-10 13:00 5", None),
            ("yyyy-MM-dd HH:mm A", "2026-02-10 13:00 46800000", Some(true)),
            ("yyyy-MM-dd HH:mm N", "2026-02-10 13:00 5", None),
            ("yyyy-MM-dd HH:mm N", "2026-02-10 13:00 46800000000000", Some(true)),
        ] {
            assert_eq!(read(p, s), want, "{p} {s}");
        }
    }

    #[test]
    fn letters_print_as_in_java() {
        let at = [
            1597841999999,
            1609715700010,
            1709211601500,
            1735535167089,
            1767225600000,
        ];
        let show = |pattern: &str| {
            let i = items(pattern).unwrap();
            at.map(|t| print(&i, t, &Zone::UTC)).join("|")
        };
        for (pattern, want) in [
            ("YYYY-'W'ww-e", "2020-W34-4|2021-W02-1|2024-W09-5|2025-W01-2|2026-W01-5"),
            ("yyyy-DDD", "2020-232|2021-003|2024-060|2024-365|2026-001"),
            (
                "QQQ QQQQ q",
                "Q3 3rd quarter 3|Q1 1st quarter 1|Q1 1st quarter 1|Q4 4th quarter 4|Q1 1st quarter 1",
            ),
            ("k:mm", "12:59|23:15|13:00|5:06|24:00"),
            ("K a", "0 PM|11 PM|1 PM|5 AM|0 AM"),
            (
                "eee cccc EEEEE",
                "Wed Wednesday W|Sun Sunday S|Thu Thursday T|Mon Monday M|Thu Thursday T",
            ),
            ("W F g", "4 3 59080|2 1 59217|5 5 60369|5 5 60674|1 1 61041"),
            (
                "B",
                "in the afternoon|at night|in the afternoon|in the morning|midnight",
            ),
            (
                "A n",
                "46799999 999000000|83700010 10000000|46801500 500000000|18367089 89000000|0 0",
            ),
            ("'a''b'''yy[ MM]", "a'b'20 08|a'b'21 01|a'b'24 02|a'b'24 12|a'b'26 01"),
            ("pppd", " 19|  3| 29| 30|  1"),
        ] {
            assert_eq!(show(pattern), want, "{pattern}");
        }
        let ny = Zone::parse("America/New_York").unwrap();
        let there = |pattern: &str| print(&items(pattern).unwrap(), at[0], &ny);
        assert_eq!(
            there("X XX XXX XXXX XXXXX x Z ZZZZ ZZZZZ O OOOO z VV"),
            "-04 -0400 -04:00 -0400 -04:00 -04 -0400 GMT-04:00 -04:00 GMT-4 GMT-04:00 EDT America/New_York"
        );
        // (the seconds of an offset are only for the letters that have room for them)
        let odd = Zone::Fixed(3_723_000);
        let odd = print(
            &items("X XX XXX XXXX XXXXX xxxx Z ZZZZ ZZZZZ O OOOO").unwrap(),
            at[0],
            &odd,
        );
        assert_eq!(
            odd,
            "+0102 +0102 +01:02 +010203 +01:02:03 +010203 +0102 GMT+01:02:03 +01:02:03 GMT+1:02:03 GMT+01:02:03"
        );
        let old = print(
            &items("yyyy uuuu y u G").unwrap(),
            days_from_civil(-1, 5, 5) * DAY,
            &Zone::UTC,
        );
        assert_eq!(old, "0002 -0001 2 -1 BC");
        for (bad, why) in [
            ("ddd", "Too many pattern letters: d"),
            ("yyyy#", "Pattern includes reserved character: '#'"),
            ("l", "Unknown pattern letter: l"),
            ("'open", "Pattern ends with an incomplete string literal: 'open"),
            ("pp", "Pad letter 'p' must be followed by valid pad pattern: pp"),
            ("yy]", "Pattern invalid as it contains ] without previous ["),
        ] {
            assert_eq!(items(bad).unwrap_err(), why);
        }
    }
}
