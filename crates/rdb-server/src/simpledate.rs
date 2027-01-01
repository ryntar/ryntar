//! Patterns of dates as `java.text.SimpleDateFormat` reads and prints them, in English and in UTC. It is older than
//! `DateTimeFormatter` (see `datefmt`) and has other letters, other widths and another calendar before 1582.
use crate::datefmt::{DAYS, MONTHS};
use crate::datemath::{civil_from_days, days_from_civil};
use std::fmt::Write;
use std::rc::Rc;

const DAY: i64 = 86_400_000;

#[derive(Debug)]
enum Item {
    Text(String),
    Field(char, usize),
}

/// A pattern that was read.
#[derive(Debug)]
pub struct Pattern {
    text: Rc<str>,
    items: Vec<Item>,
}

impl Pattern {
    pub fn new(text: Rc<str>) -> Result<Pattern, String> {
        crate::datemath::format_length(&text)?;
        let p: Vec<char> = text.chars().collect();
        let mut items: Vec<Item> = Vec::new();
        let mut i = 0;
        let mut quoted = false;
        while i < p.len() {
            let c = p[i];
            if c == '\'' {
                // (two of them are one, within a quoted part and outside)
                match p.get(i + 1) == Some(&'\'') {
                    true => i += 1,
                    false => {
                        quoted = !quoted;
                        i += 1;
                        continue;
                    }
                }
            } else if !quoted && c.is_ascii_alphabetic() {
                let n = p[i..].iter().take_while(|x| **x == c).count();
                if !"GyYMLwWDdFEuaHkKhmsSzZX".contains(c) {
                    return Err(format!("Illegal pattern character '{c}'"));
                }
                if c == 'X' && n > 3 {
                    return Err(format!("invalid ISO 8601 format: length={n}"));
                }
                items.push(Item::Field(c, n));
                i += n;
                continue;
            }
            match items.last_mut() {
                Some(Item::Text(t)) => t.push(c),
                _ => items.push(Item::Text(c.into())),
            }
            i += 1;
        }
        if quoted {
            return Err("Unterminated quote".into());
        }
        Ok(Pattern { text, items })
    }

    pub fn text(&self) -> &Rc<str> {
        &self.text
    }

    pub fn print(&self, ms: i64) -> String {
        let (day, in_day) = (ms.div_euclid(DAY), ms.rem_euclid(DAY));
        let (y, mo, d) = date_of(day);
        let first = days_of(y, 1, 1);
        let next = days_of(y + 1, 1, 1);
        let week = match next - since_sunday(next) <= day {
            true => 1,
            false => (day - first + since_sunday(first)) / 7 + 1,
        };
        // (ten days are missing in October 1582)
        let of_month = day - days_of(y, mo, 1) + 1;
        let hour = in_day / 3_600_000;
        let mut out = String::new();
        for item in &self.items {
            let (c, n) = match item {
                Item::Text(t) => {
                    out.push_str(t);
                    continue;
                }
                Item::Field(c, n) => (*c, *n),
            };
            let name = |full: &'static str| if n >= 4 { full } else { &full[..3] };
            let year = |y: i64| match n {
                2 => y.rem_euclid(100),
                _ => y,
            };
            let number = match c {
                'G' => {
                    // (it is never printed whole)
                    out.push_str(if y > 0 { "AD" } else { "BC" });
                    continue;
                }
                'M' | 'L' if n > 2 => {
                    out.push_str(name(MONTHS[mo as usize - 1]));
                    continue;
                }
                'E' => {
                    out.push_str(name(DAYS[((day + 3).rem_euclid(7)) as usize]));
                    continue;
                }
                'a' => {
                    out.push_str(if hour < 12 { "AM" } else { "PM" });
                    continue;
                }
                'z' => {
                    out.push_str(if n >= 4 { "Greenwich Mean Time" } else { "GMT" });
                    continue;
                }
                'Z' => {
                    out.push_str("+0000");
                    continue;
                }
                'X' => {
                    out.push('Z');
                    continue;
                }
                'y' => year(if y > 0 { y } else { 1 - y }),
                'Y' => year(if week == 1 && mo == 12 { y + 1 } else { y }),
                'M' | 'L' => mo,
                'w' => week,
                'W' => (of_month - 1 + since_sunday(day - of_month + 1)) / 7 + 1,
                'D' => day - first + 1,
                'd' => d,
                'F' => (of_month - 1) / 7 + 1,
                'u' => (day + 3).rem_euclid(7) + 1,
                'H' => hour,
                'k' => (hour + 23) % 24 + 1,
                'K' => hour % 12,
                'h' => (hour + 11) % 12 + 1,
                'm' => in_day / 60_000 % 60,
                's' => in_day / 1000 % 60,
                _ => in_day % 1000,
            };
            let _ = write!(out, "{number:0n$}");
        }
        out
    }

    /// The instant a text begins with; `now` tells which century a year of two digits is in.
    pub fn parse(&self, s: &str, now: i64) -> Option<i64> {
        let mut r = Read::default();
        let mut at = 0;
        for (i, item) in self.items.iter().enumerate() {
            match item {
                Item::Text(t) => at += s[at..].starts_with(t.as_str()).then_some(t.len())?,
                Item::Field(c, n) => {
                    // (a number right before another has as many digits as there are letters)
                    let exact = match self.items.get(i + 1) {
                        Some(Item::Field('M' | 'L', n)) => *n <= 2,
                        Some(Item::Field(c, _)) => !"GEazZX".contains(*c),
                        _ => false,
                    };
                    at = r.field(s, at, *c, *n, exact, now)?;
                }
            }
        }
        // (the century of a year of two digits is the one whose year is not more than eighty years ago)
        let since = now.wrapping_sub(now.div_euclid(DAY).wrapping_sub(eighty_before(now)) * DAY);
        match r.instant()? {
            t if r.ambiguous && t < since => {
                let c = if r.when('Y') > r.when('y') { 'Y' } else { 'y' };
                let year = r.said.iter_mut().find(|x| x.0 == c)?;
                year.1 += 100;
                r.instant()
            }
            t => Some(t),
        }
    }
}

/// The day eighty years before.
fn eighty_before(now: i64) -> i64 {
    let (y, mo, d) = date_of(now.div_euclid(DAY));
    days_of(y - 80, mo, d)
}

/// Days since the Sunday before.
fn since_sunday(day: i64) -> i64 {
    (day + 4).rem_euclid(7)
}

/// 1582-10-15, before which the calendar is that of Julius Caesar.
const GREGORY: i64 = -141_427;

/// The day of a date; months go on into other years.
fn days_of(y: i64, month: i64, day: i64) -> i64 {
    let (y, month) = (y + (month - 1).div_euclid(12), (month - 1).rem_euclid(12) + 1);
    let new = days_from_civil(y, month, 1) + day - 1;
    if new >= GREGORY {
        return new;
    }
    let (y, m) = if month > 2 { (y, month - 3) } else { (y - 1, month + 9) };
    let old = 365 * y + y.div_euclid(4) + (153 * m + 2) / 5 + day - 1 - 719_470;
    old
}

fn date_of(day: i64) -> (i64, i64, i64) {
    if day >= GREGORY {
        return civil_from_days(day);
    }
    let z = day + 719_470;
    let era = z.div_euclid(1461);
    let in_era = z.rem_euclid(1461);
    let y = (in_era - in_era / 1460) / 365;
    let in_year = in_era - 365 * y;
    let m = (5 * in_year + 2) / 153;
    let d = in_year - (153 * m + 2) / 5 + 1;
    let month = if m < 10 { m + 3 } else { m - 9 };
    (era * 4 + y + i64::from(month <= 2), month, d)
}

/// The names of zones, and how many half hours they are east of Greenwich.
#[rustfmt::skip]
const ZONES: &[(&str, i64)] = &[
    ("UTC", 0), ("WET", 0), ("WEST", 2), ("CET", 2), ("CEST", 4), ("EET", 4), ("EEST", 6), ("MSK", 6), ("BST", 2),
    ("EST", -10), ("EDT", -8), ("CST", -12), ("CDT", -10), ("MST", -14), ("MDT", -12), ("PST", -16), ("PDT", -14),
    ("AKST", -18), ("AKDT", -16), ("HST", -20), ("AST", -8), ("ADT", -6), ("NST", -7), ("NDT", -5), ("SST", -22),
    ("IST", 4), ("IDT", 6), ("JST", 18), ("KST", 18), ("HKT", 16), ("PKT", 10), ("WIB", 14), ("WITA", 18), ("WIT", 18),
    ("NZST", 24), ("NZDT", 26), ("AEST", 20), ("AEDT", 22), ("ACST", 19), ("ACDT", 19), ("AWST", 16), ("ChST", 20),
    ("SAST", 4), ("WAT", 2), ("CAT", 4), ("EAT", 6),
    ("Greenwich Mean Time", 0), ("Coordinated Universal Time", 0), ("British Summer Time", 2), ("Irish Standard Time", 2),
    ("Western European Standard Time", 0), ("Western European Summer Time", 2), ("Central European Standard Time", 2),
    ("Central European Summer Time", 4), ("Eastern European Standard Time", 4), ("Eastern European Summer Time", 6),
    ("Moscow Standard Time", 6), ("Israel Standard Time", 4), ("Israel Daylight Time", 6), ("India Standard Time", 11),
    ("Singapore Standard Time", 16), ("Hong Kong Standard Time", 16), ("China Standard Time", 16),
    ("Japan Standard Time", 18), ("Korean Standard Time", 18), ("Australian Eastern Standard Time", 20),
    ("New Zealand Standard Time", 24), ("New Zealand Daylight Time", 26),
    ("Newfoundland Standard Time", -7), ("Atlantic Standard Time", -8), ("Atlantic Daylight Time", -6),
    ("Eastern Standard Time", -10), ("Eastern Daylight Time", -8), ("Central Standard Time", -12),
    ("Central Daylight Time", -10), ("Mountain Standard Time", -14), ("Mountain Daylight Time", -12),
    ("Pacific Standard Time", -16), ("Pacific Daylight Time", -14), ("Alaska Standard Time", -18),
    ("Alaska Daylight Time", -16), ("Hawaii-Aleutian Standard Time", -20),
];

/// What a text says, and when each was said: of two that say the day, the last one counts.
#[derive(Default)]
struct Read {
    said: Vec<(char, i64)>,
    offset: Option<i64>,
    /// the year had two digits, and is the one that two centuries have
    ambiguous: bool,
}

impl Read {
    fn say(&mut self, c: char, v: i64) {
        self.said.retain(|x| x.0 != c);
        self.said.push((c, v));
    }

    fn of(&self, c: char) -> Option<i64> {
        self.said.iter().find(|x| x.0 == c).map(|x| x.1)
    }

    fn when(&self, c: char) -> usize {
        self.said.iter().position(|x| x.0 == c).map_or(0, |i| i + 1)
    }

    /// Reads one field at `from`, and gives where it ends.
    fn field(&mut self, s: &str, from: usize, c: char, n: usize, exact: bool, now: i64) -> Option<usize> {
        let blank = s[from..].bytes().take_while(|b| matches!(b, b' ' | b'\t')).count();
        let at = from + blank;
        let rest = s.get(at..).filter(|r| !r.is_empty())?;
        let named = |names: &[&str], shorts: bool| -> Option<(i64, usize)> {
            let is = |name: &str| {
                rest.get(..name.len())
                    .is_some_and(|r| r.eq_ignore_ascii_case(name))
                    .then_some(name.len())
            };
            let one = |name: &str| is(name).or_else(|| is(name.get(..3).filter(|_| shorts)?));
            let all = names.iter().enumerate().filter_map(|(i, n)| Some((i as i64, one(n)?)));
            all.max_by_key(|x| x.1)
        };
        let (v, len) = match c {
            'G' => named(&["BC", "AD", "Before Christ", "Anno Domini"], false).map(|(i, n)| (i % 2, n))?,
            'M' | 'L' if n > 2 => named(&MONTHS, true).map(|(i, n)| (i + 1, n))?,
            'E' => named(&DAYS, true).map(|(i, n)| ((i + 1) % 7, n))?,
            'a' => named(&["AM", "PM"], false)?,
            'z' | 'Z' => return self.zone(rest).map(|n| at + n),
            'X' if rest.starts_with('Z') => {
                self.offset = Some(0);
                return Some(at + 1);
            }
            'X' => return self.offset(rest, n, n == 3).map(|n| at + n),
            _ => {
                let rest = match exact {
                    true => s.get(at..from + n)?,
                    false => rest,
                };
                number(rest)?
            }
        };
        let digits = len == 2 && rest.as_bytes()[..2].iter().all(u8::is_ascii_digit);
        let (c, v) = match c {
            'y' | 'Y' if n <= 2 && digits => {
                // (from eighty years ago on)
                let least = date_of(now.div_euclid(DAY)).0 - 80;
                let full = least.div_euclid(100) * 100 + v;
                self.ambiguous = full == least;
                (c, if full < least { full + 100 } else { full })
            }
            'L' => ('M', v),
            'k' => ('H', if v == 24 { 0 } else { v }),
            'h' => ('K', if v == 12 { 0 } else { v }),
            // (Sunday is the first, and what is no day stays what it is)
            'u' if (1..=7).contains(&v) => ('E', v % 7),
            'u' => ('E', v - 1),
            c => (c, v),
        };
        // (the hours of a day and of half a day are of one place)
        if matches!(c, 'H' | 'K') {
            self.said.retain(|x| !matches!(x.0, 'H' | 'K'));
        }
        self.say(c, v);
        Some(at + len)
    }

    /// An offset: `+hhmm`, and as ISO 8601 has it in `count` letters.
    fn offset(&mut self, s: &str, count: usize, colon: bool) -> Option<usize> {
        let sign = match s.as_bytes().first()? {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        let digit = |i: usize| {
            s.as_bytes()
                .get(i)
                .filter(|b| b.is_ascii_digit())
                .map(|b| i64::from(b - b'0'))
        };
        let (mut hours, mut at) = (digit(1)?, 2);
        match digit(2) {
            Some(d) => (hours, at) = (hours * 10 + d, 3),
            None if count > 0 || !colon => return None,
            None => {}
        }
        let mut minutes = 0;
        if count != 1 {
            if colon {
                (s.as_bytes().get(at) == Some(&b':')).then_some(())?;
                at += 1;
            }
            minutes = digit(at)? * 10 + digit(at + 1)?;
            at += 2;
        }
        (hours < 24 && minutes < 60).then_some(())?;
        self.offset = Some(sign * (hours * 60 + minutes) * 60_000);
        Some(at)
    }

    fn zone(&mut self, s: &str) -> Option<usize> {
        if s.starts_with(['+', '-']) {
            return self.offset(s, 0, false);
        }
        if s.get(..3).is_some_and(|g| g.eq_ignore_ascii_case("GMT")) {
            if s[3..].starts_with(['+', '-']) {
                return self.offset(&s[3..], 0, true).map(|n| n + 3);
            }
            self.offset = Some(0);
            return Some(3);
        }
        let is = |name: &str| s.get(..name.len()).is_some_and(|s| s.eq_ignore_ascii_case(name));
        let (name, half_hours) = ZONES.iter().filter(|z| is(z.0)).max_by_key(|z| z.0.len())?;
        self.offset = Some(half_hours * 1_800_000);
        Some(name.len())
    }

    fn instant(&self) -> Option<i64> {
        let mut y = self.of('y').unwrap_or(1970);
        if self.of('G') == Some(0) {
            y = 1 - y;
        }
        let month = self.of('M').unwrap_or(1);
        // (a week begins with its Sunday, and the first of a year has its first day)
        let of_week = self.of('E');
        let weeks = |first: i64, week: i64| first - since_sunday(first) + (week - 1) * 7 + of_week.unwrap_or(0);
        let with_day = |c: char| match (self.when(c), self.when('E')) {
            (0, _) | (_, 0) => 0,
            (a, b) => a.max(b),
        };
        let mut ways = [
            (self.when('d'), 'd'),
            (with_day('W'), 'W'),
            (with_day('F'), 'F'),
            (self.when('D'), 'D'),
            (with_day('w'), 'w'),
        ];
        if ways.iter().all(|w| w.0 == 0) {
            ways = ['d', 'W', 'F', 'D', 'w'].map(|c| (self.when(c), c));
        }
        let first = ways[0];
        let (when, way) = ways.into_iter().fold(first, |a, b| if b.0 > a.0 { b } else { a });
        let day = match way {
            _ if self.when('Y') > self.when('y') => weeks(days_of(self.of('Y')?, 1, 1), self.of('w').unwrap_or(1)),
            'd' if when > 0 || of_week.is_none() => days_of(y, month, self.of('d').unwrap_or(1)),
            'W' => weeks(days_of(y, month, 1), self.of('W')?),
            'F' | 'd' => {
                let first = days_of(y, month, 1);
                first + (of_week.unwrap_or(0) - since_sunday(first)).rem_euclid(7) + (self.of('F').unwrap_or(1) - 1) * 7
            }
            'D' => days_of(y, 1, 1) + self.of('D')? - 1,
            _ => weeks(days_of(y, 1, 1), self.of('w')?),
        };
        let hour = match self.of('H') {
            Some(h) => h,
            None => self.of('K').unwrap_or(0) + 12 * self.of('a').unwrap_or(0),
        };
        let of = |c: char| self.of(c).unwrap_or(0);
        let in_day = hour * 3_600_000 + of('m') * 60_000 + of('s') * 1000 + of('S') - self.offset.unwrap_or(0);
        // (one too far away is another one, as it is for Java)
        Some(day.wrapping_mul(DAY).wrapping_add(in_day))
    }
}

/// A whole number at the start of a text, as an `int` of it is, and its length.
fn number(s: &str) -> Option<(i64, usize)> {
    let minus = usize::from(s.starts_with('-'));
    let digits = s.as_bytes()[minus..].iter().take_while(|b| b.is_ascii_digit()).count();
    if digits == 0 {
        return None;
    }
    let len = minus + digits;
    let long = s[..len]
        .parse::<i64>()
        .unwrap_or(if minus > 0 { i64::MIN } else { i64::MAX });
    Some((i64::from(long as i32), len))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What Elasticsearch 9.5.7 answered to scripts with these patterns.
    #[test]
    fn dates_are_read_and_printed_as_java_does() {
        let of: serde_json::Value = crate::jsonin::from_str(include_str!("testdata/simpledate.json")).unwrap();
        let times: Vec<i64> = of["times"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t.as_i64())
            .collect();
        let text = |v: &serde_json::Value| v.as_str().map(Rc::<str>::from);
        for case in of["print"].as_array().unwrap() {
            let made = Pattern::new(text(&case[0]).unwrap());
            let printed = made.map(|p| times.iter().map(|t| p.print(*t)).collect::<Vec<_>>().join("|"));
            match text(&case[1]) {
                Some(wanted) => assert_eq!(printed.as_deref(), Ok(&*wanted), "{case}"),
                None => assert_eq!(
                    printed.as_ref().err().map(String::as_str),
                    case[1]["error"].as_str(),
                    "{case}"
                ),
            }
        }
        let now = of["now"].as_i64().unwrap();
        for case in of["read"].as_array().unwrap() {
            let p = Pattern::new(text(&case[0]).unwrap()).unwrap();
            assert_eq!(p.parse(&text(&case[1]).unwrap(), now), case[2].as_i64(), "{case}");
        }
    }

    /// No pattern and no text ends in a panic.
    #[test]
    fn whatever_is_written_is_read_or_refused() {
        let pieces = [
            "y", "YY", "MMM", "d", "H", "a", "G", "E", "u", "z", "X", "XXX", "S", "-", " ", "'x'", "W", "w", "D",
        ];
        let texts = [
            "",
            "-",
            "9",
            "-99999999999999999999",
            "ü",
            "дек",
            "GMT+",
            "GMT-9:",
            "+",
            "+1:",
            "B",
            "P",
            "A\u{301}",
            "J",
            " \t",
            "2147483647-2147483647-2147483647",
        ];
        for a in pieces {
            for b in pieces {
                let Ok(p) = Pattern::new(format!("{a}{b}").into()) else {
                    continue;
                };
                for t in texts {
                    let _ = p.parse(t, 0);
                    let _ = p.parse(&format!("{t}{t}"), i64::MAX);
                }
                for t in [0, i64::MIN, i64::MAX] {
                    p.print(t);
                }
            }
        }
    }
}
