//! `java.time` in a script: the values of date fields (`ZonedDateTime`) and what is made of them.
use super::{err, V};
use crate::error::{EsError, EsResult};
use crate::tz::Zone;
use crate::util_fmt::{civil_from_days, days_from_civil};
use std::cmp::Ordering;
use std::rc::Rc;

const DAY: i64 = 86_400;
const NANOS: i64 = 1_000_000_000;

pub const DAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];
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

#[derive(Clone, Debug, PartialEq)]
pub enum Time {
    /// `ZonedDateTime`: the second of the instant, the nanosecond in it, the zone, and whether that was written as an
    /// offset (`Z`) or as the name of one (`UTC`)
    Zoned(i64, u32, Zone, bool),
    Instant(i64, u32),
    /// `LocalDateTime`: as if it was in UTC
    Local(i64, u32),
    /// `LocalDate`: days since 1970
    Date(i64),
    /// `LocalTime`: nanoseconds of the day
    Clock(i64),
    /// `DayOfWeek`, from 0 for Monday
    Weekday(u8),
    /// `Month`, from 0
    Month(u8),
    Zone(Zone, bool),
    /// `DateTimeFormatter`; `None`: `ISO_INSTANT` and the like, which print a value as its text is
    Format(Option<Rc<str>>),
    /// a constant of `ChronoUnit`, `ChronoField` and the other enums, by its name
    Name(&'static str),
}

impl Eq for Time {}

/// Units of `ChronoUnit` of a fixed length, in seconds, and those of months (negative: the months).
const UNITS: [(&str, i64); 13] = [
    ("NANOS", 0),
    ("MICROS", 0),
    ("MILLIS", 0),
    ("SECONDS", 1),
    ("MINUTES", 60),
    ("HOURS", 3600),
    ("HALF_DAYS", 43_200),
    ("DAYS", DAY),
    ("WEEKS", 7 * DAY),
    ("MONTHS", -1),
    ("YEARS", -12),
    ("DECADES", -120),
    ("CENTURIES", -1200),
];

fn unit(name: &str) -> EsResult<(i64, i64)> {
    let part = match name {
        "NANOS" => 1,
        "MICROS" => 1000,
        "MILLIS" => 1_000_000,
        _ => 0,
    };
    let long = UNITS.iter().find(|u| u.0 == name).map(|u| u.1);
    long.map(|l| (l, part))
        .ok_or_else(|| err(format!("Unsupported unit: {name}")))
}

const FIELDS: [&str; 19] = [
    "NANO_OF_SECOND",
    "MILLI_OF_SECOND",
    "SECOND_OF_MINUTE",
    "SECOND_OF_DAY",
    "MINUTE_OF_HOUR",
    "MINUTE_OF_DAY",
    "HOUR_OF_DAY",
    "CLOCK_HOUR_OF_DAY",
    "HOUR_OF_AMPM",
    "AMPM_OF_DAY",
    "DAY_OF_WEEK",
    "DAY_OF_MONTH",
    "DAY_OF_YEAR",
    "EPOCH_DAY",
    "MONTH_OF_YEAR",
    "YEAR",
    "INSTANT_SECONDS",
    "WEEK_OF_WEEK_BASED_YEAR",
    "QUARTER_OF_YEAR",
];

/// Day of the week of a day since 1970, from 0 for Monday.
fn weekday(day: i64) -> i64 {
    (day + 3).rem_euclid(7)
}

fn month_len(y: i64, m: i64) -> i64 {
    let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
    days_from_civil(ny, nm, 1) - days_from_civil(y, m, 1)
}

/// A wall clock: seconds since 1970 as if in UTC, and nanoseconds.
#[derive(Clone, Copy)]
struct Wall(i64, u32);

impl Wall {
    fn day(self) -> i64 {
        self.0.div_euclid(DAY)
    }
    fn in_day(self) -> i64 {
        self.0.rem_euclid(DAY)
    }
    fn civil(self) -> (i64, i64, i64) {
        civil_from_days(self.day())
    }
    fn on(self, y: i64, m: i64, d: i64) -> Wall {
        Wall(days_from_civil(y, m, d) * DAY + self.in_day(), self.1)
    }

    fn field(self, name: &str) -> Option<i64> {
        let (y, m, d) = self.civil();
        let s = self.in_day();
        Some(match name {
            "NANO_OF_SECOND" => self.1 as i64,
            "MILLI_OF_SECOND" => self.1 as i64 / 1_000_000,
            "SECOND_OF_MINUTE" => s % 60,
            "SECOND_OF_DAY" => s,
            "MINUTE_OF_HOUR" => s / 60 % 60,
            "MINUTE_OF_DAY" => s / 60,
            "HOUR_OF_DAY" => s / 3600,
            "CLOCK_HOUR_OF_DAY" => {
                if s < 3600 {
                    24
                } else {
                    s / 3600
                }
            }
            "HOUR_OF_AMPM" => s / 3600 % 12,
            "AMPM_OF_DAY" => s / 43_200,
            "DAY_OF_WEEK" => weekday(self.day()) + 1,
            "DAY_OF_MONTH" => d,
            "DAY_OF_YEAR" => self.day() - days_from_civil(y, 1, 1) + 1,
            "EPOCH_DAY" => self.day(),
            "MONTH_OF_YEAR" => m,
            "YEAR" => y,
            "WEEK_OF_WEEK_BASED_YEAR" => {
                // (the week of its Thursday)
                let thursday = self.day() - weekday(self.day()) + 3;
                (thursday - days_from_civil(civil_from_days(thursday).0, 1, 1)) / 7 + 1
            }
            "QUARTER_OF_YEAR" => (m - 1) / 3 + 1,
            _ => return None,
        })
    }

    fn plus_months(self, n: i64) -> EsResult<Wall> {
        let (y, m, d) = self.civil();
        let at = n
            .checked_add(y * 12 + m - 1)
            .filter(|a| a.abs() < 12_000_000_000)
            .ok_or_else(too_far)?;
        let (y, m) = (at.div_euclid(12), at.rem_euclid(12) + 1);
        Ok(self.on(y, m, d.min(month_len(y, m))))
    }

    fn plus(self, secs: i64, nanos: i64) -> EsResult<Wall> {
        let n = self.1 as i64 + nanos.rem_euclid(NANOS);
        let s = secs
            .checked_add(nanos.div_euclid(NANOS))
            .and_then(|s| s.checked_add(n / NANOS));
        // (a million years around now: Java's limit is further)
        let s = s
            .and_then(|s| s.checked_add(self.0))
            .filter(|s| s.abs() < 31_600_000_000_000);
        Ok(Wall(s.ok_or_else(too_far)?, (n % NANOS) as u32))
    }

    fn truncated(self, name: &str) -> EsResult<Wall> {
        let (len, part) = unit(name)?;
        Ok(match (len, part) {
            (0, p) => Wall(self.0, self.1 - self.1 % p as u32),
            (l, _) if l > 0 && l <= DAY => Wall(self.day() * DAY + self.in_day() / l * l, 0),
            _ => return Err(err("Unit is too large to be used for truncation")),
        })
    }

    fn date_text(self) -> String {
        date_text(self.day())
    }
    fn clock_text(self) -> String {
        clock_text(self.in_day() * NANOS + self.1 as i64)
    }
}

fn too_far() -> EsError {
    err("Exceeds the supported range of dates")
}

fn date_text(day: i64) -> String {
    let (y, m, d) = civil_from_days(day);
    let y = match y {
        0..=9999 => format!("{y:04}"),
        10_000.. => format!("+{y}"),
        _ => format!("-{:04}", -y),
    };
    format!("{y}-{m:02}-{d:02}")
}

/// `LocalTime.toString`: no more than there is.
fn clock_text(nanos: i64) -> String {
    let (s, n) = (nanos / NANOS, nanos % NANOS);
    let mut out = format!("{:02}:{:02}", s / 3600, s / 60 % 60);
    if s % 60 > 0 || n > 0 {
        out += &format!(":{:02}", s % 60);
    }
    out + &fraction(n)
}

fn fraction(n: i64) -> String {
    match n {
        0 => String::new(),
        n if n % 1_000_000 == 0 => format!(".{:03}", n / 1_000_000),
        n if n % 1000 == 0 => format!(".{:06}", n / 1000),
        n => format!(".{n:09}"),
    }
}

/// `CONSTANT_CASE` of a name.
fn shout(name: &str) -> String {
    name.to_uppercase()
}

/// A zone by its name, and whether that is an offset (`ZoneOffset`).
pub fn zone(name: &str) -> EsResult<(Zone, bool)> {
    let bad = || err(format!("Unknown time-zone ID: {name}"));
    let z = Zone::parse(name).ok_or_else(bad)?;
    Ok((z, name == "Z" || name.starts_with(['+', '-'])))
}

impl Time {
    pub fn instant(ms: i64) -> Time {
        Time::Instant(ms.div_euclid(1000), (ms.rem_euclid(1000) * 1_000_000) as u32)
    }

    /// The value of a date field.
    pub fn of_millis(ms: i64) -> Time {
        Time::Zoned(
            ms.div_euclid(1000),
            (ms.rem_euclid(1000) * 1_000_000) as u32,
            Zone::UTC,
            true,
        )
    }

    fn name(name: &str, of: &[&'static str]) -> Option<V> {
        let n = of.iter().find(|n| **n == name)?;
        Some(V::time(Time::Name(n)))
    }

    /// `ChronoUnit.DAYS` and the like; `None`: there is no such constant.
    pub fn constant(class: &str, name: &str) -> Option<V> {
        let places = |of: &[&str]| of.iter().position(|d| shout(d) == name).map(|i| i as u8);
        match class {
            "ChronoUnit" => Time::name(name, &UNITS.map(|u| u.0)),
            "ChronoField" => Time::name(name, &FIELDS[..17]),
            "IsoFields" => Time::name(name, &FIELDS[17..]),
            "TextStyle" => Time::name(name, &["FULL", "SHORT", "NARROW"]),
            "Locale" => Time::name(name, &["ROOT", "ENGLISH", "US", "UK"]),
            "DayOfWeek" => places(&DAYS).map(|i| V::time(Time::Weekday(i))),
            "Month" => places(&MONTHS).map(|i| V::time(Time::Month(i))),
            "ZoneOffset" if name == "UTC" => Some(V::time(Time::Zone(Zone::UTC, true))),
            "DateTimeFormatter" => {
                let f = match name {
                    "ISO_INSTANT" => None,
                    "ISO_LOCAL_DATE" => Some("uuuu-MM-dd"),
                    "ISO_DATE" => Some("uuuu-MM-ddXXX"),
                    "BASIC_ISO_DATE" => Some("uuuuMMdd"),
                    _ => return None,
                };
                Some(V::time(Time::Format(f.map(Rc::from))))
            }
            _ => None,
        }
    }

    /// The static methods of the classes; `None`: there is no such one.
    pub fn made(class: &str, name: &str, a: &[V]) -> EsResult<Option<V>> {
        let int = |i: usize| match a.get(i) {
            Some(V::Int(n)) => Ok(*n),
            _ => Err(err(format!("{class}.{name} takes numbers"))),
        };
        Ok(Some(V::time(match (class, name, a) {
            ("ZoneId" | "ZoneOffset", "of", [V::Str(s)]) => {
                let (z, offset) = zone(s)?;
                Time::Zone(z, offset)
            }
            ("Instant", "ofEpochMilli", [_]) => {
                let ms = int(0)?;
                Time::Instant(ms.div_euclid(1000), (ms.rem_euclid(1000) * 1_000_000) as u32)
            }
            ("Instant", "ofEpochSecond", [_]) => Time::Instant(int(0)?, 0),
            ("ZonedDateTime", "ofInstant", [V::Time(t), V::Time(z)]) => match (&**t, &**z) {
                (Time::Instant(s, n), Time::Zone(z, o)) => Time::Zoned(*s, *n, z.clone(), *o),
                _ => return Ok(None),
            },
            ("DateTimeFormatter", "ofPattern", [V::Str(p), ..]) => {
                crate::datefmt::parts(p).map_err(err)?;
                Time::Format(Some(p.clone()))
            }
            ("ZonedDateTime" | "Instant", "parse", [V::Str(s), rest @ ..]) => {
                let format = match rest {
                    [] => "strict_date_optional_time",
                    [V::Time(f)] => match &**f {
                        Time::Format(Some(p)) => p,
                        _ => return Ok(None),
                    },
                    _ => return Ok(None),
                };
                let ms = crate::datemath::parse_date(s, format, &Zone::UTC)
                    .ok_or_else(|| err(format!("Text '{s}' could not be parsed at index 0")))?;
                match class {
                    "Instant" => Time::Instant(ms.div_euclid(1000), (ms.rem_euclid(1000) * 1_000_000) as u32),
                    _ => Time::of_millis(ms),
                }
            }
            ("LocalDate", "of", [_, _, _]) => {
                let (y, m, d) = (int(0)?, int(1)?, int(2)?);
                if !(1..=12).contains(&m) || d < 1 || y.abs() > 999_999 || d > month_len(y, m) {
                    return Err(err(format!("Invalid date '{y}-{m}-{d}'")));
                }
                Time::Date(days_from_civil(y, m, d))
            }
            ("LocalDate", "ofEpochDay", [_]) => Time::Date(int(0)?),
            ("DayOfWeek" | "Month", "of", [_]) => {
                let (n, of) = (int(0)?, if class == "Month" { 12 } else { 7 });
                if n < 1 || n > of {
                    return Err(err(format!("Invalid value for {class}: {n}")));
                }
                match class {
                    "Month" => Time::Month(n as u8 - 1),
                    _ => Time::Weekday(n as u8 - 1),
                }
            }
            _ => return Ok(None),
        })))
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Time::Zoned(..) => "java.time.ZonedDateTime",
            Time::Instant(..) => "java.time.Instant",
            Time::Local(..) => "java.time.LocalDateTime",
            Time::Date(_) => "java.time.LocalDate",
            Time::Clock(_) => "java.time.LocalTime",
            Time::Weekday(_) => "java.time.DayOfWeek",
            Time::Month(_) => "java.time.Month",
            Time::Zone(..) => "java.time.ZoneId",
            Time::Format(_) => "java.time.format.DateTimeFormatter",
            Time::Name(_) => "java.lang.Enum",
        }
    }

    fn wall(&self) -> Option<Wall> {
        Some(match self {
            Time::Zoned(s, n, z, _) => Wall(s + z.offset_at(s * 1000) / 1000, *n),
            Time::Local(s, n) => Wall(*s, *n),
            Time::Date(d) => Wall(d * DAY, 0),
            Time::Clock(n) => Wall(n / NANOS, (n % NANOS) as u32),
            _ => return None,
        })
    }

    /// The same kind of value with another wall clock.
    fn moved(&self, w: Wall) -> Time {
        match self {
            Time::Zoned(_, _, z, o) => Time::Zoned(z.to_utc(w.0 * 1000).div_euclid(1000), w.1, z.clone(), *o),
            Time::Date(_) => Time::Date(w.day()),
            Time::Clock(_) => Time::Clock(w.in_day() * NANOS + w.1 as i64),
            _ => Time::Local(w.0, w.1),
        }
    }

    /// Milliseconds since 1970.
    pub fn millis(&self) -> Option<i64> {
        match self {
            Time::Zoned(s, n, ..) | Time::Instant(s, n) => Some(s * 1000 + *n as i64 / 1_000_000),
            _ => None,
        }
    }

    /// `toString`.
    pub fn text(&self) -> String {
        match self {
            Time::Zoned(s, _, z, offset) => {
                let w = self.wall().unwrap_or(Wall(*s, 0));
                let at = format!("{}T{}{}", w.date_text(), w.clock_text(), z.offset_text(s * 1000));
                match (z, offset) {
                    (_, true) => at,
                    (Zone::Named(id, _), _) => format!("{at}[{id}]"),
                    _ => format!("{at}[UTC]"),
                }
            }
            Time::Instant(s, n) => {
                let w = Wall(*s, *n);
                let t = s.rem_euclid(DAY);
                let clock = format!("{:02}:{:02}:{:02}", t / 3600, t / 60 % 60, t % 60);
                format!("{}T{clock}{}Z", w.date_text(), fraction(*n as i64))
            }
            Time::Local(s, n) => format!("{}T{}", Wall(*s, *n).date_text(), Wall(*s, *n).clock_text()),
            Time::Date(d) => date_text(*d),
            Time::Clock(n) => clock_text(*n),
            Time::Weekday(d) => shout(DAYS[*d as usize]),
            Time::Month(m) => shout(MONTHS[*m as usize]),
            Time::Zone(Zone::Named(id, _), _) => id.to_string(),
            Time::Zone(z, offset) => match (z.is_utc(), offset) {
                (true, false) => "UTC".into(),
                _ => z.offset_text(0),
            },
            Time::Format(f) => f.as_deref().unwrap_or("ISO").to_string(),
            Time::Name(n) => n.to_string(),
        }
    }

    /// As an answer has it: what is a point in time in the format of dates.
    pub fn printed(&self) -> String {
        match self {
            Time::Zoned(s, _, z, _) => crate::datemath::format_date(None, self.millis().unwrap_or(s * 1000), z),
            t => t.text(),
        }
    }

    pub fn java_hash(&self) -> i32 {
        let long = |v: i64| (v as u64 ^ (v as u64 >> 32)) as i32;
        let date = |day: i64| {
            let (y, m, d) = civil_from_days(day);
            (y as i32 & !0x7ff) ^ ((y as i32) << 11).wrapping_add((m as i32) << 6).wrapping_add(d as i32)
        };
        let local = |w: Wall| date(w.day()) ^ long(w.in_day() * NANOS + w.1 as i64);
        match self {
            Time::Zoned(s, _, z, offset) => {
                let off = (z.offset_at(s * 1000) / 1000) as i32;
                let id = match (z, offset) {
                    (Zone::Named(id, _), _) => super::table::text_hash(id),
                    (_, true) => off,
                    _ => super::table::text_hash("UTC"),
                };
                self.wall().map_or(0, local) ^ off ^ id.rotate_left(3)
            }
            Time::Instant(s, n) => long(*s).wrapping_add((*n as i32).wrapping_mul(51)),
            Time::Local(s, n) => local(Wall(*s, *n)),
            Time::Date(d) => date(*d),
            Time::Clock(n) => long(*n),
            t => super::table::text_hash(&t.text()),
        }
    }

    pub fn order(&self, other: &Time) -> Ordering {
        let key = |t: &Time| match t {
            Time::Zoned(s, n, ..) | Time::Instant(s, n) | Time::Local(s, n) => (*s, *n as i64),
            Time::Date(n) | Time::Clock(n) => (*n, 0),
            Time::Weekday(n) | Time::Month(n) => (*n as i64, 0),
            _ => (0, 0),
        };
        key(self).cmp(&key(other))
    }

    fn same_kind(&self, other: &Time) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }

    /// Prints a point in time by a pattern.
    fn format(&self, pattern: Option<&str>) -> EsResult<V> {
        let Some(p) = pattern else {
            return Ok(V::str(match self {
                Time::Zoned(s, n, ..) => Time::Instant(*s, *n).text(),
                t => t.text(),
            }));
        };
        let items = crate::datefmt::parts(p).map_err(err)?;
        let (ms, zone) = match (self, self.wall()) {
            (Time::Zoned(s, n, z, _), _) => (s * 1000 + *n as i64 / 1_000_000, z.clone()),
            (_, Some(w)) => (w.0 * 1000 + w.1 as i64 / 1_000_000, Zone::UTC),
            _ => return Err(err(format!("cannot format a [{}] by a pattern", self.type_name()))),
        };
        Ok(V::str(crate::datefmt::print(&items, ms, &zone)))
    }

    /// The property `name` (`date.year`): its getter.
    pub fn property(self: &Rc<Time>, name: &str) -> EsResult<V> {
        let mut c = name.chars();
        let getter = c.next().map(|f| format!("get{}{}", f.to_ascii_uppercase(), c.as_str()));
        match getter.map(|g| self.call(&g, &[])).transpose()?.flatten() {
            Some(v) => Ok(v),
            None => Err(err(format!("dynamic getter [{}, {name}] not found", self.type_name()))),
        }
    }

    /// A method; `None`: there is no such one.
    pub fn call(self: &Rc<Time>, name: &str, a: &[V]) -> EsResult<Option<V>> {
        let int = |n: i64| Ok(Some(V::Int(n)));
        let time = |t: Time| Ok(Some(V::time(t)));
        let arg = || match a {
            [V::Int(n)] => Ok(*n),
            _ => Err(err(format!("method [{name}] takes a number"))),
        };
        // (what every value has)
        match (name, a) {
            ("toString", []) => return Ok(Some(V::str(self.text()))),
            ("hashCode", []) => return int(self.java_hash() as i64),
            ("equals", [x]) => return Ok(Some(V::Bool(matches!(x, V::Time(o) if o == self)))),
            ("compareTo" | "isBefore" | "isAfter" | "isEqual", [V::Time(o)]) if self.same_kind(o) => {
                let c = self.order(o);
                return Ok(Some(match name {
                    "compareTo" => V::Int(c as i64),
                    "isBefore" => V::Bool(c.is_lt()),
                    "isAfter" => V::Bool(c.is_gt()),
                    _ => V::Bool(c.is_eq()),
                }));
            }
            ("format", [V::Time(f)]) => {
                return match (&**self, &**f) {
                    (t, Time::Format(p)) => t.format(p.as_deref()).map(Some),
                    // (the formatter may be the one that is asked)
                    (Time::Format(p), t) => t.format(p.as_deref()).map(Some),
                    _ => Ok(None),
                };
            }
            _ => {}
        }
        match &**self {
            Time::Weekday(d) => match (name, a) {
                ("getValue", []) => return int(*d as i64 + 1),
                ("getDisplayName", [V::Time(style), V::Time(l)]) => {
                    return Ok(Some(named(DAYS[*d as usize], style, l)))
                }
                ("plus", [V::Int(n)]) => return time(Time::Weekday((*d as i64 + n % 7).rem_euclid(7) as u8)),
                ("name", []) => return Ok(Some(V::str(self.text()))),
                ("ordinal", []) => return int(*d as i64),
                _ => return Ok(None),
            },
            Time::Month(m) => match (name, a) {
                ("getValue", []) => return int(*m as i64 + 1),
                ("getDisplayName", [V::Time(style), V::Time(l)]) => {
                    return Ok(Some(named(MONTHS[*m as usize], style, l)))
                }
                ("plus", [V::Int(n)]) => return time(Time::Month((*m as i64 + n % 12).rem_euclid(12) as u8)),
                ("name", []) => return Ok(Some(V::str(self.text()))),
                ("ordinal", []) => return int(*m as i64),
                _ => return Ok(None),
            },
            Time::Name(u) => match (name, a) {
                ("between", [V::Time(x), V::Time(y)]) => return between(u, x, y).map(|n| Some(V::Int(n))),
                ("name", []) => return Ok(Some(V::str(self.text()))),
                _ => return Ok(None),
            },
            Time::Zone(..) => return Ok((name == "getId" && a.is_empty()).then(|| V::str(self.text()))),
            Time::Format(_) => return Ok(None),
            _ => {}
        }
        if let (Time::Zoned(s, n, z, _), _) | (Time::Instant(s, n), z) = (&**self, &Zone::UTC) {
            let millis = || s * 1000 + *n as i64 / 1_000_000;
            match (name, a) {
                ("toInstant", []) => return time(Time::Instant(*s, *n)),
                ("toEpochMilli" | "getMillis" | "getTime", []) => return int(millis()),
                ("toEpochSecond" | "getEpochSecond", []) => return int(*s),
                ("getOffset", []) if matches!(**self, Time::Zoned(..)) => {
                    return time(Time::Zone(Zone::Fixed(z.offset_at(millis())), true))
                }
                ("atZone" | "withZoneSameInstant", [V::Time(to)]) => {
                    let Time::Zone(z, o) = &**to else { return Ok(None) };
                    return time(Time::Zoned(*s, *n, z.clone(), *o));
                }
                ("get" | "getLong", [V::Time(f)]) if **f == Time::Name("INSTANT_SECONDS") => return int(*s),
                _ => {}
            }
        }
        if let Time::Zoned(_, _, z, o) = &**self {
            if name == "getZone" && a.is_empty() {
                return time(Time::Zone(z.clone(), *o));
            }
        }
        // the rest is about the wall clock (that of an instant is in UTC, and has no more than the arithmetic)
        let instant = matches!(**self, Time::Instant(..));
        let w = match &**self {
            Time::Instant(s, n) => Wall(*s, *n),
            t => match t.wall() {
                Some(w) => w,
                None => return Ok(None),
            },
        };
        let moved = |w: Wall| {
            time(if instant {
                Time::Instant(w.0, w.1)
            } else {
                self.moved(w)
            })
        };
        // (lengths of time are counted on the instant, days on the calendar)
        let shift = |unit_name: &str, n: i64| -> EsResult<Option<V>> {
            let (len, part) = unit(unit_name)?;
            let secs = |l: i64| n.checked_mul(l).ok_or_else(too_far);
            if len < 0 {
                let months = n.checked_mul(-len).ok_or_else(too_far)?;
                return moved(w.plus_months(months)?);
            }
            match &**self {
                Time::Zoned(s, x, z, o) if len < DAY => {
                    let Wall(s, x) = Wall(*s, *x).plus(secs(len)?, n.checked_mul(part).ok_or_else(too_far)?)?;
                    time(Time::Zoned(s, x, z.clone(), *o))
                }
                _ => moved(w.plus(secs(len)?, n.checked_mul(part).ok_or_else(too_far)?)?),
            }
        };
        let units = |of: &str| match of {
            "Years" => Some("YEARS"),
            "Months" => Some("MONTHS"),
            "Weeks" => Some("WEEKS"),
            "Days" => Some("DAYS"),
            "Hours" => Some("HOURS"),
            "Minutes" => Some("MINUTES"),
            "Seconds" => Some("SECONDS"),
            "Millis" => Some("MILLIS"),
            "Nanos" => Some("NANOS"),
            _ => None,
        };
        for (word, sign) in [("plus", 1), ("minus", -1)] {
            let Some(rest) = name.strip_prefix(word) else { continue };
            return match (units(rest), a) {
                (Some(u), _) => shift(u, arg()?.checked_mul(sign).ok_or_else(too_far)?),
                (None, [V::Int(n), V::Time(u)]) if rest.is_empty() => match &**u {
                    Time::Name(u) => shift(u, n.checked_mul(sign).ok_or_else(too_far)?),
                    _ => Ok(None),
                },
                _ => Ok(None),
            };
        }
        if let ("truncatedTo", [V::Time(u)]) = (name, a) {
            return match &**u {
                Time::Name(u) => moved(w.truncated(u)?),
                _ => Ok(None),
            };
        }
        if instant {
            return Ok(None);
        }
        if let ("get" | "getLong", [V::Time(f)]) = (name, a) {
            return match &**f {
                Time::Name(f) => match w.field(f) {
                    Some(n) => int(n),
                    None => Err(err(format!("Unsupported field: {f}"))),
                },
                _ => Ok(None),
            };
        }
        if let Some(of) = name.strip_prefix("with").filter(|_| matches!(a, [V::Int(_)])) {
            let (n, (y, m, d), s) = (arg()?, w.civil(), w.in_day());
            let within = |lo: i64, hi: i64| match (lo..=hi).contains(&n) {
                true => Ok(()),
                false => Err(err(format!("Invalid value (valid values {lo} - {hi}): {n}"))),
            };
            return moved(match of {
                "Year" => {
                    within(-999_999, 999_999)?;
                    w.on(n, m, d.min(month_len(n, m)))
                }
                "Month" => {
                    within(1, 12)?;
                    w.on(y, n, d.min(month_len(y, n)))
                }
                "DayOfMonth" => {
                    within(1, month_len(y, m))?;
                    w.on(y, m, n)
                }
                "DayOfYear" => {
                    within(1, days_from_civil(y + 1, 1, 1) - days_from_civil(y, 1, 1))?;
                    Wall((days_from_civil(y, 1, 1) + n - 1) * DAY + s, w.1)
                }
                "Hour" => {
                    within(0, 23)?;
                    Wall(w.0 - s + s % 3600 + n * 3600, w.1)
                }
                "Minute" => {
                    within(0, 59)?;
                    Wall(w.0 - s / 60 % 60 * 60 + n * 60, w.1)
                }
                "Second" => {
                    within(0, 59)?;
                    Wall(w.0 - s % 60 + n, w.1)
                }
                "Nano" => {
                    within(0, NANOS - 1)?;
                    Wall(w.0, n as u32)
                }
                _ => return Ok(None),
            });
        }
        if !a.is_empty() {
            return Ok(None);
        }
        let day = !matches!(**self, Time::Clock(_));
        let clock = !matches!(**self, Time::Date(_));
        Ok(Some(match name {
            "getYear" if day => V::Int(w.civil().0),
            "getMonthValue" if day => V::Int(w.civil().1),
            "getMonth" if day => V::time(Time::Month(w.civil().1 as u8 - 1)),
            "getDayOfMonth" if day => V::Int(w.civil().2),
            "getDayOfYear" if day => V::Int(w.field("DAY_OF_YEAR").unwrap_or(0)),
            "getDayOfWeek" | "getDayOfWeekEnum" if day => V::time(Time::Weekday(weekday(w.day()) as u8)),
            "getHour" if clock => V::Int(w.in_day() / 3600),
            "getMinute" if clock => V::Int(w.in_day() / 60 % 60),
            "getSecond" if clock => V::Int(w.in_day() % 60),
            "getNano" if clock => V::Int(w.1 as i64),
            "toLocalDate" if day && clock => V::time(Time::Date(w.day())),
            "toLocalTime" if day && clock => V::time(Time::Clock(w.in_day() * NANOS + w.1 as i64)),
            "toLocalDateTime" if matches!(**self, Time::Zoned(..)) => V::time(Time::Local(w.0, w.1)),
            "toEpochDay" if !clock => V::Int(w.day()),
            "toSecondOfDay" if !day => V::Int(w.in_day()),
            _ => return Ok(None),
        }))
    }

    /// `InternalSqlScriptUtils.dateTimeExtract`; `None`: there is no such field.
    pub fn extract(&self, z: &Zone, field: &str) -> Option<i64> {
        self.at(z).0.field(match field {
            "ISO_DAY_OF_WEEK" => "DAY_OF_WEEK",
            "ISO_WEEK_OF_YEAR" => "WEEK_OF_WEEK_BASED_YEAR",
            f @ ("DAY_OF_MONTH" | "DAY_OF_YEAR" | "HOUR_OF_DAY" | "MINUTE_OF_DAY" | "MINUTE_OF_HOUR"
            | "MONTH_OF_YEAR" | "SECOND_OF_MINUTE" | "YEAR") => f,
            _ => return None,
        })
    }

    /// The week of the year in SQL: that of the 1st of January is the first, and they begin on Sundays.
    pub fn sql_week(&self, z: &Zone) -> i64 {
        let day = self.at(z).0.day();
        let since_sunday = |d: i64| (weekday(d) + 1) % 7;
        let year = civil_from_days(day).0;
        let (first, next) = (days_from_civil(year, 1, 1), days_from_civil(year + 1, 1, 1));
        match next - since_sunday(next) <= day {
            true => 1,
            false => (day - first + since_sunday(first)) / 7 + 1,
        }
    }

    fn at(&self, z: &Zone) -> (Wall, i64) {
        let (s, n) = match self {
            Time::Zoned(s, n, ..) | Time::Instant(s, n) | Time::Local(s, n) => (*s, *n),
            t => (t.wall().map_or(0, |w| w.0), 0),
        };
        (Wall(s + z.offset_at(s * 1000) / 1000, n), s)
    }

    /// `InternalSqlScriptUtils.dateTrunc`; `None`: there is no such unit.
    pub fn truncated(&self, z: &Zone, offset: bool, unit: &str) -> Option<Time> {
        let (w, _) = self.at(z);
        let ((y, m, _), day) = (w.civil(), w.day());
        let from = |day: i64| Wall(day * DAY, 0);
        let clock = |l: i64| Wall(w.0 - w.0.rem_euclid(l), 0);
        let part = |p: u32| Wall(w.0, w.1 - w.1 % p);
        let years = |n: i64| from(days_from_civil(y - y.rem_euclid(n), 1, 1));
        let w = match unit.to_ascii_lowercase().as_str() {
            "millennium" | "millennia" => years(1000),
            "century" | "centuries" => years(100),
            "decade" | "decades" => years(10),
            "year" | "years" | "yy" | "yyyy" => years(1),
            "quarter" | "qq" | "q" => from(days_from_civil(y, (m - 1) / 3 * 3 + 1, 1)),
            "month" | "months" | "mm" | "m" => from(days_from_civil(y, m, 1)),
            "week" | "weeks" | "ww" | "wk" => from(day - weekday(day)),
            "day" | "days" | "dd" | "d" => from(day),
            "hour" | "hours" | "hh" => clock(3600),
            "minute" | "minutes" | "mi" | "n" => clock(60),
            "second" | "seconds" | "ss" | "s" => clock(1),
            "millisecond" | "milliseconds" | "ms" => part(1_000_000),
            "microsecond" | "microseconds" | "mcs" => part(1000),
            "nanosecond" | "nanoseconds" | "ns" => part(1),
            _ => return None,
        };
        Some(Time::Zoned(0, 0, z.clone(), offset).moved(w))
    }

    pub fn weekday_name(&self, z: &Zone) -> &'static str {
        DAYS[weekday(self.at(z).0.day()) as usize]
    }

    pub fn month_name(&self, z: &Zone) -> &'static str {
        MONTHS[self.at(z).0.civil().1 as usize - 1]
    }

    pub fn quarter(&self, z: &Zone) -> i64 {
        (self.at(z).0.civil().1 - 1) / 3 + 1
    }
}

/// `getDisplayName`. (The root locale has no names in full.)
fn named(name: &str, style: &Time, locale: &Time) -> V {
    V::str(match (style, locale) {
        (Time::Name("NARROW"), _) => &name[..1],
        (Time::Name("FULL"), l) if *l != Time::Name("ROOT") => name,
        _ => &name[..3],
    })
}

/// `ChronoUnit.between`.
fn between(name: &str, a: &Time, b: &Time) -> EsResult<i64> {
    let (len, part) = unit(name)?;
    let point = |t: &Time| match t {
        Time::Zoned(s, n, ..) | Time::Instant(s, n) | Time::Local(s, n) => Some((*s, *n)),
        t => t.wall().map(|w| (w.0, w.1)),
    };
    let (Some(x), Some(y)) = (point(a), point(b)) else {
        return Err(err(format!(
            "cannot count the time between [{}] and [{}]",
            a.type_name(),
            b.type_name()
        )));
    };
    if !(0..DAY).contains(&len) {
        // on the calendar of the first
        let (Some(p), Some(q)) = (
            a.wall().or(Some(Wall(x.0, x.1))),
            match (a, b) {
                (Time::Zoned(_, _, z, _), _) => Some(b.at(z).0),
                _ => b.wall().or(Some(Wall(y.0, y.1))),
            },
        ) else {
            return Ok(0);
        };
        let nanos = |w: Wall| w.0 as i128 * NANOS as i128 + w.1 as i128;
        if len >= DAY {
            return Ok(((nanos(q) - nanos(p)) / (len as i128 * NANOS as i128)) as i64);
        }
        let (py, pm, pd) = p.civil();
        let (qy, qm, qd) = q.civil();
        let rest = |w: Wall, d: i64| (d, w.in_day(), w.1);
        let mut months = (qy * 12 + qm) - (py * 12 + pm);
        if months > 0 && rest(q, qd) < rest(p, pd) {
            months -= 1;
        } else if months < 0 && rest(q, qd) > rest(p, pd) {
            months += 1;
        }
        return Ok(months / -len);
    }
    let nanos = (y.0 - x.0) as i128 * NANOS as i128 + y.1 as i128 - x.1 as i128;
    let one = if len == 0 {
        part as i128
    } else {
        len as i128 * NANOS as i128
    };
    Ok((nanos / one) as i64)
}
