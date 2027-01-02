//! `java.time` in a script: the values of date fields (`ZonedDateTime`) and what is made of them.
use super::fault::{thrown, NO_REASON};
use super::V;
use crate::datefmt::Item;
use crate::datemath::Unit;
use crate::error::{EsError, EsResult};
use crate::tz::Zone;
use crate::util_fmt::{civil_from_days, days_from_civil};
use std::cmp::Ordering;
use std::rc::Rc;

fn err(reason: impl Into<String>) -> EsError {
    thrown("date_time_exception", reason)
}

const DAY: i64 = 86_400;
const NANOS: i64 = 1_000_000_000;
/// The years, and the days since 1970, that Java has.
const YEARS: i64 = 999_999_999;
const FIRST_DAY: i64 = -365_243_219_162;
const LAST_DAY: i64 = 365_241_780_471;
/// The seconds of `Instant.MIN` and `Instant.MAX`.
pub const FIRST_INSTANT: i64 = -31_557_014_167_219_200;
pub const LAST_INSTANT: i64 = 31_556_889_864_403_199;

fn long() -> EsError {
    thrown("arithmetic_exception", "long overflow")
}

fn valid(what: &str, n: i64, lo: i64, hi: i64) -> EsResult<i64> {
    match (lo..=hi).contains(&n) {
        true => Ok(n),
        false => Err(err(format!("Invalid value for {what} (valid values {lo} - {hi}): {n}"))),
    }
}

fn year(n: i64) -> EsResult<i64> {
    valid("Year", n, -YEARS, YEARS)
}

fn epoch_day(n: i64) -> EsResult<i64> {
    valid("EpochDay", n, FIRST_DAY, LAST_DAY)
}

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

/// How a zone that is a constant offset calls itself. (One with rules has its name.)
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Id {
    /// a `ZoneOffset`: `Z`, `+02:00`
    Offset,
    /// a `ZoneId`: `UTC`, `GMT`, and the offset after it, if there is one
    Region(&'static str),
}

impl Id {
    pub const UTC: Id = Id::Region("UTC");

    fn of(name: &str) -> Id {
        if name == "Z" || name.starts_with(['+', '-']) {
            return Id::Offset;
        }
        let known = ["Etc/UTC", "UTC", "GMT", "UT"];
        Id::Region(known.into_iter().find(|k| name.starts_with(k)).unwrap_or("UTC"))
    }

    /// `ZoneId.getId`
    fn text(self, z: &Zone) -> String {
        match (z, self) {
            (Zone::Named(id, _), _) => id.to_string(),
            (z, Id::Region(name)) if z.is_utc() => name.into(),
            (z, Id::Region(name)) => name.to_string() + &z.offset_text(0),
            (z, Id::Offset) => z.offset_text(0),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Time {
    /// `ZonedDateTime`: the second of the instant, the nanosecond in it, the zone and its id
    Zoned(i64, u32, Zone, Id),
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
    Zone(Zone, Id),
    /// `DateTimeFormatter`; `None`: `ISO_INSTANT` and the like, which print a value as its text is
    Format(Option<Rc<str>>),
    /// a constant of `ChronoUnit`, `ChronoField` and the other enums: the class and its name
    Name(&'static str, &'static str),
    /// `Duration`: seconds, and nanoseconds in the last one
    Span(i64, u32),
    /// `Period`: years, months, days
    Period(i64, i64, i64),
    /// `YearMonth`: months since the year 0
    YearMonth(i64),
    Year(i64),
    /// `OffsetDateTime`: as `Zoned`, with the offset in milliseconds
    Offset(i64, u32, i64),
    /// a `TemporalAdjuster`: its name, the day of the week and the number it is of
    Adjust(&'static str, u8, i64),
}

impl Eq for Time {}

const UNIT: &str = "java.time.temporal.ChronoUnit";
const FIELD: &str = "java.time.temporal.ChronoField";
const STYLE: &str = "java.time.format.TextStyle";
const LOCALE: &str = "java.util.Locale";
/// The formats of `DateTimeFormatter` that print more than a pattern can say: by their names here (see `Time::format`).
/// How a text in the format of RFC 1123 is read. (`GMT` in it is an offset of nothing.)
const RFC_1123: &str = "[EEE, ]d MMM uuuu HH:mm[:ss] Z";
const ISO: [(&str, &str); 13] = [
    ("ISO_LOCAL_TIME", "\u{1}local_time"),
    ("ISO_TIME", "\u{1}time"),
    ("ISO_OFFSET_TIME", "\u{1}offset_time"),
    ("ISO_LOCAL_DATE_TIME", "\u{1}local_date_time"),
    ("ISO_OFFSET_DATE_TIME", "\u{1}offset_date_time"),
    ("ISO_ZONED_DATE_TIME", "\u{1}zoned_date_time"),
    ("ISO_DATE_TIME", "\u{1}zoned_date_time"),
    ("ISO_DATE", "\u{1}date"),
    ("BASIC_ISO_DATE", "\u{1}basic_date"),
    ("ISO_OFFSET_DATE", "\u{1}offset_date"),
    ("ISO_ORDINAL_DATE", "\u{1}ordinal_date"),
    ("ISO_WEEK_DATE", "\u{1}week_date"),
    ("RFC_1123_DATE_TIME", "\u{1}rfc_1123"),
];

/// The pattern by which a text in one of the formats of [`ISO`] is read, if it is not the form the classes have themselves.
fn read_by(name: &str) -> Option<&str> {
    match name.strip_prefix('\u{1}') {
        None => Some(name),
        Some("date") => Some("uuuu-MM-dd[XXX]"),
        Some("offset_date") => Some("uuuu-MM-ddXXX"),
        Some("basic_date") => Some("uuuuMMdd[XX]"),
        Some("ordinal_date") => Some("uuuu-DDD[XXX]"),
        Some("rfc_1123") => Some(RFC_1123),
        Some(_) => None,
    }
}

/// Units of `ChronoUnit` of a fixed length, in seconds, and those of months (negative: the months).
const UNITS: [(&str, i64); 18] = [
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
    ("MILLENNIA", -12_000),
    ("ERAS", 0),
    ("FOREVER", 0),
    ("QUARTER_YEARS", -3),
    (WEEK_YEARS, -12),
];

/// The unit of the years that weeks are counted in.
const WEEK_YEARS: &str = "WEEK_BASED_YEARS";

fn no_field(name: &str) -> EsError {
    thrown(
        "unsupported_temporal_type_exception",
        format!("Unsupported field: {}", said_field(name)),
    )
}

fn no_unit(name: &str) -> EsError {
    thrown(
        "unsupported_temporal_type_exception",
        format!("Unsupported unit: {}", said_unit(name)),
    )
}

/// `ChronoUnit.toString`: `HalfDays`.
fn said_unit(name: &str) -> String {
    let word = |w: &str| w[..1].to_string() + &w[1..].to_lowercase();
    match name {
        "QUARTER_YEARS" => "QuarterYears".into(),
        n => n.split('_').map(word).collect(),
    }
}

/// `ChronoField.toString`: `DayOfMonth`.
fn said_field(name: &str) -> String {
    match name {
        "WEEK_OF_WEEK_BASED_YEAR" => "WeekOfWeekBasedYear".into(),
        n => said_unit(n).replace("Ampm", "AmPm"),
    }
}

fn unit(name: &str) -> EsResult<(i64, i64)> {
    let part = match name {
        "NANOS" => 1,
        "MICROS" => 1000,
        "MILLIS" => 1_000_000,
        _ => 0,
    };
    if matches!(name, "ERAS" | "FOREVER") {
        return Err(thrown(
            "unsupported_temporal_type_exception",
            format!("Unsupported unit: {}", said_unit(name)),
        ));
    }
    let long = UNITS.iter().find(|u| u.0 == name).map(|u| u.1);
    long.map(|l| (l, part)).ok_or_else(|| {
        thrown(
            "unsupported_temporal_type_exception",
            format!("Unsupported unit: {}", said_unit(name)),
        )
    })
}

const FIELDS: [&str; 34] = [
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
    "NANO_OF_DAY",
    "MICRO_OF_SECOND",
    "MICRO_OF_DAY",
    "MILLI_OF_DAY",
    "CLOCK_HOUR_OF_AMPM",
    "ALIGNED_DAY_OF_WEEK_IN_MONTH",
    "ALIGNED_DAY_OF_WEEK_IN_YEAR",
    "ALIGNED_WEEK_OF_MONTH",
    "ALIGNED_WEEK_OF_YEAR",
    "PROLEPTIC_MONTH",
    "YEAR_OF_ERA",
    "ERA",
    "OFFSET_SECONDS",
    "WEEK_OF_WEEK_BASED_YEAR",
    "QUARTER_OF_YEAR",
    "DAY_OF_QUARTER",
    "WEEK_BASED_YEAR",
];

/// The constants of `ChronoField` in the order of Java.
const JAVA_FIELDS: [&str; 30] = [
    "NANO_OF_SECOND",
    "NANO_OF_DAY",
    "MICRO_OF_SECOND",
    "MICRO_OF_DAY",
    "MILLI_OF_SECOND",
    "MILLI_OF_DAY",
    "SECOND_OF_MINUTE",
    "SECOND_OF_DAY",
    "MINUTE_OF_HOUR",
    "MINUTE_OF_DAY",
    "HOUR_OF_AMPM",
    "CLOCK_HOUR_OF_AMPM",
    "HOUR_OF_DAY",
    "CLOCK_HOUR_OF_DAY",
    "AMPM_OF_DAY",
    "DAY_OF_WEEK",
    "ALIGNED_DAY_OF_WEEK_IN_MONTH",
    "ALIGNED_DAY_OF_WEEK_IN_YEAR",
    "DAY_OF_MONTH",
    "DAY_OF_YEAR",
    "EPOCH_DAY",
    "ALIGNED_WEEK_OF_MONTH",
    "ALIGNED_WEEK_OF_YEAR",
    "MONTH_OF_YEAR",
    "PROLEPTIC_MONTH",
    "YEAR_OF_ERA",
    "YEAR",
    "ERA",
    "INSTANT_SECONDS",
    "OFFSET_SECONDS",
];

const STYLES: [&str; 6] = [
    "FULL",
    "FULL_STANDALONE",
    "SHORT",
    "SHORT_STANDALONE",
    "NARROW",
    "NARROW_STANDALONE",
];

/// The classes of `java.time` that are here.
const CLASSES: [&str; 22] = [
    "ChronoField",
    "ChronoUnit",
    "DateTimeFormatter",
    "DayOfWeek",
    "Duration",
    "Instant",
    "IsoFields",
    "LocalDate",
    "LocalDateTime",
    "LocalTime",
    "Locale",
    "Month",
    "OffsetDateTime",
    "Period",
    "TemporalAdjusters",
    "TextStyle",
    "Year",
    "YearMonth",
    "ZoneId",
    "ZoneOffset",
    "ZonedDateTime",
    "Clock",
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
            "NANO_OF_DAY" => s * NANOS + self.1 as i64,
            "MICRO_OF_SECOND" => self.1 as i64 / 1000,
            "MICRO_OF_DAY" => s * 1_000_000 + self.1 as i64 / 1000,
            "MILLI_OF_DAY" => s.saturating_mul(1000).saturating_add(self.1 as i64 / 1_000_000),
            "CLOCK_HOUR_OF_AMPM" => (s / 3600 + 11) % 12 + 1,
            "ALIGNED_DAY_OF_WEEK_IN_MONTH" => (d - 1) % 7 + 1,
            "ALIGNED_WEEK_OF_MONTH" => (d - 1) / 7 + 1,
            "ALIGNED_DAY_OF_WEEK_IN_YEAR" => (self.day() - days_from_civil(y, 1, 1)) % 7 + 1,
            "ALIGNED_WEEK_OF_YEAR" => (self.day() - days_from_civil(y, 1, 1)) / 7 + 1,
            "PROLEPTIC_MONTH" => y * 12 + m - 1,
            "YEAR_OF_ERA" => {
                if y > 0 {
                    y
                } else {
                    1 - y
                }
            }
            "ERA" => (y > 0) as i64,
            "DAY_OF_QUARTER" => self.day() - days_from_civil(y, (m - 1) / 3 * 3 + 1, 1) + 1,
            "WEEK_BASED_YEAR" => civil_from_days(self.day() - weekday(self.day()) + 3).0,
            "WEEK_OF_WEEK_BASED_YEAR" => {
                // (the week of its Thursday)
                let thursday = self.day() - weekday(self.day()) + 3;
                (thursday - days_from_civil(civil_from_days(thursday).0, 1, 1)) / 7 + 1
            }
            "QUARTER_OF_YEAR" => (m - 1) / 3 + 1,
            _ => return None,
        })
    }

    /// (what is added goes around, as in Java, which then looks at the year)
    fn plus_months(self, n: i64) -> EsResult<Wall> {
        let (y, m, d) = self.civil();
        let at = n.wrapping_add(y * 12 + m - 1);
        let (y, m) = (year(at.div_euclid(12))?, at.rem_euclid(12) + 1);
        Ok(self.on(y, m, d.min(month_len(y, m))))
    }

    /// The same day of the same week of another year of weeks; of the last one, if that year has fewer.
    fn in_week_year(self, to: i64) -> EsResult<Wall> {
        // (the 4th of January is in the first week)
        let first = |y: i64| {
            let fourth = days_from_civil(y, 1, 4);
            fourth - weekday(fourth)
        };
        let to = year(to)?;
        let weeks = (first(to + 1) - first(to)) / 7;
        let week = self.field("WEEK_OF_WEEK_BASED_YEAR").unwrap_or(1).min(weeks);
        let day = first(to) + (week - 1) * 7 + weekday(self.day());
        Ok(Wall(epoch_day(day)? * DAY + self.in_day(), self.1))
    }

    fn plus_years(self, n: i64) -> EsResult<Wall> {
        let (y, m, d) = self.civil();
        let y = year(y.wrapping_add(n))?;
        Ok(self.on(y, m, d.min(month_len(y, m))))
    }

    fn plus_days(self, n: i64) -> EsResult<Wall> {
        let to = self.day().checked_add(n).ok_or_else(long)?;
        let (y, _, d) = self.civil();
        if to > LAST_DAY && d.saturating_add(n) < 60 {
            year(y + 1)?;
        }
        Ok(Wall(epoch_day(to)? * DAY + self.in_day(), self.1))
    }

    /// So many nanoseconds later on the calendar.
    fn plus_nanos(self, n: i128) -> EsResult<Wall> {
        let all = n + self.in_day() as i128 * NANOS as i128 + self.1 as i128;
        let one = DAY as i128 * NANOS as i128;
        let days = i64::try_from(all.div_euclid(one)).map_err(|_| long())?;
        let rest = all.rem_euclid(one) as i64;
        let to = self.plus_days(days)?;
        Ok(Wall(to.day() * DAY + rest / NANOS, (rest % NANOS) as u32))
    }

    fn truncated(self, name: &str) -> EsResult<Wall> {
        let (len, part) = unit(name)?;
        let why = "Unit is too large to be used for truncation";
        Ok(match (len, part) {
            (0, p) => Wall(self.0, self.1 - self.1 % p as u32),
            (l, _) if l > 0 && l <= DAY => Wall(self.day() * DAY + self.in_day() / l * l, 0),
            _ => return Err(thrown("unsupported_temporal_type_exception", why)),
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

/// The nanoseconds as `ISO_LOCAL_TIME` prints them: as many digits as there are.
fn plain_fraction(n: u32) -> String {
    match n {
        0 => String::new(),
        n => format!(".{n:09}").trim_end_matches('0').to_string(),
    }
}

/// `CONSTANT_CASE` of a name.
fn shout(name: &str) -> String {
    name.to_uppercase()
}

/// The numbers among the arguments of a call as `long`.
fn numbers(a: &[V]) -> Vec<V> {
    let of = |v: &V| match (v, super::num::int(v)) {
        (V::Str(_) | V::Obj(_), _) | (_, None) => v.clone(),
        (_, Some(n)) => V::Int(n),
    };
    a.iter().map(of).collect()
}

fn leap(y: i64) -> bool {
    month_len(y, 2) == 29
}

/// A `Duration` of so many nanoseconds.
fn span_of(nanos: i128) -> EsResult<Time> {
    let one = NANOS as i128;
    let secs = i64::try_from(nanos.div_euclid(one)).map_err(|_| long())?;
    Ok(Time::Span(secs, nanos.rem_euclid(one) as u32))
}

/// The same of what `multipliedBy` and its like come to.
fn span_by(nanos: i128, times: i64) -> EsResult<Time> {
    let all = nanos.checked_mul(times as i128);
    if let Some(Ok(t)) = all.map(span_of) {
        return Ok(t);
    }
    let whole = |n: i128| super::num::Whole::parse(&n.to_string(), 10).unwrap_or_default();
    let all = whole(nanos).mul(&whole(times as i128))?;
    let why = format!("Exceeds capacity of Duration: {}", all.text(10));
    Err(thrown("arithmetic_exception", why))
}

/// `Duration.toString`
fn span_text(s: i64, n: u32) -> String {
    if (s, n) == (0, 0) {
        return "PT0S".into();
    }
    // (counted towards zero)
    let up = if s < 0 && n > 0 { s + 1 } else { s };
    let (h, m, sec) = (up / 3600, up % 3600 / 60, up % 60);
    let mut out = String::from("PT");
    if h != 0 {
        out += &format!("{h}H");
    }
    if m != 0 {
        out += &format!("{m}M");
    }
    if sec == 0 && n == 0 {
        return out;
    }
    let part = if s < 0 && n > 0 { NANOS as u32 - n } else { n };
    match s < 0 && n > 0 && sec == 0 {
        true => out += "-0",
        false => out += &sec.to_string(),
    }
    out + &plain_fraction(part) + "S"
}

/// `P1DT2H3M4.5S`; `None`: it is none.
fn read_span(s: &str) -> Option<EsResult<Time>> {
    let up = s.to_ascii_uppercase();
    let (minus, rest) = signed(&up);
    let rest = rest.strip_prefix('P')?;
    let (day, clock) = match rest.split_once('T') {
        Some((_, "")) => return None,
        Some((d, c)) => (d, c),
        None => (rest, ""),
    };
    if day.is_empty() && clock.is_empty() {
        return None;
    }
    let mut sum = 0i128;
    for (text, units) in [(day, "D"), (clock, "HMS")] {
        let (mut rest, mut units) = (text, units);
        while !rest.is_empty() {
            let i = rest.find(|c: char| c.is_ascii_alphabetic())?;
            let (n, u) = (&rest[..i], rest.as_bytes()[i] as char);
            units = &units[units.find(u)? + 1..];
            rest = &rest[i + 1..];
            let (neg, digits) = signed(n);
            let (whole, part) = match digits.split_once(['.', ',']) {
                Some((w, p)) if u == 'S' && p.len() <= 9 => (w, p),
                Some(_) => return None,
                None => (digits, ""),
            };
            if whole.is_empty() || !whole.bytes().chain(part.bytes()).all(|c| c.is_ascii_digit()) {
                return None;
            }
            let long = match u {
                'D' => DAY,
                'H' => 3600,
                'M' => 60,
                _ => 1,
            };
            let part: i128 = format!("{part:0<9}").parse().ok()?;
            let Ok(n) = whole.parse::<i64>() else {
                let what = match u {
                    'D' => "days",
                    'H' => "hours",
                    'M' => "minutes",
                    _ => "seconds",
                };
                let why = format!("Text cannot be parsed to a Duration: {what}");
                return Some(Err(thrown("date_time_parse_exception", why)));
            };
            let n = n as i128 * long as i128 * NANOS as i128 + part;
            sum += if neg { -n } else { n };
        }
    }
    let of = span_of(if minus { -sum } else { sum });
    Some(of.map_err(|_| {
        thrown(
            "date_time_parse_exception",
            "Text cannot be parsed to a Duration: overflow",
        )
    }))
}

fn signed(s: &str) -> (bool, &str) {
    match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    }
}

/// `P1Y2M3W4D`
fn read_period(s: &str) -> Option<Time> {
    let up = s.to_ascii_uppercase();
    let (minus, rest) = signed(&up);
    let mut rest = rest.strip_prefix('P').filter(|r| !r.is_empty())?;
    let (mut units, mut of) = ("YMWD", [0i64; 4]);
    while !rest.is_empty() {
        let i = rest.find(|c: char| c.is_ascii_alphabetic())?;
        let u = rest.as_bytes()[i] as char;
        units = &units[units.find(u)? + 1..];
        let n = rest[..i].parse::<i32>().ok()? as i64;
        of["YMWD".find(u)?] = if minus { -n } else { n };
        rest = &rest[i + 1..];
    }
    Some(Time::Period(of[0], of[1], of[2] * 7 + of[3]))
}

/// So many years more or less. (It goes around, and is looked at then. Of the least `long` Java first takes its largest.)
fn later(y: i64, sign: i64, n: i64) -> i64 {
    match (sign, n) {
        (-1, i64::MIN) => y.wrapping_add(i64::MAX),
        _ => y.wrapping_add(sign * n),
    }
}

/// `Period.between`
fn period(x: i64, y: i64) -> Time {
    let ((ay, am, ad), (by, bm, bd)) = (civil_from_days(x), civil_from_days(y));
    let mut months = by * 12 + bm - ay * 12 - am;
    let mut days = bd - ad;
    if months > 0 && days < 0 {
        months -= 1;
        let from = Wall(x * DAY, 0).plus_months(months).map_or(x, |w| w.day());
        days = y - from;
    } else if months < 0 && days > 0 {
        months += 1;
        days -= month_len(by, bm);
    }
    Time::Period(months / 12, months % 12, days)
}

/// The nanoseconds from one point in time to another.
fn apart(x: &Time, y: &Time) -> EsResult<i128> {
    let at = |t: &Time| match t {
        Time::Zoned(s, n, ..) | Time::Instant(s, n) | Time::Offset(s, n, _) | Time::Local(s, n) => Some((*s, *n)),
        Time::Clock(n) => Some((n / NANOS, (n % NANOS) as u32)),
        _ => None,
    };
    match (at(x), at(y)) {
        (Some(x), Some(y)) => Ok((y.0 - x.0) as i128 * NANOS as i128 + y.1 as i128 - x.1 as i128),
        _ => Err(thrown(
            "unsupported_temporal_type_exception",
            "Unsupported unit: Seconds",
        )),
    }
}

/// Reads a text as a value of `class`, by a pattern or the way ISO 8601 writes one.
fn read(class: &str, s: &str, pattern: Option<&str>) -> EsResult<Time> {
    let bad = |at: usize| {
        thrown(
            "date_time_parse_exception",
            format!("Text '{s}' could not be parsed at index {at}"),
        )
    };
    let of = |w: Wall, zone: Option<Zone>| -> EsResult<Time> {
        Ok(match (class, zone) {
            ("LocalDate", _) => Time::Date(w.day()),
            ("LocalTime", _) => Time::Clock(w.in_day() * NANOS + w.1 as i64),
            ("LocalDateTime", _) => Time::Local(w.0, w.1),
            ("YearMonth", _) => Time::YearMonth(w.civil().0 * 12 + w.civil().1 - 1),
            ("Year", _) => Time::Year(w.civil().0),
            ("OffsetDateTime", Some(Zone::Fixed(o))) => Time::Offset(0, 0, o).moved(w),
            ("ZonedDateTime", Some(z)) => Time::Zoned(0, 0, z, Id::Offset).moved(w),
            _ => {
                return Err(thrown(
                    "date_time_parse_exception",
                    format!(
                        "Text '{s}' could not be parsed: Unable to obtain {class} from TemporalAccessor: {{}},ISO \
                         resolved to {}{}{} of type java.time.format.Parsed",
                        w.date_text(),
                        if w.in_day() == 0 && w.1 == 0 { "" } else { "T" },
                        if w.in_day() == 0 && w.1 == 0 {
                            String::new()
                        } else {
                            w.clock_text()
                        },
                    ),
                ))
            }
        })
    };
    if let Some(p) = pattern {
        let items = crate::datefmt::parts(p).map_err(|e| thrown("illegal_argument_exception", e))?;
        let gmt = s
            .strip_suffix(" GMT")
            .filter(|_| p == RFC_1123)
            .map(|t| format!("{t} +0000"));
        let text = gmt.as_deref().unwrap_or(s);
        let m = crate::datefmt::parse(&items, text, crate::datefmt::Widths::Exact, 1970)
            .filter(|m| m.agrees)
            .ok_or_else(|| bad(0))?;
        let (day, clock) = (m.day == Some(Unit::Day), m.clock);
        let has = match class {
            "LocalDate" => day,
            "LocalTime" => clock,
            "YearMonth" => matches!(m.day, Some(Unit::Day | Unit::Month)),
            "Year" => m.day.is_some(),
            _ => day && clock,
        };
        if !has {
            return Err(thrown(
                "date_time_parse_exception",
                format!("Text '{s}' could not be parsed: Unable to obtain {class} from TemporalAccessor"),
            ));
        }
        let nanos = m.local.rem_euclid(1000) * 1_000_000 + i64::from(m.rest);
        let w = Wall(m.local.div_euclid(1000), nanos as u32);
        return of(w, m.zone);
    }
    // (four digits, or up to ten after a sign, which a year of four has only if it is before the year 0)
    let written = |t: &str| -> Option<i64> {
        let (digits, sign) = match t.as_bytes().first()? {
            b'-' => (&t[1..], -1),
            b'+' => (&t[1..], 1),
            _ => (t, 0),
        };
        let fits = match sign {
            0 => digits.len() == 4,
            1 => (5..=10).contains(&digits.len()),
            _ => (4..=10).contains(&digits.len()),
        };
        let n = digits.parse::<i64>().ok()?;
        let plain = digits.bytes().all(|c| c.is_ascii_digit()) && (sign >= 0 || n > 0);
        (fits && plain).then(|| if sign < 0 { -n } else { n })
    };
    let near = |y: i64| {
        year(y).map_err(|e| {
            thrown(
                "date_time_parse_exception",
                format!("Text '{s}' could not be parsed: {}", e.reason),
            )
        })
    };
    let part = |t: &str, len: usize| match t.len() == len && t.bytes().all(|c| c.is_ascii_digit()) {
        true => t.parse::<i64>().ok(),
        false => None,
    };
    let unparsed = |at: usize| {
        thrown(
            "date_time_parse_exception",
            format!("Text '{s}' could not be parsed, unparsed text found at index {at}"),
        )
    };
    match class {
        "YearMonth" => {
            // (a sign may stand before the year)
            let at = s.get(1..).and_then(|r| r.find('-')).ok_or_else(|| bad(s.len()))? + 1;
            let y = written(&s[..at]).ok_or_else(|| bad(0))?;
            let m = s
                .get(at + 1..at + 3)
                .and_then(|m| part(m, 2))
                .ok_or_else(|| bad(at + 1))?;
            return match m {
                _ if s.len() > at + 3 => Err(unparsed(at + 3)),
                1..=12 => Ok(Time::YearMonth(near(y)? * 12 + m - 1)),
                _ => Err(bad(at + 1)),
            };
        }
        "Year" => return near(written(s).ok_or_else(|| bad(0))?).map(Time::Year),
        _ => {}
    }
    // `2020-01-02T03:04:05.123456789+02:00[Europe/Paris]`
    let (body, region) = match s.strip_suffix(']').and_then(|b| b.split_once('[')) {
        Some((b, z)) if class == "ZonedDateTime" => (b, Some(z)),
        Some((b, _)) => return Err(unparsed(b.len())),
        None => (s, None),
    };
    let (date, clock) = match class {
        "LocalTime" => ("1970-01-01", Some(body)),
        "LocalDate" => (body, None),
        _ => match body.split_once(['T', 't']) {
            Some((d, c)) => (d, Some(c)),
            None => return Err(bad(body.len().min(10))),
        },
    };
    let mut fields = date.rsplitn(3, '-');
    let (d, m, y) = (fields.next(), fields.next(), fields.next());
    let (Some(d), Some(m), Some(y)) = (
        d.and_then(|d| part(d, 2)),
        m.and_then(|m| part(m, 2)),
        y.and_then(written),
    ) else {
        return Err(bad(0));
    };
    let not = |what: String| {
        thrown(
            "date_time_parse_exception",
            format!("Text '{s}' could not be parsed: {what}"),
        )
    };
    let y = match class {
        "Instant" => y.clamp(-YEARS - 1, YEARS + 1),
        _ => near(y)?,
    };
    if !(1..=12).contains(&m) {
        return Err(not(format!("Invalid value for MonthOfYear (valid values 1 - 12): {m}")));
    }
    if !(1..=31).contains(&d) {
        return Err(not(format!(
            "Invalid value for DayOfMonth (valid values 1 - 28/31): {d}"
        )));
    }
    if d > month_len(y, m) {
        return Err(not(match d {
            29 => format!("Invalid date 'February 29' as '{y}' is not a leap year"),
            _ => format!("Invalid date '{} {d}'", MONTHS[m as usize - 1].to_uppercase()),
        }));
    }
    let day = days_from_civil(y, m, d);
    let Some(clock) = clock else {
        return of(Wall(day * DAY, 0), None);
    };
    let zone_at = clock.find(['Z', 'z', '+', '-']).unwrap_or(clock.len());
    let (time, zone) = clock.split_at(zone_at);
    let start = s.len() - clock.len();
    let wants_zone = matches!(class, "ZonedDateTime" | "OffsetDateTime" | "Instant");
    if !zone.is_empty() && !wants_zone {
        return Err(unparsed(start + zone_at));
    }
    let (time, nanos) = match time.split_once('.') {
        Some((t, n)) if n.len() <= 9 && n.bytes().all(|c| c.is_ascii_digit()) => {
            (t, format!("{n:0<9}").parse::<u32>().unwrap_or(0))
        }
        Some((t, _)) => return Err(bad(start + t.len())),
        None => (time, 0),
    };
    let hms: Vec<Option<i64>> = time.split(':').map(|p| part(p, 2)).collect();
    let end = start + time.len();
    let (h, mi, sec) = match hms[..] {
        // (an instant has its seconds, and parts of a second come after whole ones)
        [Some(_), Some(_)] if class == "Instant" => return Err(bad(end)),
        [Some(_), Some(_)] if end < start + zone_at => {
            return Err(if wants_zone { bad(end) } else { unparsed(end) });
        }
        [Some(h), Some(m)] => (h, m, 0),
        [Some(h), Some(m), Some(s)] => (h, m, s),
        _ => return Err(bad(start)),
    };
    // (an instant may be at the end of a day, and in a second that was put in)
    let (day, h, sec) = match (class, h, mi, sec, nanos) {
        ("Instant", 24, 0, 0, 0) => (day + 1, 0, 0),
        ("Instant", 23, 59, 60, _) => (day, h, 59),
        _ => (day, h, sec),
    };
    for (name, n, most) in [
        ("HourOfDay", h, 23),
        ("MinuteOfHour", mi, 59),
        ("SecondOfMinute", sec, 59),
    ] {
        if n > most {
            return Err(not(format!("Invalid value for {name} (valid values 0 - {most}): {n}")));
        }
    }
    let w = Wall(day * DAY + h * 3600 + mi * 60 + sec, nanos);
    let zone = match zone {
        "" if wants_zone => return Err(bad(s.len())),
        "" => None,
        "z" => Some(Zone::UTC),
        z => Some(Zone::written(z).ok_or_else(|| bad(start + zone_at))?),
    };
    if class == "Instant" {
        let o = zone.map_or(0, |z| z.offset_at(0));
        return Ok(Time::Instant(w.0 - o / 1000, w.1));
    }
    if let Some(r) = region {
        let (z, offset) = self::zone(r)?;
        // (the offset tells the moment, the region only how it is shown)
        if let Some(written) = zone {
            return Ok(Time::Zoned(w.0 - written.offset_at(0) / 1000, w.1, z, offset));
        }
        return Ok(Time::Zoned(0, 0, z, offset).moved(w));
    }
    of(w, zone)
}

/// A zone by its name, and its id.
pub fn zone(name: &str) -> EsResult<(Zone, Id)> {
    let z = Zone::parse(name).ok_or_else(|| {
        match name.contains(|c: char| !c.is_ascii_alphanumeric() && !"/_+-:~.".contains(c)) {
            true => err(format!("Invalid ID for region-based ZoneId, invalid format: {name}")),
            false => thrown("zone_rules_exception", format!("Unknown time-zone ID: {name}")),
        }
    })?;
    Ok((z, Id::of(name)))
}

/// The instant of a wall clock in a zone. (That of a far one is as if it was in a year the milliseconds of which are a
/// `long`.)
fn utc(z: &Zone, local: i64) -> i64 {
    let near = local.clamp(-FAR, FAR);
    local - (near - z.to_utc(near * 1000).div_euclid(1000))
}

/// As [`utc`]: of a time that is there twice the one with this offset (in milliseconds).
fn utc_near(z: &Zone, local: i64, offset: i64) -> i64 {
    match (-FAR..=FAR).contains(&local) {
        true => z.to_utc_near(local * 1000, offset).div_euclid(1000),
        false => utc(z, local),
    }
}

/// The later one of a time that is there twice.
fn utc_later(z: &Zone, local: i64) -> i64 {
    let first = utc(z, local);
    // (the clocks go back by hours at most)
    let after = z.offset_at(first.saturating_add(DAY / 4).saturating_mul(1000));
    let later = utc_near(z, local, after);
    first.max(later)
}

/// The seconds that are a `long` as milliseconds.
const FAR: i64 = i64::MAX / 1000 - DAY;

impl Time {
    /// As Java has it, or its error: every value a script gets went through here.
    fn fits(self) -> EsResult<Time> {
        let int = |n: i64| {
            let fits = i32::try_from(n).map(drop);
            fits.map_err(|_| thrown("arithmetic_exception", "integer overflow"))
        };
        match &self {
            Time::Instant(s, _) if !(FIRST_INSTANT..=LAST_INSTANT).contains(s) => {
                return Err(err("Instant exceeds minimum or maximum instant"))
            }
            Time::Date(d) => drop(epoch_day(*d)?),
            // (the offset is less than a day)
            Time::Zoned(s, ..) | Time::Offset(s, ..) | Time::Local(s, _) => {
                let day = s.div_euclid(DAY);
                let day = match day > FIRST_DAY && day < LAST_DAY {
                    true => day,
                    false => self.wall().map_or(day, Wall::day),
                };
                epoch_day(day)?;
            }
            Time::YearMonth(m) => drop(year(m.div_euclid(12))?),
            Time::Year(y) => drop(year(*y)?),
            Time::Period(y, m, d) => [y, m, d].into_iter().try_for_each(|n| int(*n))?,
            _ => {}
        }
        Ok(self)
    }

    /// The value of a date field.
    pub fn of_millis(ms: i64) -> Time {
        Time::Zoned(
            ms.div_euclid(1000),
            (ms.rem_euclid(1000) * 1_000_000) as u32,
            Zone::UTC,
            Id::Offset,
        )
    }

    fn name(class: &'static str, name: &str, of: &[&'static str]) -> Option<V> {
        let n = of.iter().find(|n| **n == name)?;
        Some(V::time(Time::Name(class, n)))
    }

    /// `ChronoUnit.DAYS` and the like; `None`: there is no such constant.
    pub fn constant(class: &str, name: &str) -> Option<V> {
        let places = |of: &[&str]| of.iter().position(|d| shout(d) == name).map(|i| i as u8);
        match class {
            "ChronoUnit" => Time::name(
                UNIT,
                name,
                &UNITS.map(|u| u.0).as_slice()[..16]
                    .iter()
                    .copied()
                    .filter(|u| *u != "QUARTER_YEARS")
                    .chain(["FOREVER"])
                    .collect::<Vec<_>>(),
            ),
            "ChronoField" => Time::name(FIELD, name, &FIELDS[..30]),
            "IsoFields" => match name {
                "QUARTER_YEARS" => Some(V::time(Time::Name(UNIT, "QUARTER_YEARS"))),
                "WEEK_BASED_YEARS" => Some(V::time(Time::Name(UNIT, WEEK_YEARS))),
                _ => Time::name(FIELD, name, &FIELDS[30..]),
            },
            "TextStyle" => Time::name(STYLE, name, &STYLES),
            "Locale" => Time::name(LOCALE, name, &["ROOT", "ENGLISH", "US", "UK"]),
            "Duration" if name == "ZERO" => Some(V::time(Time::Span(0, 0))),
            "Period" if name == "ZERO" => Some(V::time(Time::Period(0, 0, 0))),
            "Instant" => match name {
                "EPOCH" => Some(V::time(Time::Instant(0, 0))),
                "MIN" => Some(V::time(Time::Instant(FIRST_INSTANT, 0))),
                "MAX" => Some(V::time(Time::Instant(LAST_INSTANT, NANOS as u32 - 1))),
                _ => None,
            },
            "LocalDate" => match name {
                "EPOCH" => Some(V::time(Time::Date(0))),
                "MIN" => Some(V::time(Time::Date(FIRST_DAY))),
                "MAX" => Some(V::time(Time::Date(LAST_DAY))),
                _ => None,
            },
            "LocalDateTime" | "OffsetDateTime" => {
                let (w, offset) = match name {
                    "MIN" => (Wall(FIRST_DAY * DAY, 0), 18),
                    "MAX" => (Wall(LAST_DAY * DAY + DAY - 1, NANOS as u32 - 1), -18),
                    _ => return None,
                };
                Some(V::time(match class {
                    "LocalDateTime" => Time::Local(w.0, w.1),
                    _ => Time::Offset(0, 0, offset * 3_600_000).moved(w),
                }))
            }
            "Year" => match name {
                "MIN_VALUE" => Some(V::I32(-YEARS as i32)),
                "MAX_VALUE" => Some(V::I32(YEARS as i32)),
                _ => None,
            },
            "LocalTime" => match name {
                "MIDNIGHT" | "MIN" => Some(V::time(Time::Clock(0))),
                "NOON" => Some(V::time(Time::Clock(DAY / 2 * NANOS))),
                "MAX" => Some(V::time(Time::Clock(DAY * NANOS - 1))),
                _ => None,
            },
            "DayOfWeek" => places(&DAYS).map(|i| V::time(Time::Weekday(i))),
            "Month" => places(&MONTHS).map(|i| V::time(Time::Month(i))),
            "ZoneOffset" => match name {
                "UTC" => Some(V::time(Time::Zone(Zone::UTC, Id::Offset))),
                "MIN" => Some(V::time(Time::Zone(Zone::Fixed(-18 * 3_600_000), Id::Offset))),
                "MAX" => Some(V::time(Time::Zone(Zone::Fixed(18 * 3_600_000), Id::Offset))),
                _ => None,
            },
            "DateTimeFormatter" => {
                let f = match name {
                    "ISO_INSTANT" => None,
                    "ISO_LOCAL_DATE" => Some("uuuu-MM-dd"),
                    n => Some(ISO.iter().find(|i| i.0 == n)?.1),
                };
                Some(V::time(Time::Format(f.map(Rc::from))))
            }
            _ => None,
        }
    }

    /// The static methods of the classes; `None`: there is no such one.
    pub fn made(class: &str, name: &str, a: &[V]) -> EsResult<Option<V>> {
        let whole = numbers(a);
        let a = &whole[..];
        let int = |i: usize| match a.get(i) {
            Some(V::Int(n)) => *n,
            _ => 0,
        };
        // (the offset that is preferred may be none)
        let a = match (name, a) {
            ("ofLocal", [l, z, V::Null]) if !matches!(l, V::Null) && !matches!(z, V::Null) => &a[..2],
            _ => a,
        };
        // (a class that is not here is not to answer as if its value was wrong)
        if !CLASSES.contains(&class) {
            return Ok(None);
        }
        if a.iter().any(|v| matches!(v, V::Null)) {
            return Err(thrown("null_pointer_exception", NO_REASON));
        }
        let within = valid;
        let day = |y: i64, m: i64, d: i64| -> EsResult<i64> {
            year(y)?;
            within("MonthOfYear", m, 1, 12)?;
            if !(1..=31).contains(&d) {
                return Err(err(format!(
                    "Invalid value for DayOfMonth (valid values 1 - 28/31): {d}"
                )));
            }
            if d > month_len(y, m) {
                return Err(err(match d {
                    29 => format!("Invalid date 'February 29' as '{y}' is not a leap year"),
                    d => format!("Invalid date '{} {d}'", MONTHS[m as usize - 1].to_uppercase()),
                }));
            }
            Ok(days_from_civil(y, m, d))
        };
        let clock = |h: i64, m: i64, s: i64, n: i64| -> EsResult<i64> {
            within("HourOfDay", h, 0, 23)?;
            within("MinuteOfHour", m, 0, 59)?;
            within("SecondOfMinute", s, 0, 59)?;
            within("NanoOfSecond", n, 0, NANOS - 1)?;
            Ok((h * 3600 + m * 60 + s) * NANOS + n)
        };
        let joined = |day: i64, nanos: i64| Wall(day * DAY + nanos / NANOS, (nanos % NANOS) as u32);
        let at = |w: Wall, z: &Zone, o: Id| Time::Zoned(0, 0, z.clone(), o).moved(w);
        let offset = |z: &Time| match z {
            Time::Zone(Zone::Fixed(ms), _) => *ms,
            _ => 0,
        };
        let span = |secs: i128, nanos: i128| span_of(secs * NANOS as i128 + nanos);
        // (of a class that is not here the general branches would say what is not true)
        const READ: [&str; 18] = [
            "ChronoField",
            "ChronoUnit",
            "DayOfWeek",
            "Duration",
            "Instant",
            "IsoFields",
            "LocalDate",
            "LocalDateTime",
            "LocalTime",
            "Month",
            "OffsetDateTime",
            "Period",
            "TextStyle",
            "Year",
            "YearMonth",
            "ZoneId",
            "ZoneOffset",
            "ZonedDateTime",
        ];
        if matches!(name, "from" | "parse" | "valueOf") && !READ.contains(&class) {
            return Ok(None);
        }
        let out = match (class, name, a) {
            ("ZoneId" | "ZoneOffset", "of", [V::Str(s), ..]) => {
                if class == "ZoneOffset" && !(s.starts_with(['+', '-']) || &**s == "Z") {
                    return Err(err(format!("Invalid ID for ZoneOffset, invalid format: {s}")));
                }
                let (z, offset) = zone(s)?;
                Time::Zone(z, offset)
            }
            ("ZoneId", "systemDefault", []) => Time::Zone(Zone::UTC, Id::UTC),
            ("ZoneOffset", _, [V::Int(h), ..]) if name.starts_with("of") => {
                let (m, s) = (int(1), int(2));
                let secs = match name {
                    "ofTotalSeconds" => *h,
                    _ => {
                        for (what, n, most) in [("hours", *h, 18), ("minutes", m, 59), ("seconds", s, 59)] {
                            if !(-most..=most).contains(&n) {
                                return Err(err(format!(
                                    "Zone offset {what} not in valid range: value {n} is not in the range -{most} to \
                                     {most}"
                                )));
                            }
                        }
                        let sign = match h.signum() {
                            1 if m < 0 || s < 0 => "be positive because hours is positive",
                            -1 if m > 0 || s > 0 => "be negative because hours is negative",
                            0 if m * s < 0 => "have the same sign",
                            _ => "",
                        };
                        if !sign.is_empty() {
                            return Err(err(format!("Zone offset minutes and seconds must {sign}")));
                        }
                        h * 3600 + m * 60 + s
                    }
                };
                if secs.abs() > 18 * 3600 {
                    return Err(err("Zone offset not in valid range: -18:00 to +18:00"));
                }
                Time::Zone(Zone::Fixed(secs * 1000), Id::Offset)
            }
            ("Instant", "ofEpochMilli", [_]) => {
                let ms = int(0);
                Time::Instant(ms.div_euclid(1000), (ms.rem_euclid(1000) * 1_000_000) as u32)
            }
            ("Instant", "ofEpochSecond", _) => {
                let secs = int(0).checked_add(int(1).div_euclid(NANOS)).ok_or_else(long)?;
                Time::Instant(secs, int(1).rem_euclid(NANOS) as u32)
            }
            ("ZonedDateTime", "of", [.., V::Time(z)]) => {
                let Time::Zone(z, o) = &**z else { return Ok(None) };
                let w = match a {
                    [V::Time(l), _] => l.wall().ok_or_else(too_far)?,
                    [V::Time(d), V::Time(t), _] => match (&**d, &**t) {
                        (Time::Date(d), Time::Clock(n)) => joined(*d, *n),
                        _ => return Ok(None),
                    },
                    _ => joined(day(int(0), int(1), int(2))?, clock(int(3), int(4), int(5), int(6))?),
                };
                at(w, z, *o)
            }
            ("ZonedDateTime", "ofLocal" | "ofStrict", [V::Time(l), ..]) => {
                let z = a.iter().find_map(|v| match v {
                    V::Time(t) => match &**t {
                        Time::Zone(z, o) if *o != Id::Offset || name == "ofLocal" => Some((z.clone(), *o)),
                        _ => None,
                    },
                    _ => None,
                });
                let (Some((z, o)), Some(w)) = (z, l.wall()) else {
                    return Ok(None);
                };
                let wanted = match a {
                    [_, V::Time(of), V::Time(by)] => match (name, &**of, &**by) {
                        ("ofLocal", _, Time::Zone(by, _)) => Some(by.offset_at(0)),
                        ("ofStrict", Time::Zone(by, Id::Offset), _) => Some(by.offset_at(0)),
                        _ => None,
                    },
                    _ => None,
                };
                if let (Some(by), "ofStrict") = (wanted, name) {
                    let first = utc(&z, w.0);
                    let there = Time::Zoned(first, w.1, z.clone(), o).wall().map(|t| t.0);
                    let at = Time::Local(w.0, w.1).text();
                    let of = o.text(&z);
                    if there != Some(w.0) {
                        return Err(err(format!(
                            "LocalDateTime '{at}' does not exist in zone '{of}' due to a gap in the local time-line, \
                             typically caused by daylight savings"
                        )));
                    }
                    if z.offset_at((w.0 - by / 1000).saturating_mul(1000)) != by {
                        return Err(err(format!(
                            "ZoneOffset '{}' is not valid for LocalDateTime '{at}' in zone '{of}'",
                            Zone::Fixed(by).offset_text(0)
                        )));
                    }
                }
                match wanted {
                    Some(by) => Time::Zoned(utc_near(&z, w.0, by), w.1, z, o),
                    None => at(w, &z, o),
                }
            }
            ("ZonedDateTime" | "LocalDateTime" | "OffsetDateTime", "ofInstant", [V::Time(t), .., V::Time(z)]) => {
                let (Time::Zone(z, o), Some(w)) = (
                    &**z,
                    t.wall().or(match &**t {
                        Time::Instant(s, n) => Some(Wall(*s, *n)),
                        _ => None,
                    }),
                ) else {
                    return Ok(None);
                };
                let zoned = match a {
                    [_, V::Time(by), _] => Time::Zoned(w.0 - offset(by) / 1000, w.1, z.clone(), *o),
                    _ => Time::Zoned(w.0, w.1, z.clone(), *o),
                };
                match class {
                    "ZonedDateTime" => zoned,
                    "LocalDateTime" => zoned.wall().map_or(Time::Local(0, 0), |w| Time::Local(w.0, w.1)),
                    _ => Time::Offset(w.0, w.1, z.offset_at(w.0.saturating_mul(1000))),
                }
            }
            ("OffsetDateTime", "of", [.., V::Time(z)]) => {
                let w = match a {
                    [V::Time(l), _] => l.wall().ok_or_else(too_far)?,
                    [V::Time(d), V::Time(t), _] => match (&**d, &**t) {
                        (Time::Date(d), Time::Clock(n)) => joined(*d, *n),
                        _ => return Ok(None),
                    },
                    _ => joined(day(int(0), int(1), int(2))?, clock(int(3), int(4), int(5), int(6))?),
                };
                Time::Offset(0, 0, offset(z)).moved(w)
            }
            ("DateTimeFormatter", "ofPattern", [V::Str(p), ..]) => {
                crate::datefmt::parts(p).map_err(|e| thrown("illegal_argument_exception", e))?;
                Time::Format(Some(p.clone()))
            }
            ("Duration" | "Period", "parse", [V::Str(s)]) => {
                let bad = || {
                    let what = if class == "Period" { "Period" } else { "Duration" };
                    thrown(
                        "date_time_parse_exception",
                        format!("Text cannot be parsed to a {what}"),
                    )
                };
                match class {
                    "Period" => read_period(s).ok_or_else(bad)?,
                    _ => read_span(s).ok_or_else(bad)??,
                }
            }
            (_, "parse", [V::Str(s), rest @ ..]) => {
                let format = match rest {
                    [V::Time(f)] => match &**f {
                        Time::Format(p) => p.as_deref().and_then(read_by).map(Rc::<str>::from),
                        _ => return Ok(None),
                    },
                    _ => None,
                };
                read(class, s, format.as_deref())?
            }
            ("LocalDate", "of", [y, V::Time(m), d]) => match (&**m, y, d) {
                (Time::Month(m), V::Int(y), V::Int(d)) => Time::Date(day(*y, *m as i64 + 1, *d)?),
                _ => return Ok(None),
            },
            ("LocalDate", "of", [_, _, _]) => Time::Date(day(int(0), int(1), int(2))?),
            ("LocalDate", "ofEpochDay", [_]) => Time::Date(int(0)),
            ("LocalDate", "ofYearDay", [_, _]) => {
                within("DayOfYear", int(1), 1, 366)?;
                let first = day(int(0), 1, 1)?;
                if int(1) > days_from_civil(int(0) + 1, 1, 1) - first {
                    return Err(err(format!(
                        "Invalid date 'DayOfYear 366' as '{}' is not a leap year",
                        int(0)
                    )));
                }
                Time::Date(first + int(1) - 1)
            }
            ("LocalDateTime", "of", [V::Time(d), V::Time(t)]) => match (&**d, &**t) {
                (Time::Date(d), Time::Clock(n)) => {
                    let w = joined(*d, *n);
                    Time::Local(w.0, w.1)
                }
                _ => return Ok(None),
            },
            ("LocalDateTime", "of", [_, _, _, _, _, ..]) => {
                let w = joined(day(int(0), int(1), int(2))?, clock(int(3), int(4), int(5), int(6))?);
                Time::Local(w.0, w.1)
            }
            ("LocalDateTime", "ofEpochSecond", [_, _, V::Time(z)]) => Time::Local(
                int(0).wrapping_add(offset(z) / 1000),
                within("NanoOfSecond", int(1), 0, NANOS - 1)? as u32,
            ),
            ("LocalTime", "of", [_, _, ..]) => Time::Clock(clock(int(0), int(1), int(2), int(3))?),
            ("LocalTime", "ofSecondOfDay", [_]) => Time::Clock(within("SecondOfDay", int(0), 0, DAY - 1)? * NANOS),
            ("LocalTime", "ofNanoOfDay", [_]) => Time::Clock(within("NanoOfDay", int(0), 0, DAY * NANOS - 1)?),
            ("DayOfWeek" | "Month", "of", [_]) => {
                let (n, of) = (int(0), if class == "Month" { 12 } else { 7 });
                if n < 1 || n > of {
                    let what = if class == "Month" { "MonthOfYear" } else { "DayOfWeek" };
                    return Err(err(format!("Invalid value for {what}: {n}")));
                }
                match class {
                    "Month" => Time::Month(n as u8 - 1),
                    _ => Time::Weekday(n as u8 - 1),
                }
            }
            (_, "valueOf", [V::Str(s)]) => match Time::constant(class, s) {
                Some(v) => return Ok(Some(v)),
                None => {
                    let of = match class {
                        "ChronoUnit" => UNIT.to_string(),
                        "ChronoField" => FIELD.to_string(),
                        "TextStyle" => STYLE.to_string(),
                        c => format!("java.time.{c}"),
                    };
                    return Err(thrown(
                        "illegal_argument_exception",
                        format!("No enum constant {of}.{s}"),
                    ));
                }
            },
            ("DayOfWeek" | "Month", "values", []) => {
                let l = match class {
                    "Month" => (0..12).map(|i| V::time(Time::Month(i))).collect(),
                    _ => (0..7).map(|i| V::time(Time::Weekday(i))).collect(),
                };
                return Ok(Some(super::lib::array_of(&format!("java.time.{class}"), l)));
            }
            (_, "from", [V::Time(t)]) => match t.converted(class)? {
                Some(t) => t,
                None => {
                    return Err(err(format!(
                        "Unable to obtain {class} from TemporalAccessor: {} of type {}",
                        t.text(),
                        t.type_name()
                    )))
                }
            },
            ("Duration", "between", [V::Time(x), V::Time(y)]) => span_of(apart(x, y)?)?,
            ("Duration", "of", [_, V::Time(u)]) => match &**u {
                Time::Name(UNIT, u) => {
                    let (len, part) = unit(u)?;
                    if !(0..=DAY).contains(&len) {
                        return Err(thrown(
                            "unsupported_temporal_type_exception",
                            "Unit must not have an estimated duration",
                        ));
                    }
                    span(int(0) as i128 * len as i128, int(0) as i128 * part as i128)?
                }
                _ => return Ok(None),
            },
            ("Duration", "ofSeconds", _) => span(int(0) as i128, int(1) as i128)?,
            ("Duration", _, [_]) if name.starts_with("of") => {
                let n = int(0) as i128;
                match name {
                    "ofDays" => span(n * DAY as i128, 0),
                    "ofHours" => span(n * 3600, 0),
                    "ofMinutes" => span(n * 60, 0),
                    "ofMillis" => span(0, n * 1_000_000),
                    _ => span(0, n),
                }?
            }
            ("Period", "of", _) => Time::Period(int(0), int(1), int(2)),
            ("Period", "ofYears", _) => Time::Period(int(0), 0, 0),
            ("Period", "ofMonths", _) => Time::Period(0, int(0), 0),
            ("Period", "ofWeeks", _) => Time::Period(0, 0, int(0) * 7),
            ("Period", "ofDays", _) => Time::Period(0, 0, int(0)),
            ("Period", "between", [V::Time(x), V::Time(y)]) => match (&**x, &**y) {
                (Time::Date(x), Time::Date(y)) => period(*x, *y),
                _ => return Ok(None),
            },
            ("YearMonth", "of", [V::Int(y), m]) => match m {
                V::Time(m) => match &**m {
                    Time::Month(m) => Time::YearMonth(year(*y)? * 12 + *m as i64),
                    _ => return Ok(None),
                },
                _ => Time::YearMonth(year(*y)? * 12 + within("MonthOfYear", int(1), 1, 12)? - 1),
            },
            ("Year", "of", [V::Int(y)]) => Time::Year(year(*y)?),
            ("Year", "isLeap", [V::Int(y)]) => return Ok(Some(V::Bool(leap(*y)))),
            ("TemporalAdjusters", _, _) => {
                let of = |i: usize| match a.get(i) {
                    Some(V::Time(d)) => match &**d {
                        Time::Weekday(d) => *d,
                        _ => 0,
                    },
                    _ => 0,
                };
                const NAMES: [&str; 13] = [
                    "firstDayOfMonth",
                    "firstDayOfNextMonth",
                    "firstDayOfNextYear",
                    "firstDayOfYear",
                    "lastDayOfMonth",
                    "lastDayOfYear",
                    "next",
                    "nextOrSame",
                    "previous",
                    "previousOrSame",
                    "firstInMonth",
                    "lastInMonth",
                    "dayOfWeekInMonth",
                ];
                match NAMES.iter().find(|n| **n == name) {
                    Some(n @ &"dayOfWeekInMonth") => Time::Adjust(n, of(1), int(0)),
                    Some(n) => Time::Adjust(n, of(0), 0),
                    None => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(V::time(out.fits()?)))
    }

    /// `Month.from(date)` and the like: what this has of `class`.
    fn converted(&self, class: &str) -> EsResult<Option<Time>> {
        let w = match self {
            Time::Instant(s, n) => (class == "Instant" || class == "ZonedDateTime").then_some(Wall(*s, *n)),
            t => t.wall(),
        };
        let day = !matches!(self, Time::Clock(_) | Time::Instant(..));
        let clock = !matches!(self, Time::Date(_) | Time::Instant(..));
        Ok(match (class, self, w) {
            (_, t, _) if t.type_name().ends_with(&format!(".{class}")) => Some(t.clone()),
            ("Month", Time::YearMonth(m), _) => Some(Time::Month(m.rem_euclid(12) as u8)),
            ("Year", Time::YearMonth(m), _) => Some(Time::Year(m.div_euclid(12))),
            ("ZoneId" | "ZoneOffset", Time::Zoned(s, _, z, o), _) => Some(match class {
                "ZoneId" => Time::Zone(z.clone(), *o),
                _ => Time::Zone(Zone::Fixed(z.offset_at(s.saturating_mul(1000))), Id::Offset),
            }),
            ("ZoneId" | "ZoneOffset", Time::Offset(_, _, o), _) => Some(Time::Zone(Zone::Fixed(*o), Id::Offset)),
            ("ZoneId", Time::Zone(z, o), _) => Some(Time::Zone(z.clone(), *o)),
            ("Instant", Time::Zoned(s, n, ..) | Time::Offset(s, n, _), _) => Some(Time::Instant(*s, *n)),
            ("ZonedDateTime", Time::Offset(s, n, o), _) => Some(Time::Zoned(*s, *n, Zone::Fixed(*o), Id::Offset)),
            ("OffsetDateTime", Time::Zoned(s, n, z, _), _) => {
                Some(Time::Offset(*s, *n, z.offset_at(s.saturating_mul(1000))))
            }
            ("LocalDate", _, Some(w)) if day => Some(Time::Date(w.day())),
            ("LocalTime", _, Some(w)) if clock => Some(Time::Clock(w.in_day() * NANOS + w.1 as i64)),
            ("LocalDateTime", _, Some(w)) if day && clock => Some(Time::Local(w.0, w.1)),
            ("Month", _, Some(w)) if day => Some(Time::Month(w.civil().1 as u8 - 1)),
            ("DayOfWeek", _, Some(w)) if day => Some(Time::Weekday(weekday(w.day()) as u8)),
            ("YearMonth", _, Some(w)) if day => Some(Time::YearMonth(w.civil().0 * 12 + w.civil().1 - 1)),
            ("Year", _, Some(w)) if day => Some(Time::Year(w.civil().0)),
            _ => None,
        })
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
            Time::Zone(_, Id::Offset) => "java.time.ZoneOffset",
            Time::Zone(..) => "java.time.ZoneId",
            Time::Format(_) => "java.time.format.DateTimeFormatter",
            Time::Name(class, _) => class,
            Time::Span(..) => "java.time.Duration",
            Time::Period(..) => "java.time.Period",
            Time::YearMonth(_) => "java.time.YearMonth",
            Time::Year(_) => "java.time.Year",
            Time::Offset(..) => "java.time.OffsetDateTime",
            Time::Adjust(..) => "java.time.temporal.TemporalAdjuster",
        }
    }

    fn wall(&self) -> Option<Wall> {
        Some(match self {
            Time::Zoned(s, n, z, _) => Wall(s + z.offset_at(s.saturating_mul(1000)) / 1000, *n),
            Time::Local(s, n) => Wall(*s, *n),
            Time::Date(d) => Wall(d * DAY, 0),
            Time::Clock(n) => Wall(n / NANOS, (n % NANOS) as u32),
            Time::Offset(s, n, o) => Wall(s + o / 1000, *n),
            _ => return None,
        })
    }

    /// The same kind of value with another wall clock.
    fn moved(&self, w: Wall) -> Time {
        match self {
            // (a time that is there twice stays on its side of the change of the clocks)
            Time::Zoned(s, _, z, o) => {
                let offset = z.offset_at(s.saturating_mul(1000));
                Time::Zoned(utc_near(z, w.0, offset), w.1, z.clone(), *o)
            }
            Time::Offset(_, _, o) => Time::Offset(w.0 - o / 1000, w.1, *o),
            Time::Date(_) => Time::Date(w.day()),
            Time::Clock(_) => Time::Clock(w.in_day() * NANOS + w.1 as i64),
            _ => Time::Local(w.0, w.1),
        }
    }

    /// Milliseconds since 1970.
    pub fn millis(&self) -> Option<i64> {
        match self {
            Time::Zoned(s, n, ..) | Time::Instant(s, n) | Time::Offset(s, n, _) => {
                Some(s.saturating_mul(1000).saturating_add(*n as i64 / 1_000_000))
            }
            _ => None,
        }
    }

    /// The milliseconds of a moment that is not too far away for them.
    pub fn exact_millis(&self) -> Option<i64> {
        match self {
            Time::Zoned(s, n, ..) | Time::Instant(s, n) | Time::Offset(s, n, _) => {
                i64::try_from(*s as i128 * 1000 + (*n / 1_000_000) as i128).ok()
            }
            _ => None,
        }
    }

    /// The milliseconds and the zone it is printed in.
    pub fn moment(&self) -> Option<(i64, Zone)> {
        match (self, self.millis(), self.wall()) {
            (Time::Zoned(_, _, z, _), Some(ms), _) => Some((ms, z.clone())),
            (Time::Offset(_, _, o), Some(ms), _) => Some((ms, Zone::Fixed(*o))),
            (_, Some(ms), _) => Some((ms, Zone::UTC)),
            (_, _, Some(w)) => Some((
                w.0.saturating_mul(1000).saturating_add(w.1 as i64 / 1_000_000),
                Zone::UTC,
            )),
            _ => None,
        }
    }

    /// Whether it has what the letters of a pattern write.
    pub fn has_all(&self, letters: &str) -> bool {
        letters.chars().all(|c| self.lacks(c).is_none())
    }

    /// A moment with the parts it has: milliseconds, the nanoseconds beyond them and the zone.
    pub fn in_full(&self) -> Option<(i64, u32, Zone)> {
        let day = match self {
            Time::YearMonth(m) => days_from_civil(m.div_euclid(12), m.rem_euclid(12) + 1, 1),
            Time::Year(y) => days_from_civil(*y, 1, 1),
            Time::Month(m) => days_from_civil(1970, *m as i64, 1),
            // (the 5th of January of 1970 was a Monday)
            Time::Weekday(d) => 3 + *d as i64,
            _ => {
                let (ms, zone) = self.moment()?;
                let rest = match (self, self.wall()) {
                    (Time::Instant(_, n), _) => *n,
                    (_, w) => w.map_or(0, |w| w.1),
                };
                return Some((ms, rest % 1_000_000, zone));
            }
        };
        Some((day.saturating_mul(DAY * 1000), 0, Zone::UTC))
    }

    /// `toString`.
    pub fn text(&self) -> String {
        match self {
            Time::Zoned(s, _, z, offset) => {
                let w = self.wall().unwrap_or(Wall(*s, 0));
                let at = format!(
                    "{}T{}{}",
                    w.date_text(),
                    w.clock_text(),
                    z.offset_text(s.saturating_mul(1000))
                );
                match (z, offset) {
                    (Zone::Fixed(_), Id::Offset) => at,
                    _ => format!("{at}[{}]", offset.text(z)),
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
            Time::Zone(z, id) => id.text(z),
            Time::Format(f) => f.as_deref().unwrap_or("ISO").to_string(),
            Time::Name(UNIT, n) => said_unit(n),
            Time::Name(FIELD, n) => said_field(n),
            Time::Name(LOCALE, n) => match *n {
                "US" => "en_US".into(),
                "UK" => "en_GB".into(),
                "ENGLISH" => "en".into(),
                _ => String::new(),
            },
            Time::Name(_, n) => n.to_string(),
            Time::Span(s, n) => span_text(*s, *n),
            Time::Period(0, 0, 0) => "P0D".into(),
            Time::Period(y, m, d) => {
                let one = |n: &i64, c: char| if *n == 0 { String::new() } else { format!("{n}{c}") };
                format!("P{}{}{}", one(y, 'Y'), one(m, 'M'), one(d, 'D'))
            }
            Time::YearMonth(m) => {
                let date = date_text(days_from_civil(m.div_euclid(12), m.rem_euclid(12) + 1, 1));
                // (only a `LocalDate` has a plus)
                date[..date.len() - 3].trim_start_matches('+').to_string()
            }
            Time::Year(y) => y.to_string(),
            Time::Offset(s, _, o) => {
                let w = self.wall().unwrap_or(Wall(*s, 0));
                format!("{}T{}{}", w.date_text(), w.clock_text(), Zone::Fixed(*o).offset_text(0))
            }
            Time::Adjust(name, ..) => format!("java.time.temporal.TemporalAdjusters$$Lambda/{name}"),
        }
    }

    /// As an answer has it: what is a point in time in the format of dates.
    pub fn printed(&self) -> String {
        match self {
            Time::Zoned(s, _, z, _) => {
                crate::datemath::format_date(None, self.millis().unwrap_or(s.saturating_mul(1000)), z)
            }
            Time::Instant(s, _) => crate::datemath::format_date(
                None,
                self.millis().unwrap_or(s.saturating_mul(1000)),
                &crate::tz::Zone::UTC,
            ),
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
                let off = (z.offset_at(s.saturating_mul(1000)) / 1000) as i32;
                let id = match (z, offset) {
                    (Zone::Fixed(_), Id::Offset) => off,
                    _ => super::table::text_hash(&offset.text(z)),
                };
                self.wall().map_or(0, local) ^ off ^ id.rotate_left(3)
            }
            Time::Instant(s, n) => long(*s).wrapping_add((*n as i32).wrapping_mul(51)),
            Time::Local(s, n) => local(Wall(*s, *n)),
            Time::Date(d) => date(*d),
            Time::Clock(n) => long(*n),
            Time::Span(s, n) => long(*s).wrapping_add((*n as i32).wrapping_mul(51)),
            Time::Period(y, m, d) => (*y as i32)
                .wrapping_add((*m as i32).rotate_left(8))
                .wrapping_add((*d as i32).rotate_left(16)),
            Time::YearMonth(m) => (m.div_euclid(12) as i32) ^ ((m.rem_euclid(12) as i32 + 1) << 27),
            Time::Year(y) => *y as i32,
            Time::Offset(_, _, o) => self.wall().map_or(0, local) ^ (o / 1000) as i32,
            t => super::table::text_hash(&t.text()),
        }
    }

    /// What `compareTo` gives: for what is counted in days and the like how far they are apart.
    fn distance(&self, other: &Time) -> i64 {
        let sign = |o: Ordering| o as i64;
        let nanos = |x: (i64, u32), y: (i64, u32)| match x.0.cmp(&y.0) {
            Ordering::Equal => i64::from(x.1) - i64::from(y.1),
            o => sign(o),
        };
        let days = |x: i64, y: i64| {
            let ((a, b, c), (d, e, f)) = (civil_from_days(x), civil_from_days(y));
            [a - d, b - e, c - f].into_iter().find(|n| *n != 0).unwrap_or(0)
        };
        let walls = |x: Wall, y: Wall| match days(x.day(), y.day()) {
            0 => sign((x.0, x.1).cmp(&(y.0, y.1))),
            n => n,
        };
        let of = |t: &Time| t.wall().unwrap_or(Wall(0, 0));
        match (self, other) {
            (Time::Date(x), Time::Date(y)) => days(*x, *y),
            (Time::Local(..), Time::Local(..)) => walls(of(self), of(other)),
            (Time::Zoned(s, n, z, i), Time::Zoned(t, m, y, j)) => match nanos((*s, *n), (*t, *m)) {
                0 if (z, i) == (y, j) => 0,
                0 => match walls(of(self), of(other)) {
                    0 => sign(i.text(z).cmp(&j.text(y))),
                    n => n,
                },
                n => n,
            },
            (Time::Offset(s, n, o), Time::Offset(t, m, p)) => match nanos((*s, *n), (*t, *m)) {
                n if o != p && n != 0 => n,
                _ => walls(of(self), of(other)),
            },
            (Time::Zone(z, Id::Offset), Time::Zone(y, Id::Offset)) => (y.offset_at(0) - z.offset_at(0)) / 1000,
            (Time::Instant(s, n), Time::Instant(t, m)) | (Time::Span(s, n), Time::Span(t, m)) => {
                nanos((*s, *n), (*t, *m))
            }
            (Time::YearMonth(x), Time::YearMonth(y)) => match x.div_euclid(12) - y.div_euclid(12) {
                0 => x - y,
                n => n,
            },
            (Time::Year(x), Time::Year(y)) => x - y,
            (Time::Weekday(x), Time::Weekday(y)) | (Time::Month(x), Time::Month(y)) => i64::from(*x) - i64::from(*y),
            (Time::Name(c, x), Time::Name(_, y)) => {
                let place = |n: &str| match *c {
                    UNIT => UNITS.iter().position(|u| u.0 == n),
                    FIELD => JAVA_FIELDS.iter().position(|f| *f == n),
                    _ => STYLES.iter().position(|f| *f == n),
                };
                place(x).unwrap_or(0) as i64 - place(y).unwrap_or(0) as i64
            }
            _ => sign(self.moment_order(other)),
        }
    }

    /// Whether Java compares such values at all.
    pub fn is_ordered(&self) -> bool {
        match self {
            Time::Zone(_, id) => *id == Id::Offset,
            Time::Name(class, _) => *class != LOCALE,
            Time::Period(..) | Time::Format(_) | Time::Adjust(..) => false,
            _ => true,
        }
    }

    pub fn order(&self, other: &Time) -> Ordering {
        self.distance(other).cmp(&0)
    }

    /// Which one is earlier, wherever it is.
    fn moment_order(&self, other: &Time) -> Ordering {
        let key = |t: &Time| match t {
            Time::Zoned(s, n, ..) | Time::Instant(s, n) | Time::Local(s, n) => (*s, *n as i64),
            Time::Date(n) | Time::Clock(n) => (*n, 0),
            Time::Weekday(n) | Time::Month(n) => (*n as i64, 0),
            Time::Span(s, n) | Time::Offset(s, n, _) => (*s, *n as i64),
            Time::YearMonth(n) | Time::Year(n) => (*n, 0),
            Time::Name(UNIT, n) => (UNITS.iter().position(|u| u.0 == *n).unwrap_or(0) as i64, 0),
            _ => (0, 0),
        };
        key(self).cmp(&key(other))
    }

    /// Which class it is of, where they are compared.
    pub fn variant(&self) -> &'static str {
        self.type_name()
    }

    /// The class its `compareTo` takes, where that is not its own.
    pub fn compared_as(&self) -> Option<&'static str> {
        Some(match self {
            Time::Date(_) => "java.time.chrono.ChronoLocalDate",
            Time::Local(..) => "java.time.chrono.ChronoLocalDateTime",
            Time::Zoned(..) => "java.time.chrono.ChronoZonedDateTime",
            _ => return None,
        })
    }

    fn same_kind(&self, other: &Time) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }

    /// Prints a point in time by a pattern.
    fn format(&self, pattern: Option<&str>) -> EsResult<V> {
        let Some(p) = pattern else {
            let why = "Unsupported field: InstantSeconds";
            return Ok(V::str(match self {
                Time::Zoned(s, n, ..) | Time::Offset(s, n, _) => Time::Instant(*s, *n).text(),
                t if t.millis().is_none() => return Err(thrown("unsupported_temporal_type_exception", why)),
                t => t.text(),
            }));
        };
        if let Some(iso) = p.strip_prefix('\u{1}') {
            return Ok(V::str(self.iso(iso)?));
        }
        let items = crate::datefmt::parts(p).map_err(|e| thrown("illegal_argument_exception", e))?;
        let fewer = self.fitting(&items)?;
        let items = fewer.as_deref().unwrap_or(&items);
        if let Time::YearMonth(m) = self {
            return Time::Date(days_from_civil(m.div_euclid(12), m.rem_euclid(12) + 1, 1)).printed_by(items);
        }
        if let Time::Year(y) = self {
            return Time::Date(days_from_civil(*y, 1, 1)).printed_by(items);
        }
        self.printed_by(items)
    }

    /// The parts of a pattern without those in `[]` that ask for what the class does not have; `None`: it has all.
    fn fitting(&self, items: &[Item]) -> EsResult<Option<Vec<Item>>> {
        let lacks = |i: &Item| match i {
            Item::Field(c, ..) => self.lacks(*c),
            _ => None,
        };
        if items.iter().all(|i| lacks(i).is_none()) {
            return Ok(None);
        }
        let (mut out, mut open, mut i) = (Vec::new(), Vec::new(), 0);
        while i < items.len() {
            match &items[i] {
                Item::Open(end) => open.push((out.len(), *end)),
                Item::Close => drop(open.pop()),
                Item::Text(t) => out.push(Item::Text(t.clone())),
                f @ Item::Field(c, n, pad) => match lacks(f) {
                    None => out.push(Item::Field(*c, *n, *pad)),
                    Some(e) => {
                        let (len, end) = open.pop().ok_or(e)?;
                        out.truncate(len);
                        i = end;
                        continue;
                    }
                },
            }
            i += 1;
        }
        Ok(Some(out))
    }

    /// The error of a letter of a pattern that asks for what the class does not have.
    fn lacks(&self, letter: char) -> Option<EsError> {
        let field = match letter {
            'y' => "YEAR_OF_ERA",
            'u' => "YEAR",
            'G' => "ERA",
            'M' | 'L' => "MONTH_OF_YEAR",
            'Q' | 'q' => "QUARTER_OF_YEAR",
            'd' => "DAY_OF_MONTH",
            'D' => "DAY_OF_YEAR",
            'F' => "ALIGNED_WEEK_OF_MONTH",
            'g' => "EPOCH_DAY",
            'E' | 'e' | 'c' | 'Y' | 'w' | 'W' => "DAY_OF_WEEK",
            'a' => "AMPM_OF_DAY",
            'H' | 'B' => "HOUR_OF_DAY",
            'k' => "CLOCK_HOUR_OF_DAY",
            'K' => "HOUR_OF_AMPM",
            'h' => "CLOCK_HOUR_OF_AMPM",
            'm' => "MINUTE_OF_HOUR",
            's' => "SECOND_OF_MINUTE",
            'S' | 'n' => "NANO_OF_SECOND",
            'A' => "MILLI_OF_DAY",
            'N' => "NANO_OF_DAY",
            'X' | 'x' | 'Z' | 'O' => "OFFSET_SECONDS",
            'V' | 'v' | 'z' => {
                let has = matches!(self, Time::Zoned(..) | Time::Offset(..));
                return (!has).then(|| err(format!("Unable to extract ZoneId from temporal {}", self.text())));
            }
            _ => return None,
        };
        (!self.has(field)).then(|| no_field(field))
    }

    fn printed_by(&self, items: &[Item]) -> EsResult<V> {
        let (ms, zone) = match (self, self.wall()) {
            (Time::Offset(s, n, o), _) => (
                s.saturating_mul(1000).saturating_add(*n as i64 / 1_000_000),
                Zone::Fixed(*o),
            ),
            (Time::Zoned(s, n, z, _), _) => (s.saturating_mul(1000).saturating_add(*n as i64 / 1_000_000), z.clone()),
            (_, Some(w)) => (
                w.0.saturating_mul(1000).saturating_add(w.1 as i64 / 1_000_000),
                Zone::UTC,
            ),
            _ => return Err(err(format!("cannot format a [{}] by a pattern", self.type_name()))),
        };
        if ms.div_euclid(1000).abs() > FAR {
            return Err(EsError::unsupported("a year so far away by a pattern"));
        }
        let rest = match (self, self.wall()) {
            (Time::Offset(_, n, _) | Time::Zoned(_, n, ..), _) => n % 1_000_000,
            (_, w) => w.map_or(0, |w| w.1 % 1_000_000),
        };
        Ok(V::str(crate::datefmt::print_nanos(items, ms, rest, &zone)))
    }

    /// The formats of ISO 8601 by their names.
    fn iso(&self, name: &str) -> EsResult<String> {
        let without = |what: &str| {
            thrown(
                "unsupported_temporal_type_exception",
                format!("Unsupported field: {what}"),
            )
        };
        let w = match self {
            Time::Instant(..) => {
                return Err(without(if name.ends_with("_time") && name != "local_date_time" {
                    "HourOfDay"
                } else {
                    "Year"
                }))
            }
            t => t.wall().ok_or_else(|| without("Year"))?,
        };
        let seconds = |w: Wall| {
            let t = w.in_day();
            format!(
                "{:02}:{:02}:{:02}{}",
                t / 3600,
                t / 60 % 60,
                t % 60,
                plain_fraction(w.1)
            )
        };
        // (each of these with the offset of a value that has one)
        let offset = match self {
            Time::Zoned(s, _, z, _) => z.offset_text(s.saturating_mul(1000)),
            Time::Offset(_, _, o) => Zone::Fixed(*o).offset_text(0),
            _ if matches!(name, "offset_time" | "offset_date") => return Err(without("OffsetSeconds")),
            _ => String::new(),
        };
        let of = |f: &str| w.field(f).unwrap_or(0);
        Ok(match (name, self) {
            ("rfc_1123", _) if offset.is_empty() => return Err(without("OffsetSeconds")),
            ("rfc_1123", _) => {
                let (y, m, d) = w.civil();
                let t = w.in_day();
                format!(
                    "{}, {d} {} {y:04} {:02}:{:02}:{:02} {}",
                    &DAYS[weekday(w.day()) as usize][..3],
                    &MONTHS[m as usize - 1][..3],
                    t / 3600,
                    t / 60 % 60,
                    t % 60,
                    match offset.as_str() {
                        "Z" => "GMT".into(),
                        o => o.replace(':', ""),
                    }
                )
            }
            ("local_time" | "time" | "offset_time", Time::Date(_)) => return Err(without("HourOfDay")),
            ("local_time", _) => seconds(w),
            ("time" | "offset_time", _) => seconds(w) + &offset,
            (_, Time::Clock(_)) => return Err(without("Year")),
            ("date" | "offset_date", _) => w.date_text() + &offset,
            ("basic_date", _) => w.date_text().replace('-', "") + &offset.replace(':', ""),
            ("ordinal_date", _) => format!("{:04}-{:03}{offset}", w.civil().0, of("DAY_OF_YEAR")),
            ("week_date", _) => {
                let week = (of("WEEK_BASED_YEAR"), of("WEEK_OF_WEEK_BASED_YEAR"));
                format!("{:04}-W{:02}-{}{offset}", week.0, week.1, of("DAY_OF_WEEK"))
            }
            (_, Time::Date(_)) => return Err(without("HourOfDay")),
            _ => {
                let at = format!("{}T{}", w.date_text(), seconds(w));
                match (name, self) {
                    ("local_date_time", _) => at,
                    ("offset_date_time", Time::Local(..)) => return Err(without("OffsetSeconds")),
                    (_, Time::Local(..)) => at,
                    (_, Time::Zoned(s, _, z, offset)) => {
                        let at = at + &z.offset_text(s.saturating_mul(1000));
                        match (name, z, offset) {
                            ("offset_date_time", ..) | (_, Zone::Fixed(_), Id::Offset) => at,
                            _ => format!("{at}[{}]", offset.text(z)),
                        }
                    }
                    (_, Time::Offset(_, _, o)) => at + &Zone::Fixed(*o).offset_text(0),
                    _ => at,
                }
            }
        })
    }

    /// A method; `None`: there is no such one.
    pub fn call(self: &Rc<Time>, name: &str, a: &[V]) -> EsResult<Option<V>> {
        let whole = numbers(a);
        let a = &whole[..];
        let int = |n: i64| Ok(Some(V::Int(n)));
        let time = |t: Time| Ok(Some(V::time(t.fits()?)));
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
                if name == "compareTo" {
                    return int(self.distance(o));
                }
                let c = self.moment_order(o);
                return Ok(Some(match name {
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
        if let Some(v) = self.more(name, a)? {
            return Ok(Some(v));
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
            Time::Name(_, u) => match (name, a) {
                ("between", [V::Time(x), V::Time(y)]) => return between(u, x, y).map(|n| Some(V::Int(n))),
                ("name", []) => return Ok(Some(V::str(self.text()))),
                _ => return Ok(None),
            },
            Time::Zone(..) => return Ok((name == "getId" && a.is_empty()).then(|| V::str(self.text()))),
            Time::Format(_) => return Ok(None),
            _ => {}
        }
        if let (Time::Zoned(s, n, z, _), _) | (Time::Instant(s, n), z) = (&**self, &Zone::UTC) {
            let millis = || s.saturating_mul(1000).saturating_add(*n as i64 / 1_000_000);
            match (name, a) {
                ("toInstant", []) => return time(Time::Instant(*s, *n)),
                ("toEpochMilli" | "getMillis", []) => {
                    let ms = s.checked_mul(1000).and_then(|ms| ms.checked_add(*n as i64 / 1_000_000));
                    // (that of the first one that is a `long` has a second that is not)
                    let ms = ms.or_else(|| (*s + 1).checked_mul(1000)?.checked_add(*n as i64 / 1_000_000 - 1000));
                    return int(ms.ok_or_else(long)?);
                }
                ("toEpochSecond" | "getEpochSecond", []) => return int(*s),
                ("getOffset", []) if matches!(**self, Time::Zoned(..)) => {
                    return time(Time::Zone(Zone::Fixed(z.offset_at(millis())), Id::Offset))
                }
                ("atZone" | "withZoneSameInstant", [V::Time(to)]) => {
                    let Time::Zone(z, o) = &**to else { return Ok(None) };
                    return time(Time::Zoned(*s, *n, z.clone(), *o));
                }
                ("get" | "getLong", [V::Time(f)]) if **f == Time::Name(FIELD, "INSTANT_SECONDS") => return int(*s),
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
            let has = match &**self {
                Time::Instant(..) => (0..=DAY).contains(&len),
                Time::Clock(_) => (0..DAY).contains(&len),
                Time::Date(_) => !(0..DAY).contains(&len),
                _ => true,
            };
            if !has {
                return Err(thrown(
                    "unsupported_temporal_type_exception",
                    format!("Unsupported unit: {}", said_unit(unit_name)),
                ));
            }
            let many = |by: i64| n.checked_mul(by).ok_or_else(long);
            if unit_name == WEEK_YEARS {
                let now = w.field("WEEK_BASED_YEAR").unwrap_or(0);
                return moved(w.in_week_year(now.checked_add(n).ok_or_else(long)?)?);
            }
            if len < 0 {
                return moved(match -len % 12 {
                    0 => w.plus_years(many(-len / 12)?)?,
                    _ => w.plus_months(many(-len)?)?,
                });
            }
            let nanos = n as i128 * (len as i128 * NANOS as i128 + part as i128);
            match &**self {
                Time::Instant(s, x) => {
                    let secs = match len {
                        0 => 0,
                        l => many(l)?,
                    };
                    // (parts of a second make seconds of their own)
                    let rest = if len == 0 { nanos + *x as i128 } else { *x as i128 };
                    let more = rest.div_euclid(NANOS as i128) as i64;
                    let s = s.checked_add(secs).and_then(|s| s.checked_add(more)).ok_or_else(long)?;
                    time(Time::Instant(s, rest.rem_euclid(NANOS as i128) as u32))
                }
                Time::Clock(at) => {
                    let day = DAY as i128 * NANOS as i128;
                    time(Time::Clock((nanos + *at as i128).rem_euclid(day) as i64))
                }
                _ if len >= DAY => moved(w.plus_days(many(len / DAY)?)?),
                Time::Zoned(s, _, z, o) => {
                    let to = w.plus_nanos(nanos)?;
                    time(Time::Zoned(s + (to.0 - w.0), to.1, z.clone(), *o))
                }
                _ => moved(w.plus_nanos(nanos)?),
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
            // (the least `long` has no opposite: Java goes in two steps)
            let by = |u: &'static str, n: i64| match (sign, n) {
                (-1, i64::MIN) => match shift(u, i64::MAX)? {
                    Some(V::Time(t)) => t.call("plus", &[V::Int(1), V::time(Time::Name(UNIT, u))]),
                    v => Ok(v),
                },
                _ => shift(u, sign * n),
            };
            return match (units(rest), a) {
                (Some(u), _) => by(u, arg()?),
                (None, [V::Int(n), V::Time(u)]) if rest.is_empty() => match &**u {
                    Time::Name(_, u) => by(u, *n),
                    _ => Ok(None),
                },
                _ => Ok(None),
            };
        }
        if let ("truncatedTo", [V::Time(u)]) = (name, a) {
            return match &**u {
                Time::Name(_, u) => moved(w.truncated(u)?),
                _ => Ok(None),
            };
        }
        if instant {
            return Ok(None);
        }
        if let ("get" | "getLong", [V::Time(f)]) = (name, a) {
            return match &**f {
                Time::Name(_, f) => match self.field(w, f) {
                    Some(n) => int(n),
                    None => Err(thrown(
                        "unsupported_temporal_type_exception",
                        format!("Unsupported field: {}", said_field(f)),
                    )),
                },
                _ => Ok(None),
            };
        }
        if let Some(of) = name.strip_prefix("with").filter(|_| matches!(a, [V::Int(_)])) {
            let (n, (y, m, d), s) = (arg()?, w.civil(), w.in_day());
            let within = |lo: i64, hi: i64| match (lo..=hi).contains(&n) {
                true => Ok(()),
                false => {
                    let field = match of {
                        "Month" => "MonthOfYear",
                        "Hour" => "HourOfDay",
                        "Minute" => "MinuteOfHour",
                        "Second" => "SecondOfMinute",
                        "Nano" => "NanoOfSecond",
                        f => f,
                    };
                    let hi = if of == "DayOfMonth" {
                        "28/31".to_string()
                    } else {
                        hi.to_string()
                    };
                    Err(err(format!(
                        "Invalid value for {field} (valid values {lo} - {hi}): {n}"
                    )))
                }
            };
            return moved(match of {
                "Year" => {
                    year(n)?;
                    w.on(n, m, d.min(month_len(n, m)))
                }
                "Month" => {
                    within(1, 12)?;
                    w.on(y, n, d.min(month_len(y, n)))
                }
                "DayOfMonth" => {
                    within(1, 31)?;
                    if n > month_len(y, m) {
                        return Err(err(match n {
                            29 => format!("Invalid date 'February 29' as '{y}' is not a leap year"),
                            _ => format!("Invalid date '{} {n}'", MONTHS[m as usize - 1].to_uppercase()),
                        }));
                    }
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
            "toLocalDateTime" if matches!(**self, Time::Zoned(..) | Time::Offset(..)) => V::time(Time::Local(w.0, w.1)),
            "toEpochDay" if !clock => V::Int(w.day()),
            "toSecondOfDay" if !day => V::Int(w.in_day()),
            "toNanoOfDay" if !day => V::Int(w.in_day() * NANOS + w.1 as i64),
            // (the getters of Joda's dates, which ES keeps)
            "getMonthOfYear" => V::Int(w.civil().1),
            "getHourOfDay" => V::Int(w.in_day() / 3600),
            "getMinuteOfHour" => V::Int(w.in_day() / 60 % 60),
            "getMinuteOfDay" => V::Int(w.in_day() / 60),
            "getSecondOfMinute" => V::Int(w.in_day() % 60),
            "getSecondOfDay" => V::Int(w.in_day()),
            "getMillisOfSecond" => V::Int(w.1 as i64 / 1_000_000),
            "getMillisOfDay" => V::Int(w.in_day() * 1000 + w.1 as i64 / 1_000_000),
            "getYearOfEra" => V::Int(w.field("YEAR_OF_ERA").unwrap_or(0)),
            "getYearOfCentury" => V::Int(w.civil().0 % 100),
            "getCenturyOfEra" => V::Int(w.civil().0 / 100),
            "getEra" => V::Int((w.civil().0 > 0) as i64),
            "getWeekyear" => V::Int(w.field("WEEK_BASED_YEAR").unwrap_or(0)),
            "getWeekOfWeekyear" => V::Int(w.field("WEEK_OF_WEEK_BASED_YEAR").unwrap_or(0)),
            "isLeapYear" => V::Bool(leap(w.civil().0)),
            "lengthOfMonth" => V::Int(month_len(w.civil().0, w.civil().1)),
            "lengthOfYear" => V::Int(365 + leap(w.civil().0) as i64),
            _ => return Ok(None),
        }))
    }

    /// A field of a value, of those its class has.
    fn field(&self, w: Wall, f: &str) -> Option<i64> {
        const CLOCK: [&str; 14] = [
            "NANO_OF_SECOND",
            "NANO_OF_DAY",
            "MICRO_OF_SECOND",
            "MICRO_OF_DAY",
            "MILLI_OF_SECOND",
            "MILLI_OF_DAY",
            "SECOND_OF_MINUTE",
            "SECOND_OF_DAY",
            "MINUTE_OF_HOUR",
            "MINUTE_OF_DAY",
            "HOUR_OF_DAY",
            "HOUR_OF_AMPM",
            "AMPM_OF_DAY",
            "CLOCK_HOUR_OF_DAY",
        ];
        let clock = CLOCK.contains(&f) || f == "CLOCK_HOUR_OF_AMPM";
        match (self, f) {
            (Time::Offset(_, _, o), "OFFSET_SECONDS") => Some(o / 1000),
            (Time::Zoned(s, _, z, _), "OFFSET_SECONDS") => Some(z.offset_at(s.saturating_mul(1000)) / 1000),
            (Time::Offset(s, ..) | Time::Zoned(s, ..), "INSTANT_SECONDS") => Some(*s),
            (Time::Date(_), _) if clock => None,
            (Time::Clock(_), _) if !clock => None,
            _ => w.field(f),
        }
    }

    /// Whether its class has a field.
    fn has(&self, f: &str) -> bool {
        match self {
            Time::Instant(..) => matches!(
                f,
                "NANO_OF_SECOND" | "MICRO_OF_SECOND" | "MILLI_OF_SECOND" | "INSTANT_SECONDS"
            ),
            Time::Year(_) => matches!(f, "YEAR" | "YEAR_OF_ERA" | "ERA"),
            Time::YearMonth(_) => matches!(
                f,
                "YEAR" | "YEAR_OF_ERA" | "ERA" | "MONTH_OF_YEAR" | "PROLEPTIC_MONTH" | "QUARTER_OF_YEAR"
            ),
            t => t.wall().is_some_and(|w| t.field(w, f).is_some()),
        }
    }

    /// The fields `with(adjuster)` sets, of which the class must have each.
    fn sets(&self) -> &'static [&'static str] {
        match self {
            Time::Date(_) => &["EPOCH_DAY"],
            Time::Clock(_) => &["NANO_OF_DAY"],
            Time::Local(..) => &["EPOCH_DAY", "NANO_OF_DAY"],
            Time::Offset(..) => &["EPOCH_DAY", "NANO_OF_DAY", "OFFSET_SECONDS"],
            Time::Instant(..) => &["INSTANT_SECONDS", "NANO_OF_SECOND"],
            Time::Zone(..) => &["OFFSET_SECONDS"],
            Time::Month(_) => &["MONTH_OF_YEAR"],
            Time::Weekday(_) => &["DAY_OF_WEEK"],
            Time::Year(_) => &["YEAR"],
            Time::YearMonth(_) => &["PROLEPTIC_MONTH"],
            Time::Adjust(name, ..) if name.starts_with("next") || name.starts_with("previous") => &["DAY_OF_WEEK"],
            Time::Adjust(..) => &["DAY_OF_MONTH"],
            _ => &[],
        }
    }

    /// `with(field, n)`, and `with` of what sets several.
    fn with(&self, a: &[V]) -> EsResult<Option<Time>> {
        let fields = match a {
            [V::Time(f), V::Int(_)] => match &**f {
                Time::Name(_, f) => std::slice::from_ref(f),
                _ => return Ok(None),
            },
            [V::Time(by)] => by.sets(),
            _ => return Ok(None),
        };
        if let Some(f) = fields.iter().find(|f| !self.has(f)) {
            return Err(no_field(f));
        }
        let on = |w: Wall| match a {
            [V::Time(f), V::Int(n)] => match &**f {
                Time::Name(_, f) => self.set(w, f, *n),
                _ => Err(no_field("")),
            },
            [V::Time(by), ..] => self.adjusted(w, by),
            _ => Ok(w),
        };
        Ok(Some(match (self, a) {
            (Time::Zoned(_, n, z, id), [V::Time(f), V::Int(s)]) if **f == Time::Name(FIELD, "INSTANT_SECONDS") => {
                Time::Zoned(*s, *n, z.clone(), *id)
            }
            (Time::Offset(_, n, o), [V::Time(f), V::Int(s)]) if **f == Time::Name(FIELD, "INSTANT_SECONDS") => {
                Time::Offset(*s, *n, *o)
            }
            (Time::Instant(s, n), [V::Time(f), V::Int(to)]) => match fields {
                ["INSTANT_SECONDS"] => Time::Instant(*to, *n),
                _ => {
                    let w = self.set(Wall(*s, *n), if let Time::Name(_, f) = &**f { f } else { "" }, *to)?;
                    Time::Instant(w.0, w.1)
                }
            },
            (Time::Instant(..), [V::Time(by)]) => (**by).clone(),
            (Time::YearMonth(m), _) => {
                let (y, m, _) = on(Wall(
                    days_from_civil(m.div_euclid(12), m.rem_euclid(12) + 1, 1) * DAY,
                    0,
                ))?
                .civil();
                Time::YearMonth(y * 12 + m - 1)
            }
            (Time::Year(y), _) => Time::Year(on(Wall(days_from_civil(*y, 1, 1) * DAY, 0))?.civil().0),
            (Time::Offset(_, _, o), [V::Time(by)]) => match (&**by, self.wall()) {
                (Time::Zone(z, _), Some(w)) => Time::Offset(w.0 - z.offset_at(0) / 1000, w.1, z.offset_at(0)),
                (by @ Time::Offset(..), _) => by.clone(),
                (_, Some(w)) => Time::Offset(0, 0, *o).moved(on(w)?),
                _ => return Ok(None),
            },
            (t, _) => match t.wall() {
                Some(w) => t.moved(on(w)?),
                None => return Ok(None),
            },
        }))
    }

    /// `with(field, n)` on the clock on the wall.
    fn set(&self, w: Wall, f: &str, n: i64) -> EsResult<Wall> {
        let now = self.field(w, f).or_else(|| w.field(f)).ok_or_else(|| no_field(f))?;
        let within = |lo: i64, hi: i64| match (lo..=hi).contains(&n) {
            true => Ok(()),
            false => Err(err(format!(
                "Invalid value for {} (valid values {lo} - {hi}): {n}",
                said_field(f)
            ))),
        };
        let secs = |len: i64, most: i64| -> EsResult<Wall> {
            within(0, most)?;
            Ok(Wall(w.0 + (n - now) * len, w.1))
        };
        let (y, m, d) = w.civil();
        match f {
            "NANO_OF_SECOND" => within(0, NANOS - 1).map(|_| Wall(w.0, n as u32)),
            "MICRO_OF_SECOND" => within(0, 999_999).map(|_| Wall(w.0, n as u32 * 1000)),
            "MILLI_OF_SECOND" => within(0, 999).map(|_| Wall(w.0, n as u32 * 1_000_000)),
            "NANO_OF_DAY" => {
                within(0, DAY * NANOS - 1)?;
                Ok(Wall(w.day() * DAY + n / NANOS, (n % NANOS) as u32))
            }
            "SECOND_OF_MINUTE" => secs(1, 59),
            "SECOND_OF_DAY" => secs(1, DAY - 1),
            "MINUTE_OF_HOUR" => secs(60, 59),
            "MINUTE_OF_DAY" => secs(60, 1439),
            "HOUR_OF_DAY" => secs(3600, 23),
            "HOUR_OF_AMPM" => secs(3600, 11),
            "AMPM_OF_DAY" => secs(DAY / 2, 1),
            "DAY_OF_WEEK" => within(1, 7).map(|_| Wall(w.0 + (n - now) * DAY, w.1)),
            "DAY_OF_YEAR" => within(1, 365 + leap(y) as i64).map(|_| Wall(w.0 + (n - now) * DAY, w.1)),
            "EPOCH_DAY" => Ok(Wall(epoch_day(n)? * DAY + w.in_day(), w.1)),
            "DAY_OF_MONTH" => within(1, month_len(y, m)).map(|_| w.on(y, m, n)),
            "MONTH_OF_YEAR" => within(1, 12).map(|_| w.on(y, n, d.min(month_len(y, n)))),
            "YEAR" => year(n).map(|_| w.on(n, m, d.min(month_len(n, m)))),
            "YEAR_OF_ERA" => {
                if !(1..=YEARS + 1).contains(&n) {
                    return Err(err(format!(
                        "Invalid value for YearOfEra (valid values 1 - {YEARS}/{}): {n}",
                        YEARS + 1
                    )));
                }
                let n = year(if y > 0 { n } else { 1 - n })?;
                Ok(w.on(n, m, d.min(month_len(n, m))))
            }
            "ERA" => {
                within(0, 1)?;
                let to = if n == now { y } else { year(1 - y)? };
                Ok(w.on(to, m, d.min(month_len(to, m))))
            }
            "WEEK_BASED_YEAR" => w.in_week_year(n),
            "PROLEPTIC_MONTH" => {
                within(-YEARS * 12, YEARS * 12 + 11)?;
                w.plus_months(n - now)
            }
            "QUARTER_OF_YEAR" => {
                within(1, 4)?;
                w.plus_months((n - now) * 3)
            }
            "WEEK_OF_WEEK_BASED_YEAR" | "ALIGNED_WEEK_OF_YEAR" | "ALIGNED_WEEK_OF_MONTH" => {
                within(1, if f == "ALIGNED_WEEK_OF_MONTH" { 5 } else { 53 })?;
                Ok(Wall(w.0 + (n - now) * 7 * DAY, w.1))
            }
            _ => Err(EsError::unsupported(format!("[with({f}, ..)] in a script"))),
        }
    }

    /// `with(adjuster)`
    fn adjusted(&self, w: Wall, by: &Time) -> EsResult<Wall> {
        let (y, m, _) = w.civil();
        let day = |d: i64| Wall(d * DAY + w.in_day(), w.1);
        let first = days_from_civil(y, m, 1);
        let last = first + month_len(y, m) - 1;
        Ok(match by {
            Time::Date(d) => day(*d),
            Time::Clock(n) => Wall(w.day() * DAY + n / NANOS, (n % NANOS) as u32),
            Time::Local(s, n) => Wall(*s, *n),
            Time::Month(m) => return self.set(w, "MONTH_OF_YEAR", *m as i64 + 1),
            Time::Weekday(d) => day(w.day() - weekday(w.day()) + *d as i64),
            Time::Year(n) => return self.set(w, "YEAR", *n),
            Time::YearMonth(n) => return self.set(w, "PROLEPTIC_MONTH", *n),
            Time::Adjust(name, of, n) => {
                let of = *of as i64;
                let since = |d: i64| (weekday(d) - of).rem_euclid(7);
                let until = |d: i64| (of - weekday(d)).rem_euclid(7);
                let d = w.day();
                day(match *name {
                    "firstDayOfMonth" => first,
                    "firstDayOfNextMonth" => last + 1,
                    "firstDayOfYear" => days_from_civil(y, 1, 1),
                    "firstDayOfNextYear" => days_from_civil(y + 1, 1, 1),
                    "lastDayOfMonth" => last,
                    "lastDayOfYear" => days_from_civil(y + 1, 1, 1) - 1,
                    "next" => d + 1 + until(d + 1),
                    "nextOrSame" => d + until(d),
                    "previous" => d - 1 - since(d - 1),
                    "previousOrSame" => d - since(d),
                    "firstInMonth" => first + until(first),
                    "lastInMonth" => last - since(last),
                    _ if *n >= 0 => first + until(first) + (*n - 1) * 7,
                    _ => last - since(last) + (n + 1) * 7,
                })
            }
            t => {
                return Err(super::call::class_cast_name(
                    t.type_name(),
                    "java.time.temporal.TemporalAdjuster",
                ))
            }
        })
    }

    /// The methods that take or give lengths of time, fields, adjusters and other classes of dates.
    fn more(self: &Rc<Time>, name: &str, a: &[V]) -> EsResult<Option<V>> {
        let time = |t: Time| Ok(Some(V::time(t.fits()?)));
        let int = |n: i64| Ok(Some(V::Int(n)));
        let sign = if name.starts_with("minus") { -1 } else { 1 };
        // (the unit a method names, and its number)
        let part = |word: &str| name.strip_prefix(word).filter(|r| !r.is_empty());
        let nanos = |s: i64, n: u32| s as i128 * NANOS as i128 + n as i128;
        match (&**self, name, a) {
            (Time::Span(s, n), ..) => {
                let all = nanos(*s, *n);
                let by = |v: &V| -> EsResult<Option<i128>> {
                    let V::Time(t) = v else { return Ok(None) };
                    Ok(match &**t {
                        Time::Span(s, n) => Some(nanos(*s, *n)),
                        _ => None,
                    })
                };
                let of = |t: &str| match t {
                    "Days" => Some(DAY as i128 * NANOS as i128),
                    "Hours" => Some(3600 * NANOS as i128),
                    "Minutes" => Some(60 * NANOS as i128),
                    "Seconds" => Some(NANOS as i128),
                    "Millis" => Some(1_000_000),
                    "Nanos" => Some(1),
                    _ => None,
                };
                if let Some(u) = part("to").and_then(of) {
                    // (towards negative infinity for days and the like: they come of the seconds)
                    let n = match u >= NANOS as i128 {
                        true => (*s as i128) / (u / NANOS as i128),
                        false => all / u,
                    };
                    let n = i64::try_from(n).map_err(|_| thrown("arithmetic_exception", "long overflow"))?;
                    return int(n);
                }
                if let (Some(u), [V::Int(n)]) = (part("plus").or(part("minus")).and_then(of), a) {
                    return time(span_of(all + sign as i128 * *n as i128 * u)?);
                }
                match (name, a) {
                    ("getSeconds", []) => int(*s),
                    ("getNano", []) => int(*n as i64),
                    ("isZero", []) => Ok(Some(V::Bool(all == 0))),
                    ("isNegative", []) => Ok(Some(V::Bool(all < 0))),
                    ("abs", []) => time(span_by(all, if all < 0 { -1 } else { 1 })?),
                    ("negated", []) => time(span_by(all, -1)?),
                    ("multipliedBy", [V::Int(n)]) => time(span_by(all, *n)?),
                    ("dividedBy", [V::Int(0)]) => Err(thrown("arithmetic_exception", "Cannot divide by zero")),
                    ("dividedBy", [V::Int(n)]) => time(span_by(all / *n as i128, 1)?),
                    ("plus" | "minus", [v]) => match by(v)? {
                        Some(n) => time(span_of(all + sign as i128 * n)?),
                        None => Ok(None),
                    },
                    ("plus" | "minus", [V::Int(n), V::Time(u)]) => match &**u {
                        Time::Name(_, u) => {
                            let (len, part) = unit(u)?;
                            if !(0..=DAY).contains(&len) {
                                return Err(thrown(
                                    "unsupported_temporal_type_exception",
                                    "Unit must not have an estimated duration",
                                ));
                            }
                            let one = len as i128 * NANOS as i128 + part as i128;
                            time(span_of(all + sign as i128 * *n as i128 * one)?)
                        }
                        _ => Ok(None),
                    },
                    ("withSeconds", [V::Int(s)]) => time(Time::Span(*s, *n)),
                    ("withNanos", [V::Int(n)]) => time(Time::Span(*s, valid("NanoOfSecond", *n, 0, NANOS - 1)? as u32)),
                    ("get", [V::Time(u)]) => match &**u {
                        Time::Name(_, "SECONDS") => int(*s),
                        Time::Name(_, "NANOS") => int(*n as i64),
                        u => Err(thrown(
                            "unsupported_temporal_type_exception",
                            format!("Unsupported unit: {}", u.text()),
                        )),
                    },
                    ("addTo" | "subtractFrom", [V::Time(t)]) => {
                        t.call(if name == "addTo" { "plus" } else { "minus" }, &[V::Time(self.clone())])
                    }
                    ("getUnits", []) => Ok(Some(V::list(
                        ["SECONDS", "NANOS"].map(|n| V::time(Time::Name(UNIT, n))).to_vec(),
                    ))),
                    _ => Ok(None),
                }
            }
            (Time::Period(y, m, d), ..) => {
                let fits = |n: i64| {
                    i32::try_from(n).map_err(|_| thrown("arithmetic_exception", "integer overflow"))?;
                    Ok::<i64, EsError>(n)
                };
                let of = |y: Option<i64>, m: Option<i64>, d: Option<i64>| -> EsResult<Option<V>> {
                    let f = |n: Option<i64>| n.map_or(Err(thrown("arithmetic_exception", "long overflow")), fits);
                    time(Time::Period(f(y)?, f(m)?, f(d)?))
                };
                let some = |n: i64| Some(n);
                match (name, a) {
                    ("getYears", []) => int(*y),
                    ("getMonths", []) => int(*m),
                    ("getDays", []) => int(*d),
                    ("isZero", []) => Ok(Some(V::Bool((*y, *m, *d) == (0, 0, 0)))),
                    ("isNegative", []) => Ok(Some(V::Bool(*y < 0 || *m < 0 || *d < 0))),
                    ("toTotalMonths", []) => int(y * 12 + m),
                    ("negated", []) => of(some(-y), some(-m), some(-d)),
                    ("normalized", []) => time(Time::Period((y * 12 + m) / 12, (y * 12 + m) % 12, *d)),
                    ("multipliedBy", [V::Int(n)]) => of(y.checked_mul(*n), m.checked_mul(*n), d.checked_mul(*n)),
                    ("withYears", [V::Int(n)]) => of(some(*n), some(*m), some(*d)),
                    ("withMonths", [V::Int(n)]) => of(some(*y), some(*n), some(*d)),
                    ("withDays", [V::Int(n)]) => of(some(*y), some(*m), some(*n)),
                    ("plusYears" | "minusYears", [V::Int(n)]) => {
                        of(n.checked_mul(sign).and_then(|n| y.checked_add(n)), some(*m), some(*d))
                    }
                    ("plusMonths" | "minusMonths", [V::Int(n)]) => {
                        of(some(*y), n.checked_mul(sign).and_then(|n| m.checked_add(n)), some(*d))
                    }
                    ("plusDays" | "minusDays", [V::Int(n)]) => {
                        of(some(*y), some(*m), n.checked_mul(sign).and_then(|n| d.checked_add(n)))
                    }
                    ("plus" | "minus", [V::Time(p)]) => match &**p {
                        Time::Period(a, b, c) => of(some(y + sign * a), some(m + sign * b), some(d + sign * c)),
                        t => Err(err(format!("Unit must be Years, Months or Days, but was {}", t.text()))),
                    },
                    ("get", [V::Time(u)]) => match &**u {
                        Time::Name(_, "YEARS") => int(*y),
                        Time::Name(_, "MONTHS") => int(*m),
                        Time::Name(_, "DAYS") => int(*d),
                        u => Err(thrown(
                            "unsupported_temporal_type_exception",
                            format!("Unsupported unit: {}", u.text()),
                        )),
                    },
                    ("addTo" | "subtractFrom", [V::Time(t)]) => {
                        t.call(if name == "addTo" { "plus" } else { "minus" }, &[V::Time(self.clone())])
                    }
                    ("getUnits", []) => Ok(Some(V::list(
                        ["YEARS", "MONTHS", "DAYS"]
                            .map(|n| V::time(Time::Name(UNIT, n)))
                            .to_vec(),
                    ))),
                    _ => Ok(None),
                }
            }
            // a point in time, or a day, with a length of time or an adjuster
            (t, "plus" | "minus", [V::Time(by)]) => {
                let step = |t: &Rc<Time>, n: i64, u: &'static str| -> EsResult<Rc<Time>> {
                    if n == 0 {
                        return Ok(t.clone());
                    }
                    match t.call(name, &[V::Int(n), V::time(Time::Name(UNIT, u))])? {
                        Some(V::Time(t)) => Ok(t),
                        _ => Err(too_far()),
                    }
                };
                let _ = t;
                Ok(Some(V::Time(match &**by {
                    Time::Span(s, n) => step(&step(self, *s, "SECONDS")?, *n as i64, "NANOS")?,
                    // (whole years are added as years: `Year` has no months)
                    Time::Period(y, 0, d) => step(&step(self, *y, "YEARS")?, *d, "DAYS")?,
                    Time::Period(y, m, d) => step(&step(self, y * 12 + m, "MONTHS")?, *d, "DAYS")?,
                    t => {
                        return Err(super::call::class_cast_name(
                            t.type_name(),
                            "java.time.temporal.TemporalAmount",
                        ))
                    }
                })))
            }
            (t, "with", _) => match t.with(a)? {
                Some(t) => time(t),
                None => Ok(None),
            },
            (t, "isSupported", [V::Time(f)]) => Ok(match &**f {
                Time::Name(_, f) => Some(V::Bool(t.has(f))),
                _ => None,
            }),
            (Time::YearMonth(_) | Time::Year(_), "get" | "getLong", [V::Time(f)]) => match &**f {
                Time::Name(_, f) if !self.has(f) => Err(no_field(f)),
                f => {
                    let (y, m) = match &**self {
                        Time::YearMonth(m) => (m.div_euclid(12), m.rem_euclid(12) + 1),
                        Time::Year(y) => (*y, 1),
                        _ => return Ok(None),
                    };
                    let day = Rc::new(Time::Date(days_from_civil(y, m, 1)));
                    day.call(name, &[V::time(f.clone())])
                }
            },
            (Time::YearMonth(m), ..) => {
                let day = || days_from_civil(m.div_euclid(12), m.rem_euclid(12) + 1, 1);
                match (name, a) {
                    ("plus" | "minus", [V::Int(n), V::Time(u)]) => match &**u {
                        Time::Name(_, u) => match unit(u)? {
                            (len, _) if len < 0 && *u != WEEK_YEARS => {
                                let n = n.checked_mul(-len).ok_or_else(long)?;
                                time(Time::YearMonth(m.wrapping_add(n.wrapping_mul(sign))))
                            }
                            _ => Err(thrown(
                                "unsupported_temporal_type_exception",
                                format!("Unsupported unit: {}", said_unit(u)),
                            )),
                        },
                        _ => Ok(None),
                    },
                    ("plusMonths" | "minusMonths", [V::Int(n)]) => {
                        time(Time::YearMonth(m.wrapping_add(n.wrapping_mul(sign))))
                    }
                    ("plusYears" | "minusYears", [V::Int(n)]) => {
                        let y = year(later(m.div_euclid(12), sign, *n))?;
                        time(Time::YearMonth(y * 12 + m.rem_euclid(12)))
                    }
                    ("atDay", [V::Int(d)]) => Rc::new(Time::Date(day())).call("withDayOfMonth", &[V::Int(*d)]),
                    ("atEndOfMonth", []) => time(Time::Date(
                        day() + month_len(m.div_euclid(12), m.rem_euclid(12) + 1) - 1,
                    )),
                    ("isValidDay", [V::Int(d)]) => Ok(Some(V::Bool(
                        *d > 0 && *d <= month_len(m.div_euclid(12), m.rem_euclid(12) + 1),
                    ))),
                    ("withMonth", [V::Int(n)]) => {
                        valid("MonthOfYear", *n, 1, 12)?;
                        time(Time::YearMonth(m.div_euclid(12) * 12 + n - 1))
                    }
                    ("withYear", [V::Int(n)]) => time(Time::YearMonth(year(*n)? * 12 + m.rem_euclid(12))),
                    ("getYear" | "getMonthValue" | "getMonth" | "isLeapYear" | "lengthOfMonth" | "lengthOfYear", _) => {
                        Rc::new(Time::Date(day())).call(name, a)
                    }
                    _ => Ok(None),
                }
            }
            (Time::Year(y), ..) => match (name, a) {
                ("getValue", []) => int(*y),
                ("isLeap", []) => Ok(Some(V::Bool(leap(*y)))),
                ("length", []) => int(365 + leap(*y) as i64),
                ("plusYears" | "minusYears", [V::Int(n)]) => time(Time::Year(later(*y, sign, *n))),
                ("atDay", [V::Int(_)]) => Time::made("LocalDate", "ofYearDay", &[V::Int(*y), a[0].clone()]),
                ("atMonth", [_]) => Time::made("YearMonth", "of", &[V::Int(*y), a[0].clone()]),
                ("plus" | "minus", [V::Int(n), V::Time(u)]) => match &**u {
                    Time::Name(_, u) => match unit(u)? {
                        (len, _) if len <= -12 && *u != WEEK_YEARS => {
                            let n = n.checked_mul(-len / 12).ok_or_else(long)?;
                            time(Time::Year(later(*y, sign, n)))
                        }
                        _ => Err(thrown(
                            "unsupported_temporal_type_exception",
                            format!("Unsupported unit: {}", said_unit(u)),
                        )),
                    },
                    _ => Ok(None),
                },
                _ => Ok(None),
            },
            (Time::Month(m), ..) => match (name, a) {
                ("minus", [V::Int(n)]) => time(Time::Month((*m as i64 - n % 12).rem_euclid(12) as u8)),
                ("length", [V::Bool(l)]) => int(month_len(if *l { 2000 } else { 2001 }, *m as i64 + 1)),
                ("minLength", []) => int(month_len(2001, *m as i64 + 1)),
                ("maxLength", []) => int(month_len(2000, *m as i64 + 1)),
                ("firstMonthOfQuarter", []) => time(Time::Month(m / 3 * 3)),
                ("firstDayOfYear", [V::Bool(l)]) => {
                    let y = if *l { 2000 } else { 2001 };
                    int(days_from_civil(y, *m as i64 + 1, 1) - days_from_civil(y, 1, 1) + 1)
                }
                ("name", []) => Ok(Some(V::str(self.text()))),
                ("adjustInto", [V::Time(t)]) => t.call("with", &[V::Time(self.clone())]),
                _ => Ok(None),
            },
            (Time::Weekday(d), "minus", [V::Int(n)]) => time(Time::Weekday((*d as i64 - n % 7).rem_euclid(7) as u8)),
            (Time::Weekday(_) | Time::Name(..), "name", []) => Ok(Some(V::str(match &**self {
                Time::Name(_, n) => n.to_string(),
                t => t.text(),
            }))),
            (Time::Name(UNIT, u), _, _) => {
                let long = |u: &str| UNITS.iter().position(|x| x.0 == u).unwrap_or(0);
                match (name, a) {
                    ("isDateBased", []) => Ok(Some(V::Bool(long(u) >= 7 && *u != "FOREVER"))),
                    ("isTimeBased", []) => Ok(Some(V::Bool(long(u) < 7))),
                    ("isDurationEstimated", []) => Ok(Some(V::Bool(long(u) > 6))),
                    ("addTo", [V::Time(t), V::Int(n)]) => t.call("plus", &[V::Int(*n), V::Time(self.clone())]),
                    ("getDuration", []) => {
                        let (len, part) = unit(u)?;
                        time(match len < 0 {
                            // (a year is 365.2425 days)
                            true => Time::Span(31_556_952 / 12 * -len, 0),
                            false => Time::Span(len, part as u32),
                        })
                    }
                    ("ordinal", []) => int(long(u) as i64),
                    _ => Ok(None),
                }
            }
            (Time::Name(FIELD, _), "getFrom", [V::Time(t)]) => t.call("getLong", &[V::Time(self.clone())]),
            (Time::Name(FIELD, _), "adjustInto", [V::Time(t), n]) => {
                t.call("with", &[V::Time(self.clone()), n.clone()])
            }
            (Time::Name(FIELD, _), "isSupportedBy", [V::Time(t)]) => t.call("isSupported", &[V::Time(self.clone())]),
            (Time::Zone(z, _), ..) => match (name, a) {
                ("getTotalSeconds", []) => int(z.offset_at(0) / 1000),
                ("normalized", []) => time(match z {
                    Zone::Fixed(_) => Time::Zone(z.clone(), Id::Offset),
                    z => Time::Zone(z.clone(), Id::UTC),
                }),
                _ => Ok(None),
            },
            (Time::Offset(s, n, o), "toInstant", []) => {
                let _ = o;
                time(Time::Instant(*s, *n))
            }
            (Time::Offset(s, ..), "toEpochSecond", []) => int(*s),
            (Time::Offset(_, _, o), "getOffset", []) => time(Time::Zone(Zone::Fixed(*o), Id::Offset)),
            (Time::Offset(s, n, o), "toZonedDateTime", []) => time(Time::Zoned(*s, *n, Zone::Fixed(*o), Id::Offset)),
            (Time::Offset(s, n, _), "withOffsetSameInstant" | "atZoneSameInstant", [V::Time(z)]) => match &**z {
                Time::Zone(z, f) if name == "atZoneSameInstant" => time(Time::Zoned(*s, *n, z.clone(), *f)),
                Time::Zone(z, _) => time(Time::Offset(*s, *n, z.offset_at(0))),
                _ => Ok(None),
            },
            (Time::Offset(..), "withOffsetSameLocal" | "atZoneSimilarLocal", [V::Time(z)]) => {
                let w = self.wall().ok_or_else(too_far)?;
                match &**z {
                    Time::Zone(z, f) if name == "atZoneSimilarLocal" => time(Time::Zoned(0, 0, z.clone(), *f).moved(w)),
                    Time::Zone(z, _) => time(Time::Offset(0, 0, z.offset_at(0)).moved(w)),
                    _ => Ok(None),
                }
            }
            (Time::Zoned(s, n, z, _), "toOffsetDateTime", []) => {
                time(Time::Offset(*s, *n, z.offset_at(s.saturating_mul(1000))))
            }
            (Time::Zoned(..), "withZoneSameLocal", [V::Time(to)]) => match (&**to, self.wall()) {
                (Time::Zone(z, o), Some(w)) => time(Time::Zoned(0, 0, z.clone(), *o).moved(w)),
                _ => Ok(None),
            },
            (Time::Zoned(s, n, z, _), "withFixedOffsetZone", []) => time(Time::Zoned(
                *s,
                *n,
                Zone::Fixed(z.offset_at(s.saturating_mul(1000))),
                Id::Offset,
            )),
            (Time::Zoned(_, n, z, o), "withEarlierOffsetAtOverlap" | "withLaterOffsetAtOverlap", []) => {
                let Some(w) = self.wall() else {
                    return Ok(None);
                };
                let s = match name {
                    "withLaterOffsetAtOverlap" => utc_later(z, w.0),
                    _ => utc(z, w.0),
                };
                time(Time::Zoned(s, *n, z.clone(), *o))
            }
            (Time::Instant(s, n), "atOffset", [V::Time(z)]) => match &**z {
                Time::Zone(z, _) => time(Time::Offset(*s, *n, z.offset_at(0))),
                _ => Ok(None),
            },
            (Time::Local(s, n), "atZone" | "atOffset" | "toInstant" | "toEpochSecond", [V::Time(z)]) => {
                let Time::Zone(z, o) = &**z else { return Ok(None) };
                let at = Time::Zoned(0, 0, z.clone(), *o).moved(Wall(*s, *n));
                match (name, &at) {
                    ("atZone", _) => time(at),
                    ("atOffset", _) => time(Time::Offset(0, 0, z.offset_at(0)).moved(Wall(*s, *n))),
                    ("toInstant", Time::Zoned(s, n, ..)) => time(Time::Instant(*s, *n)),
                    (_, Time::Zoned(s, ..)) => int(*s),
                    _ => Ok(None),
                }
            }
            (Time::Date(d), "atStartOfDay", []) => time(Time::Local(d * DAY, 0)),
            (Time::Date(d), "atStartOfDay", [V::Time(z)]) => match &**z {
                Time::Zone(z, o) => time(Time::Zoned(0, 0, z.clone(), *o).moved(Wall(d * DAY, 0))),
                _ => Ok(None),
            },
            (Time::Date(_), "atTime", [V::Time(_)]) => {
                Time::made("LocalDateTime", "of", &[V::Time(self.clone()), a[0].clone()])
            }
            (Time::Date(_), "atTime", [_, _, ..]) => {
                let t = Time::made("LocalTime", "of", a)?.unwrap_or(V::Null);
                Time::made("LocalDateTime", "of", &[V::Time(self.clone()), t])
            }
            (Time::Clock(_), "atDate", [V::Time(d)]) => {
                Time::made("LocalDateTime", "of", &[V::Time(d.clone()), V::Time(self.clone())])
            }
            (Time::Date(d), "until", [V::Time(to)]) => match &**to {
                Time::Date(e) => time(period(*d, *e)),
                _ => Ok(None),
            },
            (t, "until", [V::Time(to), V::Time(u)]) => match &**u {
                Time::Name(_, u) => between(u, t, to).map(|n| Some(V::Int(n))),
                _ => Ok(None),
            },
            (Time::Instant(_, n), "getNano", []) => int(*n as i64),
            (Time::Instant(_, n), "get" | "getLong", [V::Time(f)]) => match &**f {
                Time::Name(_, "NANO_OF_SECOND") => int(*n as i64),
                Time::Name(_, "MICRO_OF_SECOND") => int(*n as i64 / 1000),
                Time::Name(_, "MILLI_OF_SECOND") => int(*n as i64 / 1_000_000),
                Time::Name(_, "INSTANT_SECONDS") => Ok(None),
                f => Err(thrown(
                    "unsupported_temporal_type_exception",
                    format!("Unsupported field: {}", f.text()),
                )),
            },
            (Time::Adjust(..), "adjustInto", [V::Time(t)]) => t.call("with", &[V::Time(self.clone())]),
            (Time::Weekday(_) | Time::Date(_) | Time::Clock(_), "adjustInto", [V::Time(t)]) => {
                t.call("with", &[V::Time(self.clone())])
            }
            // (as much as the text says, for the `from` of the class that is wanted)
            (Time::Format(p), "parse", [V::Str(s)]) => {
                let by = p.as_deref().and_then(read_by);
                let classes: &[&str] = match by {
                    // (which of them is seen from the letters: each could be made of any text with a day)
                    Some(p) => {
                        let letters: String = p.split('\'').step_by(2).collect();
                        let has = |l: &str| letters.contains(|c| l.contains(c));
                        match (has("uyYDdMLgwW"), has("HhKkANmsSn"), has("XxZzVvO")) {
                            (true, true, true) => &["ZonedDateTime", "LocalDateTime"],
                            (true, true, false) => &["LocalDateTime"],
                            (false, ..) => &["LocalTime"],
                            _ => &["LocalDate"],
                        }
                    }
                    None => &["ZonedDateTime", "LocalDateTime", "LocalDate", "LocalTime"],
                };
                let mut last = Ok(None);
                for class in classes {
                    last = read(class, s, by).map(|t| Some(V::time(t)));
                    if last.is_ok() {
                        break;
                    }
                }
                last
            }
            (Time::Format(_), "withLocale" | "withZone", _) => match name {
                "withLocale" => Ok(Some(V::Time(self.clone()))),
                _ => Err(EsError::unsupported("[DateTimeFormatter.withZone] in a script")),
            },
            _ => Ok(None),
        }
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
        (Wall(s + z.offset_at(s.saturating_mul(1000)) / 1000, n), s)
    }

    /// `InternalSqlScriptUtils.dateTrunc`; `None`: there is no such unit.
    pub fn truncated(&self, z: &Zone, offset: Id, unit: &str) -> Option<Time> {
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

    /// Sunday is 1.
    pub fn day_from_sunday(&self, z: &Zone) -> i64 {
        (weekday(self.at(z).0.day()) + 1) % 7 + 1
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
        (Time::Name(_, "NARROW" | "NARROW_STANDALONE"), _) => &name[..1],
        (Time::Name(_, "FULL" | "FULL_STANDALONE"), l) if *l != Time::Name(LOCALE, "ROOT") => name,
        _ => &name[..3],
    })
}

/// `ChronoUnit.between`.
fn between(name: &str, a: &Time, b: &Time) -> EsResult<i64> {
    let (len, part) = unit(name)?;
    let has = match a {
        Time::Instant(..) => (0..=DAY).contains(&len),
        Time::Clock(_) => (0..DAY).contains(&len),
        Time::Date(_) => !(0..DAY).contains(&len),
        Time::YearMonth(_) => len < 0 && name != WEEK_YEARS,
        Time::Year(_) => len <= -12 && name != WEEK_YEARS,
        Time::Zoned(..) | Time::Offset(..) | Time::Local(..) => true,
        _ => {
            return Err(err(format!(
                "cannot count the time between [{}] and [{}]",
                a.type_name(),
                b.type_name()
            )))
        }
    };
    if !has {
        return Err(no_unit(name));
    }
    // (the second is made of the class of the first, on its clock)
    let class = a.type_name().rsplit('.').next().unwrap_or_default();
    let b = b.converted(class)?.ok_or_else(|| {
        err(format!(
            "Unable to obtain {class} from TemporalAccessor: {} of type {}",
            b.text(),
            b.type_name()
        ))
    })?;
    if let (Time::YearMonth(x), Time::YearMonth(y)) = (a, &b) {
        return Ok((y - x) / -len);
    }
    if let (Time::Year(x), Time::Year(y)) = (a, &b) {
        return Ok((y - x) / (-len / 12));
    }
    let point = |t: &Time| match t {
        Time::Zoned(s, n, ..) | Time::Instant(s, n) | Time::Offset(s, n, _) => (*s, *n),
        t => t.wall().map_or((0, 0), |w| (w.0, w.1)),
    };
    let (x, y) = (point(a), point(&b));
    if !(0..DAY).contains(&len) {
        // on the calendar of the first
        let offset = match a {
            Time::Zoned(_, _, z, _) => z.offset_at(y.0.saturating_mul(1000)) / 1000,
            Time::Offset(_, _, o) => o / 1000,
            _ => 0,
        };
        let (p, q) = (a.wall().unwrap_or(Wall(x.0, x.1)), Wall(y.0 + offset, y.1));
        if name == WEEK_YEARS {
            let of = |w: Wall| w.field("WEEK_BASED_YEAR").unwrap_or(0);
            return Ok(of(q) - of(p));
        }
        let nanos = |w: Wall| w.0 as i128 * NANOS as i128 + w.1 as i128;
        if len >= DAY {
            return i64::try_from((nanos(q) - nanos(p)) / (len as i128 * NANOS as i128)).map_err(|_| long());
        }
        let of = |w: Wall| (w.day(), i128::from(w.in_day()) * i128::from(NANOS) + i128::from(w.1));
        return Ok(crate::datemath::months_between(of(p), of(q)) / -len);
    }
    let nanos = (y.0 - x.0) as i128 * NANOS as i128 + y.1 as i128 - x.1 as i128;
    let one = if len == 0 {
        part as i128
    } else {
        len as i128 * NANOS as i128
    };
    i64::try_from(nanos / one).map_err(|_| long())
}
