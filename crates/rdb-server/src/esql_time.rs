//! Dates in ES|QL: spans of time and calendar periods, instants moved by them, rounding down to a unit in the zone of
//! the query, the fields and the texts of a date.

use super::{Ty, V};
use crate::datemath::{civil_ms, civil_of, days_from_civil};
use crate::tz::Zone;

pub(super) const DAY: i64 = 86_400_000;

/// A length of time as `java.time.Duration` has it: whole seconds of 64 bits and the rest, here in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Length {
    secs: i64,
    rest: u16,
}

impl Length {
    pub fn of(ms: i128) -> Option<Length> {
        Some(Length {
            secs: ms.div_euclid(1000).try_into().ok()?,
            rest: ms.rem_euclid(1000) as u16,
        })
    }

    pub fn ms(self) -> i128 {
        i128::from(self.secs) * 1000 + i128::from(self.rest)
    }
}

/// Why a number with a unit is not a span.
pub(super) enum BadSpan {
    Unit,
    Range,
}

/// `n` units as a period of the calendar (days and more) or as a span of time (hours and less).
pub(super) fn span(n: i64, unit: &str) -> Result<(V, Ty), BadSpan> {
    let int = |by: i64| -> Result<i32, BadSpan> {
        n.checked_mul(by)
            .and_then(|n| i32::try_from(n).ok())
            .ok_or(BadSpan::Range)
    };
    let ms = |by: i64| {
        Length::of(i128::from(n) * i128::from(by))
            .map(|l| (V::Span(l), Ty::TimeDuration))
            .ok_or(BadSpan::Range)
    };
    let period = |y: i32, m: i32, d: i32| Ok((V::Period(y, m, d), Ty::DatePeriod));
    match unit.to_ascii_lowercase().as_str() {
        "millisecond" | "milliseconds" | "ms" => ms(1),
        "second" | "seconds" | "sec" | "s" => ms(1000),
        "minute" | "minutes" | "min" | "m" => ms(60_000),
        "hour" | "hours" | "h" => ms(3_600_000),
        "day" | "days" | "d" => period(0, 0, int(1)?),
        "week" | "weeks" | "w" => period(0, 0, int(7)?),
        "month" | "months" | "mo" => period(0, int(1)?, 0),
        "quarter" | "quarters" | "q" => period(0, int(3)?, 0),
        "year" | "years" | "yr" | "y" => period(int(1)?, 0, 0),
        _ => Err(BadSpan::Unit),
    }
}

/// A text such as `1 day` or `3h` as a span. `Ok(None)`: it does not look like one.
pub(super) fn span_text(s: &str) -> Result<Option<(V, Ty)>, String> {
    let s = s.trim();
    let digits = s
        .char_indices()
        .find(|(i, c)| !(c.is_ascii_digit() || *i == 0 && matches!(c, '-' | '+')))
        .map_or(s.len(), |(i, _)| i);
    let (n, unit) = (&s[..digits], s[digits..].trim());
    // (of a text only this much is read)
    let Ok(n) = n.parse::<i32>().map(i64::from) else {
        return Ok(None);
    };
    if unit.is_empty() || !unit.chars().all(|c| c.is_ascii_alphabetic()) {
        return Ok(None);
    }
    match span(n, unit) {
        Ok(v) => Ok(Some(v)),
        Err(BadSpan::Unit) => Err(format!("Unexpected temporal unit: '{unit}'")),
        Err(BadSpan::Range) => Err(format!("Number [{n}] outside of [{unit}] range")),
    }
}

/// The instant of a wall-clock time that is the beginning of something: of a time that a zone skipped, the moment it
/// did so.
fn start_of(local: i64, zone: &Zone) -> i64 {
    let at = zone.to_utc(local);
    let gap = zone.to_local(at).saturating_sub(local);
    if gap > 0 {
        if let Some(t) = zone.next_transition(at.saturating_sub(gap + 1)) {
            return t.min(at);
        }
    }
    at
}

fn month_len(y: i64, m: i64) -> i64 {
    let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
    days_from_civil(ny, nm, 1) - days_from_civil(y, m, 1)
}

/// An instant moved by a period of the calendar, `sign` times. The error: a year there is not, if it is that.
pub(super) fn shifted(ms: i64, (y, m, d): (i32, i32, i32), sign: i64, zone: &Zone) -> Result<i64, Option<i64>> {
    let local = zone.to_local(ms);
    let (cy, cm, cd, rest) = civil_of(local);
    let months = cy * 12 + cm - 1 + sign * (i64::from(y) * 12 + i64::from(m));
    let (ny, nm) = (months.div_euclid(12), months.rem_euclid(12) + 1);
    // (the years of java.time)
    if !(-999_999_999..=999_999_999).contains(&ny) {
        return Err(Some(ny));
    }

    let day = cd.min(month_len(ny, nm));
    let moved = i128::from(days_from_civil(ny, nm, day) + sign * i64::from(d)) * i128::from(DAY);
    let moved = i64::try_from(moved + i128::from(rest)).map_err(|_| None)?;
    // (what stays at the same time of the clock keeps the offset it had where both are possible)
    let same = moved.checked_sub(zone.offset_at(ms)).ok_or(None)?;
    if zone.to_local(same) == moved {
        return Ok(same);
    }
    Ok(zone.to_utc(moved))
}

/// A unit dates are rounded down to.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Unit {
    Day,
    Week,
    /// so many months, counted from the year 1
    Months(i64),
    Years(i64),
    /// milliseconds, counted from 1970
    Fixed(i64),
}

impl Unit {
    /// The unit of a span, as `DATE_TRUNC` and `BUCKET` take it.
    pub fn of(v: &V) -> Result<Unit, &'static str> {
        const NOT_POSITIVE: &str = "Zero or negative time interval is not supported";
        match *v {
            V::Period(y, m, d) => {
                if y < 0 || m < 0 || d < 0 || (y, m, d) == (0, 0, 0) {
                    return Err(NOT_POSITIVE);
                }
                match (y, m, d) {
                    (0, 0, 1) => Ok(Unit::Day),
                    (0, 0, 7) => Ok(Unit::Week),
                    (0, 0, d) => Ok(Unit::Fixed(i64::from(d) * DAY)),
                    (0, m, 0) => Ok(Unit::Months(i64::from(m))),
                    (y, 0, 0) => Ok(Unit::Years(i64::from(y))),
                    _ => Err("Time interval with multiple periods is not supported"),
                }
            }
            V::Span(l) if l.ms() <= 0 => Err(NOT_POSITIVE),
            // (an end of time: everything is in one of two units)
            V::Span(l) => Ok(Unit::Fixed(l.ms().try_into().unwrap_or(i64::MAX))),
            _ => Err("Time interval is not supported"),
        }
    }

    /// The beginning of the unit an instant is in.
    pub fn floor(self, ms: i64, zone: &Zone) -> i64 {
        let local = zone.to_local(ms);
        if let Unit::Fixed(by) = self {
            let down = local.div_euclid(by).saturating_mul(by);
            let same = down.saturating_sub(zone.offset_at(ms));
            if zone.to_local(same) == down {
                return same;
            }
            return start_of(down, zone).min(ms);
        }
        start_of(self.local_floor(local), zone)
    }

    fn local_floor(self, local: i64) -> i64 {
        let day = local.div_euclid(DAY);
        match self {
            Unit::Day => day * DAY,
            // (1970-01-01 was a Thursday)
            Unit::Week => (day - (day + 3).rem_euclid(7)) * DAY,
            Unit::Months(n) => {
                let (y, m, _, _) = civil_of(local);
                let at = ((y - 1) * 12 + m - 1).div_euclid(n) * n;
                civil_ms(at.div_euclid(12) + 1, at.rem_euclid(12) + 1, 1)
            }
            Unit::Years(n) => {
                let (y, _, _, _) = civil_of(local);
                civil_ms((y - 1).div_euclid(n) * n + 1, 1, 1)
            }
            Unit::Fixed(by) => local.div_euclid(by) * by,
        }
    }

    /// The beginning of the unit after the one that begins at `ms`.
    fn next(self, ms: i64, zone: &Zone) -> i64 {
        let local = zone.to_local(ms);
        let to = match self {
            Unit::Day => local + DAY,
            Unit::Week => local + 7 * DAY,
            Unit::Months(n) => {
                let (y, m, _, _) = civil_of(local);
                let at = y * 12 + m - 1 + n;
                civil_ms(at.div_euclid(12), at.rem_euclid(12) + 1, 1)
            }
            Unit::Years(n) => civil_ms(civil_of(local).0 + n, 1, 1),
            Unit::Fixed(by) => local.saturating_add(by),
        };
        let to = start_of(self.local_floor(to), zone);
        // (an hour the clock shows twice)
        if to > ms {
            return to;
        }
        match self {
            Unit::Fixed(by) => ms.saturating_add(by),
            _ => ms.saturating_add(DAY),
        }
    }

    /// Whether at most `buckets` of the unit span `from .. to`.
    fn fits(self, buckets: i64, from: i64, to: i64, zone: &Zone) -> bool {
        if buckets <= 0 {
            return false;
        }
        const MOST: usize = 1_000_000;
        let about = |width: i64| {
            let span = to as f64 - self.floor(from, zone) as f64 + 30.0 * DAY as f64;
            buckets as f64 >= (span / width as f64).floor()
        };
        if let Unit::Fixed(width) = self {
            let (mut at, mut count) = (self.floor(from, zone), 0i64);
            let mut turns = 0;
            while at < to {
                turns += 1;
                crate::util::paced(1);
                if turns > MOST {
                    return about(width);
                }
                let end = zone.next_transition(at).unwrap_or(i64::MAX);
                let within = (i128::from(end.min(to)) - i128::from(at) + i128::from(width) - 1) / i128::from(width);
                let Some(sum) = i64::try_from(within).ok().and_then(|n| count.checked_add(n)) else {
                    return false;
                };
                count = sum;
                if count > buckets {
                    return false;
                }
                if end >= to {
                    break;
                }
                at = self.next(at + (within as i64 - 1) * width, zone);
            }
            return count <= buckets;
        }
        let mut at = self.floor(from, zone);
        for n in 0..buckets {
            if n as usize >= MOST {
                return about(match self {
                    Unit::Day => DAY,
                    Unit::Week => 7 * DAY,
                    Unit::Months(n) => n * 2_629_746_000,
                    Unit::Years(n) => n * 31_556_952_000,
                    Unit::Fixed(ms) => ms,
                });
            }
            crate::util::paced(1);
            at = self.next(at, zone);
            if at >= to {
                return true;
            }
        }
        false
    }

    /// The finest unit that makes at most `buckets` of the time from `from` to `to`.
    pub fn pick(buckets: i64, from: i64, to: i64, zone: &Zone) -> Unit {
        const FINE: [Unit; 16] = [
            Unit::Day,
            Unit::Fixed(12 * 3_600_000),
            Unit::Fixed(3 * 3_600_000),
            Unit::Fixed(3_600_000),
            Unit::Fixed(30 * 60_000),
            Unit::Fixed(10 * 60_000),
            Unit::Fixed(5 * 60_000),
            Unit::Fixed(60_000),
            Unit::Fixed(30_000),
            Unit::Fixed(10_000),
            Unit::Fixed(5_000),
            Unit::Fixed(1_000),
            Unit::Fixed(100),
            Unit::Fixed(50),
            Unit::Fixed(10),
            Unit::Fixed(1),
        ];
        let fine = FINE.partition_point(|u| u.fits(buckets, from, to, zone));
        if fine > 0 {
            return FINE[fine - 1];
        }
        [Unit::Week, Unit::Months(1)]
            .into_iter()
            .find(|u| u.fits(buckets, from, to, zone))
            .unwrap_or(Unit::Years(1))
    }

    /// The unit as the metadata of a column tells it: a number and the name of the unit.
    pub fn named(self) -> (i64, &'static str) {
        match self {
            Unit::Day => (1, "day"),
            Unit::Week => (1, "week"),
            Unit::Months(3) => (1, "quarter"),
            Unit::Months(n) => (n, "month"),
            Unit::Years(n) => (n, "year"),
            Unit::Fixed(ms) => [(DAY, "day"), (3_600_000, "hour"), (60_000, "minute"), (1_000, "second")]
                .into_iter()
                .find(|(by, _)| ms % by == 0)
                .map_or((ms, "millisecond"), |(by, name)| (ms / by, name)),
        }
    }
}

// ---------------------------------------------------------------- texts

pub(super) const NANOS_LAST: &str = "2262-04-11T23:47:16.854775807";

/// Milliseconds as nanoseconds, or why there are none.
pub(super) fn nanos_of(ms: i64) -> Result<i64, String> {
    let text = || crate::datemath::format_date(Some("uuuu-MM-dd'T'HH:mm:ss"), ms, &Zone::UTC);
    if ms < 0 {
        return Err(format!(
            "date[{}Z] is before the epoch in 1970 and cannot be stored in nanosecond resolution",
            text()
        ));
    }
    ms.checked_mul(1_000_000).ok_or_else(|| {
        format!(
            "date[{}Z] is after {NANOS_LAST} and cannot be stored in nanosecond resolution",
            text()
        )
    })
}

/// [`nanos_of`] an instant that is a value: what is wrong is told in another way.
pub(super) fn nanos_of_millis(ms: i64) -> Result<i64, String> {
    nanos_of(ms).map_err(|_| match ms < 0 {
        true => format!("milliSeconds [{ms}] are before the epoch in 1970 and cannot be converted to nanoseconds"),
        false => format!("milliSeconds [{ms}] are after {NANOS_LAST} and cannot be converted to nanoseconds"),
    })
}

/// A date of a query or of a value, in milliseconds.
pub(super) fn millis(s: &str, zone: &Zone) -> Result<i64, String> {
    const FORMAT: &str = "strict_date_optional_time";
    let year = s.split('-').next().unwrap_or("");
    let fits = year.len() == 4 || s.starts_with(['-', '+']);
    match crate::datemath::parse_date(s, FORMAT, zone).filter(|_| fits && !s.contains(' ')) {
        Some(ms) => Ok(ms),
        None => {
            if s.is_empty() {
                return Err("cannot parse empty datetime".into());
            }
            Err(impossible(s).unwrap_or_else(|| format!("failed to parse date field [{s}] with format [{FORMAT}]")))
        }
    }
}

/// What java.time says of a day a month does not have.
fn impossible(s: &str) -> Option<String> {
    let b = s.as_bytes();
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let (y, m, d) = (
        s.get(..4)?.parse::<i64>().ok()?,
        s.get(5..7)?.parse::<i64>().ok()?,
        s.get(8..10)?.parse::<i64>().ok()?,
    );
    if !(1..=12).contains(&m) || !(29..=31).contains(&d) || d <= month_len(y, m) {
        return None;
    }
    Some(if m == 2 && d == 29 {
        format!("Invalid date 'February 29' as '{y}' is not a leap year")
    } else {
        format!(
            "Invalid date '{} {d}'",
            crate::datefmt::MONTHS[m as usize - 1].to_uppercase()
        )
    })
}

/// A date of a query or of a value, in nanoseconds.
pub(super) fn nanos(s: &str, zone: &Zone) -> Result<i64, String> {
    let ms =
        millis(s, zone).map_err(|e| e.replace("[strict_date_optional_time]", "[strict_date_optional_time_nanos]"))?;
    // (this format has no time without seconds)
    if let Some((_, time)) = s.split_once('T').filter(|(_, t)| !t.is_empty()) {
        if time.len() < 8 || !time.is_char_boundary(8) || time[..8].matches(':').count() != 2 {
            return Err(format!(
                "failed to parse date field [{s}] with format [strict_date_optional_time_nanos]"
            ));
        }
    }
    let ns = nanos_of(ms)?;
    // (the digits of the second past the third)
    let more = s.find('.').map_or(0, |dot| {
        let digits = s[dot + 1..].bytes().take_while(u8::is_ascii_digit).take(9);
        let (n, len) = digits.fold((0i64, 0u32), |(n, len), d| (n * 10 + i64::from(d - b'0'), len + 1));
        (n * 10i64.pow(9 - len)) % 1_000_000
    });
    ns.checked_add(more)
        .ok_or_else(|| format!("date[{s}] is after {NANOS_LAST} and cannot be stored in nanosecond resolution"))
}

/// An instant as Elasticsearch writes it.
pub(super) fn text(ms: i64, zone: &Zone) -> String {
    crate::datemath::format_date(Some("strict_date_optional_time"), ms, zone)
}

/// An instant in nanoseconds as Elasticsearch writes it: with the digits it has, at least three.
pub(super) fn nanos_text(ns: i64, zone: &Zone) -> String {
    let (ms, more) = (ns.div_euclid(1_000_000), ns.rem_euclid(1_000_000));
    let s = text(ms, zone);
    if more == 0 {
        return s;
    }
    let digits = format!("{more:06}");
    let at = s.find('.').map_or(s.len(), |d| (d + 4).min(s.len()));
    format!("{}{}{}", &s[..at], digits.trim_end_matches('0'), &s[at..])
}

// ---------------------------------------------------------------- fields of a date

/// The fields `DATE_EXTRACT` knows: those of java.time's `ChronoField`.
const FIELDS: [&str; 30] = [
    "nano_of_second",
    "nano_of_day",
    "micro_of_second",
    "micro_of_day",
    "milli_of_second",
    "milli_of_day",
    "second_of_minute",
    "second_of_day",
    "minute_of_hour",
    "minute_of_day",
    "hour_of_ampm",
    "clock_hour_of_ampm",
    "hour_of_day",
    "clock_hour_of_day",
    "ampm_of_day",
    "day_of_week",
    "aligned_day_of_week_in_month",
    "aligned_day_of_week_in_year",
    "day_of_month",
    "day_of_year",
    "epoch_day",
    "aligned_week_of_month",
    "aligned_week_of_year",
    "month_of_year",
    "proleptic_month",
    "year_of_era",
    "year",
    "era",
    "instant_seconds",
    "offset_seconds",
];

pub(super) fn is_field(name: &str) -> bool {
    FIELDS.contains(&name.to_ascii_lowercase().as_str())
}

/// A field of an instant; `nano`: the nanoseconds past the millisecond.
pub(super) fn field(name: &str, ms: i64, nano: i64, zone: &Zone) -> Option<i64> {
    let local = zone.to_local(ms);
    let (y, m, d, rest) = civil_of(local);
    let day = local.div_euclid(DAY);
    let of_year = day - civil_ms(y, 1, 1) / DAY + 1;
    let hour = rest / 3_600_000;
    let twelve = |h: i64, n: i64| if h % n == 0 { n } else { h % n };
    Some(match name.to_ascii_lowercase().as_str() {
        "nano_of_second" => rest % 1000 * 1_000_000 + nano,
        "nano_of_day" => rest * 1_000_000 + nano,
        "micro_of_second" => rest % 1000 * 1000 + nano / 1000,
        "micro_of_day" => rest * 1000 + nano / 1000,
        "milli_of_second" => rest % 1000,
        "milli_of_day" => rest,
        "second_of_minute" => rest / 1000 % 60,
        "second_of_day" => rest / 1000,
        "minute_of_hour" => rest / 60_000 % 60,
        "minute_of_day" => rest / 60_000,
        "hour_of_ampm" => hour % 12,
        "clock_hour_of_ampm" => twelve(hour, 12),
        "hour_of_day" => hour,
        "clock_hour_of_day" => twelve(hour, 24),
        "ampm_of_day" => hour / 12,
        "day_of_week" => (day + 3).rem_euclid(7) + 1,
        "aligned_day_of_week_in_month" => (d - 1) % 7 + 1,
        "aligned_day_of_week_in_year" => (of_year - 1) % 7 + 1,
        "day_of_month" => d,
        "day_of_year" => of_year,
        "epoch_day" => day,
        "aligned_week_of_month" => (d - 1) / 7 + 1,
        "aligned_week_of_year" => (of_year - 1) / 7 + 1,
        "month_of_year" => m,
        "proleptic_month" => y * 12 + m - 1,
        "year_of_era" => {
            if y >= 1 {
                y
            } else {
                1 - y
            }
        }
        "year" => y,
        "era" => i64::from(y >= 1),
        "instant_seconds" => ms.div_euclid(1000),
        "offset_seconds" => zone.offset_at(ms) / 1000,
        _ => return None,
    })
}

/// The day of the week, from Monday (0), and the month, from January (0).
pub(super) fn day_and_month(ms: i64, zone: &Zone) -> (usize, usize) {
    let local = zone.to_local(ms);
    let day = (local.div_euclid(DAY) + 3).rem_euclid(7);
    (day as usize, civil_of(local).1 as usize - 1)
}

/// The parts `DATE_DIFF` counts, with their other names.
const PARTS: [(&str, &[&str]); 13] = [
    ("YEAR", &["years", "yyyy", "yy"]),
    ("QUARTER", &["quarters", "qq", "q"]),
    ("MONTH", &["months", "mm", "m"]),
    ("DAYOFYEAR", &["dy", "y"]),
    ("DAY", &["days", "dd", "d"]),
    ("WEEK", &["weeks", "wk", "ww"]),
    ("WEEKDAY", &["weekdays", "dw"]),
    ("HOUR", &["hours", "hh"]),
    ("MINUTE", &["minutes", "mi", "n"]),
    ("SECOND", &["seconds", "ss", "s"]),
    ("MILLISECOND", &["milliseconds", "ms"]),
    ("MICROSECOND", &["microseconds", "mcs"]),
    ("NANOSECOND", &["nanoseconds", "ns"]),
];

/// The part of a name, or what to say of one there is not.
pub(super) fn part(name: &str) -> Result<usize, String> {
    let lower = name.to_ascii_lowercase();
    let found = PARTS
        .iter()
        .position(|(n, more)| n.eq_ignore_ascii_case(&lower) || more.contains(&lower.as_str()));
    found.ok_or_else(|| {
        let all = PARTS
            .iter()
            .flat_map(|(n, more)| std::iter::once(*n).chain(more.iter().copied()));
        let all: Vec<String> = all.map(str::to_ascii_lowercase).collect();
        let names: Vec<&str> = all.iter().map(String::as_str).collect();
        let near = super::similar(&lower, &names);
        if near.is_empty() {
            let names: Vec<&str> = PARTS.iter().map(|p| p.0).collect();
            return format!(
                "A value of [{}] or their aliases is required; received [{name}]",
                names.join(", ")
            );
        }
        format!(
            "Received value [{name}] is not valid date part to add; did you mean [{}]?",
            near.join(", ")
        )
    })
}

/// How many times the part `p` lies between two instants (nanoseconds), or what overflows.
pub(super) fn difference(p: usize, from: i128, to: i128, zone: &Zone) -> Result<i64, String> {
    let n = between(p, from, to, zone);
    i32::try_from(n)
        .map(i64::from)
        .map_err(|_| format!("[{n}] out of [integer] range"))
}

fn between(p: usize, from: i128, to: i128, zone: &Zone) -> i128 {
    let ms = |n: i128| n.div_euclid(1_000_000) as i64;
    let time = |unit: i128| (to - from) / unit;
    // whole months between the two, as java.time counts them
    let months = || {
        let (a, b) = (zone.to_local(ms(from)), zone.to_local(ms(to)));
        let ((y1, m1, d1, r1), (y2, m2, d2, r2)) = (civil_of(a), civil_of(b));
        let whole = (y2 * 12 + m2) - (y1 * 12 + m1);
        let past = (d2, r2, to.rem_euclid(1_000_000)).cmp(&(d1, r1, from.rem_euclid(1_000_000)));
        if whole > 0 && past == std::cmp::Ordering::Less {
            whole - 1
        } else if whole < 0 && past == std::cmp::Ordering::Greater {
            whole + 1
        } else {
            whole
        }
    };
    // whole days on the clock of the zone
    let days = || {
        let local = |n: i128| n + i128::from(zone.offset_at(ms(n))) * 1_000_000;
        (local(to) - local(from)) / (i128::from(DAY) * 1_000_000)
    };
    match PARTS[p].0 {
        "YEAR" => i128::from(months() / 12),
        "QUARTER" => i128::from(months() / 3),
        "MONTH" => i128::from(months()),
        "DAYOFYEAR" | "DAY" | "WEEKDAY" => days(),
        "WEEK" => days() / 7,
        "HOUR" => time(3_600_000_000_000),
        "MINUTE" => time(60_000_000_000),
        "SECOND" => time(1_000_000_000),
        "MILLISECOND" => time(1_000_000),
        "MICROSECOND" => time(1_000),
        _ => time(1),
    }
}

/// How many of the part `of` fit into the part `into` an instant is in: `DATE_UNIT_COUNT`.
pub(super) fn fitting(of: usize, into: usize, ms: i64, zone: &Zone) -> Result<i64, String> {
    let nanos = |p: usize| match PARTS[p].0 {
        "HOUR" => Some(3_600_000_000_000i64),
        "MINUTE" => Some(60_000_000_000),
        "SECOND" => Some(1_000_000_000),
        "MILLISECOND" => Some(1_000_000),
        "MICROSECOND" => Some(1_000),
        "NANOSECOND" => Some(1),
        _ => None,
    };
    if of == into {
        return Ok(1);
    }
    if let (Some(a), Some(b)) = (nanos(into), nanos(of)) {
        return Ok(a / b);
    }
    let (unit, next) = match (PARTS[into].0, PARTS[of].0) {
        ("WEEK", "DAY" | "DAYOFYEAR" | "WEEKDAY") => return Ok(7),
        ("YEAR", "MONTH") => return Ok(12),
        ("YEAR", "QUARTER") => return Ok(4),
        ("DAY", _) => (Unit::Day, (0, 0, 1)),
        ("WEEK", _) => (Unit::Week, (0, 0, 7)),
        ("MONTH", _) => (Unit::Months(1), (0, 1, 0)),
        ("YEAR", _) => (Unit::Years(1), (1, 0, 0)),
        (part, _) => {
            crate::memgov::raise(crate::error::EsError::illegal(format!("Unsupported unit [{part}]")));
        }
    };
    let start = unit.floor(ms, zone);
    let end = shifted(start, next, 1, zone).map_err(|_| "long overflow")?;
    let ns = |ms: i64| i128::from(ms) * 1_000_000;
    i64::try_from(between(of, ns(start), ns(end), zone)).map_err(|_| "long overflow".into())
}
