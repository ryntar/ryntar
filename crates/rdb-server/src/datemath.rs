//! Date values of queries: date math (`now-1d/d`, `2026-01-01||+1M`), `format`, `time_zone`, and rounding
//! of incomplete dates.
//!
//! Elasticsearch rules reproduced here:
//!
//! * a value is `now` or a date followed by `||`, then any number of `+N<unit>`, `-N<unit>`, `/<unit>`
//!   (units `y M w d h H m s`);
//! * days and longer units are counted on the calendar of the zone, hours and shorter ones in time that passes: where the
//!   clock is changed the two differ;
//! * rounding (`/d`, or a date with missing components such as `2026-01`) goes **down** for `gte` / `lt` and
//!   **up** — to the last millisecond of the unit — for `gt` / `lte`;
//! * `time_zone` applies to dates written without an offset and to rounding; it does not move `now`.
//!
//! Zones are UTC offsets (`+03:00`, `-0530`, `Z`, `UTC`) and IANA names (`Europe/Berlin`), see [`crate::tz`].
use serde_json::Value as J;

use crate::datefmt::Widths;

const SECOND: i64 = 1000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

/// How date values of one request are read.
#[derive(Clone, Debug, PartialEq)]
pub struct DateOpts {
    /// `format` of the query: one or more patterns separated by `||`
    pub format: Option<String>,
    /// `time_zone` of the query
    pub zone: crate::tz::Zone,
    /// the instant `now` stands for — taken once per request, so every shard sees the same value
    pub now: i64,
    /// A number is read as its text by the format; else it is milliseconds, whatever the format.
    pub texts: bool,
}

impl DateOpts {
    pub fn new(format: Option<&str>, time_zone: Option<&str>) -> Result<DateOpts, String> {
        format.map_or(Ok(()), format_length)?;
        let zone = match time_zone {
            None => crate::tz::Zone::UTC,
            Some(z) => crate::tz::Zone::parse(z).ok_or_else(|| crate::tz::why_unknown(z))?,
        };
        Ok(DateOpts {
            format: format.map(String::from),
            zone,
            now: crate::util::now_ms() as i64,
            texts: false,
        })
    }
}

/// The error of a date that cannot be read: that its format is none is no fault of the date.
pub fn no_date(why: String) -> crate::error::EsError {
    match why.starts_with("Invalid format: [") {
        true => crate::error::EsError::illegal(why),
        false => crate::error::EsError::new(400, "parse_exception", why),
    }
}

/// An offset written inside a date (`Z`, `+03:00`, `-0530`) → milliseconds east of UTC.
pub fn parse_zone(z: &str) -> Option<i64> {
    crate::tz::Zone::parse_fixed(z)
}

// ------------------------------------------------------------------ calendar

/// Milliseconds since the epoch of midnight of a civil date; past the ends of a long it goes on from the other one, as
/// Elasticsearch does.
pub fn civil_ms(y: i64, m: i64, d: i64) -> i64 {
    days_from_civil(y, m, d).wrapping_mul(DAY)
}

/// How many whole months lie between two times of a clock, each a day (since 1970-01-01) and the time of that day, as
/// java.time counts them: a last day that is not over is none, and a month is over on the day of the number it began on.
pub fn months_between(from: (i64, i128), to: (i64, i128)) -> i64 {
    let last = match to.0.cmp(&from.0) {
        std::cmp::Ordering::Greater if to.1 < from.1 => to.0 - 1,
        std::cmp::Ordering::Less if to.1 > from.1 => to.0 + 1,
        _ => to.0,
    };
    let of = |day: i64| {
        let (y, m, d) = civil_from_days(day);
        (y * 12 + m) * 32 + d
    };
    (of(last) - of(from.0)) / 32
}

/// (year, month, day, milliseconds into the day) of a timestamp.
pub fn civil_of(ms: i64) -> (i64, i64, i64, i64) {
    let (y, m, d) = civil_from_days(ms.div_euclid(DAY));
    (y, m, d, ms.rem_euclid(DAY))
}

/// Days since 1970-01-01 of a civil date (proleptic Gregorian; H. Hinnant's algorithm).
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn days_in_month(y: i64, m: i64) -> i64 {
    days_from_civil(if m == 12 { y + 1 } else { y }, if m == 12 { 1 } else { m + 1 }, 1) - days_from_civil(y, m, 1)
}

/// Adds calendar months to a local timestamp, clamping the day to the length of the target month.
fn add_months(local: i64, n: i64) -> Option<i64> {
    let (days, in_day) = (local.div_euclid(DAY), local.rem_euclid(DAY));
    let (y, m, d) = civil_from_days(days);
    let total = (y * 12 + (m - 1)).checked_add(n)?;
    let (ny, nm) = (total.div_euclid(12), total.rem_euclid(12) + 1);
    // (years whose days do not fit are far out of the range)
    if ny.unsigned_abs() > 300_000_000 {
        return None;
    }
    in_range(days_from_civil(ny, nm, d.min(days_in_month(ny, nm))).checked_mul(DAY)? + in_day)
}

/// The times that can be computed with: about 290,000,000 years around 1970, with room to add a zone or a month.
const MAX_TIME: i64 = i64::MAX - 400 * DAY;

fn in_range(t: i64) -> Option<i64> {
    (t.unsigned_abs() <= MAX_TIME as u64).then_some(t)
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Unit {
    Year,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Milli,
}

impl Unit {
    fn of(c: char) -> Option<Unit> {
        Some(match c {
            'y' => Unit::Year,
            'M' => Unit::Month,
            'w' => Unit::Week,
            'd' => Unit::Day,
            'h' | 'H' => Unit::Hour,
            'm' => Unit::Minute,
            's' => Unit::Second,
            _ => return None,
        })
    }

    /// Start of the unit containing a local timestamp.
    fn floor(self, local: i64) -> i64 {
        let days = local.div_euclid(DAY);
        let (y, m, _) = civil_from_days(days);
        match self {
            Unit::Year => days_from_civil(y, 1, 1) * DAY,
            Unit::Month => days_from_civil(y, m, 1) * DAY,
            // ISO weeks start on Monday; 1970-01-01 was a Thursday
            Unit::Week => (days - (days + 3).rem_euclid(7)) * DAY,
            Unit::Day => days * DAY,
            Unit::Hour => local - local.rem_euclid(HOUR),
            Unit::Minute => local - local.rem_euclid(MINUTE),
            Unit::Second => local - local.rem_euclid(SECOND),
            Unit::Milli => local,
        }
    }

    fn add(self, local: i64, n: i64) -> Option<i64> {
        let ms = match self {
            Unit::Year => return add_months(local, n.checked_mul(12)?),
            Unit::Month => return add_months(local, n),
            Unit::Week => 7 * DAY,
            Unit::Day => DAY,
            Unit::Hour => HOUR,
            Unit::Minute => MINUTE,
            Unit::Second => SECOND,
            Unit::Milli => 1,
        };
        ms.checked_mul(n)?
            .checked_add(local)
            .filter(|t| t.unsigned_abs() <= MAX_TIME as u64)
    }

    /// Whether it is counted in instants, as java.time does it: an hour has 60 minutes even where the clock is changed,
    /// but a day ends at midnight.
    fn is_time(self) -> bool {
        matches!(self, Unit::Hour | Unit::Minute | Unit::Second | Unit::Milli)
    }

    /// Adds `n` units to an instant in a zone.
    fn add_in(self, utc: i64, n: i64, zone: &crate::tz::Zone) -> Option<i64> {
        if self.is_time() {
            return self.add(utc, n);
        }
        let offset = zone.offset_at(utc);
        Some(zone.to_utc_near(self.add(utc.checked_add(offset)?, n)?, offset))
    }

    /// Rounds an instant to the unit in a zone: down, or up to the unit's last millisecond.
    fn round_in(self, utc: i64, up: bool, zone: &crate::tz::Zone) -> Option<i64> {
        let offset = zone.offset_at(utc);
        let start = zone.to_utc_near(self.floor(utc.checked_add(offset)?), offset);
        match up {
            true => Some(self.add_in(start, 1, zone)? - 1),
            false => Some(start),
        }
    }

    /// Rounds a local timestamp to the unit: down, or up to the unit's last millisecond.
    fn round(self, local: i64, up: bool) -> i64 {
        let start = self.floor(local);
        if up {
            // (at the end of the time there is no later unit)
            self.add(start, 1).map_or(local, |t| t - 1)
        } else {
            start
        }
    }
}

// ------------------------------------------------------------------ absolute dates

/// A parsed date: local timestamp, the explicit offset if the text had one, and the smallest unit written.
struct Parsed {
    local: i64,
    /// the nanoseconds after the millisecond
    rest: u32,
    offset: Option<i64>,
    unit: Unit,
}

fn int(s: &str, at: &mut usize, len: usize) -> Option<i64> {
    let part = s.get(*at..*at + len)?;
    if !part.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    *at += len;
    part.parse().ok()
}

/// A text in the default format of `date` fields.
pub fn parse_default(s: &str) -> Option<i64> {
    let p = parse_iso(s).or_else(|| parse_epoch(s, 1))?;
    Some(p.local - p.offset.unwrap_or(0))
}

/// A date of SQL: a whole day, with a `T` or a blank before a time of hours and minutes at least.
pub fn parse_sql(s: &str) -> Option<i64> {
    let p = parse_iso(s).or_else(|| parse_iso_with(s, b' '))?;
    let short = match p.unit {
        Unit::Year | Unit::Month | Unit::Hour => true,
        Unit::Day => s.ends_with(['T', ' ']),
        // (an offset has its minutes)
        _ => s
            .len()
            .checked_sub(3)
            .and_then(|i| s.as_bytes().get(i))
            .is_some_and(|c| b"+-".contains(c)),
    };
    (!short).then(|| p.local - p.offset.unwrap_or(0))
}

/// `epoch_millis`, or `epoch_second` (`scale` 1000): with a fraction, too.
fn parse_epoch(s: &str, scale: i64) -> Option<Parsed> {
    let (whole, part) = s.split_once('.').unwrap_or((s, ""));
    if !part.bytes().all(|c| c.is_ascii_digit()) || whole.starts_with('+') {
        return None;
    }
    let less = whole.starts_with('-');
    let digits = format!("{part:0<9}");
    let below = digits[..9].parse::<i64>().ok()? * scale;
    let (ms, rest) = (below / 1_000_000_000, below % 1_000_000_000);
    let whole = whole.parse::<i64>().ok()?.checked_mul(scale)?;
    let nanos = (rest / 1000) as u32;
    let local = match less {
        false => whole.checked_add(ms)?,
        // (rounded down)
        true => whole.checked_sub(ms + i64::from(rest > 0))?,
    };
    Some(Parsed {
        local,
        rest: if less && nanos > 0 { 1_000_000 - nanos } else { nanos },
        offset: Some(0),
        // (seconds without a fraction are whole ones)
        unit: if scale == 1000 && part.is_empty() {
            Unit::Second
        } else {
            Unit::Milli
        },
    })
}

/// `strict_date_optional_time`: `yyyy[-MM[-dd['T'[HH[:mm[:ss[.SSS]]]][zone]]]]`.
fn parse_iso(s: &str) -> Option<Parsed> {
    parse_iso_with(s, b'T')
}

/// `t`: what there is between the date and the time.
fn parse_iso_with(s: &str, t: u8) -> Option<Parsed> {
    let b = s.as_bytes();
    let mut at = 0;
    let before = b.first() == Some(&b'-');
    at += usize::from(before);
    let y = int(s, &mut at, 4)? * if before { -1 } else { 1 };
    let (mut mo, mut d, mut h, mut mi, mut sec, mut ms) = (1, 1, 0, 0, 0, 0);
    let mut unit = Unit::Year;
    let mut zone = None;
    let mut rest = 0;
    if b.get(at) == Some(&b'-') {
        at += 1;
        mo = int(s, &mut at, 2)?;
        unit = Unit::Month;
        if b.get(at) == Some(&b'-') {
            at += 1;
            d = int(s, &mut at, 2)?;
            unit = Unit::Day;
            if b.get(at) == Some(&t) {
                at += 1;
                if at < b.len() {
                    h = int(s, &mut at, 2)?;
                    unit = Unit::Hour;
                }
                if b.get(at) == Some(&b':') {
                    at += 1;
                    mi = int(s, &mut at, 2)?;
                    unit = Unit::Minute;
                    if b.get(at) == Some(&b':') {
                        at += 1;
                        sec = int(s, &mut at, 2)?;
                        unit = Unit::Second;
                        if matches!(b.get(at), Some(b'.' | b',')) {
                            at += 1;
                            let start = at;
                            while b.get(at).is_some_and(|c| c.is_ascii_digit()) {
                                at += 1;
                            }
                            let frac = &s[start..at];
                            if frac.is_empty() || frac.len() > 9 {
                                return None;
                            }
                            ms = format!("{:0<3}", &frac[..frac.len().min(3)]).parse().ok()?;
                            if let Some(frac) = frac.get(3..).filter(|f| !f.is_empty()) {
                                rest = format!("{frac:0<6}").parse().ok()?;
                            }
                            unit = Unit::Milli;
                        }
                    }
                }
                if at < b.len() {
                    zone = Some(crate::tz::Zone::written(&s[at..])?);
                    at = b.len();
                }
            }
        }
    }
    if at != b.len() || !(1..=12).contains(&mo) || d < 1 || d > days_in_month(y, mo) || h > 23 || mi > 59 || sec > 59 {
        return None;
    }
    let local = days_from_civil(y, mo, d) * DAY + h * HOUR + mi * MINUTE + sec * SECOND + ms;
    Some(Parsed {
        local,
        rest,
        offset: zone.map(|z| local - z.to_utc(local)),
        unit,
    })
}

/// The zone of an abbreviation, as Java reads it in English.
pub fn zone_of(name: &str) -> Option<crate::tz::Zone> {
    let id = match name {
        "UTC" | "GMT" | "UT" | "Z" => return Some(crate::tz::Zone::UTC),
        "EST" | "EDT" | "ET" => "America/New_York",
        "CST" | "CDT" | "CT" => "America/Chicago",
        "MST" | "MDT" | "MT" => "America/Denver",
        "PST" | "PDT" | "PT" => "America/Los_Angeles",
        "CET" | "CEST" => "Europe/Paris",
        "EET" | "EEST" => "Europe/Athens",
        "WET" | "WEST" => "Europe/Lisbon",
        "BST" => "Europe/London",
        "MSK" => "Europe/Moscow",
        "JST" | "JDT" | "JT" => "Asia/Tokyo",
        "HST" => "Pacific/Honolulu",
        "HAST" | "HADT" | "HAT" => "America/Adak",
        "AKST" | "AKDT" | "AKT" => "America/Anchorage",
        "AST" | "ADT" | "AT" => "America/Halifax",
        "NST" | "NDT" | "NT" => "America/St_Johns",
        "ACST" | "ACDT" | "ACT" => "Australia/Adelaide",
        "AEST" | "AEDT" | "AET" => "Australia/Sydney",
        "AWST" | "AWDT" | "AWT" => "Australia/Perth",
        "NZST" | "NZDT" | "NZT" => "Pacific/Auckland",
        "SST" => "Pacific/Pago_Pago",
        "ChST" => "Pacific/Guam",
        "KST" | "KDT" | "KT" => "Asia/Seoul",
        "HKT" | "HKST" => "Asia/Hong_Kong",
        "PKT" | "PKST" => "Asia/Karachi",
        "IDT" | "IT" => "Asia/Jerusalem",
        "WIB" => "Asia/Jakarta",
        "WITA" => "Asia/Makassar",
        "WIT" => "Asia/Jayapura",
        "CAT" => "Africa/Maputo",
        "EAT" => "Africa/Nairobi",
        "WAT" => "Africa/Lagos",
        "SAST" => "Africa/Johannesburg",
        other => other,
    };
    crate::tz::Zone::parse(id)
}

/// How texts of one format are read. (It is made once, not for each value: a field may have many formats.)
enum Way {
    /// a number, of so many milliseconds
    Epoch(i64),
    Iso,
    Pattern {
        parts: Result<std::rc::Rc<[crate::datefmt::Item]>, String>,
        how: Widths,
        /// ISO 8601 as it is usually written is looked for first
        iso: bool,
    },
}

impl Way {
    fn of(format: &str) -> Way {
        let pattern = |pattern: &str, how: Widths| Way::Pattern {
            parts: crate::datefmt::parts(pattern).map_err(|e| format!("Invalid format: [{pattern}]: {e}")),
            how,
            iso: format == "date_optional_time",
        };
        match format {
            "epoch_millis" => Way::Epoch(1),
            "epoch_second" => Way::Epoch(1000),
            "strict_date_optional_time" | "strict_date_optional_time_nanos" | "iso8601" => Way::Iso,
            "date_optional_time" => pattern("uuuu[-MM[-dd['T'[HH[:mm[:ss[.S][,S]]]][XXX]]]]", Widths::Lenient),
            name => {
                let (strict, bare) = (name.starts_with("strict_"), name.trim_start_matches("strict_"));
                match (named_pattern(name), name) {
                    (Some(_), "date") => pattern("uuuu[-MM[-dd]]", Widths::Lenient),
                    // (this one takes a second without a fraction, too)
                    (Some(_), "strict_date_time") => pattern("uuuu-MM-dd'T'HH:mm:ss[.SSS]XXX", Widths::Named),
                    (Some(p), _) if strict || bare.starts_with("basic_") => pattern(p, Widths::Named),
                    (Some(p), _) => pattern(p, Widths::Lenient),
                    (None, _) => pattern(name, Widths::Exact),
                }
            }
        }
    }

    /// `Ok(None)`: the text is not in this format. `year`: the one of a text that has none.
    fn read(&self, s: &str, year: i64) -> Result<Option<Parsed>, String> {
        let (parts, how) = match self {
            Way::Epoch(scale) => return Ok(parse_epoch(s, *scale)),
            Way::Iso => return Ok(parse_iso(s)),
            Way::Pattern { parts, how, iso } => {
                if let Some(read) = iso.then(|| parse_iso(s)).flatten() {
                    return Ok(Some(read));
                }
                (parts.as_ref().map_err(String::clone)?, *how)
            }
        };
        Ok(crate::datefmt::parse(parts, s, how, year).map(|m| Parsed {
            local: m.local,
            rest: m.rest,
            offset: m.zone.map(|z| m.local - z.to_utc(m.local)),
            unit: m.unit,
        }))
    }
}

/// The ways to read a list of formats with `||` between them. (Those of the few last lists are kept.)
fn ways(formats: &str) -> std::rc::Rc<[Way]> {
    const KEPT: usize = 8;
    type Known = Vec<(String, std::rc::Rc<[Way]>)>;
    thread_local! {
        static LAST: std::cell::RefCell<Known> = const { std::cell::RefCell::new(Vec::new()) };
    }
    let known = LAST.with_borrow(|l| l.iter().find(|p| p.0 == formats).map(|p| p.1.clone()));
    if let Some(known) = known {
        return known;
    }
    let made: std::rc::Rc<[Way]> = formats.split("||").map(|f| Way::of(f.trim())).collect();
    // (no more is kept of what a request may send than a field may have)
    if formats.len() <= MAX_FORMAT {
        LAST.with_borrow_mut(|l| {
            if l.len() == KEPT {
                l.remove(0);
            }
            l.push((formats.to_string(), made.clone()));
        });
    }
    made
}

/// A date of a document in one format, or in one of several with `||` between them, for an ingest pipeline: without an
/// offset it is in `zone`, and without a year in this one. Milliseconds, and the nanoseconds after them.
pub fn parse_nanos(s: &str, format: &str, zone: &crate::tz::Zone) -> Option<(i64, u32)> {
    let (year, ..) = civil_from_days((crate::util::now_ms() as i64).div_euclid(DAY));
    let p = ways(format).iter().find_map(|f| f.read(s, year).ok().flatten())?;
    in_range(p.local)?;
    let ms = match p.offset {
        Some(off) => p.local - off,
        None => zone.to_utc(p.local),
    };
    Some((ms, p.rest))
}

/// The milliseconds of [`parse_nanos`].
pub fn parse_date(s: &str, format: &str, zone: &crate::tz::Zone) -> Option<i64> {
    parse_nanos(s, format, zone).map(|(ms, _)| ms)
}

/// A date of a document that a version before 1.3.2 took, by the rules it had.
pub fn parse_as_before(s: &str, formats: &str) -> Option<i64> {
    let of = |format: &str| match format {
        "date_time"
        | "strict_date_time"
        | "date_time_no_millis"
        | "strict_date_time_no_millis"
        | "date_hour_minute_second"
        | "strict_date_hour_minute_second"
        | "date_optional_time"
        | "strict_date_optional_time"
        | "strict_date_optional_time_nanos"
        | "iso8601" => parse_iso(s).or_else(|| parse_iso_with(s, b' ')),
        "basic_date_time_no_millis" => parse_pattern_before("yyyyMMdd'T'HHmmssX", s),
        pattern => parse_pattern_before(pattern, s),
    };
    let p = formats.split("||").find_map(|f| of(f.trim()))?;
    in_range(p.local)?;
    Some(p.local - p.offset.unwrap_or(0))
}

fn parse_pattern_before(pattern: &str, s: &str) -> Option<Parsed> {
    let p: Vec<char> = pattern.chars().collect();
    let (mut y, mut mo, mut d, mut h, mut mi, mut sec, mut ms) = (1970, 1, 1, 0, 0, 0, 0);
    let mut unit = Unit::Year;
    let mut offset = None;
    let (mut i, mut at) = (0usize, 0usize);
    let finer = |a: Unit, b: Unit| if (b as u8) > (a as u8) { b } else { a };
    while i < p.len() {
        let c = p[i];
        let mut run = 1;
        while i + run < p.len() && p[i + run] == c {
            run += 1;
        }
        match c {
            'y' | 'u' => y = int(s, &mut at, 4)?,
            'M' => {
                mo = int(s, &mut at, 2)?;
                unit = finer(unit, Unit::Month);
            }
            'd' => {
                d = int(s, &mut at, 2)?;
                unit = finer(unit, Unit::Day);
            }
            'H' => {
                h = int(s, &mut at, 2)?;
                unit = finer(unit, Unit::Hour);
            }
            'm' => {
                mi = int(s, &mut at, 2)?;
                unit = finer(unit, Unit::Minute);
            }
            's' => {
                sec = int(s, &mut at, 2)?;
                unit = finer(unit, Unit::Second);
            }
            'S' => {
                let from = at;
                int(s, &mut at, run)?;
                // (the first three digits)
                let mut digits = s.get(from..at)?.bytes().filter(u8::is_ascii_digit);
                ms = (0..3).fold(0, |ms, _| 10 * ms + digits.next().map_or(0, |b| i64::from(b - b'0')));
                unit = Unit::Milli;
            }
            'X' | 'Z' | 'x' => {
                let rest = &s[at..];
                let len = if rest.starts_with(['Z', 'z']) {
                    1
                } else {
                    rest.char_indices()
                        .take_while(|(k, c)| (*k == 0 && matches!(c, '+' | '-')) || c.is_ascii_digit() || *c == ':')
                        .count()
                };
                offset = Some(parse_zone(&rest[..len])?);
                at += len;
            }
            '\'' => {
                // quoted literal: up to the closing quote
                let end = p[i + 1..].iter().position(|c| *c == '\'')? + i + 1;
                let lit: String = p[i + 1..end].iter().collect();
                if !s[at..].starts_with(&lit) {
                    return None;
                }
                at += lit.len();
                i = end + 1;
                continue;
            }
            c if c.is_ascii_alphabetic() => return None,
            c => {
                for _ in 0..run {
                    if !s[at..].starts_with(c) {
                        return None;
                    }
                    at += c.len_utf8();
                }
            }
        }
        i += run;
    }
    if at != s.len() || !(1..=12).contains(&mo) || d < 1 || d > days_in_month(y, mo) || h > 23 || mi > 59 || sec > 59 {
        return None;
    }
    Some(Parsed {
        local: days_from_civil(y, mo, d) * DAY + h * HOUR + mi * MINUTE + sec * SECOND + ms,
        rest: 0,
        offset,
        unit,
    })
}

/// Dynamic mapping's `date_detection`: the first of `formats` (each may be `a||b`) that parses `s`. A number is no date:
/// "2015" may be a year and as well a code, and the next document has "AB12".
pub fn detect_date_format<'a>(formats: &'a [String], s: &str) -> Option<&'a str> {
    // (Java takes the letters of its types behind a number)
    let number = s.trim();
    let number = number.strip_suffix(['d', 'f', 'D', 'F']).unwrap_or(number);
    if number.parse::<f64>().is_ok() {
        return None;
    }
    formats
        .iter()
        .map(String::as_str)
        .find(|f| ways(f).iter().any(|p| matches!(p.read(s, 1970), Ok(Some(_)))))
}

fn parse_absolute(s: &str, o: &DateOpts) -> Result<Parsed, String> {
    let formats = o.format.as_deref().unwrap_or("strict_date_optional_time||epoch_millis");
    for f in ways(formats).iter() {
        if let Some(p) = f.read(s, 1970)? {
            return Ok(p);
        }
    }
    if s.is_empty() {
        return Err("cannot parse empty datetime".into());
    }
    // (the reason comes after it: one that names a part of the date is not known here)
    let why = format!("failed to parse date field [{s}] with format [{formats}]");
    Err(format!("{why}: [{why}]"))
}

/// The instant of a parsed date: by its own offset if it has one, otherwise in the zone of the query.
fn to_utc(p: &Parsed, o: &DateOpts) -> i64 {
    match p.offset {
        Some(off) => p.local - off,
        None => o.zone.to_utc(p.local),
    }
}

// ------------------------------------------------------------------ entry point

/// Resolves a date value of a query to epoch milliseconds. `round_up` — the bound is `gt` or `lte`.
pub fn resolve(v: &J, round_up: bool, o: &DateOpts) -> Result<i64, String> {
    let text;
    let s = match v {
        J::Number(n) => {
            text = match (n.as_i64(), n.as_f64()) {
                (None, Some(x)) if !n.is_u64() => crate::util_fmt::java_double_string(x),
                _ => n.to_string(),
            };
            if !o.texts {
                // (nothing is computed with it: `Long.MAX_VALUE` is an end that never comes)
                return parse_epoch(&text, 1)
                    .map(|p| p.local)
                    .ok_or_else(|| format!("failed to parse date field [{text}] with format [epoch_millis]"));
            }
            &text
        }
        J::String(s) => s.trim(),
        other => return Err(format!("failed to parse date field [{other}]")),
    };
    // anchor: `now`, or a date before `||`; then the math expression
    let (mut utc, math) = if let Some(rest) = s.strip_prefix("now") {
        (o.now, rest)
    } else if let Some((now, rest)) = pinned(s) {
        (now, rest)
    } else if let Some((date, math)) = s.split_once("||") {
        let p = parse_absolute(date, o)?;
        in_range(p.local).ok_or_else(|| format!("failed to parse date field [{date}]"))?;
        (to_utc(&p, o), math)
    } else {
        let mut p = parse_absolute(s, o)?;
        // the end of a date with missing components is that of its day, hour, ...: a month that is not given is the
        // first one, and so is a day
        let unit = match p.unit {
            Unit::Year | Unit::Month | Unit::Week => Unit::Day,
            unit => unit,
        };
        if round_up {
            p.local = unit.round(p.local, true);
        }
        (to_utc(&p, o), "")
    };
    let bad = || format!("failed to parse date math expression [{}]", shown(s));
    let m = math.as_bytes();
    let mut i = 0;
    while i < m.len() {
        crate::util::paced(1);
        let op = m[i] as char;
        i += 1;
        match op {
            // (each of them rounds as the bound does, wherever it is; `/1d` is `/d`)
            '/' | '+' | '-' => {
                let start = i;
                while m.get(i).is_some_and(|c| c.is_ascii_digit()) {
                    i += 1;
                }
                let n: i32 = if i == start {
                    1
                } else {
                    math[start..i].parse().map_err(|_| bad())?
                };
                if op == '/' && n != 1 {
                    return Err(format!("rounding `/` can only be used on single unit types [{math}]"));
                }
                let u = m.get(i).and_then(|c| Unit::of(*c as char)).ok_or_else(bad)?;
                i += 1;
                let there = match op {
                    '/' => u.round_in(utc, round_up, &o.zone),
                    '-' => u.add_in(utc, -i64::from(n), &o.zone),
                    _ => u.add_in(utc, i64::from(n), &o.zone),
                };
                utc = there.ok_or_else(bad)?;
            }
            _ => return Err(format!("operator not supported for date math [{math}]")),
        }
    }
    Ok(utc)
}

/// What stands for `now` in an expression whose instant is taken already: then the milliseconds follow.
const PINNED: char = '\u{1}';

/// The expression `s` with the instant `now` in the place of its `now`, if that is what it begins with.
pub fn pin(s: &str, now: i64) -> Option<String> {
    let rest = s.trim().strip_prefix("now")?;
    (rest.is_empty() || rest.starts_with(['+', '-', '/'])).then(|| format!("{PINNED}{}{rest}", now.max(0)))
}

fn pinned(s: &str) -> Option<(i64, &str)> {
    let s = s.strip_prefix(PINNED)?;
    let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    Some((s[..end].parse().ok()?, &s[end..]))
}

/// An expression as it was given (see [`pin`]).
pub fn shown(s: &str) -> std::borrow::Cow<'_, str> {
    match pinned(s) {
        Some((_, rest)) => format!("now{rest}").into(),
        None => s.into(),
    }
}

/// The named formats `format_date` prints by a pattern.
fn named_pattern(name: &str) -> Option<&'static str> {
    let bare = match name.strip_prefix("strict_") {
        Some(bare) if bare == "iso8601" || (bare.starts_with("basic_") && !bare.starts_with("basic_week_")) => {
            return None
        }
        bare => bare.unwrap_or(name),
    };
    Some(match bare {
        "date" => "uuuu-MM-dd",
        "date_time" => "uuuu-MM-dd'T'HH:mm:ss.SSSXXX",
        "date_time_no_millis" => "uuuu-MM-dd'T'HH:mm:ssXXX",
        "date_hour_minute_second" => "uuuu-MM-dd'T'HH:mm:ss",
        "year" => "uuuu",
        "year_month" => "uuuu-MM",
        "year_month_day" => "uuuu-MM-dd",
        "basic_date" => "uuuuMMdd",
        "basic_date_time" => "uuuuMMdd'T'HHmmss.SSSXX",
        "basic_date_time_no_millis" => "uuuuMMdd'T'HHmmssXX",
        "date_hour" => "uuuu-MM-dd'T'HH",
        "date_hour_minute" => "uuuu-MM-dd'T'HH:mm",
        "date_hour_minute_second_millis" | "date_hour_minute_second_fraction" => "uuuu-MM-dd'T'HH:mm:ss.SSS",
        "hour" => "HH",
        "hour_minute" => "HH:mm",
        "hour_minute_second" => "HH:mm:ss",
        "hour_minute_second_millis" | "hour_minute_second_fraction" => "HH:mm:ss.SSS",
        "time" => "HH:mm:ss.SSSXXX",
        "time_no_millis" => "HH:mm:ssXXX",
        "t_time" => "'T'HH:mm:ss.SSSXXX",
        "t_time_no_millis" => "'T'HH:mm:ssXXX",
        "basic_time" => "HHmmss.SSSXX",
        "basic_time_no_millis" => "HHmmssXX",
        "basic_t_time" => "'T'HHmmss.SSSXX",
        "basic_t_time_no_millis" => "'T'HHmmssXX",
        "iso8601" => "uuuu-MM-dd'T'HH:mm:ss.SSSXXX",
        "ordinal_date" => "uuuu-DDD",
        "ordinal_date_time" => "uuuu-DDD'T'HH:mm:ss.SSSXXX",
        "ordinal_date_time_no_millis" => "uuuu-DDD'T'HH:mm:ssXXX",
        "basic_ordinal_date" => "uuuuDDD",
        "basic_ordinal_date_time" => "uuuuDDD'T'HHmmss.SSSXX",
        "basic_ordinal_date_time_no_millis" => "uuuuDDD'T'HHmmssXX",
        // (see `datefmt::ISO_YEAR`)
        "weekyear" => "\u{e000}",
        "weekyear_week" => "\u{e000}-'W'\u{e001}",
        "weekyear_week_day" | "week_date" => "\u{e000}-'W'\u{e001}-\u{e002}",
        "week_date_time" => "\u{e000}-'W'\u{e001}-\u{e002}'T'HH:mm:ss.SSSXXX",
        "week_date_time_no_millis" => "\u{e000}-'W'\u{e001}-\u{e002}'T'HH:mm:ssXXX",
        "basic_week_date" => "\u{e000}'W'\u{e001}\u{e002}",
        "basic_week_date_time" => "\u{e000}'W'\u{e001}\u{e002}'T'HHmmss.SSSXX",
        "basic_week_date_time_no_millis" => "\u{e000}'W'\u{e001}\u{e002}'T'HHmmssXX",
        _ => return None,
    })
}

/// The longest format, of dates and of numbers: it is printed once for every bucket or hit.
pub const MAX_FORMAT: usize = 4096;

/// The refusal of a format longer than [`MAX_FORMAT`].
pub fn format_length(format: &str) -> Result<(), String> {
    if format.len() > MAX_FORMAT {
        return Err(format!(
            "a [format] of [{}] characters is longer than the limit of [{MAX_FORMAT}]",
            format.len()
        ));
    }
    Ok(())
}

/// Whether `format_date` can print by a format of an aggregation (every pattern of a `||` list is checked,
/// as Elasticsearch builds them all): `Err` carries the reason of the `illegal_argument_exception`.
pub fn check_format(format: &str) -> Result<(), String> {
    const ISO: [&str; 4] = [
        "strict_date_optional_time",
        "date_optional_time",
        "strict_date_optional_time_nanos",
        "iso8601",
    ];
    format_length(format)?;
    if format.trim().is_empty() {
        return Err("No date pattern provided".into());
    }
    for p in format.split("||").map(str::trim) {
        if p.is_empty() {
            return Err(format!(
                "Cannot have empty element in multi date format pattern: {format}"
            ));
        }
        if ISO.contains(&p) || matches!(p, "epoch_millis" | "epoch_second") || named_pattern(p).is_some() {
            continue;
        }
        crate::datefmt::parts(p).map_err(|e| format!("Invalid format: [{p}]: {e}"))?;
    }
    Ok(())
}

/// A number of nanoseconds as one of the units that have `digits` of them after the point.
fn decimal(nanos: i128, digits: u32) -> String {
    let one = 10u128.pow(digits);
    let sign = if nanos < 0 { "-" } else { "" };
    let (whole, part) = (nanos.unsigned_abs() / one, nanos.unsigned_abs() % one);
    if part == 0 {
        return format!("{sign}{whole}");
    }
    let text = format!("{sign}{whole}.{part:0width$}", width = digits as usize);
    text.trim_end_matches('0').to_string()
}

/// Formats an instant for output (`key_as_string`, `from_as_string`): in the given zone, by a named format
/// or a Java-style pattern (the first of a `||` list). Without a format — `strict_date_optional_time`.
pub fn format_date(format: Option<&str>, utc: i64, zone: &crate::tz::Zone) -> String {
    format_nanos(format, utc, 0, zone)
}

/// [`format_date`] with `rest`: the nanoseconds after the millisecond.
pub fn format_nanos(format: Option<&str>, utc: i64, rest: u32, zone: &crate::tz::Zone) -> String {
    if let Err(e) = format.map_or(Ok(()), format_length) {
        crate::memgov::raise(crate::error::EsError::illegal(e));
    }
    let pattern = match format.map(|f| f.split("||").next().unwrap_or(f).trim()) {
        None
        | Some("strict_date_optional_time" | "date_optional_time" | "strict_date_optional_time_nanos" | "iso8601") => {
            if rest > 0 && format.is_some_and(|f| f.starts_with("strict_date_optional_time_nanos")) {
                let digits = 9 - (1..6).take_while(|n| rest.is_multiple_of(10u32.pow(*n))).count();
                let pattern = format!("uuuu-MM-dd'T'HH:mm:ss.{}XXX", "S".repeat(digits));
                return format_nanos(Some(&pattern), utc, rest, zone);
            }
            "uuuu-MM-dd'T'HH:mm:ss.SSSXXX"
        }
        Some("epoch_millis") => {
            let whole = i128::from(utc) * 1_000_000 + i128::from(rest);
            return decimal(whole, 6);
        }
        Some("epoch_second") => {
            let whole = i128::from(utc) * 1_000_000 + i128::from(rest);
            return decimal(whole, 9);
        }
        Some(p) => named_pattern(p).unwrap_or(p),
    };
    let items = crate::datefmt::parts(pattern).unwrap_or_else(|e| {
        crate::memgov::raise(crate::error::EsError::illegal(format!(
            "Invalid format: [{pattern}]: {e}"
        )))
    });
    crate::datefmt::print_nanos(&items, utc, rest, zone)
}

/// Whether a request body contains date math relative to `now`: such a request must not be served from a
/// cache keyed by its text.
/// (`now` as a word anywhere, so date math inside `query_string` / scripts counts too; a false positive
/// only skips the cache.)
pub fn mentions_now(body: &str) -> bool {
    let b = body.as_bytes();
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    // (a line break or a tab is a letter after a backslash in JSON)
    let escaped = |i: usize| i > 1 && b[i - 2] == b'\\' && matches!(b[i - 1], b'n' | b't' | b'r');
    body.match_indices("now")
        .any(|(i, _)| (i == 0 || !word(b[i - 1]) || escaped(i)) && b.get(i + 3).is_none_or(|c| !word(*c)))
}

/// Whether the answer to the request may be another each time: a script in it may ask for chance or for the time, by
/// the names Painless has for that, or `random_score` does. (As in [`mentions_now`], one too many skips the cache.)
pub fn leaves_to_chance(body: &str) -> bool {
    let date = || {
        let before = |i: usize| i > 0 && matches!(body.as_bytes()[i - 1], b' ' | b'n' | b't' | b'/' | b'.');
        body.match_indices("Date").any(|(i, _)| before(i))
    };
    // (`script`, `map_script`, `minimum_should_match_script`)
    let asked = body.contains("script\"")
        && (["andom", "shuffle", "currentTimeMillis", "nanoTime"]
            .iter()
            .any(|w| body.contains(w))
            || date());
    asked || body.contains("\"random_score\"")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn mentions_now_in_query_string() {
        assert!(mentions_now(r#"{"range":{"t":{"gte":"now-1h"}}}"#));
        assert!(mentions_now(r#"{"query_string":{"query":"t:[now-1h TO now]"}}"#));
        assert!(!mentions_now(r#"{"match":{"f":"known nowhere"}}"#));
    }

    #[test]
    fn what_is_left_to_chance() {
        for s in [
            "Math.random()",
            "new Random().nextInt()",
            "UUID.randomUUID()",
            "new Date()",
            "System.currentTimeMillis()",
            "new\nDate()",
            "Collections.shuffle(l)",
        ] {
            assert!(leaves_to_chance(&json!({"script": s}).to_string()), "{s}");
            assert!(
                leaves_to_chance(&json!({"map_script": {"source": s}}).to_string()),
                "{s}"
            );
        }
        assert!(leaves_to_chance(r#"{"function_score":{"random_score":{}}}"#));
        assert!(!leaves_to_chance(
            r#"{"script":"ZonedDateTime.parse(params.d).getYear()"}"#
        ));
        assert!(!leaves_to_chance(r#"{"match":{"random":"Date"}}"#));
    }

    fn ms(date: &str) -> i64 {
        let p = parse_iso(date).unwrap();
        p.local - p.offset.unwrap_or(0)
    }

    fn opts(format: Option<&str>, zone: Option<&str>) -> DateOpts {
        DateOpts {
            // 2026-03-15T10:20:30.400Z, a Sunday
            now: ms("2026-03-15T10:20:30.400Z"),
            ..DateOpts::new(format, zone).unwrap()
        }
    }

    fn at(v: &str, up: bool, o: &DateOpts) -> i64 {
        resolve(&json!(v), up, o).unwrap()
    }

    #[test]
    fn calendar_round_trip() {
        for (y, m, d) in [
            (1970, 1, 1),
            (2000, 2, 29),
            (2026, 12, 31),
            (1969, 12, 31),
            (1600, 3, 1),
        ] {
            assert_eq!(civil_from_days(days_from_civil(y, m, d)), (y, m, d));
        }
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(
            (days_in_month(2024, 2), days_in_month(2025, 2), days_in_month(2025, 12)),
            (29, 28, 31)
        );
    }

    #[test]
    fn now_arithmetic_and_rounding() {
        let o = opts(None, None);
        assert_eq!(at("now", false, &o), o.now);
        assert_eq!(at("now-1d", false, &o), ms("2026-03-14T10:20:30.400Z"));
        assert_eq!(at("now+2h-30m", false, &o), ms("2026-03-15T11:50:30.400Z"));
        assert_eq!(at("now/d", false, &o), ms("2026-03-15T00:00:00.000Z"));
        assert_eq!(at("now/d", true, &o), ms("2026-03-15T23:59:59.999Z"));
        assert_eq!(at("now-1M/M", false, &o), ms("2026-02-01T00:00:00.000Z"));
        assert_eq!(at("now-1M/M", true, &o), ms("2026-02-28T23:59:59.999Z"));
        assert_eq!(at("now/y", true, &o), ms("2026-12-31T23:59:59.999Z"));
        // weeks start on Monday
        assert_eq!(at("now/w", false, &o), ms("2026-03-09T00:00:00.000Z"));
        assert_eq!(at("now/w", true, &o), ms("2026-03-15T23:59:59.999Z"));
        // every rounding goes the way of the bound
        assert_eq!(at("now/d+6h", true, &o), ms("2026-03-16T05:59:59.999Z"));
        assert_eq!(at("now/d-1d", true, &o), ms("2026-03-14T23:59:59.999Z"));
        assert_eq!(at("now/d-1d", false, &o), ms("2026-03-14T00:00:00.000Z"));
        assert_eq!(at("now/M-1d/d", true, &o), ms("2026-03-30T23:59:59.999Z"));
        assert_eq!(at("now/1d", false, &o), ms("2026-03-15T00:00:00.000Z"));
        assert!(resolve(&json!("now/2d"), false, &o).is_err());
        assert_eq!(at("now+y", false, &o), ms("2027-03-15T10:20:30.400Z"));
        assert!(resolve(&json!("now+1x"), false, &o).is_err());
        assert!(resolve(&json!("now*2"), false, &o).is_err());
    }

    #[test]
    fn month_arithmetic_clamps_the_day() {
        let o = opts(None, None);
        assert_eq!(at("2026-01-31||+1M", false, &o), ms("2026-02-28T00:00:00.000Z"));
        assert_eq!(at("2024-02-29||+1y", false, &o), ms("2025-02-28T00:00:00.000Z"));
        assert_eq!(at("2026-03-31||-1M/d", true, &o), ms("2026-02-28T23:59:59.999Z"));
    }

    #[test]
    fn incomplete_dates_round_by_what_is_missing() {
        let o = opts(None, None);
        assert_eq!(at("2026-02", false, &o), ms("2026-02-01T00:00:00.000Z"));
        // (Elasticsearch takes the first month and the first day for those that are missing)
        assert_eq!(at("2026-02", true, &o), ms("2026-02-01T23:59:59.999Z"));
        assert_eq!(at("2026", true, &o), ms("2026-01-01T23:59:59.999Z"));
        assert_eq!(at("2026-02||/M", true, &o), ms("2026-02-28T23:59:59.999Z"));
        assert_eq!(at("2026-02-10", true, &o), ms("2026-02-10T23:59:59.999Z"));
        assert_eq!(at("2026-02-10T07", true, &o), ms("2026-02-10T07:59:59.999Z"));
        assert_eq!(at("2026-02-10T07:08:09", true, &o), ms("2026-02-10T07:08:09.999Z"));
        // a complete timestamp is exact either way
        assert_eq!(at("2026-02-10T07:08:09.123Z", true, &o), ms("2026-02-10T07:08:09.123Z"));
        assert_eq!(
            resolve(&json!(1_700_000_000_000i64), true, &o).unwrap(),
            1_700_000_000_000
        );
        assert_eq!(at("1700000000000", true, &o), 1_700_000_000_000);
    }

    #[test]
    fn time_zone_moves_local_dates_and_rounding_but_not_now() {
        let o = opts(None, Some("+03:00"));
        // a date without an offset is local to the zone
        assert_eq!(at("2026-02-10", false, &o), ms("2026-02-09T21:00:00.000Z"));
        assert_eq!(at("2026-02-10", true, &o), ms("2026-02-10T20:59:59.999Z"));
        // an explicit offset wins
        assert_eq!(at("2026-02-10T00:00:00Z", false, &o), ms("2026-02-10T00:00:00.000Z"));
        // `now` is an instant; rounding it happens in the zone (10:20Z is 13:20 local)
        assert_eq!(at("now", false, &o), o.now);
        assert_eq!(at("now/d", false, &o), ms("2026-03-14T21:00:00.000Z"));
        assert_eq!(parse_zone("-0530"), Some(-(5 * HOUR + 30 * MINUTE)));
        assert_eq!(parse_zone("Z"), Some(0));
        assert!(DateOpts::new(None, Some("Mars/Olympus")).is_err());
        // a named zone: the offset depends on the date (Berlin is +01:00 in winter, +02:00 in summer)
        let b = opts(None, Some("Europe/Berlin"));
        assert_eq!(at("2026-01-15", false, &b), ms("2026-01-14T23:00:00.000Z"));
        assert_eq!(at("2026-07-15", false, &b), ms("2026-07-14T22:00:00.000Z"));
        assert_eq!(at("2026-07-15", true, &b), ms("2026-07-15T21:59:59.999Z"));
        // a month that contains the switch to summer time: its ends use different offsets
        assert_eq!(at("2026-03", false, &b), ms("2026-02-28T23:00:00.000Z"));
        assert_eq!(at("2026-03||/M", true, &b), ms("2026-03-31T21:59:59.999Z"));
        assert!(parse_zone("+25:00").is_none());
    }

    /// Recorded from Elasticsearch 9.5.7: from 01:00Z on it is 02:00 for the second time in Berlin.
    #[test]
    fn date_math_where_the_clock_is_changed() {
        let b = opts(None, Some("Europe/Berlin"));
        for (text, from, to) in [
            ("2026-10-25T01:30:00Z||-1m", 1792891740000, 1792891740000),
            ("2026-10-25T01:30:00Z||-1h", 1792888200000, 1792888200000),
            ("2026-10-25T01:30:00Z||/h", 1792890000000, 1792893599999),
            ("2026-10-25T01:30:20Z||/m", 1792891800000, 1792891859999),
            ("2026-10-25T08:00:00Z||-6h", 1792893600000, 1792893600000),
            ("2026-03-29T04:00:00Z||-4h", 1774742400000, 1774742400000),
            ("2026-10-26T01:30:00Z||-1d", 1792891800000, 1792891800000),
            ("2026-03-28T01:30:00Z||+1d", 1774747800000, 1774747800000),
            ("2026-10-25T01:30:00Z||+0d", 1792891800000, 1792891800000),
            ("2026-10-25T08:00:00Z||/d", 1792879200000, 1792969199999),
            ("2026-10-25T00:30:00Z||/h", 1792886400000, 1792889999999),
            ("2026-10-25T01:30:00Z||-1d+1d", 1792888200000, 1792888200000),
            ("2026-10-25T02", 1792886400000, 1792889999999),
        ] {
            assert_eq!((at(text, false, &b), at(text, true, &b)), (from, to), "{text}");
        }
    }

    #[test]
    fn a_blank_is_no_t() {
        let s = "2026-01-01 10:00:00";
        for f in [
            None,
            Some("strict_date_optional_time"),
            Some("date_optional_time"),
            Some("date_time"),
        ] {
            assert!(resolve(&json!(s), false, &opts(f, None)).is_err(), "{f:?}");
        }
        assert_eq!(parse_default(s), None);
        assert_eq!(parse_sql(s), Some(ms("2026-01-01T10:00:00Z")));
        assert_eq!(parse_sql("2026-01-01"), Some(ms("2026-01-01T00:00:00Z")));
        for s in [
            "2026",
            "2026-01",
            "2026-01-01T",
            "2026-01-01T10",
            "2026-01-01T10:00+02",
            "1577934245678",
        ] {
            assert_eq!(parse_sql(s), None, "{s}");
        }
        // (documents of older versions)
        assert_eq!(
            parse_as_before(s, "strict_date_optional_time"),
            Some(ms("2026-01-01T10:00:00Z"))
        );
        // the end of an hour is that of the zone it is written in
        let o = opts(None, None);
        assert_eq!(at("2026-03-15T10+05:30", true, &o), ms("2026-03-15T05:29:59.999Z"));
    }

    #[test]
    fn formatting() {
        use crate::tz::Zone;
        let t = ms("2026-03-05T07:08:09.123Z");
        let utc = Zone::UTC;
        assert_eq!(format_date(None, t, &utc), "2026-03-05T07:08:09.123Z");
        assert_eq!(format_date(Some("yyyy-MM-dd"), t, &utc), "2026-03-05");
        assert_eq!(format_date(Some("date"), t, &utc), "2026-03-05");
        assert_eq!(format_date(Some("dd/MM/yy HH:mm:ss"), t, &utc), "05/03/26 07:08:09");
        assert_eq!(
            format_date(Some("d MMM yyyy, EEE h:mm a"), t, &utc),
            "5 Mar 2026, Thu 7:08 AM"
        );
        assert_eq!(format_date(Some("MMMM EEEE"), t, &utc), "March Thursday");
        assert_eq!(
            format_date(Some("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"), t, &utc),
            "2026-03-05T07:08:09.123Z"
        );
        assert_eq!(format_date(Some("epoch_millis"), t, &utc), t.to_string());
        assert_eq!(format_date(Some("epoch_second"), t, &utc), "1772694489.123");
        assert_eq!(format_date(Some("yyyy-MM||yyyy"), t, &utc), "2026-03");
        // in a zone: the wall clock and the offset of that instant
        let berlin = Zone::parse("Europe/Berlin").unwrap();
        assert_eq!(format_date(None, t, &berlin), "2026-03-05T08:08:09.123+01:00");
        assert_eq!(
            format_date(None, ms("2026-07-05T07:00:00.000Z"), &berlin),
            "2026-07-05T09:00:00.000+02:00"
        );
        assert_eq!(format_date(Some("HH:mm xx"), t, &berlin), "08:08 +0100");
        assert_eq!(
            format_date(Some("yyyy-MM-dd HH Z"), t, &Zone::Fixed(-(5 * HOUR + 30 * MINUTE))),
            "2026-03-05 01 -0530"
        );
        // a pattern round-trips through the parser
        let o = opts(Some("dd/MM/yyyy HH:mm"), None);
        assert_eq!(
            at(&format_date(Some("dd/MM/yyyy HH:mm"), t, &utc), false, &o),
            ms("2026-03-05T07:08:00.000Z")
        );
    }

    #[test]
    fn formats() {
        let o = opts(Some("dd/MM/yyyy||yyyy"), None);
        assert_eq!(at("10/02/2026", false, &o), ms("2026-02-10T00:00:00.000Z"));
        assert_eq!(at("10/02/2026", true, &o), ms("2026-02-10T23:59:59.999Z"));
        assert_eq!(at("2026", true, &o), ms("2026-01-01T23:59:59.999Z"));
        assert!(resolve(&json!("2026-02-10"), false, &o).is_err());
        let o = opts(Some("yyyy-MM-dd HH:mm:ss"), None);
        assert_eq!(at("2026-02-10 07:08:09", false, &o), ms("2026-02-10T07:08:09.000Z"));
        let o = opts(Some("epoch_second"), None);
        assert_eq!(at("1700000000", false, &o), 1_700_000_000_000);
        // (a number is milliseconds, unless it is to be read as a text)
        assert_eq!(resolve(&json!(1_700_000_000), false, &o).unwrap(), 1_700_000_000);
        let o = DateOpts { texts: true, ..o };
        assert_eq!(resolve(&json!(1_700_000_000), false, &o).unwrap(), 1_700_000_000_000);
        let o = opts(Some("yyyyMMdd'T'HHmmssZ"), None);
        assert_eq!(at("20260210T070809+0100", false, &o), ms("2026-02-10T06:08:09.000Z"));
        assert!(resolve(&json!("x"), false, &opts(Some("weird_named_format"), None)).is_err());
        // invalid calendar dates are rejected, not normalized
        assert!(resolve(&json!("2026-02-30"), false, &opts(None, None)).is_err());
        assert!(resolve(&json!("2026-13-01"), false, &opts(None, None)).is_err());
    }
}
