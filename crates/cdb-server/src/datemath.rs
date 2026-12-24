//! Date values of queries: date math (`now-1d/d`, `2026-01-01||+1M`), `format`, `time_zone`, and rounding
//! of incomplete dates.
//!
//! Elasticsearch rules reproduced here:
//!
//! * a value is `now` or a date followed by `||`, then any number of `+N<unit>`, `-N<unit>`, `/<unit>`
//!   (units `y M w d h H m s`);
//! * rounding (`/d`, or a date with missing components such as `2026-01`) goes **down** for `gte` / `lt` and
//!   **up** — to the last millisecond of the unit — for `gt` / `lte`;
//! * `time_zone` applies to dates written without an offset and to rounding; it does not move `now`.
//!
//! Zones are UTC offsets (`+03:00`, `-0530`, `Z`, `UTC`) and IANA names (`Europe/Berlin`), see [`crate::tz`].
use serde_json::Value as J;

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
}

impl DateOpts {
    pub fn new(format: Option<&str>, time_zone: Option<&str>) -> Result<DateOpts, String> {
        let zone = match time_zone {
            None => crate::tz::Zone::UTC,
            Some(z) => crate::tz::Zone::parse(z).ok_or_else(|| format!("unknown time-zone ID: {z}"))?,
        };
        Ok(DateOpts {
            format: format.map(String::from),
            zone,
            now: crate::util::now_ms() as i64,
        })
    }
}

/// An offset written inside a date (`Z`, `+03:00`, `-0530`) → milliseconds east of UTC.
pub fn parse_zone(z: &str) -> Option<i64> {
    crate::tz::Zone::parse_fixed(z)
}

// ------------------------------------------------------------------ calendar

/// Milliseconds since the epoch of midnight of a civil date.
#[cfg(test)]
pub fn civil_ms(y: i64, m: i64, d: i64) -> i64 {
    days_from_civil(y, m, d) * DAY
}

/// (year, month, day, milliseconds into the day) of a timestamp.
pub fn civil_of(ms: i64) -> (i64, i64, i64, i64) {
    let (y, m, d) = civil_from_days(ms.div_euclid(DAY));
    (y, m, d, ms.rem_euclid(DAY))
}

/// Days since 1970-01-01 of a civil date (proleptic Gregorian; H. Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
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
enum Unit {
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

    /// Rounds a local timestamp to the unit: down, or up to the unit's last millisecond.
    fn round(self, local: i64, up: bool) -> i64 {
        let start = self.floor(local);
        if up {
            self.add(start, 1).unwrap_or(start) - 1
        } else {
            start
        }
    }
}

// ------------------------------------------------------------------ absolute dates

/// A parsed date: local timestamp, the explicit offset if the text had one, and the smallest unit written.
struct Parsed {
    local: i64,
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
    let local = match less {
        false => whole.checked_add(ms)?,
        // (rounded down)
        true => whole.checked_sub(ms + i64::from(rest > 0))?,
    };
    Some(Parsed {
        local,
        offset: Some(0),
        unit: Unit::Milli,
    })
}

/// `strict_date_optional_time`: `yyyy[-MM[-dd['T'[HH[:mm[:ss[.SSS]]]][zone]]]]`. (A space in the place of the `T` is
/// taken as well: documents have come that way.)
fn parse_iso(s: &str) -> Option<Parsed> {
    let b = s.as_bytes();
    let mut at = 0;
    let before = b.first() == Some(&b'-');
    at += usize::from(before);
    let y = int(s, &mut at, 4)? * if before { -1 } else { 1 };
    let (mut mo, mut d, mut h, mut mi, mut sec, mut ms) = (1, 1, 0, 0, 0, 0);
    let mut unit = Unit::Year;
    let mut zone = None;
    if b.get(at) == Some(&b'-') {
        at += 1;
        mo = int(s, &mut at, 2)?;
        unit = Unit::Month;
        if b.get(at) == Some(&b'-') {
            at += 1;
            d = int(s, &mut at, 2)?;
            unit = Unit::Day;
            if matches!(b.get(at), Some(b'T' | b' ')) {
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
        offset: zone.map(|z| local - z.to_utc(local)),
        unit,
    })
}

/// A Java-style pattern: `yyyy`/`uuuu`, `MM`, `dd`, `HH`, `mm`, `ss`, `SSS`, zone (`XXX`, `XX`, `X`, `Z`, `ZZ`, `z`,
/// `VV`), names of months and days in English, a day of the year, half days, quoted literals, optional parts in brackets
/// and punctuation. The text must match the pattern completely.
/// `year`: the one of a text that has none.
fn parse_pattern(pattern: &str, s: &str, year: i64) -> Option<Parsed> {
    parse_optional(pattern, s, year, 0)
}

fn parse_optional(pattern: &str, s: &str, year: i64, left_out: usize) -> Option<Parsed> {
    // (each part in brackets is there or not: the ways double)
    if !pattern.contains('[') || left_out > 6 {
        return parse_plain(pattern, s, year);
    }
    let (mut quoted, mut depth, mut open) = (false, 0usize, 0);
    for (i, c) in pattern.char_indices() {
        match c {
            '\'' => quoted = !quoted,
            '[' if !quoted => {
                if depth == 0 {
                    open = i;
                }
                depth += 1;
            }
            ']' if !quoted && depth > 0 => {
                depth -= 1;
                if depth == 0 {
                    let (before, part, after) = (&pattern[..open], &pattern[open + 1..i], &pattern[i + 1..]);
                    return parse_optional(&format!("{before}{part}{after}"), s, year, left_out + 1)
                        .or_else(|| parse_optional(&format!("{before}{after}"), s, year, left_out + 1));
                }
            }
            _ => {}
        }
    }
    None
}

/// A number of `least` to `most` digits.
fn digits(s: &str, at: &mut usize, least: usize, most: usize) -> Option<i64> {
    let n = s.as_bytes()[*at..]
        .iter()
        .take(most)
        .take_while(|c| c.is_ascii_digit())
        .count();
    if n < least {
        return None;
    }
    int(s, at, n)
}

/// The one of `names` the text goes on with: whole, or its first three letters.
fn name_of(s: &str, at: &mut usize, names: &[&str], whole: bool) -> Option<i64> {
    let rest = &s[*at..];
    let of = |n: &&str| rest.starts_with(if whole { n } else { &n[..3] });
    let i = names.iter().position(of)?;
    *at += if whole { names[i].len() } else { 3 };
    Some(i as i64)
}

/// The zone of an abbreviation, as Java reads it in English.
fn zone_of(name: &str) -> Option<crate::tz::Zone> {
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
        "JST" => "Asia/Tokyo",
        "HST" => "Pacific/Honolulu",
        other => other,
    };
    crate::tz::Zone::parse(id)
}

fn parse_plain(pattern: &str, s: &str, default_year: i64) -> Option<Parsed> {
    let p: Vec<char> = pattern.chars().collect();
    let (mut y, mut mo, mut d, mut h, mut mi, mut sec, mut ms) = (None, None, None, 0, 0, 0, 0);
    let (mut day_of_year, mut half, mut zone) = (None, None, None);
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
        // (one letter is a number as long as it is, but for what the numbers right after it take)
        let two = |at: &mut usize| match run {
            1 => {
                let there = s.as_bytes()[*at..].iter().take_while(|c| c.is_ascii_digit()).count();
                let after = p[i + 1..].iter().take_while(|c| "uyMdHhKkmsS".contains(**c)).count();
                digits(s, at, 1, there.saturating_sub(after).clamp(1, 2))
            }
            _ => int(s, at, 2),
        };
        match c {
            'y' | 'u' => {
                y = Some(match run {
                    1 => digits(s, &mut at, 1, 9)?,
                    2 => 2000 + int(s, &mut at, 2)?,
                    _ => int(s, &mut at, 4)?,
                })
            }
            'M' | 'L' => {
                mo = Some(match run {
                    1 | 2 => two(&mut at)?,
                    3 | 4 => 1 + name_of(s, &mut at, &MONTHS, run == 4)?,
                    _ => return None,
                });
                unit = finer(unit, Unit::Month);
            }
            'd' => {
                d = Some(two(&mut at)?);
                unit = finer(unit, Unit::Day);
            }
            'D' => {
                day_of_year = Some(digits(s, &mut at, run.min(3), 3)?);
                unit = finer(unit, Unit::Day);
            }
            // (which day of the week it says is not looked at)
            'E' => {
                name_of(s, &mut at, &DAYS, run == 4)?;
            }
            'a' => half = Some(name_of(s, &mut at, &["AM", "PM"], true)?),
            'H' | 'k' | 'h' | 'K' => {
                h = two(&mut at)?;
                let (least, most) = match c {
                    'H' => (0, 23),
                    'k' => (1, 24),
                    'h' => (1, 12),
                    _ => (0, 11),
                };
                if h < least || h > most {
                    return None;
                }
                h = match c {
                    'k' => h % 24,
                    'h' => h % 12,
                    _ => h,
                };
                unit = finer(unit, Unit::Hour);
            }
            'm' => {
                mi = two(&mut at)?;
                unit = finer(unit, Unit::Minute);
            }
            's' => {
                sec = two(&mut at)?;
                unit = finer(unit, Unit::Second);
            }
            'S' => {
                let v = int(s, &mut at, run)?;
                ms = format!("{:0<3}", &format!("{v:0run$}")[..run.min(3)]).parse().ok()?;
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
            'z' | 'V' => {
                let part = |c: char| c.is_ascii_alphanumeric() || matches!(c, '/' | '_' | '+' | '-' | ':');
                let len = s[at..].find(|c| !part(c)).unwrap_or(s.len() - at);
                zone = Some(zone_of(&s[at..at + len])?);
                at += len;
            }
            '\'' => {
                // quoted literal: up to the closing quote; two of them are one that is meant
                let end = p[i + 1..].iter().position(|c| *c == '\'')? + i + 1;
                let lit: String = match end == i + 1 {
                    true => "'".into(),
                    false => p[i + 1..end].iter().collect(),
                };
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
    let y = y.unwrap_or(default_year);
    if let Some(n) = day_of_year {
        let first = days_from_civil(y, 1, 1);
        if n < 1 || n > days_from_civil(y + 1, 1, 1) - first {
            return None;
        }
        let (_, month, day) = civil_from_days(first + n - 1);
        (mo, d) = (Some(month), Some(day));
    }
    let (mo, d) = (mo.unwrap_or(1), d.unwrap_or(1));
    if at != s.len() || !(1..=12).contains(&mo) || d < 1 || d > days_in_month(y, mo) || mi > 59 || sec > 59 {
        return None;
    }
    let h = h + if half == Some(1) && h < 12 { 12 } else { 0 };
    let local = days_from_civil(y, mo, d) * DAY + h * HOUR + mi * MINUTE + sec * SECOND + ms;
    Some(Parsed {
        local,
        offset: offset.or_else(|| zone.map(|z| local - z.to_utc(local))),
        unit,
    })
}

/// A date of a document in one format, or in one of several with `||` between them, for an ingest pipeline: without an
/// offset it is in `zone`, and without a year in this one.
pub fn parse_date(s: &str, format: &str, zone: &crate::tz::Zone) -> Option<i64> {
    let (year, ..) = civil_from_days((crate::util::now_ms() as i64).div_euclid(DAY));
    let p = format
        .split("||")
        .find_map(|f| parse_in(f.trim(), s, year).ok().flatten())?;
    in_range(p.local)?;
    Some(match p.offset {
        Some(off) => p.local - off,
        None => zone.to_utc(p.local),
    })
}

/// One format name or pattern against a text. `Ok(None)` — the text is not in this format.
fn parse_with(format: &str, s: &str) -> Result<Option<Parsed>, String> {
    parse_in(format, s, 1970)
}

/// As [`parse_with`]; `year`: the one of a text that has none.
fn parse_in(format: &str, s: &str, year: i64) -> Result<Option<Parsed>, String> {
    Ok(match format {
        "epoch_millis" => parse_epoch(s, 1),
        "epoch_second" => parse_epoch(s, 1000),
        "strict_date_optional_time"
        | "date_optional_time"
        | "strict_date_optional_time_nanos"
        | "date_time"
        | "strict_date_time"
        | "date_time_no_millis"
        | "strict_date_time_no_millis"
        | "date_hour_minute_second"
        | "strict_date_hour_minute_second" => parse_iso(s),
        "date" | "strict_date" => parse_iso(s).filter(|p| p.unit == Unit::Day),
        "year" | "strict_year" => parse_iso(s).filter(|p| p.unit == Unit::Year),
        "year_month" | "strict_year_month" => parse_iso(s).filter(|p| p.unit == Unit::Month),
        "basic_date" => parse_pattern("yyyyMMdd", s, year),
        "basic_date_time_no_millis" => parse_pattern("yyyyMMdd'T'HHmmssX", s, year),
        pattern => {
            // a word that is not made of pattern letters is a format name this server does not know
            let letters = |c: char| "yuMLdDEaHhKkmsSXZxzV".contains(c);
            if pattern.contains('_') || pattern.chars().all(|c| c.is_ascii_alphabetic() && !letters(c)) {
                return Err(format!("date format [{pattern}] is not supported by this server"));
            }
            parse_pattern(pattern, s, year)
        }
    })
}

/// Dynamic mapping's `date_detection`: the first of `formats` (each may be `a||b`) that parses `s`.
pub fn detect_date_format<'a>(formats: &'a [String], s: &str) -> Option<&'a str> {
    formats.iter().map(String::as_str).find(|f| {
        f.split("||").any(|p| {
            // (a text with a space in it is no date for Elasticsearch)
            !(p.trim().contains("optional_time") && s.contains(' ')) && matches!(parse_with(p.trim(), s), Ok(Some(_)))
        })
    })
}

fn parse_absolute(s: &str, o: &DateOpts) -> Result<Parsed, String> {
    let formats = o.format.as_deref().unwrap_or("strict_date_optional_time||epoch_millis");
    for f in formats.split("||") {
        if let Some(p) = parse_with(f.trim(), s)? {
            return Ok(p);
        }
    }
    Err(format!("failed to parse date field [{s}] with format [{formats}]"))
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
    let s = match v {
        J::Number(n) => {
            let x = n
                .as_i64()
                .or_else(|| n.as_f64().map(|f| f as i64))
                .ok_or("not a date")?;
            let seconds = o
                .format
                .as_deref()
                .is_some_and(|f| f.split("||").all(|p| p.trim() == "epoch_second"));
            // (nothing is computed with it: `Long.MAX_VALUE` is an end that never comes)
            return x
                .checked_mul(if seconds { 1000 } else { 1 })
                .ok_or_else(|| format!("failed to parse date field [{n}]"));
        }
        J::String(s) => s.trim(),
        other => return Err(format!("failed to parse date field [{other}]")),
    };
    // anchor: `now`, or a date before `||`; then the math expression
    let (mut utc, math, mut unit_up) = if let Some(rest) = s.strip_prefix("now") {
        (o.now, rest, None)
    } else if let Some((date, math)) = s.split_once("||") {
        let p = parse_absolute(date, o)?;
        in_range(p.local).ok_or_else(|| format!("failed to parse date field [{date}]"))?;
        (to_utc(&p, o), math, None)
    } else {
        let p = parse_absolute(s, o)?;
        // the end of a date with missing components is that of its day, hour, ...: a month that is not given is the
        // first one, and so is a day
        let unit = match p.unit {
            Unit::Year | Unit::Month | Unit::Week => Unit::Day,
            unit => unit,
        };
        (to_utc(&p, o), "", (unit != Unit::Milli).then_some(unit))
    };
    if let Some(u) = unit_up.take() {
        if round_up {
            utc = o.zone.to_utc(u.round(o.zone.to_local(utc), true));
        }
    }
    let bad = || format!("failed to parse date math expression [{s}]");
    let m: Vec<char> = math.chars().collect();
    let mut i = 0;
    while i < m.len() {
        let op = m[i];
        i += 1;
        match op {
            '/' => {
                let u = m.get(i).copied().and_then(Unit::of).ok_or_else(bad)?;
                i += 1;
                // rounding happens in the query's time zone; rounding up applies only to the last operation
                let up = round_up && i == m.len();
                utc = o.zone.to_utc(u.round(o.zone.to_local(utc), up));
            }
            '+' | '-' => {
                let start = i;
                while m.get(i).is_some_and(|c| c.is_ascii_digit()) {
                    i += 1;
                }
                let n: i64 = if i == start {
                    1
                } else {
                    m[start..i].iter().collect::<String>().parse().map_err(|_| bad())?
                };
                let u = m.get(i).copied().and_then(Unit::of).ok_or_else(bad)?;
                i += 1;
                let there = u.add(o.zone.to_local(utc), if op == '-' { -n } else { n });
                utc = o.zone.to_utc(there.ok_or_else(bad)?);
            }
            _ => return Err(bad()),
        }
    }
    Ok(utc)
}

const MONTHS: [&str; 12] = [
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
const DAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];

/// The named formats `format_date` prints by a pattern.
fn named_pattern(name: &str) -> Option<&'static str> {
    Some(match name.strip_prefix("strict_").unwrap_or(name) {
        "date" => "yyyy-MM-dd",
        "year" => "yyyy",
        "year_month" => "yyyy-MM",
        "year_month_day" => "yyyy-MM-dd",
        "basic_date" => "yyyyMMdd",
        "basic_date_time" => "yyyyMMdd'T'HHmmss.SSSXX",
        "basic_date_time_no_millis" => "yyyyMMdd'T'HHmmssXX",
        "date_hour" => "yyyy-MM-dd'T'HH",
        "date_hour_minute" => "yyyy-MM-dd'T'HH:mm",
        "date_hour_minute_second_millis" | "date_hour_minute_second_fraction" => "yyyy-MM-dd'T'HH:mm:ss.SSS",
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
    const ISO: [&str; 9] = [
        "strict_date_optional_time",
        "date_optional_time",
        "date_time",
        "strict_date_time",
        "strict_date_optional_time_nanos",
        "date_time_no_millis",
        "strict_date_time_no_millis",
        "date_hour_minute_second",
        "strict_date_hour_minute_second",
    ];
    const NOT_PRINTED: [&str; 14] = [
        "basic_ordinal_date",
        "basic_ordinal_date_time",
        "basic_ordinal_date_time_no_millis",
        "basic_week_date",
        "basic_week_date_time",
        "basic_week_date_time_no_millis",
        "ordinal_date",
        "ordinal_date_time",
        "ordinal_date_time_no_millis",
        "week_date",
        "week_date_time",
        "week_date_time_no_millis",
        "weekyear",
        "iso8601",
    ];
    format_length(format)?;
    for p in format.split("||").map(str::trim) {
        if ISO.contains(&p) || matches!(p, "epoch_millis" | "epoch_second") || named_pattern(p).is_some() {
            continue;
        }
        let bare = p.strip_prefix("strict_").unwrap_or(p);
        if NOT_PRINTED.contains(&bare) || bare.starts_with("weekyear_") {
            return Err(format!(
                "not supported by this server: the date format [{p}] in an aggregation"
            ));
        }
        // a pattern: the letters `DateTimeFormatter` defines
        let mut quoted = false;
        for c in p.chars() {
            if c == '\'' {
                quoted = !quoted;
            } else if !quoted && c.is_ascii_alphabetic() && !"GuyDMLdgQqYwWEecFaBhKkHmsSAnNVvzOXxZp".contains(c) {
                return Err(format!("Invalid format: [{format}]: Unknown pattern letter: {c}"));
            }
        }
    }
    Ok(())
}

/// Formats an instant for output (`key_as_string`, `from_as_string`): in the given zone, by a named format
/// or a Java-style pattern (the first of a `||` list). Without a format — `strict_date_optional_time`.
pub fn format_date(format: Option<&str>, utc: i64, zone: &crate::tz::Zone) -> String {
    if let Err(e) = format.map_or(Ok(()), format_length) {
        crate::memgov::raise(crate::error::EsError::illegal(e));
    }
    let local = zone.to_local(utc);
    let (y, mo, d, in_day) = civil_of(local);
    let (h, mi, s, ms) = (
        in_day / HOUR,
        in_day % HOUR / MINUTE,
        in_day % MINUTE / SECOND,
        in_day % SECOND,
    );
    let iso = |with_millis: bool, with_zone: bool| {
        let mut out = format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}");
        if with_millis {
            out.push_str(&format!(".{ms:03}"));
        }
        if with_zone {
            out.push_str(&zone.offset_text(utc));
        }
        out
    };
    let pattern = match format.map(|f| f.split("||").next().unwrap_or(f).trim()) {
        None
        | Some(
            "strict_date_optional_time"
            | "date_optional_time"
            | "date_time"
            | "strict_date_time"
            | "strict_date_optional_time_nanos",
        ) => return iso(true, true),
        Some("date_time_no_millis" | "strict_date_time_no_millis") => return iso(false, true),
        Some("date_hour_minute_second" | "strict_date_hour_minute_second") => return iso(false, false),
        Some("epoch_millis") => return utc.to_string(),
        Some("epoch_second") => {
            // (what is left of the second is its fraction)
            let sign = if utc < 0 { "-" } else { "" };
            let (s, ms) = (utc.unsigned_abs() / 1000, utc.unsigned_abs() % 1000);
            let text = format!("{sign}{s}.{ms:03}");
            return text.trim_end_matches('0').trim_end_matches('.').to_string();
        }
        Some(p) => named_pattern(p).unwrap_or(p),
    };
    let off = zone.offset_at(utc);
    let offset = |colon: bool, minutes: bool, z: bool| -> String {
        if off == 0 && z {
            return "Z".into();
        }
        let (sign, abs) = if off < 0 { ('-', -off) } else { ('+', off) };
        match (minutes, colon) {
            (false, _) => format!("{sign}{:02}", abs / HOUR),
            (true, true) => format!("{sign}{:02}:{:02}", abs / HOUR, abs % HOUR / MINUTE),
            (true, false) => format!("{sign}{:02}{:02}", abs / HOUR, abs % HOUR / MINUTE),
        }
    };
    // day of week: 1970-01-01 was a Thursday
    let dow = (local.div_euclid(DAY) + 3).rem_euclid(7) as usize;
    let p: Vec<char> = pattern.chars().collect();
    let mut out = String::with_capacity(pattern.len() + 8);
    let mut i = 0;
    while i < p.len() {
        let c = p[i];
        let mut run = 1;
        while i + run < p.len() && p[i + run] == c {
            run += 1;
        }
        let num = |v: i64| if run >= 2 { format!("{v:0run$}") } else { v.to_string() };
        match c {
            'y' | 'u' if run == 2 => out.push_str(&format!("{:02}", y.rem_euclid(100))),
            'y' | 'u' => out.push_str(&num(y)),
            'M' if run == 3 => out.push_str(&MONTHS[(mo - 1) as usize][..3]),
            'M' if run >= 4 => out.push_str(MONTHS[(mo - 1) as usize]),
            'M' => out.push_str(&num(mo)),
            'd' => out.push_str(&num(d)),
            'H' => out.push_str(&num(h)),
            'h' => out.push_str(&num(if h % 12 == 0 { 12 } else { h % 12 })),
            'm' => out.push_str(&num(mi)),
            's' => out.push_str(&num(s)),
            'S' => out.push_str(&format!("{ms:03}000000")[..run.min(9)]),
            'a' => out.push_str(if h < 12 { "AM" } else { "PM" }),
            'E' if run >= 4 => out.push_str(DAYS[dow]),
            'E' => out.push_str(&DAYS[dow][..3]),
            'X' => out.push_str(&offset(run >= 3, run >= 2, true)),
            'x' => out.push_str(&offset(run >= 3, run >= 2, false)),
            'Z' => out.push_str(&offset(run >= 3, true, false)),
            '\'' => {
                let end = p[i + 1..]
                    .iter()
                    .position(|c| *c == '\'')
                    .map_or(p.len(), |e| e + i + 1);
                out.extend(&p[i + 1..end]);
                i = end + 1;
                continue;
            }
            c => (0..run).for_each(|_| out.push(c)),
        }
        i += run;
    }
    out
}

/// Whether a request body contains date math relative to `now`: such a request must not be served from a
/// cache keyed by its text.
/// (`now` as a word anywhere, so date math inside `query_string` / scripts counts too; a false positive
/// only skips the cache.)
pub fn mentions_now(body: &str) -> bool {
    let b = body.as_bytes();
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    body.match_indices("now")
        .any(|(i, _)| (i == 0 || !word(b[i - 1])) && b.get(i + 3).is_none_or(|c| !word(*c)))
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
        // only the last rounding rounds up
        assert_eq!(at("now/d+6h", true, &o), ms("2026-03-15T06:00:00.000Z"));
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
        assert_eq!(resolve(&json!(1_700_000_000), false, &o).unwrap(), 1_700_000_000_000);
        let o = opts(Some("yyyyMMdd'T'HHmmssZ"), None);
        assert_eq!(at("20260210T070809+0100", false, &o), ms("2026-02-10T06:08:09.000Z"));
        assert!(resolve(&json!("x"), false, &opts(Some("weird_named_format"), None)).is_err());
        // invalid calendar dates are rejected, not normalized
        assert!(resolve(&json!("2026-02-30"), false, &opts(None, None)).is_err());
        assert!(resolve(&json!("2026-13-01"), false, &opts(None, None)).is_err());
    }
}
