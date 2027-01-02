//! Time zones of queries and aggregations: UTC offsets (`+03:00`, `-0530`, `Z`) and IANA names
//! (`Europe/Berlin`). The IANA database is compiled into the binary.
//!
//! Local time is represented as "milliseconds since the epoch of the wall clock": the instant that would
//! show the same date and time in UTC. Rounding to days, months and so on happens on that number.
use rdb_common::sync::Arc;

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

#[derive(Clone, Debug)]
pub enum Zone {
    /// a constant offset from UTC, milliseconds east
    Fixed(i64),
    Named(Arc<str>, jiff::tz::TimeZone),
}

impl PartialEq for Zone {
    fn eq(&self, other: &Zone) -> bool {
        match (self, other) {
            (Zone::Fixed(a), Zone::Fixed(b)) => a == b,
            (Zone::Named(a, _), Zone::Named(b, _)) => a == b,
            _ => false,
        }
    }
}

/// `+3`, `+03`, `+03:00`, `-0530`, `+03:00:15` → milliseconds east of UTC, as `ZoneOffset.of` of Java reads one.
fn java_offset(z: &str) -> Option<i64> {
    let b = z.as_bytes();
    let sign = match b.first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    // where the two digits of the minutes and of the seconds are
    let (hours, minutes, seconds) = match b.len() {
        2 => (1..2, None, None),
        3 => (1..3, None, None),
        5 => (1..3, Some(3), None),
        6 if b[3] == b':' => (1..3, Some(4), None),
        7 => (1..3, Some(3), Some(5)),
        9 if b[3] == b':' && b[6] == b':' => (1..3, Some(4), Some(7)),
        _ => return None,
    };
    let number = |r: std::ops::Range<usize>| {
        let d = z.get(r)?;
        d.bytes().all(|c| c.is_ascii_digit()).then(|| d.parse::<i64>().ok())?
    };
    let pair = |at: Option<usize>| at.map_or(Some(0), |a| number(a..a + 2));
    let (h, m, s) = (number(hours)?, pair(minutes)?, pair(seconds)?);
    let ms = h * HOUR + m * MINUTE + s * 1000;
    (m < 60 && s < 60 && ms <= 18 * HOUR).then_some(sign * ms)
}

/// The offsets versions before 1.4.0 read inside of dates.
fn parse_offset(z: &str) -> Option<i64> {
    let sign = match z.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let digits: String = z[1..].chars().filter(|c| *c != ':').collect();
    if !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let (h, m): (i64, i64) = match digits.len() {
        2 => (digits.parse().ok()?, 0),
        4 => (digits[..2].parse().ok()?, digits[2..].parse().ok()?),
        _ => return None,
    };
    (h <= 18 && m < 60).then_some(sign * (h * HOUR + m * MINUTE))
}

/// A region of the IANA database by its exact name. (Java does not have the three that are nothing but an offset.)
fn region(z: &str) -> Option<Zone> {
    if matches!(z, "EST" | "MST" | "HST") {
        return None;
    }
    let tz = jiff::tz::TimeZone::get(z).ok()?;
    (tz.iana_name() == Some(z)).then(|| Zone::Named(Arc::from(z), tz))
}

/// What a time lies beyond those the library knows, in whole rounds of the calendar (400 years): the rules of a zone are
/// the same in each of them.
#[inline]
fn beyond(ms: i64) -> i64 {
    const ROUND: i64 = 146_097 * 86_400_000;
    // (a year or so before the end of the last one)
    const LAST: i64 = 253_370_764_800_000;
    match ms > LAST {
        true => ((ms - LAST) / ROUND + 1) * ROUND,
        false => 0,
    }
}

/// Why `ZoneId.of` of Java takes no such id, in its words.
pub(crate) fn why_unknown(z: &str) -> String {
    let offset = |z: &str| {
        let number = |at: usize| z.get(at..at + 2).and_then(|n| n.parse::<u32>().ok());
        let parts: &[usize] = match (z.len(), z.as_bytes().get(3) == Some(&b':')) {
            (3, _) => &[1],
            (5, _) => &[1, 3],
            (6, true) => &[1, 4],
            (7, _) => &[1, 3, 5],
            (9, true) => &[1, 4, 7],
            _ => &[],
        };
        for (at, (what, most)) in parts.iter().zip([("hours", 18), ("minutes", 59), ("seconds", 59)]) {
            let least = if most == 18 { -18 } else { 0 };
            match number(*at) {
                None => return format!("Invalid ID for ZoneOffset, non numeric characters found: {z}"),
                Some(n) if n > most => {
                    let sign = if z.starts_with('-') && most == 18 { "-" } else { "" };
                    return format!(
                        "Zone offset {what} not in valid range: value {sign}{n} is not in the range {least} to {most}"
                    );
                }
                Some(_) => {}
            }
        }
        match parts {
            [] => format!("Invalid ID for ZoneOffset, invalid format: {z}"),
            _ => "Zone offset not in valid range: -18:00 to +18:00".into(),
        }
    };
    let after = ["UTC", "GMT", "UT"].iter().find_map(|p| z.strip_prefix(p));
    let region = |c: char| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '~' | '+' | '-');
    let why = match z {
        _ if z.chars().count() <= 1 || z.starts_with(['+', '-']) => offset(z),
        _ if after.is_some_and(|r| r.starts_with(['+', '-'])) => format!("Invalid ID for offset-based ZoneId: {z}"),
        _ if !z.chars().all(region) || !z.starts_with(|c: char| c.is_ascii_alphabetic()) => {
            format!("Invalid ID for region-based ZoneId, invalid format: {z}")
        }
        _ => return format!("java.time.zone.ZoneRulesException: Unknown time-zone ID: {z}"),
    };
    format!("java.time.DateTimeException: {why}")
}

impl Zone {
    pub const UTC: Zone = Zone::Fixed(0);

    /// The zone of an id, as `ZoneId.of` of Java reads it: an offset, one after `UTC`, `GMT` or `UT`, or a region.
    pub fn parse(z: &str) -> Option<Zone> {
        if matches!(z, "Z" | "UTC" | "GMT" | "UT" | "Etc/UTC") {
            return Some(Zone::UTC);
        }
        let after = ["UTC", "GMT", "UT"].iter().find_map(|p| z.strip_prefix(p));
        if let Some(offset) = after.filter(|r| r.starts_with(['+', '-'])) {
            return java_offset(offset).map(Zone::Fixed);
        }
        if z.starts_with(['+', '-']) {
            return java_offset(z).map(Zone::Fixed);
        }
        region(z)
    }

    /// A zone at the end of a date in ISO 8601, as Java reads one: `Z`, `+03`, `+03:00`, `-053015`, `GMT+2`,
    /// `Europe/Paris`.
    pub fn written(z: &str) -> Option<Zone> {
        if z == "Z" {
            return Some(Zone::UTC);
        }
        for name in ["UTC", "GMT", "UT"] {
            match z.strip_prefix(name) {
                Some("") => return Some(Zone::UTC),
                Some(rest) if rest.starts_with(['+', '-']) => {
                    // (here the hours may have one digit)
                    let one = rest.len() == 2 || rest.as_bytes().get(2) == Some(&b':');
                    let rest = if one {
                        format!("{}0{}", &rest[..1], &rest[1..])
                    } else {
                        rest.to_string()
                    };
                    return Zone::written(&rest);
                }
                _ => {}
            }
        }
        if z.starts_with(['+', '-']) {
            let sign = if z.starts_with('-') { -1 } else { 1 };
            let b = z.as_bytes();
            // hours, then all of the others with colons or none
            let colons = b.get(3) == Some(&b':');
            let digits: String = z[1..].chars().filter(|c| *c != ':').collect();
            let fits = match digits.len() {
                2 => z.len() == 3,
                4 => z.len() == 5 + usize::from(colons),
                6 => z.len() == 7 + 2 * usize::from(colons) && (!colons || b[6] == b':'),
                _ => false,
            };
            if !fits || !digits.bytes().all(|c| c.is_ascii_digit()) {
                return None;
            }
            let n = |i: usize| digits.get(i..i + 2).map_or(Some(0), |d| d.parse::<i64>().ok());
            let (h, m, s) = (n(0)?, n(2)?, n(4)?);
            let ms = h * HOUR + m * MINUTE + s * 1000;
            return (m < 60 && s < 60 && ms <= 18 * HOUR).then_some(Zone::Fixed(sign * ms));
        }
        // (`CET` and `Japan` are regions too; the short names of old, as `EST`, are none)
        region(z)
    }

    /// A zone written inside a date (`Z`, `+03:00`): never a name.
    pub fn parse_fixed(z: &str) -> Option<i64> {
        if matches!(z, "Z" | "z") {
            return Some(0);
        }
        parse_offset(z)
    }

    pub fn is_utc(&self) -> bool {
        matches!(self, Zone::Fixed(0))
    }

    /// Offset from UTC in effect at an instant, milliseconds east.
    #[inline]
    pub fn offset_at(&self, utc: i64) -> i64 {
        match self {
            Zone::Fixed(ms) => *ms,
            Zone::Named(_, tz) => {
                let at = jiff::Timestamp::from_millisecond(utc - beyond(utc)).unwrap_or(jiff::Timestamp::MIN);
                tz.to_offset(at).seconds() as i64 * 1000
            }
        }
    }

    /// The first instant after `utc` (milliseconds) at which the offset changes: `None` for a fixed offset or
    /// when the zone has no later transition. Between `utc` and that instant `offset_at` is constant.
    pub fn next_transition(&self, utc: i64) -> Option<i64> {
        match self {
            Zone::Fixed(_) => None,
            Zone::Named(_, tz) => {
                let more = beyond(utc);
                let ts = jiff::Timestamp::from_millisecond(utc - more).ok()?;
                tz.following(ts)
                    .map(|t| t.timestamp().as_millisecond() + more)
                    .find(|&t| t > utc)
            }
        }
    }

    /// The wall-clock time of an instant.
    #[inline]
    pub fn to_local(&self, utc: i64) -> i64 {
        utc.saturating_add(self.offset_at(utc))
    }

    /// The instant of a wall-clock time. A time skipped by a transition (spring forward) is as much later as the clock
    /// was moved ([`Zone::start_of`]: when it was moved); a repeated one (fall back) to its first occurrence — the rule Elasticsearch
    /// and java.time use.
    pub fn to_utc(&self, local: i64) -> i64 {
        match self {
            Zone::Fixed(ms) => local.saturating_sub(*ms),
            Zone::Named(_, tz) => {
                let more = beyond(local);
                let before = || local.saturating_sub(self.offset_at(local));
                let dt = match jiff::Timestamp::from_millisecond(local - more) {
                    Ok(ts) => ts.to_zoned(jiff::tz::TimeZone::UTC).datetime(),
                    Err(_) => return before(),
                };
                match tz.to_ambiguous_timestamp(dt).compatible() {
                    Ok(ts) => ts.as_millisecond() + more,
                    Err(_) => before(),
                }
            }
        }
    }

    /// As [`Self::to_utc`], but a repeated time is that of `offset`, if it is one of the two: a time that was computed from
    /// another one stays on its side of the transition, as in java.time.
    pub fn to_utc_near(&self, local: i64, offset: i64) -> i64 {
        match local.checked_sub(offset) {
            Some(t) if self.offset_at(t) == offset => t,
            _ => self.to_utc(local),
        }
    }

    /// The instant of a wall-clock time that is the beginning of something: of a time that the zone skipped, the moment it
    /// did so.
    pub fn start_of(&self, local: i64) -> i64 {
        let at = self.to_utc(local);
        let gap = self.to_local(at).saturating_sub(local);
        if gap > 0 {
            if let Some(t) = self.next_transition(at.saturating_sub(gap + 1)) {
                return t.min(at);
            }
        }
        at
    }

    /// Whether the offset of the zone may change.
    pub fn changes(&self) -> bool {
        matches!(self, Zone::Named(..))
    }

    /// When a unit begins that begins at `local` on the clock and that `utc` lies in: the last such time that is not after
    /// `utc`; where the clock leaves `local` out, the change of the clock.
    fn begin(&self, local: i64, utc: i64) -> i64 {
        let of = |offset: i64| {
            let t = local.saturating_sub(offset);
            (t, self.offset_at(t))
        };
        let now = self.offset_at(utc);
        let (t, there) = of(now);
        if there == now {
            return t;
        }
        let (before, same) = of(there);
        if same == there {
            return before;
        }
        self.next_transition(t.min(before)).unwrap_or(t).min(utc)
    }

    /// When the unit begins that `utc` lies in; `round` makes the beginning of a unit of a time on the clock. What lies in an
    /// hour that comes a second time, and began before the first, belongs to the last unit that began before the clock
    /// was set back.
    #[inline]
    pub fn begin_of(&self, utc: i64, round: impl Fn(i64) -> i64) -> i64 {
        let now = self.offset_at(utc);
        let local = round(utc.saturating_add(now));
        let t = local.saturating_sub(now);
        if self.offset_at(t) == now {
            return t;
        }
        let at = self.begin(local, utc);
        if self.offset_at(at) > now {
            if let Some(change) = self.next_transition(at).filter(|c| *c <= utc) {
                let last = change - 1;
                return self.begin(round(self.to_local(last)), last);
            }
        }
        at
    }

    /// The abbreviation in effect at an instant (`EST`); `None` for an offset, or where a zone has only numbers.
    pub fn letters(&self, utc: i64) -> Option<String> {
        let Zone::Named(_, tz) = self else { return None };
        let at = jiff::Timestamp::from_millisecond(utc).ok()?;
        let info = tz.to_offset_info(at);
        let letters = info.abbreviation();
        letters
            .bytes()
            .all(|b| b.is_ascii_alphabetic())
            .then(|| letters.to_string())
    }

    /// `Z` or `+03:00` for the offset in effect at an instant (ISO 8601).
    pub fn offset_text(&self, utc: i64) -> String {
        let ms = self.offset_at(utc);
        if ms == 0 {
            return "Z".into();
        }
        let (sign, abs) = if ms < 0 { ('-', -ms) } else { ('+', ms) };
        let s = abs % MINUTE / 1000;
        let s = if s == 0 { String::new() } else { format!(":{s:02}") };
        format!("{sign}{:02}:{:02}{s}", abs / HOUR, abs % HOUR / MINUTE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reasons of Elasticsearch 9.5.7.
    #[test]
    fn why_a_zone_is_none() {
        for (z, why) in [
            ("3", "DateTimeException: Invalid ID for ZoneOffset, invalid format: 3"),
            ("", "DateTimeException: Invalid ID for ZoneOffset, invalid format: "),
            (
                "+3:0",
                "DateTimeException: Invalid ID for ZoneOffset, invalid format: +3:0",
            ),
            (
                "+25:00",
                "DateTimeException: Zone offset hours not in valid range: value 25 is not in the range -18 to 18",
            ),
            (
                "UTC+99",
                "DateTimeException: Invalid ID for offset-based ZoneId: UTC+99",
            ),
            (
                "a b",
                "DateTimeException: Invalid ID for region-based ZoneId, invalid format: a b",
            ),
            ("Z3", "zone.ZoneRulesException: Unknown time-zone ID: Z3"),
            (
                "Europe/Foo",
                "zone.ZoneRulesException: Unknown time-zone ID: Europe/Foo",
            ),
        ] {
            assert!(Zone::parse(z).is_none(), "{z}");
            assert_eq!(why_unknown(z), format!("java.time.{why}"));
        }
    }

    /// Milliseconds of a UTC date-time.
    fn ms(y: i64, mo: i64, d: i64, h: i64, mi: i64) -> i64 {
        crate::datemath::civil_ms(y, mo, d) + h * HOUR + mi * MINUTE
    }

    /// The years after 9999 have the rules of the last ones known.
    #[test]
    fn zones_go_on_after_the_year_9999() {
        let z = Zone::parse("Europe/Berlin").unwrap();
        for y in [9998, 9999, 10_000, 12_024, 290_000] {
            assert_eq!(z.offset_at(ms(y, 7, 1, 0, 0)), 2 * HOUR, "{y}");
            assert_eq!(z.offset_at(ms(y, 12, 31, 23, 0)), HOUR, "{y}");
            assert_eq!(z.to_utc(ms(y, 7, 1, 2, 0)), ms(y, 7, 1, 0, 0), "{y}");
            let next = z.next_transition(ms(y, 7, 1, 0, 0)).unwrap();
            assert!(next > ms(y, 10, 1, 0, 0) && next < ms(y, 11, 1, 0, 0), "{y}");
        }
    }

    #[test]
    fn fixed_offsets() {
        assert!(Zone::parse("UTC").unwrap().is_utc());
        assert_eq!(Zone::parse("+03:00"), Some(Zone::Fixed(3 * HOUR)));
        assert_eq!(Zone::parse("-0530"), Some(Zone::Fixed(-(5 * HOUR + 30 * MINUTE))));
        assert_eq!(Zone::parse("+25:00"), None);
        assert_eq!(Zone::parse("Mars/Olympus"), None);
        let z = Zone::Fixed(3 * HOUR);
        assert_eq!(z.to_local(0), 3 * HOUR);
        assert_eq!(z.to_utc(3 * HOUR), 0);
        assert_eq!(z.offset_text(0), "+03:00");
        assert_eq!(Zone::UTC.offset_text(0), "Z");
        assert_eq!(Zone::Fixed(-(5 * HOUR + 30 * MINUTE)).offset_text(0), "-05:30");
    }

    /// Recorded from Elasticsearch 9.5.7.
    #[test]
    fn ids_of_java() {
        for (z, minutes) in [
            ("UTC+3", 180),
            ("GMT+03:00", 180),
            ("UT-0330", -210),
            ("+3", 180),
            ("+18:00", 1080),
            ("-18", -1080),
            ("UT", 0),
        ] {
            assert_eq!(Zone::parse(z), Some(Zone::Fixed(minutes * MINUTE)), "{z}");
        }
        assert_eq!(Zone::parse("+03:00:15"), Some(Zone::Fixed(3 * HOUR + 15_000)));
        assert_eq!(Zone::parse("+030015"), Some(Zone::Fixed(3 * HOUR + 15_000)));
        for z in [
            "+3:00",
            "+18:30",
            "GMT+18:01",
            "GMT+3:30",
            "UTC+",
            "+",
            "",
            "z",
            "utc",
            "EST",
            "MST",
            "HST",
            "PST",
            "JST",
            "europe/berlin",
            "+0é",
        ] {
            assert_eq!(Zone::parse(z), None, "{z}");
        }
        for z in [
            "GMT0",
            "CET",
            "EST5EDT",
            "Etc/GMT+3",
            "Asia/Calcutta",
            "US/Pacific",
            "Zulu",
            "PRC",
        ] {
            assert!(Zone::parse(z).is_some(), "{z}");
        }
    }

    #[test]
    fn named_zones_follow_daylight_saving() {
        let berlin = Zone::parse("Europe/Berlin").unwrap();
        // winter +01:00, summer +02:00
        assert_eq!(berlin.offset_at(ms(2026, 1, 15, 12, 0)), HOUR);
        assert_eq!(berlin.offset_at(ms(2026, 7, 15, 12, 0)), 2 * HOUR);
        assert_eq!(berlin.offset_text(ms(2026, 7, 15, 12, 0)), "+02:00");
        // local midnight of a summer day is 22:00 UTC of the day before
        assert_eq!(berlin.to_utc(ms(2026, 7, 15, 0, 0)), ms(2026, 7, 14, 22, 0));
        assert_eq!(berlin.to_local(ms(2026, 7, 14, 22, 0)), ms(2026, 7, 15, 0, 0));
        // 2026-03-29 02:30 does not exist in Berlin (clocks jump 02:00 → 03:00): it maps past the gap
        assert_eq!(berlin.to_utc(ms(2026, 3, 29, 2, 30)), ms(2026, 3, 29, 1, 30));
        // 2026-10-25 02:30 happens twice: the first occurrence (still summer time)
        assert_eq!(berlin.to_utc(ms(2026, 10, 25, 2, 30)), ms(2026, 10, 25, 0, 30));
        // a zone without daylight saving
        let tokyo = Zone::parse("Asia/Tokyo").unwrap();
        assert_eq!(tokyo.offset_at(ms(2026, 7, 1, 0, 0)), 9 * HOUR);
        assert_eq!(Zone::parse("Europe/Berlin"), Some(berlin));
    }
}
