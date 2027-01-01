//! Cron expressions as Elasticsearch reads them, in UTC: seconds, minutes, hours, day of the month, month, day of the
//! week and, if wanted, the year. Exactly one of the two days is `?`.
//!
//! A field is `*`, a list of values, ranges (that may go round: `22-2`) and steps (`5/15`, `*/15`, `10-20/3`). Months and
//! days of the week have names as well (1 is Sunday). The day of the month may be `L` (the last), `L-3` (so many before
//! it), `LW` (the last weekday) and `15W` (the weekday nearest to the 15th, in the same month); the day of the week
//! `6L` (the last Friday of the month) and `6#3` (the third one).

use crate::util_fmt::{civil_from_days, days_from_civil};

const DAY: i64 = 86_400;
/// After these years nothing is looked for.
const YEARS: std::ops::RangeInclusive<i64> = 1970..=2099;

const MONTHS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
const DAYS: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

/// Which days of the month.
#[derive(Debug, Clone, PartialEq)]
enum MonthDays {
    /// `?`: the day of the week says it
    Any,
    /// days, and those of which the nearest weekday is meant
    Of { days: u64, weekdays: u64 },
    /// so many days before the last one; the nearest weekday to it
    Last { before: i64, weekday: bool },
}

/// Which days of the week (0 is Sunday).
#[derive(Debug, Clone, PartialEq)]
enum WeekDays {
    Any,
    Of(u64),
    Nth(i64, i64),
    Last(i64),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Cron {
    seconds: u64,
    minutes: u64,
    hours: u64,
    month_days: MonthDays,
    months: u64,
    week_days: WeekDays,
    /// a bit for each of [`YEARS`]
    years: [u64; 3],
}

/// What the values of a field are.
struct Field {
    low: i64,
    high: i64,
    names: &'static [&'static str],
}

impl Field {
    fn number(&self, t: &str) -> Option<i64> {
        let digits = !t.is_empty() && t.len() <= 9 && t.bytes().all(|b| b.is_ascii_digit());
        digits.then(|| t.parse().ok()).flatten()
    }

    /// A value, and whether it was given by its name. (Of a name the first three letters count, as in Elasticsearch.)
    fn value(&self, t: &str) -> Option<(i64, bool)> {
        if let Some(n) = self.number(t) {
            return (self.low..=self.high).contains(&n).then_some((n, false));
        }
        let letters = t.bytes().all(|b| b.is_ascii_alphabetic());
        let at = self.names.iter().position(|n| letters && t.starts_with(n))?;
        Some((self.low + at as i64, true))
    }

    /// Gives every value a list names to `hit`.
    fn list(&self, text: &str, hit: &mut dyn FnMut(i64)) -> Option<()> {
        let mut some = false;
        for part in text.split(',').filter(|p| !p.is_empty()) {
            self.part(part, hit)?;
            some = true;
        }
        some.then_some(())
    }

    fn part(&self, part: &str, hit: &mut dyn FnMut(i64)) -> Option<()> {
        let (of, step) = match part.split_once('/') {
            Some((of, step)) => (of, Some(self.number(step)?)),
            None => (part, None),
        };
        let all = of == "*" || (of.is_empty() && step.is_some());
        let (from, to, named) = if all {
            // (a step longer than the field is refused here, and only here)
            if step.is_some_and(|s| s > self.most_step()) {
                return None;
            }
            (self.low, self.high, false)
        } else if let Some((from, to)) = of.split_once('-') {
            let ((from, named), (to, _)) = (self.value(from)?, self.value(to)?);
            (from, to, named)
        } else {
            let (v, named) = self.value(of)?;
            (v, if step.is_some() && !named { self.high } else { v }, named)
        };
        // (Elasticsearch takes a step after a name, and does not go by it)
        let step = step.filter(|_| !named).unwrap_or(1);
        let round = self.high - self.low + 1;
        let to = if to < from { to + round } else { to };
        let mut v = from;
        while v <= to {
            hit(if v > self.high { v - round } else { v });
            if step == 0 {
                break;
            }
            v += step;
        }
        Some(())
    }

    fn most_step(&self) -> i64 {
        match self.high {
            59 | 23 | 31 | 12 | 7 => self.high,
            _ => i64::MAX,
        }
    }

    fn bits(&self, text: &str) -> Option<u64> {
        let mut bits = 0;
        self.list(text, &mut |v| bits |= 1 << v)?;
        Some(bits)
    }
}

const MINUTE: Field = Field {
    low: 0,
    high: 59,
    names: &[],
};
const HOUR: Field = Field {
    low: 0,
    high: 23,
    names: &[],
};
const MONTH_DAY: Field = Field {
    low: 1,
    high: 31,
    names: &[],
};
const MONTH: Field = Field {
    low: 1,
    high: 12,
    names: &MONTHS,
};
const WEEK_DAY: Field = Field {
    low: 1,
    high: 7,
    names: &DAYS,
};
const YEAR: Field = Field {
    low: 1000,
    high: 9999,
    names: &[],
};

fn month_days(t: &str) -> Option<MonthDays> {
    if t == "?" {
        return Some(MonthDays::Any);
    }
    if let Some(rest) = t.strip_prefix('L') {
        let (rest, weekday) = rest.strip_suffix('W').map_or((rest, false), |r| (r, true));
        let before = match rest.strip_prefix('-') {
            Some(n) => MONTH_DAY.number(n).filter(|n| *n <= 30)?,
            None if rest.is_empty() => 0,
            None => return None,
        };
        return Some(MonthDays::Last { before, weekday });
    }
    let (mut days, mut weekdays) = (0u64, 0u64);
    for part in t.split(',').filter(|p| !p.is_empty()) {
        match part.strip_suffix('W') {
            Some(n) => weekdays |= 1 << MONTH_DAY.value(n)?.0,
            None => days |= MONTH_DAY.bits(part)?,
        }
    }
    (days | weekdays != 0).then_some(MonthDays::Of { days, weekdays })
}

fn week_days(t: &str) -> Option<WeekDays> {
    if t == "?" {
        return Some(WeekDays::Any);
    }
    if t == "L" {
        return Some(WeekDays::Of(1 << 6));
    }
    if let Some((of, nth)) = t.split_once('#') {
        // (of several days Elasticsearch takes the first of the week)
        let nth = WEEK_DAY.number(nth).filter(|n| (1..=5).contains(n))?;
        if of.contains(['-', '/', '*']) {
            return None;
        }
        return Some(WeekDays::Nth(i64::from(WEEK_DAY.bits(of)?.trailing_zeros()) - 1, nth));
    }
    // (a name never ends with an L that is not meant so: APRIL and JUL are months)
    if let Some((day, _)) = t.strip_suffix('L').and_then(|d| WEEK_DAY.value(d)) {
        return Some(WeekDays::Last(day - 1));
    }
    Some(WeekDays::Of(WEEK_DAY.bits(t)? >> 1))
}

/// 0 is Sunday.
fn week_day(days: i64) -> i64 {
    (days + 4).rem_euclid(7)
}

fn month_length(y: i64, m: i64) -> i64 {
    let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
    days_from_civil(ny, nm, 1) - days_from_civil(y, m, 1)
}

/// The day from Monday to Friday nearest to a day of a month, in that month.
fn nearest_weekday(y: i64, m: i64, d: i64, length: i64) -> i64 {
    match week_day(days_from_civil(y, m, d)) {
        6 if d > 1 => d - 1,
        6 => d + 2,
        0 if d < length => d + 1,
        0 => d - 2,
        _ => d,
    }
}

impl Cron {
    /// `None`: it is not one Elasticsearch takes.
    pub(crate) fn parse(text: &str) -> Option<Cron> {
        // (what may come after the year is not read)
        let text = text.to_ascii_uppercase();
        let parts: Vec<&str> = text.split_ascii_whitespace().take(7).collect();
        let [sec, min, hour, month_day, month, week_day, year @ ..] = &parts[..] else {
            return None;
        };
        if (*month_day == "?") == (*week_day == "?") {
            return None;
        }
        let mut years = [0u64; 3];
        let mut put = |y: i64| {
            if YEARS.contains(&y) {
                let at = (y - YEARS.start()) as usize;
                years[at / 64] |= 1 << (at % 64);
            }
        };
        match year.first() {
            None | Some(&"*") => YEARS.for_each(&mut put),
            Some(y) => {
                // (`*/2` begins with the first year there is, `2027/2` goes on to the last)
                let first = YEARS.start().to_string();
                let y = match y.strip_prefix('*') {
                    Some(step) => format!("{first}{step}"),
                    None => y.to_string(),
                };
                if y.split(',').any(|p| {
                    p.split_once('-')
                        .is_some_and(|(a, b)| a > b.split('/').next().unwrap_or(b))
                }) {
                    return None;
                }
                YEAR.list(&y, &mut put)?;
            }
        }
        Some(Cron {
            seconds: MINUTE.bits(sec)?,
            minutes: MINUTE.bits(min)?,
            hours: HOUR.bits(hour)?,
            month_days: month_days(month_day)?,
            months: MONTH.bits(month)?,
            week_days: week_days(week_day)?,
            years,
        })
    }

    fn on(&self, y: i64, m: i64, d: i64, length: i64) -> bool {
        let week_day = week_day(days_from_civil(y, m, d));
        let by_month = match &self.month_days {
            MonthDays::Any => true,
            MonthDays::Of { days, weekdays } => {
                let near = |w: i64| weekdays >> w & 1 == 1 && nearest_weekday(y, m, w, length) == d;
                days >> d & 1 == 1 || (1..=length).any(near)
            }
            MonthDays::Last { before, weekday } => match length - before {
                last if last < 1 => false,
                last if *weekday => nearest_weekday(y, m, last, length) == d,
                last => last == d,
            },
        };
        let by_week = match &self.week_days {
            WeekDays::Any => true,
            WeekDays::Of(days) => days >> week_day & 1 == 1,
            WeekDays::Nth(day, nth) => week_day == *day && (d - 1) / 7 + 1 == *nth,
            WeekDays::Last(day) => week_day == *day && d + 7 > length,
        };
        by_month && by_week
    }

    /// The first time of a day from a second of it on.
    fn in_day(&self, from: i64) -> Option<i64> {
        let (h0, m0, s0) = (from / 3600, from / 60 % 60, from % 60);
        let bit = |bits: u64, from: i64, to: i64| (from..to).find(|v| bits >> v & 1 == 1);
        let hour = bit(self.hours, h0, 24)?;
        let (m0, s0) = if hour > h0 { (0, 0) } else { (m0, s0) };
        let in_hour = |m0: i64, s0: i64| {
            let minute = bit(self.minutes, m0, 60)?;
            let s0 = if minute > m0 { 0 } else { s0 };
            match bit(self.seconds, s0, 60) {
                Some(s) => Some(minute * 60 + s),
                None => Some(bit(self.minutes, minute + 1, 60)? * 60 + bit(self.seconds, 0, 60)?),
            }
        };
        match in_hour(m0, s0) {
            Some(s) => Some(hour * 3600 + s),
            None => Some(bit(self.hours, hour + 1, 24)? * 3600 + in_hour(0, 0)?),
        }
    }

    /// The first time after `ms` (both in milliseconds since 1970).
    pub(crate) fn next_after(&self, ms: i64) -> Option<i64> {
        let after = ms.div_euclid(1000).checked_add(1)?.max(0);
        let today = after.div_euclid(DAY);
        let (mut y, mut m, d0) = civil_from_days(today);
        let mut first = d0;
        while YEARS.contains(&y) {
            let at = (y - YEARS.start()) as usize;
            if self.years[at / 64] >> (at % 64) & 1 == 1 && self.months >> m & 1 == 1 {
                let (start, length) = (days_from_civil(y, m, 1), month_length(y, m));
                for d in (first..=length).filter(|d| self.on(y, m, *d, length)) {
                    let day = start + d - 1;
                    let from = if day == today { after.rem_euclid(DAY) } else { 0 };
                    if let Some(s) = self.in_day(from) {
                        return Some((day * DAY + s) * 1000);
                    }
                }
            }
            first = 1;
            (y, m) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// (expression, the moment it was asked, the next time Elasticsearch 9.5.7 gave or `null` if it refused it)
    const RECORDED: &str = include_str!("testdata/es_recorded_cron.json");

    /// Elasticsearch gives the wrong day, or none, for the weekday nearest to a day: here it is as its documentation says.
    fn by_the_book(text: &str) -> bool {
        let day = text.split_whitespace().nth(3).unwrap_or("");
        !day.starts_with('L')
            && day
                .split(',')
                .any(|d| d.len() > 1 && d.ends_with('W') && !d.contains("99") && d != "32W")
    }

    #[test]
    fn expressions_as_elasticsearch_reads_them() {
        let all: Vec<(String, Option<i64>, serde_json::Value)> = crate::jsonin::from_str(RECORDED).unwrap();
        assert!(all.len() > 140);
        let mut wrong = Vec::new();
        for (text, at, next) in all.iter().filter(|x| !by_the_book(&x.0)) {
            let got = Cron::parse(text);
            let (got, want) = match at {
                None => (got.is_some().then_some(0), None),
                Some(at) => (
                    Some(got.as_ref().map_or(-2, |c| c.next_after(*at).unwrap_or(-1))),
                    next.as_i64(),
                ),
            };
            if got != want {
                wrong.push(format!("{text}: {got:?}, not {want:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    fn times(text: &str, from: (i64, i64, i64), n: usize) -> Vec<(i64, i64, i64)> {
        let c = Cron::parse(text).unwrap();
        let mut at = days_from_civil(from.0, from.1, from.2) * DAY * 1000 - 1;
        let mut out = Vec::new();
        for _ in 0..n {
            at = c.next_after(at).unwrap();
            out.push(civil_from_days(at / 1000 / DAY));
        }
        out
    }

    #[test]
    fn the_weekday_nearest_to_a_day() {
        // (15 May 2027 is a Saturday, 15 August a Sunday, 1 May a Saturday, 31 January a Sunday)
        assert_eq!(
            times("0 0 1 15W 5,8 ?", (2027, 1, 1), 2),
            [(2027, 5, 14), (2027, 8, 16)]
        );
        assert_eq!(times("0 0 1 1W 5 ?", (2027, 1, 1), 1), [(2027, 5, 3)]);
        assert_eq!(times("0 0 1 31W * ?", (2027, 1, 1), 2), [(2027, 1, 29), (2027, 3, 31)]);
        assert_eq!(times("0 0 1 5,15W 5 ?", (2027, 1, 1), 2), [(2027, 5, 5), (2027, 5, 14)]);
    }

    #[test]
    fn what_comes_after_a_value_is_refused() {
        for bad in [
            "5x * * * * ?",
            "0 0 1 15WX * ?",
            "0 0 1 * * ?X",
            "0 0 1 ? * 2-6L",
            "0 0 1 ? * 2-4#2",
            "0 0 1 ? * 6L2",
            "0 *5 * * * ?",
            "0 0 1 * * ? 2030-2028",
            "0 0 1 * * ? abc",
            "0 0 1 ? * \u{130}",
        ] {
            assert_eq!(Cron::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn every_time_is_after_the_one_before_and_fits() {
        for text in [
            "*/7 */13 */5 ? * MON-FRI",
            "59 59 23 L * ?",
            "0 0 0 1 1 ?",
            "30 5/20 22-2 29 2 ?",
        ] {
            let c = Cron::parse(text).unwrap();
            let mut at = 1_798_834_939_658;
            for _ in 0..300 {
                let Some(next) = c.next_after(at) else { break };
                assert!(next > at && next % 1000 == 0, "{text}");
                // (none was left out: from any moment in between it is the same)
                assert_eq!(c.next_after(next - 1), Some(next), "{text}");
                assert_eq!(c.next_after(at + (next - at) / 2), Some(next), "{text}");
                at = next;
            }
        }
    }
}
