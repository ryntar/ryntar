//! `InternalSqlScriptUtils` and `InternalQlScriptUtils`: the functions the scripts of a translated SQL query call
//! (`_sql/translate`). A `null` that comes in goes out of most of them.
use super::text::java_space;
use super::time::{zone, Time};
use super::{as_f64, compare, V};
use crate::error::EsResult;
use std::rc::Rc;

/// How many arguments a function takes, or `None`: there is no such one.
pub fn takes(class: &str, name: &str) -> Option<std::ops::RangeInclusive<usize>> {
    let n = |n: usize| Some(n..=n);
    match name {
        "docValue" => return n(2),
        "nullSafeFilter" | "nullSafeSortNumeric" | "nullSafeSortString" | "not" | "isNull" | "isNotNull" => {
            return n(1)
        }
        "eq" | "nulleq" | "neq" | "lt" | "lte" | "gt" | "gte" | "and" | "or" | "in" | "nullSafeCastNumeric" => {
            return n(2)
        }
        "startsWith" => return n(3),
        "add" | "div" | "mod" | "mul" | "sub" => return n(2),
        "neg" => return n(1),
        _ if class == "InternalQlScriptUtils" => return None,
        _ => {}
    }
    match name {
        "coalesce" | "greatest" | "least" | "abs" | "acos" | "asin" | "atan" | "cbrt" | "ceil" | "cos" | "cosh"
        | "cot" | "degrees" | "exp" | "expm1" | "floor" | "log" | "log10" | "radians" | "sign" | "sin" | "sinh"
        | "sqrt" | "tan" | "asDateTime" | "ascii" | "bitLength" | "character" | "charLength" | "lcase" | "length"
        | "ltrim" | "octetLength" | "rtrim" | "space" | "trim" | "ucase" => n(1),
        "nullif" | "atan2" | "power" | "round" | "truncate" | "dayName" | "monthName" | "quarter" | "weekOfYear"
        | "cast" | "concat" | "left" | "position" | "repeat" | "right" => n(2),
        "locate" => Some(2..=3),
        "dateTimeExtract" | "dateTrunc" | "replace" | "substring" => n(3),
        "dateAdd" | "dateDiff" | "insert" => n(4),
        _ => None,
    }
}

fn wrong(what: impl Into<String>) -> crate::error::EsError {
    let what = what.into();
    let typ = match &*what {
        "long overflow" | "/ by zero" => "arithmetic_exception",
        w if w.starts_with("No enum constant") => "illegal_argument_exception",
        w if w.starts_with("Cannot compute") || w.starts_with("A number is") => "ql_illegal_argument_exception",
        _ => "invalid_argument_exception",
    };
    super::thrown(typ, what)
}

fn of_java(v: &V) -> &'static str {
    match v {
        V::Str(_) => "String",
        V::Int(_) => "Integer",
        V::Num(_) => "Double",
        V::Bool(_) => "Boolean",
        V::Time(_) => "ZonedDateTime",
        _ => "Object",
    }
}

/// `+`, `-`, `*`, `/`, `%` of numbers that are not `null`.
#[inline]
pub fn calculated(op: &str, a: &V, b: &V) -> EsResult<V> {
    let over = || wrong("long overflow");
    if let (V::Int(x), V::Int(y)) = (a, b) {
        return Ok(V::Int(match op {
            "add" => x.checked_add(*y).ok_or_else(over)?,
            "sub" => x.checked_sub(*y).ok_or_else(over)?,
            "mul" => x.checked_mul(*y).ok_or_else(over)?,
            _ if *y == 0 => return Err(wrong("/ by zero")),
            "div" => x.wrapping_div(*y),
            _ => x.wrapping_rem(*y),
        }));
    }
    let (Some(x), Some(y)) = (as_f64(a), as_f64(b)) else {
        let sign = match op {
            "add" => "+",
            "sub" => "-",
            "mul" => "*",
            "div" => "/",
            _ => "%",
        };
        return Err(wrong(format!(
            "Cannot compute [{sign}] between [{}] and [{}]",
            of_java(a),
            of_java(b)
        )));
    };
    Ok(V::Num(match op {
        "add" => x + y,
        "sub" => x - y,
        "mul" => x * y,
        "div" => x / y,
        _ => x % y,
    }))
}

/// A number as one of the type `to` (`LONG`).
fn cast_number(v: &V, to: &V) -> EsResult<V> {
    let Some(x) = as_f64(v) else {
        return Err(wrong(format!("A number is required; received [{}]", of_java(v))));
    };
    let to = to.text()?.to_ascii_lowercase();
    let out = |of: &str| wrong(format!("[{}] out of [{of}] range", v.text().unwrap_or_default()));
    let most = match to.as_str() {
        "double" => return Ok(V::Num(x)),
        "float" => return Ok(V::Num(f64::from(x as f32))),
        "unsigned_long" => {
            return match x.trunc() {
                n if !(0.0..18446744073709551616.0).contains(&n) || x < 0.0 => Err(out(&to)),
                n if n < 9223372036854775808.0 => Ok(V::Int(if let V::Int(i) = v { *i } else { n as i64 })),
                n => Ok(V::Num(n)),
            }
        }
        "long" => i64::MAX,
        "integer" => i64::from(i32::MAX),
        "short" => i64::from(i16::MAX),
        "byte" => i64::from(i8::MAX),
        _ => {
            return Err(wrong(format!(
                "cannot convert from [{}], type [{}] to [{to}]",
                v.text()?,
                of_java(v).to_ascii_lowercase()
            )))
        }
    };
    let n = match v {
        V::Int(n) => *n,
        // (a half goes up, as in Java)
        _ if (-9223372036854775808.0..9223372036854775808.0).contains(&x) => (x + 0.5).floor() as i64,
        _ => return Err(out("long")),
    };
    match (-most - 1..=most).contains(&n) {
        true => Ok(V::Int(n)),
        false => Err(wrong(format!("[{n}] out of [{to}] range"))),
    }
}

/// The order of two values, if they have one.
fn ordered(a: &V, b: &V) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (V::Str(_), V::Str(_)) => compare(a, b).ok(),
        (V::Time(a), V::Time(b)) => Some(a.order(b)),
        (V::Bool(a), V::Bool(b)) => Some(a.cmp(b)),
        (a, b) if as_f64(a).is_some() && as_f64(b).is_some() => compare(a, b).ok(),
        _ => None,
    }
}

/// Runs a function on its arguments. (`docValue` is the interpreter's.)
pub fn call(name: &str, a: &[V]) -> EsResult<V> {
    use std::cmp::Ordering::*;
    let null = |i: usize| matches!(a.get(i), Some(V::Null) | None);
    let truth = |v: &V| match v {
        V::Bool(b) => Ok(Some(*b)),
        V::Null => Ok(None),
        v => Err(wrong(format!(
            "Cannot cast from [{}] to [java.lang.Boolean].",
            v.type_name()
        ))),
    };
    let maybe = |b: Option<bool>| b.map_or(V::Null, V::Bool);
    // what may be asked of a `null`
    match name {
        "nullSafeFilter" => return Ok(V::Bool(truth(&a[0])?.unwrap_or(false))),
        "nullSafeSortNumeric" => return Ok(if null(0) { V::Num(0.0) } else { a[0].clone() }),
        "nullSafeCastNumeric" => {
            return if null(0) {
                Ok(V::Null)
            } else {
                cast_number(&a[0], &a[1])
            }
        }
        "nullSafeSortString" => return Ok(if null(0) { V::str("") } else { V::str(a[0].text()?) }),
        "isNull" => return Ok(V::Bool(null(0))),
        "isNotNull" => return Ok(V::Bool(!null(0))),
        "nulleq" => {
            return Ok(match (null(0), null(1)) {
                (false, false) => maybe(ordered(&a[0], &a[1]).map(|o| o == Equal)),
                (a, b) => V::Bool(a && b),
            })
        }
        "and" | "or" => {
            let (x, y, end) = (truth(&a[0])?, truth(&a[1])?, name == "or");
            return Ok(maybe(match (x, y) {
                (Some(x), _) if x == end => Some(end),
                (_, Some(y)) if y == end => Some(end),
                (Some(_), Some(_)) => Some(!end),
                _ => None,
            }));
        }
        "coalesce" | "greatest" | "least" => {
            let V::List(l) = &a[0] else {
                return Err(wrong(format!("[{name}] takes a list")));
            };
            let mut best = V::Null;
            for v in l.borrow().iter().filter(|v| !matches!(v, V::Null)) {
                if name == "coalesce" {
                    return Ok(v.clone());
                }
                let wanted = if name == "greatest" { Greater } else { Less };
                if matches!(best, V::Null) || ordered(v, &best) == Some(wanted) {
                    best = v.clone();
                }
            }
            return Ok(best);
        }
        "nullif" if !null(0) && !null(1) => {
            return Ok(if ordered(&a[0], &a[1]) == Some(Equal) {
                V::Null
            } else {
                a[0].clone()
            })
        }
        "nullif" => return Ok(a[0].clone()),
        "concat" => {
            // (a `null` is nothing)
            let mut out = String::new();
            for v in a.iter().filter(|v| !matches!(v, V::Null)) {
                out += &v.text()?;
            }
            super::check_len(out.len())?;
            return Ok(V::str(out));
        }
        "in" if !null(0) => {
            let l = a[1].items()?.ok_or_else(|| wrong("[in] takes a list"))?;
            let mut unknown = false;
            for v in &l {
                match v {
                    V::Null => unknown = true,
                    v if ordered(&a[0], v) == Some(Equal) => return Ok(V::Bool(true)),
                    _ => {}
                }
            }
            return Ok(maybe((!unknown).then_some(false)));
        }
        _ => {}
    }
    if (0..a.len()).any(null) {
        return Ok(V::Null);
    }
    let text = |i: usize| match &a[i] {
        V::Str(s) => Ok(s.clone()),
        v => Err(wrong(format!(
            "Cannot cast from [{}] to [java.lang.String].",
            v.type_name()
        ))),
    };
    let num =
        |i: usize| as_f64(&a[i]).ok_or_else(|| wrong(format!("A number is required; received [{}]", of_java(&a[i]))));
    let whole = |i: usize| match &a[i] {
        V::Int(n) => Ok(*n),
        _ => num(i).map(|x| x as i64),
    };
    let within = |i: usize, name: &str, least: i64| {
        let (n, most) = (whole(i)?, i64::from(i32::MAX));
        match (least..=most).contains(&n) {
            true => Ok(n),
            false => Err(wrong(format!(
                "[{name}] out of the allowed range [{least}, {most}], received [{n}]"
            ))),
        }
    };
    let start = |i: usize| within(i, "start", -i64::from(i32::MAX));
    let count = |i: usize| within(i, "count", i64::from(i32::MIN));
    let date = |i: usize| match &a[i] {
        V::Time(t) => Ok(t.clone()),
        V::Str(s) => crate::datemath::parse_sql(s)
            .map(|ms| Rc::new(Time::of_millis(ms)))
            .ok_or_else(|| wrong(format!("A date is required; received [{s}]"))),
        V::Int(ms) => Ok(Rc::new(Time::of_millis(*ms))),
        v => Err(wrong(format!("A date is required; received [{}]", of_java(v)))),
    };
    let zoned = |i: usize| match &a[i] {
        V::Time(t) => match &**t {
            Time::Zone(z, o) => Ok((z.clone(), *o)),
            _ => Err(wrong("a time zone is required")),
        },
        v => zone(&v.text()?),
    };
    if let Some(f) = crate::script::unary_math(name) {
        return Ok(V::Num(f(num(0)?)));
    }
    // (as Java counts: a character outside the first plane is two)
    let units = |s: &str| s.encode_utf16().collect::<Vec<_>>();
    let cut = |s: &[u16], from: i64, n: i64| -> V {
        let from = from.clamp(0, s.len() as i64) as usize;
        let to = (from as i64).saturating_add(n.max(0)).min(s.len() as i64) as usize;
        V::str(String::from_utf16_lossy(&s[from..to]))
    };
    Ok(match name {
        "add" | "sub" | "mul" | "div" | "mod" => calculated(name, &a[0], &a[1])?,
        "neg" => match &a[0] {
            V::Int(i) => V::Int(i.checked_neg().ok_or_else(|| wrong("long overflow"))?),
            _ => V::Num(-num(0)?),
        },
        "eq" => maybe(ordered(&a[0], &a[1]).map(|o| o == Equal)),
        "neq" => maybe(ordered(&a[0], &a[1]).map(|o| o != Equal)),
        "lt" => maybe(ordered(&a[0], &a[1]).map(|o| o == Less)),
        "lte" => maybe(ordered(&a[0], &a[1]).map(|o| o != Greater)),
        "gt" => maybe(ordered(&a[0], &a[1]).map(|o| o == Greater)),
        "gte" => maybe(ordered(&a[0], &a[1]).map(|o| o != Less)),
        "not" => maybe(truth(&a[0])?.map(|b| !b)),
        "in" => V::Null,
        "startsWith" => {
            let (s, p) = (text(0)?, text(1)?);
            V::Bool(match truth(&a[2])? {
                Some(true) => s.to_lowercase().starts_with(&p.to_lowercase()),
                _ => s.starts_with(&*p),
            })
        }
        "abs" => match &a[0] {
            V::Int(i) => V::Int(i.checked_abs().ok_or_else(|| wrong("long overflow"))?),
            _ => V::Num(num(0)?.abs()),
        },
        "sign" => V::Int(num(0)?.partial_cmp(&0.0).map_or(0, |o| o as i64)),
        "ceil" => V::Num(num(0)?.ceil()),
        "floor" => V::Num(num(0)?.floor()),
        "sqrt" => V::Num(num(0)?.sqrt()),
        "exp" => V::Num(num(0)?.exp()),
        "log" => V::Num(num(0)?.ln()),
        "log10" => V::Num(num(0)?.log10()),
        "cot" => V::Num(1.0 / num(0)?.tan()),
        "degrees" => V::Num(num(0)?.to_degrees()),
        "radians" => V::Num(num(0)?.to_radians()),
        "atan2" => V::Num(num(0)?.atan2(num(1)?)),
        "power" => V::Num(crate::script::java_pow(num(0)?, num(1)?)),
        "round" | "truncate" => {
            let to = whole(1)?.clamp(-400, 400) as i32;
            match &a[0] {
                V::Int(i) if to >= 0 => V::Int(*i),
                V::Int(_) if to < -18 => V::Int(0),
                V::Int(i) => {
                    let ten = 10i64.pow(-to as u32);
                    match name {
                        "round" => {
                            V::Int(((*i as i128 + (ten / 2 * i.signum()) as i128) / ten as i128 * ten as i128) as i64)
                        }
                        _ => V::Int(i / ten * ten),
                    }
                }
                _ if name == "round" => V::Num(crate::sql::round_to(num(0)?, to)),
                _ => V::Num(crate::sql::truncate_to(num(0)?, to)),
            }
        }
        "asDateTime" => match &a[0] {
            // (what an aggregation found)
            V::Num(ms) => V::Time(Rc::new(Time::of_millis(*ms as i64))),
            _ => V::Time(date(0)?),
        },
        "dateTimeExtract" => {
            let field = text(2)?;
            let n = date(0)?.extract(&zoned(1)?.0, &field).ok_or_else(|| {
                wrong(format!(
                    "No enum constant org.elasticsearch.xpack.sql.expression.function.scalar.datetime.DateTimeProcessor.DateTimeExtractor.{field}"
                ))
            })?;
            V::Int(n)
        }
        "dateTrunc" => {
            let (unit, (z, o)) = (text(0)?, zoned(2)?);
            let t = date(1)?.truncated(&z, o, &unit).ok_or_else(|| {
                wrong(format!(
                    "A value of [MILLENNIUM, CENTURY, DECADE, YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, NANOSECOND] or their aliases is required; received [{unit}]"
                ))
            })?;
            V::time(t)
        }
        "dayName" => V::str(date(0)?.weekday_name(&zoned(1)?.0)),
        "monthName" => V::str(date(0)?.month_name(&zoned(1)?.0)),
        "quarter" => V::Int(date(0)?.quarter(&zoned(1)?.0)),
        "weekOfYear" => V::Int(date(0)?.sql_week(&zoned(1)?.0)),
        "cast" => cast(&a[0], &text(1)?)?,
        "ascii" => text(0)?.encode_utf16().next().map_or(V::Null, |c| V::Int(c as i64)),
        "bitLength" => V::Int(text(0)?.len() as i64 * 8),
        "octetLength" => V::Int(text(0)?.len() as i64),
        "character" => match whole(0)? {
            n @ 0..=255 => V::str((n as u8 as char).to_string()),
            _ => V::Null,
        },
        "charLength" => V::Int(text(0)?.encode_utf16().count() as i64),
        // (without the blanks at the end)
        "length" => V::Int(text(0)?.trim_end_matches(java_space).encode_utf16().count() as i64),
        "lcase" => V::str(text(0)?.to_lowercase()),
        "ucase" => V::str(text(0)?.to_uppercase()),
        "ltrim" => V::str(text(0)?.trim_start_matches(java_space)),
        "rtrim" => V::str(text(0)?.trim_end_matches(java_space)),
        "trim" => V::str(text(0)?.trim_matches(|c| c <= ' ')),
        "space" | "repeat" => {
            let (s, n) = match name {
                "space" => (Rc::from(" "), count(0)?),
                _ => (text(0)?, count(1)?),
            };
            // (no blanks are a text, no repetitions are none)
            if n < 0 || n == 0 && name == "repeat" {
                return Ok(V::Null);
            }
            super::check_len(s.len().saturating_mul(n as usize))?;
            V::str(s.repeat(n as usize))
        }
        "left" => cut(&units(&text(0)?), 0, count(1)?),
        "right" => {
            let (s, n) = (units(&text(0)?), count(1)?.max(0));
            cut(&s, s.len() as i64 - n, n)
        }
        "substring" => {
            let (from, n) = (start(1)?, within(2, "length", 0)?);
            cut(&units(&text(0)?), from.saturating_sub(1), n)
        }
        "position" | "locate" => {
            let (what, s) = (text(0)?, text(1)?);
            let from = if a.len() > 2 {
                start(2)?.saturating_sub(1).max(0) as usize
            } else {
                0
            };
            // (from the middle of a pair nothing that is text begins)
            let mut unit = 0;
            let at = s.char_indices().find(|(_, c)| {
                let here = unit;
                unit += c.len_utf16();
                here >= from
            });
            let at = at.map_or(s.len(), |c| c.0);
            V::Int(
                s[at..]
                    .find(&*what)
                    .map_or(0, |b| s[..at + b].encode_utf16().count() as i64 + 1),
            )
        }
        "replace" => {
            let (s, p, r) = (text(0)?, text(1)?, text(2)?);
            if p.is_empty() {
                return Ok(a[0].clone());
            }
            let hits = s.matches(&*p).count();
            super::check_len((s.len() - hits * p.len()).saturating_add(hits.saturating_mul(r.len())))?;
            V::str(s.replace(&*p, &r))
        }
        "insert" => {
            let (s, with) = (units(&text(0)?), text(3)?);
            let (from, n) = (start(1)?.max(1) as usize - 1, within(2, "length", 0)?);
            if from > s.len() {
                return Ok(a[0].clone());
            }
            let to = from.saturating_add(n as usize).min(s.len());
            let (before, after) = (String::from_utf16_lossy(&s[..from]), String::from_utf16_lossy(&s[to..]));
            super::check_len(before.len() + after.len() + with.len())?;
            V::str(format!("{before}{with}{after}"))
        }
        "dateAdd" | "dateDiff" => {
            let unit = match text(0)?.to_ascii_lowercase().as_str() {
                "year" | "years" | "yy" | "yyyy" => "YEARS",
                "quarter" | "quarters" | "qq" | "q" => "QUARTER",
                "month" | "months" | "mm" | "m" => "MONTHS",
                "week" | "weeks" | "ww" | "wk" => "WEEKS",
                // (a day is one, of whatever it is counted)
                "day" | "days" | "dd" | "d" | "dayofyear" | "dy" | "y" | "weekday" | "weekdays" | "dw" => "DAYS",
                "hour" | "hours" | "hh" => "HOURS",
                "minute" | "minutes" | "mi" | "n" => "MINUTES",
                "second" | "seconds" | "ss" | "s" => "SECONDS",
                "millisecond" | "milliseconds" | "ms" => "MILLIS",
                "microsecond" | "microseconds" | "mcs" => "MICROS",
                "nanosecond" | "nanoseconds" | "ns" => "NANOS",
                other => {
                    return Err(crate::error::EsError::unsupported(format!(
                        "the unit [{other}] in [{name}]"
                    )));
                }
            };
            let (z, o) = zoned(3)?;
            // (three months, for which there is no unit of time)
            let (unit, times) = match unit {
                "QUARTER" => ("MONTHS", 3),
                unit => (unit, 1),
            };
            if name == "dateDiff" {
                // (borders of the unit between the two)
                let (x, y) = (date(1)?, date(2)?);
                if unit == "WEEKS" {
                    // (from Sunday on; and, as there, the week of 1970 begins twice)
                    let sunday = |t: &Time| Some(t.millis()? / 86_400_000 - t.day_from_sunday(&z));
                    let n = sunday(&y).zip(sunday(&x)).map(|(y, x)| (y - x) / 7);
                    return Ok(n.map_or(V::Null, V::Int));
                }
                let of = match unit {
                    "MILLIS" => "ms",
                    "MICROS" => "mcs",
                    "NANOS" => "ns",
                    _ if times == 3 => "quarter",
                    unit => unit,
                };
                let floor = |t: &Time| t.truncated(&z, o, of);
                let (Some(x), Some(y)) = (floor(&x), floor(&y)) else {
                    return Ok(V::Null);
                };
                let unit = Time::constant("ChronoUnit", unit).unwrap_or(V::Null);
                let V::Time(u) = &unit else { return Ok(V::Null) };
                let n = u.call("between", &[V::time(x), V::time(y)])?;
                return Ok(n
                    .as_ref()
                    .and_then(super::num::int)
                    .map_or(V::Null, |n| V::Int(n / times)));
            }
            let at = V::time(Time::Zone(z, o));
            let there = date(2)?.call("withZoneSameInstant", &[at])?.unwrap_or(V::Null);
            let V::Time(t) = &there else { return Ok(V::Null) };
            let unit = Time::constant("ChronoUnit", unit).unwrap_or(V::Null);
            t.call("plus", &[V::Int(whole(1)?.saturating_mul(times)), unit])?
                .unwrap_or(V::Null)
        }
        other => {
            return Err(crate::error::EsError::unsupported(format!(
                "the function [{other}] in a script"
            )))
        }
    })
}

/// `CAST(v AS type)`.
fn cast(v: &V, to: &str) -> EsResult<V> {
    let bad = || {
        wrong(format!(
            "cannot cast [{}] to [{}]",
            v.text().unwrap_or_default(),
            to.to_lowercase()
        ))
    };
    let num = || match v {
        V::Str(s) => crate::util_fmt::parse_java_double(s.trim_matches(|c| c <= ' ')),
        V::Bool(b) => Some(*b as u8 as f64),
        V::Time(t) => t.millis().map(|m| m as f64),
        v => as_f64(v),
    };
    Ok(match to.to_ascii_uppercase().as_str() {
        "KEYWORD" | "TEXT" => match v {
            V::Time(t) => V::str(t.printed()),
            v => V::str(v.text()?),
        },
        kind @ ("LONG" | "INTEGER" | "SHORT" | "BYTE") => {
            let n = match v {
                V::Int(i) => *i,
                V::Str(s) if s.parse::<i64>().is_ok() => s.parse().map_err(|_| bad())?,
                V::Time(t) => t.millis().ok_or_else(bad)?,
                _ => {
                    // (2^63 is the double of Long.MAX_VALUE)
                    let x = num().filter(|x| x.abs() <= i64::MAX as f64).ok_or_else(bad)?;
                    crate::present::java_round(x) as i64
                }
            };
            let bits = match kind {
                "LONG" => 63,
                "INTEGER" => 31,
                "SHORT" => 15,
                _ => 7,
            };
            if bits < 63 && !(-(1i64 << bits)..1i64 << bits).contains(&n) {
                return Err(wrong(format!("[{n}] out of [{}] range", kind.to_lowercase())));
            }
            V::Int(n)
        }
        "DOUBLE" | "FLOAT" | "HALF_FLOAT" | "SCALED_FLOAT" => V::Num(num().ok_or_else(bad)?),
        "BOOLEAN" => match v {
            V::Str(s) if s.eq_ignore_ascii_case("true") => V::Bool(true),
            V::Str(s) if s.eq_ignore_ascii_case("false") => V::Bool(false),
            V::Str(_) => return Err(bad()),
            _ => V::Bool(num().ok_or_else(bad)? != 0.0),
        },
        "DATETIME" => match v {
            V::Time(_) => v.clone(),
            V::Int(ms) => V::time(Time::of_millis(*ms)),
            V::Str(s) => V::time(Time::of_millis(crate::datemath::parse_sql(s).ok_or_else(bad)?)),
            _ => return Err(bad()),
        },
        _ => {
            return Err(crate::error::EsError::unsupported(format!(
                "a cast to [{to}] in a script"
            )))
        }
    })
}
