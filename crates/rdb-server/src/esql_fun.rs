//! The scalar functions of ES|QL that work on texts, numbers, dates, addresses and lists of values (those on shapes
//! are in `esql.rs`): what each of them takes and gives, and how it is computed. The rules are those of Elasticsearch
//! 9.5.7: no value gives none, several values where one is expected give none and a warning.

use super::*;

/// Why a function has no value: the class of the Java exception and its text, which the warning shows.
#[derive(Debug)]
pub(super) struct Thrown(pub &'static str, pub String);

pub(super) type R = Result<V, Thrown>;

pub(super) const ILLEGAL: &str = "java.lang.IllegalArgumentException";
pub(super) const ARITHMETIC: &str = "java.lang.ArithmeticException";
pub(super) const INVALID: &str = "org.elasticsearch.xpack.esql.core.InvalidArgumentException";
const ALGORITHM: &str = "java.security.NoSuchAlgorithmException";
const MANY: &str = "single-value function encountered multi-value";

pub(super) fn illegal(why: impl Into<String>) -> Thrown {
    Thrown(ILLEGAL, why.into())
}
pub(super) fn arithmetic(why: impl Into<String>) -> Thrown {
    Thrown(ARITHMETIC, why.into())
}
pub(super) fn invalid(why: impl Into<String>) -> Thrown {
    Thrown(INVALID, why.into())
}
pub(super) fn out_of_time(why: impl Into<String>) -> Thrown {
    Thrown("java.time.DateTimeException", why.into())
}
pub(super) fn many_values() -> Thrown {
    illegal(MANY)
}

/// What of its arguments a function looks at itself.
#[derive(Clone, Copy, PartialEq)]
enum Takes {
    /// one value of each: without one there is no result
    One,
    /// the first argument value for value: the result has as many
    Each,
    /// all there is
    All,
}

/// What an argument may be: the types, as a set and as the messages name them.
#[derive(Clone, Copy)]
struct P {
    types: u32,
    text: &'static str,
    constant: bool,
}

const fn set(types: &[Ty]) -> u32 {
    let (mut i, mut s) = (0, 0);
    while i < types.len() {
        s |= 1 << types[i] as u32;
        i += 1;
    }
    s
}
const fn p(types: &[Ty], text: &'static str) -> P {
    P {
        types: set(types),
        text,
        constant: false,
    }
}
const fn constant(p: P) -> P {
    P { constant: true, ..p }
}

use Ty::*;

const STRING: P = p(&[Keyword, Text], "string");
const INTEGER: P = p(&[Integer], "integer");
const NUMERIC: P = p(&[Integer, Long, Double, UnsignedLong], "numeric");
const NUMERIC_NO_UL: P = p(&[Integer, Long, Double], "numeric");
const WHOLE: P = p(&[Integer, Long], "whole number except unsigned_long or counter types");
const DATE: P = p(&[Datetime, DateNanos], "datetime or date_nanos");
const IP: P = p(&[Ip], "ip");
const RANGE: P = p(&[DateRange], "date_range");
const RANGE_OR_DATE: P = p(&[DateRange, Datetime], "date or date_range");
const DAY: P = p(&[Datetime], "date");
const NUMERIC_TEXT: P = p(&[Integer, Long, Double], "numeric except unsigned_long");
const VALUES: &[Ty] = &[
    Boolean,
    Integer,
    Long,
    Double,
    Keyword,
    Text,
    Datetime,
    DateNanos,
    Ip,
    Version,
    UnsignedLong,
    GeoPoint,
    GeoShape,
    Geohash,
    Geotile,
    Geohex,
    DateRange,
    Flattened,
];
const ORDERED: &[Ty] = &[
    Boolean,
    Integer,
    Long,
    Double,
    Keyword,
    Text,
    Datetime,
    DateNanos,
    Ip,
    Version,
    UnsignedLong,
];
const ANY: P = p(VALUES, "any type except counter types, dense_vector, aggregate_metric_double, tdigest, histogram, or exponential_histogram");
const NO_RANGE: &str = "any type except counter types, dense_vector, aggregate_metric_double, tdigest, histogram, exponential_histogram, or date_range";
const LISTED: P = p(VALUES, NO_RANGE);
const SORTED: P = p(ORDERED, "any type except counter, spatial types, dense_vector, aggregate_metric_double, tdigest, histogram, exponential_histogram, date_range, or flattened");
const SPAN: P = p(&[DatePeriod, TimeDuration], "dateperiod or timeduration");

/// The type of the result.
#[derive(Clone, Copy)]
enum Gives {
    Is(Ty),
    /// that of the first argument; a text gives a keyword
    First,
    /// that of the first argument that has one
    Like,
}

type Body = fn(&Call, &[V]) -> R;

pub(super) struct Fx {
    names: &'static [&'static str],
    /// how many arguments, and how a wrong number is told of
    arity: (usize, usize),
    takes: Takes,
    params: &'static [P],
    gives: Gives,
    body: Body,
}

/// A call of a function, with all that is the same for every row.
pub(super) struct Call {
    f: &'static Fx,
    types: Vec<Ty>,
    ty: Ty,
    pub at: Src,
    /// made of the constants of the call, once
    ready: Ready,
}

enum Ready {
    Nothing,
    Unit(time::Unit),
    /// a pattern or what is wrong with it, and its text
    Regex(Result<crate::util::Groups, String>, String),
    Path(Vec<Segment>),
    /// the points `ROUND_TO` rounds to
    Points(Vec<V>),
    Options(Vec<(String, V)>),
    /// the networks of `CIDR_MATCH`
    Networks(Vec<(crate::ip::Addr, crate::ip::Addr)>),
    /// the internal networks of `NETWORK_DIRECTION`
    Inside(Vec<crate::ingest::Internal>),
    Zone(crate::tz::Zone),
}

impl std::fmt::Debug for Call {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.f.names[0])
    }
}

const MORE: usize = usize::MAX;

const fn fx(
    names: &'static [&'static str],
    arity: (usize, usize),
    takes: Takes,
    params: &'static [P],
    gives: Gives,
    body: Body,
) -> Fx {
    Fx {
        names,
        arity,
        takes,
        params,
        gives,
        body,
    }
}

/// A function of one number.
const fn math(names: &'static [&'static str], body: Body) -> Fx {
    fx(names, (1, 1), Takes::One, &[NUMERIC], Gives::Is(Double), body)
}
/// A function of one text.
const fn string(names: &'static [&'static str], gives: Gives, body: Body) -> Fx {
    fx(names, (1, 1), Takes::One, &[STRING], gives, body)
}
/// A conversion.
const fn to(names: &'static [&'static str], params: &'static [P], ty: Ty, body: Body) -> Fx {
    fx(names, (1, 1), Takes::Each, params, Gives::Is(ty), body)
}
/// A function of the values of one argument.
const fn list(names: &'static [&'static str], params: &'static [P], gives: Gives, body: Body) -> Fx {
    fx(names, (1, 1), Takes::All, params, gives, body)
}

const KEYWORD: Gives = Gives::Is(Keyword);

static FUNCTIONS: &[Fx] = &[
    // numbers
    fx(&["abs"], (1, 1), Takes::One, &[NUMERIC], Gives::First, |c, a| match a[0] {
        V::I(i) if c.ty == Integer => match i32::try_from(i.abs()) {
            Ok(i) => Ok(V::I(i.into())),
            Err(_) => Err(arithmetic("Overflow to represent absolute value of Integer.MIN_VALUE")),
        },
        V::I(i) => i.checked_abs().map(V::I).ok_or_else(|| arithmetic("Overflow to represent absolute value of Long.MIN_VALUE")),
        ref v => Ok(v.f64().filter(|_| matches!(v, V::D(_))).map_or(v.clone(), |d| V::D(d.abs()))),
    }),
    fx(&["ceil"], (1, 1), Takes::One, &[NUMERIC], Gives::First, |_, a| {
        Ok(if let V::D(d) = a[0] { V::D(d.ceil()) } else { a[0].clone() })
    }),
    fx(&["floor"], (1, 1), Takes::One, &[NUMERIC], Gives::First, |_, a| {
        Ok(if let V::D(d) = a[0] { V::D(d.floor()) } else { a[0].clone() })
    }),
    math(&["acos"], |_, a| within(num(&a[0]), "Acos", libm::acos)),
    math(&["asin"], |_, a| within(num(&a[0]), "Asin", libm::asin)),
    math(&["atan"], |_, a| real(libm::atan(num(&a[0])))),
    math(&["acosh"], |_, a| {
        let x = num(&a[0]);
        if x < 1.0 {
            return Err(arithmetic("Acosh input out of range"));
        }
        real(libm::acosh(x))
    }),
    math(&["asinh"], |_, a| {
        real(libm::asinh(num(&a[0])))
    }),
    math(&["atanh"], |_, a| {
        let x = num(&a[0]);
        if x <= -1.0 || x >= 1.0 {
            return Err(arithmetic("Atanh input out of range"));
        }
        real(libm::atanh(x))
    }),
    math(&["cbrt"], |_, a| real(libm::cbrt(num(&a[0])))),
    math(&["cos"], |_, a| real(libm::cos(num(&a[0])))),
    math(&["sin"], |_, a| real(libm::sin(num(&a[0])))),
    math(&["tan"], |_, a| real(libm::tan(num(&a[0])))),
    math(&["cosh"], |_, a| finite(libm::cosh(num(&a[0])), "cosh overflow")),
    math(&["sinh"], |_, a| finite(libm::sinh(num(&a[0])), "sinh overflow")),
    math(&["tanh"], |_, a| real(libm::tanh(num(&a[0])))),
    // (the only one that may give infinity)
    math(&["exp"], |_, a| Ok(V::D(libm::exp(num(&a[0]))))),
    math(&["log10"], |_, a| {
        let x = num(&a[0]);
        if x <= 0.0 {
            return Err(arithmetic("Log of non-positive number"));
        }
        real(libm::log10(x))
    }),
    math(&["signum"], |_, a| {
        let x = num(&a[0]);
        real(if x == 0.0 || x.is_nan() { x } else { x.signum() })
    }),
    math(&["sqrt"], |_, a| {
        let x = num(&a[0]);
        if x < 0.0 {
            return Err(arithmetic("Square root of negative"));
        }
        real(x.sqrt())
    }),
    fx(&["to_degrees"], (1, 1), Takes::Each, &[NUMERIC], Gives::Is(Double), |_, a| finite_number(num(&a[0]) * (180.0 / std::f64::consts::PI))),
    fx(&["to_radians"], (1, 1), Takes::Each, &[NUMERIC], Gives::Is(Double), |_, a| real(num(&a[0]) * (std::f64::consts::PI / 180.0))),
    fx(&["log"], (1, 2), Takes::One, &[NUMERIC, NUMERIC], Gives::Is(Double), |_, a| {
        let x = num(&a[0]);
        if x <= 0.0 || a.get(1).is_some_and(|b| num(b) <= 0.0) {
            return Err(arithmetic("Log of non-positive number"));
        }
        let Some(b) = a.get(1).map(num) else { return real(libm::log(x)) };
        // (the base comes first)
        let (base, x) = (x, b);
        if base == 1.0 {
            return Err(arithmetic("Log of base 1"));
        }
        real(libm::log10(x) / libm::log10(base))
    }),
    fx(&["atan2"], (2, 2), Takes::One, &[NUMERIC, NUMERIC], Gives::Is(Double), |_, a| {
        real(libm::atan2(num(&a[0]), num(&a[1])))
    }),
    fx(&["hypot"], (2, 2), Takes::One, &[NUMERIC, NUMERIC], Gives::Is(Double), |_, a| {
        real(libm::hypot(num(&a[0]), num(&a[1])))
    }),
    fx(&["pow"], (2, 2), Takes::One, &[NUMERIC, NUMERIC], Gives::Is(Double), |_, a| {
        finite_number(java_pow(num(&a[0]), num(&a[1])))
    }),
    fx(&["scalb"], (2, 2), Takes::One, &[NUMERIC, WHOLE], Gives::Is(Double), |_, a| {
        let by = i32::try_from(int(&a[1])).map_err(|_| arithmetic("integer overflow"))?;
        finite_number(libm::scalbn(num(&a[0]), by))
    }),
    fx(&["copy_sign"], (2, 2), Takes::One, &[NUMERIC_NO_UL, NUMERIC_NO_UL], Gives::First, |c, a| {
        let minus = num(&a[1]).is_sign_negative();
        Ok(match a[0] {
            V::D(d) => V::D(libm::copysign(d, num(&a[1]))),
            // (the least number stays as it is: there is none to be its other sign)
            V::I(i) => {
                let i = if c.ty == Integer { i64::from((i as i32).wrapping_abs()) } else { i.wrapping_abs() };
                V::I(if minus { i.wrapping_neg() } else { i })
            }
            ref v => v.clone(),
        })
    }),
    fx(&["round"], (1, 2), Takes::One, &[NUMERIC, WHOLE], Gives::First, |c, a| {
        round(&a[0], a.get(1).map_or(0, int), c.ty)
    }),
    fx(&["pi"], (0, 0), Takes::One, &[], Gives::Is(Double), |_, _| Ok(V::D(std::f64::consts::PI))),
    fx(&["e"], (0, 0), Takes::One, &[], Gives::Is(Double), |_, _| Ok(V::D(std::f64::consts::E))),
    fx(&["tau"], (0, 0), Takes::One, &[], Gives::Is(Double), |_, _| Ok(V::D(std::f64::consts::TAU))),
    // texts
    string(&["bit_length"], Gives::Is(Integer), |_, a| Ok(V::I(8 * text(&a[0]).len() as i64))),
    string(&["byte_length"], Gives::Is(Integer), |_, a| Ok(V::I(text(&a[0]).len() as i64))),
    string(&["length"], Gives::Is(Integer), |_, a| Ok(V::I(text(&a[0]).chars().count() as i64))),
    string(&["trim"], Gives::First, |_, a| keyword(text(&a[0]).trim_matches(blank))),
    string(&["ltrim"], Gives::First, |_, a| keyword(text(&a[0]).trim_start_matches(blank))),
    string(&["rtrim"], Gives::First, |_, a| keyword(text(&a[0]).trim_end_matches(blank))),
    fx(&["to_lower"], (1, 1), Takes::Each, &[STRING], KEYWORD, |_, a| keyword(&text(&a[0]).to_lowercase())),
    fx(&["to_upper"], (1, 1), Takes::Each, &[STRING], KEYWORD, |_, a| keyword(&text(&a[0]).to_uppercase())),
    string(&["reverse"], Gives::First, |_, a| {
        use unicode_segmentation::UnicodeSegmentation;
        Ok(V::S(text(&a[0]).graphemes(true).rev().collect()))
    }),
    string(&["md5"], KEYWORD, |_, a| hash("MD5", text(&a[0]))),
    string(&["sha1"], KEYWORD, |_, a| hash("SHA-1", text(&a[0]))),
    string(&["sha256"], KEYWORD, |_, a| hash("SHA-256", text(&a[0]))),
    fx(&["hash"], (2, 2), Takes::One, &[STRING, STRING], KEYWORD, |_, a| hash(text(&a[0]), text(&a[1]))),
    string(&["to_base64"], KEYWORD, |_, a| {
        use base64::Engine;
        Ok(V::S(base64::engine::general_purpose::STANDARD.encode(text(&a[0]))))
    }),
    string(&["from_base64"], KEYWORD, |_, a| from_base64(text(&a[0]))),
    fx(&["url_encode"], (1, 1), Takes::Each, &[STRING], Gives::First, |_, a| Ok(V::S(url_encode(text(&a[0]), true)))),
    fx(&["url_encode_component"], (1, 1), Takes::Each, &[STRING], Gives::First, |_, a| Ok(V::S(url_encode(text(&a[0]), false)))),
    fx(&["url_decode"], (1, 1), Takes::Each, &[STRING], Gives::First, |_, a| url_decode(text(&a[0]))),
    fx(&["space"], (1, 1), Takes::One, &[INTEGER], KEYWORD, |_, a| {
        let n = int(&a[0]);
        if n < 0 {
            return Err(illegal(format!("Number parameter cannot be negative, found [{n}]")));
        }
        if n as usize > MOST_BYTES {
            return Err(illegal(format!("Creating strings longer than [{MOST_BYTES}] bytes is not supported")));
        }
        Ok(V::S(" ".repeat(n as usize)))
    }),
    fx(&["repeat"], (2, 2), Takes::One, &[STRING, INTEGER], KEYWORD, |_, a| {
        let (s, n) = (text(&a[0]), int(&a[1]));
        if n < 0 {
            return Err(illegal(format!("Number parameter cannot be negative, found [{n}]")));
        }
        if s.len().saturating_mul(n as usize) > MOST_BYTES {
            return Err(illegal(format!(
                "Creating repeated strings with more than [{MOST_BYTES}] bytes is not supported"
            )));
        }
        Ok(V::S(s.repeat(n as usize)))
    }),
    fx(&["left"], (2, 2), Takes::One, &[STRING, INTEGER], KEYWORD, |_, a| {
        let s = text(&a[0]);
        keyword(&s[..byte_at(s, int(&a[1]).max(0) as usize)])
    }),
    fx(&["right"], (2, 2), Takes::One, &[STRING, INTEGER], KEYWORD, |_, a| {
        let s = text(&a[0]);
        let skip = (s.chars().count() as i64).saturating_sub(int(&a[1])).max(0);
        keyword(&s[byte_at(s, skip as usize)..])
    }),
    fx(&["substring"], (2, 3), Takes::One, &[STRING, INTEGER, INTEGER], KEYWORD, |_, a| {
        let s = text(&a[0]);
        let chars = s.chars().count();
        let len = a.get(2).map_or(s.len() as i64, int);
        if len < 0 {
            return Err(illegal(format!("Length parameter cannot be negative, found [{len}]")));
        }
        let from = index_start(chars, int(&a[1]));
        keyword(&s[byte_at(s, from)..byte_at(s, from.saturating_add(len as usize).min(chars))])
    }),
    fx(&["locate"], (2, 3), Takes::One, &[STRING, STRING, INTEGER], Gives::Is(Integer), |_, a| {
        let (s, sub) = (text(&a[0]), text(&a[1]));
        let from = byte_at(s, index_start(s.chars().count(), a.get(2).map_or(0, int)));
        Ok(V::I(match s[from..].find(sub) {
            Some(i) => 1 + s[..from + i].chars().count() as i64,
            None => 0,
        }))
    }),
    fx(&["starts_with"], (2, 2), Takes::One, &[STRING, STRING], Gives::Is(Boolean), |_, a| {
        Ok(V::B(text(&a[0]).starts_with(text(&a[1]))))
    }),
    fx(&["ends_with"], (2, 2), Takes::One, &[STRING, STRING], Gives::Is(Boolean), |_, a| {
        Ok(V::B(text(&a[0]).ends_with(text(&a[1]))))
    }),
    fx(&["contains"], (2, 2), Takes::One, &[STRING, STRING], Gives::Is(Boolean), |_, a| {
        Ok(V::B(text(&a[0]).contains(text(&a[1]))))
    }),
    fx(&["concat"], (2, MORE), Takes::One, &[STRING], KEYWORD, |_, a| {
        if a.iter().map(|v| text(v).len()).sum::<usize>() > MOST_BYTES {
            return Err(illegal(format!(
                "concatenating more than [{MOST_BYTES}] bytes is not supported"
            )));
        }
        Ok(V::S(a.iter().map(text).collect()))
    }),
    fx(&["split"], (2, 2), Takes::One, &[STRING, STRING], KEYWORD, |_, a| {
        let by = text(&a[1]);
        if by.len() != 1 {
            crate::memgov::raise(EsError::new(
                400,
                "invalid_argument_exception",
                "delimiter must be single byte for now",
            ));
        }
        Ok(V::many(text(&a[0]).split(by).map(|s| V::S(s.into())).collect()))
    }),
    fx(&["replace"], (3, 3), Takes::One, &[STRING, STRING, STRING], KEYWORD, replace),
    fx(
        &["json_extract"],
        (2, 2),
        Takes::One,
        &[p(&[Keyword, Text, Source], "keyword, text or _source"), STRING],
        KEYWORD,
        |c, a| match &c.ready {
            Ready::Path(path) => json_extract(text(&a[0]), path, c.path_text(a)),
            _ => json_extract(text(&a[0]), &json_path(text(&a[1]))?, text(&a[1])),
        },
    ),
    fx(
        &["field_extract"],
        (2, 2),
        Takes::One,
        &[p(&[Flattened], "flattened"), STRING],
        KEYWORD,
        |_, a| {
            let key = text(&a[1]);
            subfield(key).map_err(illegal)?;
            let gone = || illegal(format!("path [{key}] does not exist"));
            let mut fields: J = crate::jsonin::from_str(text(&a[0])).map_err(|_| illegal("invalid JSON input"))?;
            match fields.get_mut(key).map(J::take).ok_or_else(gone)? {
                J::String(s) => Ok(V::S(s)),
                J::Array(all) => Ok(V::many(
                    all.into_iter()
                        .filter_map(|v| match v {
                            J::String(s) => Some(V::S(s)),
                            _ => None,
                        })
                        .collect(),
                )),
                _ => Ok(V::Null),
            }
        },
    ),
    // dates
    fx(&["now"], (0, 0), Takes::One, &[], Gives::Is(Datetime), |_, _| Ok(V::I(query_now()))),
    fx(&["date_trunc"], (2, 2), Takes::One, &[SPAN, p(&[DateNanos, Datetime], "date_nanos or datetime")], Gives::Is(Datetime), |c, a| {
        let unit = match c.ready {
            Ready::Unit(u) => u,
            _ => time::Unit::of(&a[0]).map_err(illegal)?,
        };
        truncated(unit, &a[1], c.types[1])
    }),
    fx(&["bucket", "bin"], (2, 4), Takes::One, &[], Gives::First, |c, a| match c.ready {
        Ready::Unit(u) => truncated(u, &a[0], c.types[0]),
        _ => {
            // (the width was worked out when the query was read)
            let by = num(&a[1]);
            if by == 0.0 {
                return Err(arithmetic("/ by zero"));
            }
            finite_number((num(&a[0]) / by).floor() * by)
        }
    }),
    fx(&["date_extract"], (2, 2), Takes::One, &[STRING, DATE], Gives::Is(Long), |c, a| {
        let (ms, nano) = instant(&a[1], c.types[1]);
        with_zone(|z| time::field(text(&a[0]), ms, nano, z)).map(V::I).ok_or_else(|| {
            illegal(format!(
                "No enum constant java.time.temporal.ChronoField.{}",
                text(&a[0]).to_uppercase()
            ))
        })
    }),
    fx(&["date_format"], (1, 2), Takes::One, &[STRING, DATE], KEYWORD, |c, a| {
        let (format, at) = if a.len() == 2 { (Some(text(&a[0])), 1) } else { (None, 0) };
        Ok(V::S(date_format(format, &a[at], c.types[at])))
    }),
    fx(&["date_parse"], (1, 3), Takes::One, &[STRING, STRING], Gives::Is(Datetime), |c, a| {
        let (format, s) = if a.len() == 2 {
            (text(&a[0]), text(&a[1]))
        } else {
            ("strict_date_optional_time", text(&a[0]))
        };
        if let Ready::Zone(z) = &c.ready {
            let read = match a.len() {
                1 => time::millis(s, z),
                _ => crate::datemath::parse_date(s, format, z)
                    .ok_or_else(|| format!("failed to parse date field [{s}] with format [{format}]")),
            };
            return read.map(V::I).map_err(illegal);
        }
        if a.len() == 1 {
            return with_zone(|z| time::millis(s, z)).map(V::I).map_err(illegal);
        }
        crate::datemath::check_format(format).map_err(illegal)?;
        with_zone(|z| crate::datemath::parse_date(s, format, z)).map(V::I).ok_or_else(|| {
            illegal(format!("failed to parse date field [{s}] with format [{format}]"))
        })
    }),
    fx(&["date_diff"], (3, 3), Takes::One, &[STRING, DATE, DATE], Gives::Is(Integer), |c, a| {
        let part = time::part(text(&a[0])).map_err(illegal)?;
        let at = |i: usize| {
            let (ms, nano) = instant(&a[i], c.types[i]);
            i128::from(ms) * 1_000_000 + i128::from(nano)
        };
        with_zone(|z| time::difference(part, at(1), at(2), z)).map(V::I).map_err(invalid)
    }),
    fx(&["date_unit_count"], (3, 3), Takes::One, &[STRING, STRING, DATE], Gives::Is(Long), |c, a| {
        let part = |i: usize| {
            time::part(text(&a[i])).unwrap_or_else(|why| crate::memgov::raise(EsError::illegal(why)))
        };
        let ms = instant(&a[2], c.types[2]).0;
        with_zone(|z| time::fitting(part(0), part(1), ms, z)).map(V::I).map_err(invalid)
    }),
    fx(&["day_name"], (1, 1), Takes::One, &[DATE], KEYWORD, |c, a| {
        let day = with_zone(|z| time::day_and_month(instant(&a[0], c.types[0]).0, z)).0;
        keyword(crate::datefmt::DAYS[day])
    }),
    fx(&["month_name"], (1, 1), Takes::One, &[DATE], KEYWORD, |c, a| {
        let month = with_zone(|z| time::day_and_month(instant(&a[0], c.types[0]).0, z)).1;
        keyword(crate::datefmt::MONTHS[month])
    }),
    fx(&["to_range"], (2, 2), Takes::One, &[DAY, DAY], Gives::Is(DateRange), |_, a| {
        let (from, to) = (int(&a[0]), int(&a[1]));
        if from >= to {
            return Err(illegal(format!("'from' [{from}] must be less than 'to' [{to}]")));
        }
        Ok(V::R(from, to))
    }),
    fx(&["range_min"], (1, 1), Takes::One, &[RANGE], Gives::Is(Datetime), |_, a| Ok(V::I(ends(&a[0]).0))),
    fx(&["range_max"], (1, 1), Takes::One, &[RANGE], Gives::Is(Datetime), |_, a| Ok(V::I(ends(&a[0]).1))),
    fx(&["range_contains"], (2, 2), Takes::One, &[RANGE, RANGE_OR_DATE], Gives::Is(Boolean), |_, a| {
        Ok(V::B(range_within(&a[1], &a[0])))
    }),
    fx(&["range_within"], (2, 2), Takes::One, &[RANGE_OR_DATE, RANGE], Gives::Is(Boolean), |_, a| {
        Ok(V::B(range_within(&a[0], &a[1])))
    }),
    fx(&["range_intersects"], (2, 2), Takes::One, &[RANGE_OR_DATE, RANGE_OR_DATE], Gives::Is(Boolean), |_, a| {
        Ok(V::B(match (&a[0], &a[1]) {
            (V::R(f1, t1), V::R(f2, t2)) => f1 < t2 && f2 < t1,
            (V::I(x), V::I(y)) => x == y,
            (V::I(x), r) | (r, V::I(x)) => (ends(r).0..ends(r).1).contains(x),
            _ => false,
        }))
    }),
    // addresses
    fx(&["cidr_match"], (2, MORE), Takes::All, &[IP, STRING], Gives::Is(Boolean), cidr_match),
    fx(&["ip_prefix"], (3, 3), Takes::One, &[IP, INTEGER, INTEGER], Gives::Is(Ip), |_, a| {
        let (v4, v6) = (int(&a[1]), int(&a[2]));
        if !(0..=32).contains(&v4) {
            return Err(illegal(format!("Prefix length v4 must be in range [0, 32], found {v4}")));
        }
        if !(0..=128).contains(&v6) {
            return Err(illegal(format!("Prefix length v6 must be in range [0, 128], found {v6}")));
        }
        let mut addr = crate::ip::key_addr(text(&a[0])).unwrap_or_default();
        let bits = if crate::ip::v4_of(&addr).is_some() { 96 + v4 } else { v6 } as usize;
        for (i, b) in addr.iter_mut().enumerate() {
            let left = bits.saturating_sub(8 * i).min(8);
            *b &= (0xff00u16 >> left) as u8;
        }
        Ok(V::S(crate::ip::key(&addr)))
    }),
    fx(&["network_direction", "netdir"], (3, 3), Takes::All, &[IP, IP, STRING], KEYWORD, |c, a| {
        if a.iter().any(V::is_null) {
            return Ok(V::Null);
        }
        if matches!(a[0], V::M(_)) || matches!(a[1], V::M(_)) {
            return Err(many_values());
        }
        let own: Vec<_>;
        let nets = match &c.ready {
            Ready::Inside(nets) => nets,
            _ => {
                own = a[2].each().iter().map(|v| crate::ingest::internal(text(v))).collect();
                &own
            }
        };
        let inside = |v: &V| {
            crate::ingest::network_internal(nets, &crate::ip::key_text(text(v))).map_err(|e| illegal(e.reason))
        };
        keyword(match (inside(&a[0])?, inside(&a[1])?) {
            (true, true) => "internal",
            (true, false) => "outbound",
            (false, true) => "inbound",
            (false, false) => "external",
        })
    }),
    // conversions
    to(&["to_boolean", "to_bool"], &[p(&[Boolean, Integer, Long, Double, UnsignedLong, Keyword, Text], "boolean or numeric or string")], Boolean, |_, a| {
        Ok(match &a[0] {
            V::B(b) => V::B(*b),
            V::I(i) => V::B(*i != 0),
            V::U(u) => V::B(*u != 0),
            V::D(d) => V::B(*d != 0.0),
            V::S(s) => V::B(s.eq_ignore_ascii_case("true")),
            _ => V::Null,
        })
    }),
    fx(&["to_integer", "to_int"], (1, 2), Takes::Each, &[p(&[Boolean, Datetime, Integer, Long, Double, UnsignedLong, Keyword, Text], "boolean or counter_integer or datetime or numeric or string")], Gives::Is(Integer), |c, a| {
        in_base(c, a, "integer")
    }),
    fx(&["to_long"], (1, 2), Takes::Each, &[p(&[Boolean, DateNanos, Datetime, Geohash, Geohex, Geotile, Integer, Long, Double, UnsignedLong, Keyword, Text], "boolean or counter_integer or counter_long or date_nanos or datetime or geohash or geohex or geotile or numeric or string")], Gives::Is(Long), |c, a| {
        in_base(c, a, "long")
    }),
    to(&["to_unsigned_long", "to_ulong", "to_ul"], &[p(&[Boolean, Datetime, Integer, Long, Double, UnsignedLong, Keyword, Text], "boolean or datetime or numeric or string")], UnsignedLong, |_, a| {
        to_unsigned(&a[0])
    }),
    to(&["to_double", "to_dbl"], &[p(&[Boolean, Datetime, Integer, Long, Double, UnsignedLong, Keyword, Text], "boolean or counter_double or counter_integer or counter_long or datetime or numeric or string")], Double, |_, a| {
        Ok(match &a[0] {
            V::B(b) => V::D(f64::from(u8::from(*b))),
            V::S(s) => match java_f64(s).ok_or_else(|| not_a_number(s))? {
                d if d.is_nan() => return Err(invalid(format!("[{s}] cannot be parsed as a number (NaN)"))),
                d if d.is_infinite() => return Err(invalid(format!("Number [{s}] is too large"))),
                d => V::D(d),
            },
            v => v.f64().map_or(V::Null, V::D),
        })
    }),
    to(&["to_text"], &[STRING], Text, |_, a| Ok(a[0].clone())),
    to(&["to_datetime", "to_dt"], &[p(&[DateNanos, Datetime, Integer, Long, Double, UnsignedLong, Keyword, Text], "date_nanos or datetime or numeric or string")], Datetime, |c, a| match &a[0] {
        V::S(s) => with_zone(|z| time::millis(s, z)).map(V::I).map_err(illegal),
        V::I(ns) if c.types[0] == DateNanos => Ok(V::I(ns.div_euclid(1_000_000))),
        v => to_whole(v, "long"),
    }),
    to(&["to_date_nanos", "to_datenanos"], &[p(&[DateNanos, Datetime, Double, Long, Keyword, Text, UnsignedLong], "date_nanos or datetime or double or long or string or unsigned_long")], DateNanos, |c, a| {
        let ns = match &a[0] {
            V::S(s) => return with_zone(|z| time::nanos(s, z)).map(V::I).map_err(illegal),
            V::I(ms) if c.types[0] == Datetime => {
                return time::nanos_of_millis(*ms).map(V::I).map_err(illegal);
            }
            v => to_whole(v, "long")?,
        };
        if int(&ns) < 0 {
            return Err(illegal("Nanosecond dates before 1970-01-01T00:00:00.000Z are not supported."));
        }
        Ok(ns)
    }),
    to(&["to_date_range", "to_daterange"], &[p(&[DateRange, Keyword, Text], "date_range or string")], DateRange, |_, a| match &a[0] {
        V::S(s) => {
            let bad = || illegal(format!("expected date range in the form 'from..to', got [{s}]"));
            let (from, to) = s.split_once("..").ok_or_else(bad)?;
            let at = |s: &str| with_zone(|z| time::millis(s, z)).map_err(illegal);
            Ok(V::R(at(from)?, at(to)?))
        }
        v => Ok(v.clone()),
    }),
    fx(&["to_ip"], (1, 2), Takes::Each, &[p(&[Ip, Keyword, Text], "ip or string")], Gives::Is(Ip), |c, a| match &a[0] {
        V::S(s) if c.types[0] != Ip => to_ip(s, &c.ready),
        v => Ok(v.clone()),
    }),
    to(&["to_version", "to_ver"], &[p(&[Version, Keyword, Text], "string or version")], Version, |c, a| match &a[0] {
        V::S(s) if c.types[0] != Version => Ok(V::S(crate::version::key(s))),
        v => Ok(v.clone()),
    }),
    to(&["to_dateperiod"], &[p(&[DatePeriod, Keyword, Text], "date_period or string")], DatePeriod, |_, a| to_span(&a[0], DatePeriod)),
    to(&["to_timeduration"], &[p(&[TimeDuration, Keyword, Text], "time_duration or string")], TimeDuration, |_, a| to_span(&a[0], TimeDuration)),
    // lists of values
    list(&["mv_count"], &[ANY], Gives::Is(Integer), |_, a| Ok(if a[0].is_null() { V::Null } else { V::I(a[0].each().len() as i64) })),
    list(&["mv_first"], &[ANY], Gives::First, |_, a| Ok(a[0].each().first().cloned().unwrap_or(V::Null))),
    list(&["mv_last"], &[ANY], Gives::First, |_, a| Ok(a[0].each().last().cloned().unwrap_or(V::Null))),
    list(&["mv_max"], &[SORTED], Gives::First, |_, a| Ok(best(&a[0], std::cmp::Ordering::Greater))),
    list(&["mv_min"], &[SORTED], Gives::First, |_, a| Ok(best(&a[0], std::cmp::Ordering::Less))),
    list(&["mv_dedupe"], &[LISTED], Gives::First, |_, a| {
        let mut seen = std::collections::HashSet::new();
        Ok(V::many(a[0].each().iter().filter(|v| seen.insert(group_key(v))).cloned().collect()))
    }),
    list(&["mv_sum"], &[NUMERIC], Gives::First, |c, a| match a[0].each() {
        [] => Ok(V::Null),
        [one] => Ok(one.clone()),
        [V::D(_), ..] => Ok(V::D(compensated(a[0].each()))),
        [V::U(_), ..] => (a[0].each().iter())
            .try_fold(0u64, |s, v| s.checked_add(unsigned(v)))
            .map(V::U)
            .ok_or_else(|| arithmetic("unsigned_long overflow")),
        many => {
            let fits = |s: &i64| c.ty != Integer || i32::try_from(*s).is_ok();
            let sum = many.iter().try_fold(0i64, |s, v| s.checked_add(int(v)).filter(fits));
            sum.map(V::I)
                .ok_or_else(|| arithmetic(if c.ty == Integer { "integer overflow" } else { "long overflow" }))
        }
    }),
    list(&["mv_avg"], &[NUMERIC], Gives::Is(Double), |_, a| {
        Ok(match a[0].each() {
            [] => V::Null,
            [one] => V::D(num(one)),
            many => V::D(compensated(many) / many.len() as f64),
        })
    }),
    list(&["mv_median"], &[NUMERIC], Gives::First, |_, a| Ok(median(a[0].each()))),
    list(&["mv_median_absolute_deviation"], &[NUMERIC], Gives::First, mv_mad),
    fx(&["mv_percentile"], (2, 2), Takes::All, &[NUMERIC_TEXT, NUMERIC_TEXT], Gives::First, mv_percentile),
    fx(&["mv_concat"], (2, 2), Takes::All, &[STRING, STRING], KEYWORD, |_, a| {
        let by = match &a[1] {
            V::S(by) if !a[0].is_null() => by,
            _ => return Ok(V::Null),
        };
        let all: Vec<&str> = a[0].each().iter().map(text).collect();
        crate::memgov::made(all.iter().map(|s| s.len() + by.len()).sum(), "esql");
        Ok(V::S(all.join(by)))
    }),
    fx(&["mv_append"], (2, 2), Takes::All, &[LISTED, LISTED], Gives::Like, |_, a| {
        if a[0].is_null() || a[1].is_null() {
            return Ok(V::Null);
        }
        Ok(V::many(a[0].each().iter().chain(a[1].each()).cloned().collect()))
    }),
    fx(&["mv_union"], (2, 2), Takes::All, &[LISTED, LISTED], Gives::Like, |_, a| {
        let mut seen = std::collections::HashSet::new();
        let both = a[0].each().iter().chain(a[1].each());
        Ok(V::many(both.filter(|v| seen.insert(group_key(v))).cloned().collect()))
    }),
    fx(&["mv_intersection"], (2, 2), Takes::All, &[LISTED, LISTED], Gives::Like, |_, a| {
        let other = keys_of(&a[1]);
        let mut seen = std::collections::HashSet::new();
        let kept = a[0].each().iter().filter(|v| {
            let k = group_key(v);
            other.contains(&k) && seen.insert(k)
        });
        Ok(V::many(kept.cloned().collect()))
    }),
    fx(&["mv_difference"], (2, 2), Takes::All, &[LISTED, LISTED], Gives::Like, |_, a| {
        let other = keys_of(&a[1]);
        let kept = a[0].each().iter().filter(|v| !other.contains(&group_key(v)));
        Ok(V::many(kept.cloned().collect()))
    }),
    fx(&["mv_contains"], (2, 2), Takes::All, &[LISTED, LISTED], Gives::Is(Boolean), |_, a| {
        let all = keys_of(&a[0]);
        Ok(V::B(a[1].each().iter().all(|v| all.contains(&group_key(v)))))
    }),
    fx(&["mv_intersects"], (2, 2), Takes::All, &[LISTED, LISTED], Gives::Is(Boolean), |_, a| {
        let all = keys_of(&a[0]);
        Ok(V::B(a[1].each().iter().any(|v| all.contains(&group_key(v)))))
    }),
    fx(&["mv_pseries_weighted_sum"], (2, 2), Takes::All, &[p(&[Double], "double"), constant(p(&[Double], "double"))], Gives::Is(Double), |_, a| {
        if a[0].is_null() || a[1].is_null() {
            return Ok(V::Null);
        }
        let by = num(&a[1]);
        let mut s = (0.0, 0.0);
        for (i, v) in a[0].each().iter().enumerate() {
            kahan(&mut s, num(v) / java_pow((i + 1) as f64, by));
            if !s.0.is_finite() {
                return Err(arithmetic("double overflow"));
            }
        }
        Ok(V::D(s.0))
    }),
    fx(&["mv_slice"], (2, 3), Takes::All, &[LISTED, INTEGER, INTEGER], Gives::First, |_, a| {
        if a.iter().any(V::is_null) {
            return Ok(V::Null);
        }
        if a[1..].iter().any(|v| matches!(v, V::M(_))) {
            return Err(many_values());
        }
        let (from, to) = (int(&a[1]), a.get(2).map_or(int(&a[1]), int));
        if from > to {
            return Err(invalid("Start offset is greater than end offset"));
        }
        if from < 0 && to >= 0 {
            return Err(invalid("Start and end offset have different signs"));
        }
        let all = a[0].each();
        let n = all.len() as i64;
        let place = |i: i64| if i < 0 { i + n } else { i };
        let (from, to) = (place(from).max(0), place(to).min(n - 1));
        if from >= n || to < 0 {
            return Ok(V::Null);
        }
        Ok(V::many(all[from as usize..=to as usize].to_vec()))
    }),
    fx(&["mv_sort"], (1, 2), Takes::All, &[SORTED, STRING], Gives::First, |_, a| {
        if a.get(1).is_some_and(V::is_null) {
            return Ok(V::Null);
        }
        let mut all = a[0].each().to_vec();
        all.sort_by(cmp_v);
        if a.get(1).is_some_and(|o| text(o).eq_ignore_ascii_case("desc")) {
            all.reverse();
        }
        Ok(V::many(all))
    }),
    fx(&["mv_zip"], (2, 3), Takes::All, &[STRING, STRING, STRING], KEYWORD, |_, a| {
        let by = match a.get(2) {
            None => ",",
            Some(V::S(by)) => by,
            Some(_) => return Ok(V::Null),
        };
        let (l, r) = (a[0].each(), a[1].each());
        let one = |i: usize| match (l.get(i), r.get(i)) {
            (Some(x), Some(y)) => {
                crate::memgov::made(text(x).len() + by.len() + text(y).len(), "esql");
                V::S([text(x), by, text(y)].concat())
            }
            (x, y) => x.or(y).cloned().unwrap_or(V::Null),
        };
        Ok(V::many((0..l.len().max(r.len())).map(one).collect()))
    }),
    // conditions
    fx(&["greatest"], (1, MORE), Takes::All, &[], Gives::Like, |_, a| Ok(extreme(a, std::cmp::Ordering::Greater))),
    fx(&["least"], (1, MORE), Takes::All, &[], Gives::Like, |_, a| Ok(extreme(a, std::cmp::Ordering::Less))),
    fx(&["clamp_min"], (2, 2), Takes::One, &[], Gives::Like, |_, a| Ok(extreme(a, std::cmp::Ordering::Greater))),
    fx(&["clamp_max"], (2, 2), Takes::One, &[], Gives::Like, |_, a| Ok(extreme(a, std::cmp::Ordering::Less))),
    fx(&["clamp"], (3, 3), Takes::One, &[], Gives::Like, |_, a| {
        let low = extreme(&a[..2], std::cmp::Ordering::Greater);
        Ok(extreme(&[low, a[2].clone()], std::cmp::Ordering::Less))
    }),
    fx(&["round_to"], (2, MORE), Takes::One, &[], Gives::Like, |c, a| {
        let Ready::Points(points) = &c.ready else { return Ok(V::Null) };
        // (the greatest point that is not above the value, or the first)
        let n = points.partition_point(|p| cmp_v(p, &a[0]) != std::cmp::Ordering::Greater);
        Ok(points[n.saturating_sub(1)].clone())
    }),
];

/// The most bytes of a text a function makes.
const MOST_BYTES: usize = 1 << 20;

fn find(name: &str) -> Option<&'static Fx> {
    static BY_NAME: rdb_common::sync::OnceLock<HashMap<&'static str, &'static Fx>> = rdb_common::sync::OnceLock::new();
    BY_NAME
        .get_or_init(|| {
            FUNCTIONS
                .iter()
                .flat_map(|f| f.names.iter().map(move |n| (*n, f)))
                .collect()
        })
        .get(name)
        .copied()
}

// ---------------------------------------------------------------- what a call takes and gives

/// An argument of a call: compiled, its type and where it stands.
pub(super) type Arg<'n> = (E, Ty, &'n Node);

pub(super) const ORDINALS: [&str; 5] = ["first ", "second ", "third ", "fourth ", "fifth "];

pub(super) fn ordinal(i: usize) -> &'static str {
    ORDINALS.get(i).copied().unwrap_or("")
}

/// The type a constant text becomes for an argument that takes none.
fn cast_for(types: u32) -> Option<Ty> {
    const FIRST: [Ty; 11] = [
        Datetime,
        DatePeriod,
        TimeDuration,
        Double,
        Long,
        Integer,
        Ip,
        Version,
        GeoPoint,
        GeoShape,
        Boolean,
    ];
    if types & set(&[Keyword, Text]) != 0 {
        return None;
    }
    FIRST.into_iter().find(|t| types & set(&[*t]) != 0)
}

impl Ctx<'_> {
    /// A call of one of the functions here.
    pub(super) fn function(&self, n: &Node, name: &str, mut args: Vec<Arg>) -> EsResult<(E, Ty)> {
        if name == "case" || name == "coalesce" {
            return self.choice(n, name, args);
        }
        let Some(f) = find(name) else {
            return Err(function_error(self.src, n.at, name));
        };
        // (what Elasticsearch says of three functions is not how many arguments they need)
        let said = match f.names[0] {
            "contains" | "repeat" => (1, 2),
            "ip_prefix" => (2, 3),
            _ => f.arity,
        };
        self.arity(n, f.names[0], args.len(), said)?;
        if args.len() < f.arity.0 {
            return Err(parsing(
                self.src,
                n.at,
                format!("error building [{}]: Null children are not allowed", f.names[0]),
            ));
        }
        match f.names[0] {
            "bucket" => return self.bucket(n, f, args),
            "greatest" | "least" => return self.alike(n, f, args),
            "clamp" | "clamp_min" | "clamp_max" => return self.clamp(n, f, args),
            "round_to" => return self.round_to(n, f, args),
            "date_format" if args.len() == 1 => {
                let (_, t, a) = &args[0];
                if t.string() {
                    return Err(self.type_err(n, "first ", a, *t, DATE.text));
                }
                self.takes(n, &mut args, &[DATE], ordinal)?;
                return Ok((self.made(f, n, &args, Keyword, Ready::Nothing), Keyword));
            }
            _ => {}
        }
        let mut ready = Ready::Nothing;
        if f.names[0] == "to_ip" && args.len() == 2 {
            let (_, t, a) = &args[0];
            if !(t.string() || matches!(t, Ip | Ty::Null)) {
                return Err(self.type_err(n, "", a, *t, "ip or string"));
            }
            let (_, t, o) = &args[1];
            let Ast::Options(all) = &o.ast else {
                return Err(match t {
                    Ty::Null => self.err(
                        n,
                        format!("second argument of [{}] cannot be null, received [null]", self.text(n)),
                    ),
                    _ => self.err(
                        n,
                        format!(
                            "second argument of [{}] must be a map expression, received [{}]",
                            self.text(n),
                            self.text(o)
                        ),
                    ),
                });
            };
            let options = self.options(n, all, &["leading_zeros"])?;
            if let Some((_, v)) = options.first() {
                let shown = match v {
                    V::S(s) => s.clone(),
                    V::I(i) => i.to_string(),
                    V::D(d) => jd(*d),
                    V::B(b) => b.to_string(),
                    _ => "null".into(),
                };
                if !matches!(v, V::S(_)) || !["reject", "octal", "decimal"].contains(&shown.as_str()) {
                    return Err(self.err(n, format!("Illegal leading_zeros [{shown}]")));
                }
            }
            ready = Ready::Options(options);
            args.truncate(1);
        }
        if f.names[0] == "date_parse" {
            // (options stand last, whether there is a format or not)
            if let Some((_, _, o)) = args.last().filter(|a| matches!(a.2.ast, Ast::Options(_))) {
                if let Ast::Options(all) = &o.ast {
                    ready = self.parse_options(n, all)?;
                }
                args.pop();
            } else if args.len() == 3 {
                return Err(self.err(
                    n,
                    format!(
                        "third argument of [{}] must be a map expression, received [{}]",
                        self.text(n),
                        self.text(args[2].2)
                    ),
                ));
            }
        }
        let based = matches!(f.names[0], "to_integer" | "to_long") && args.len() == 2;
        let one = f.arity == (1, 1) && !matches!(f.names[0], "day_name" | "month_name") || f.names[0] == "concat";
        let which: fn(usize) -> &'static str = match f.names[0] {
            "to_ip" => |_| "",
            "to_integer" | "to_long" if !based => |_| "",
            _ if one => |_| "",
            _ => ordinal,
        };
        let alike = matches!(
            f.names[0],
            "mv_append" | "mv_union" | "mv_intersection" | "mv_difference" | "mv_contains" | "mv_intersects"
        );
        match args.first().map(|a| a.1) {
            // (the second is measured by the first)
            Some(t) if alike && t != Ty::Null => {
                self.takes(n, &mut args[..1], f.params, which)?;
                self.same_type(n, &args)?;
            }
            _ if based => {
                self.cast_text(&mut args[1], Long)?;
                self.takes(
                    n,
                    &mut args,
                    &[STRING, p(&[Integer, Long, UnsignedLong], "integer")],
                    which,
                )?;
            }
            _ => self.takes(n, &mut args, f.params, which)?,
        }
        let first = args.first().map_or(Ty::Null, |a| a.1);
        // (a number that is whole already is not looked at, however many there are)
        let whole = matches!(first, Integer | Long | UnsignedLong | Ty::Null);
        if args.len() == 1
            && (whole && matches!(f.names[0], "ceil" | "floor" | "round")
                || f.names[0] == "abs" && first == UnsignedLong)
        {
            return Ok((args.swap_remove(0).0, first));
        }
        let none = |a: &Arg| matches!(a.0, E::Lit(V::Null));
        if f.names[0] == "mv_sort" && none(&args[0])
            || f.names[0] == "mv_pseries_weighted_sum" && args.iter().any(none)
            || f.names[0] == "to_range" && args.iter().all(none)
        {
            return Ok((
                E::Lit(V::Null),
                if f.names[0] == "mv_sort" {
                    first.keyword()
                } else {
                    Ty::Null
                },
            ));
        }
        if let ("mv_sort", Some((e, _, a))) = (f.names[0], args.get(1)) {
            if !matches!(e, E::Lit(_)) {
                return Err(self.not_constant_there(n, "second ", a));
            }
        }
        // (Elasticsearch does not look into a column that is compared with itself, though it may have no value)
        if let ("mv_intersects", [(E::Col(a), t, _), (E::Col(b), ..)]) = (f.names[0], &args[..]) {
            if a == b && *t != Ty::Null {
                return Ok((E::Lit(V::B(true)), Boolean));
            }
        }
        let ty = match (f.names[0], f.gives) {
            ("date_trunc", _) if args[1].1 == DateNanos => DateNanos,
            (_, Gives::Is(t)) => t,
            (_, Gives::First) => first.keyword(),
            (_, Gives::Like) => self.same_type(n, &args)?,
        };
        let literal = |i: usize| match args.get(i) {
            Some((E::Lit(v), _, _)) => Some(v),
            _ => None,
        };
        let bad = |why: String| EsError::new(400, "invalid_argument_exception", why);
        // (without a value there is nothing to check)
        match f.names[0] {
            _ if args.iter().any(none) => {}
            "date_trunc" => {
                if let Some(v) = literal(0).filter(|v| !v.is_null()) {
                    ready = Ready::Unit(time::Unit::of(v).map_err(|why| {
                        EsError::illegal(format!(
                            "Function [{}] has invalid interval [{}]. {why}",
                            self.text(n),
                            self.text(args[0].2)
                        ))
                    })?);
                }
            }
            "replace" => {
                if let Some(V::S(s)) = literal(1) {
                    ready = Ready::Regex(java_regex(s)?, s.clone());
                }
            }
            "json_extract" => {
                if let Some(V::S(s)) = literal(1) {
                    if let Ok(path) = json_path(s) {
                        ready = Ready::Path(path);
                    }
                }
            }
            "field_extract" => {
                if let Some(V::S(s)) = literal(1) {
                    subfield(s).map_err(|why| self.err(n, why.to_string()))?;
                }
            }
            "date_extract" => {
                if let Some(V::S(s)) = literal(0).filter(|_| !time::is_field(literal_text(literal(0)))) {
                    return Err(bad(format!("invalid date field for [{}]: {s}", self.text(n))));
                }
            }
            "date_diff" => {
                if let Some(V::S(s)) = literal(0) {
                    time::part(s).map_err(|why| bad(format!("invalid unit format for [{}]: {why}", self.text(n))))?;
                }
            }
            "hash" => {
                if let Some(V::S(s)) = literal(0) {
                    if hash(s, "").is_err() {
                        return Err(bad(format!(
                            "invalid algorithm for [{}]: {s} MessageDigest not available",
                            self.text(n)
                        )));
                    }
                }
            }
            "split" => {
                if let Some(V::S(s)) = literal(1).filter(|v| matches!(v, V::S(s) if s.len() != 1)) {
                    let _ = s;
                    return Err(bad("delimiter must be single byte for now".into()));
                }
            }
            "date_format" | "date_parse" => {
                if let Some(V::S(s)) = literal(0).filter(|_| args.len() == 2) {
                    crate::datemath::check_format(s).map_err(EsError::illegal)?;
                }
            }
            "mv_sort" => {
                if let Some(V::S(s)) = literal(1) {
                    if !s.eq_ignore_ascii_case("asc") && !s.eq_ignore_ascii_case("desc") {
                        return Err(self.err(
                            args[1].2,
                            format!(
                                "Invalid order value in [{}], expected one of [ASC, DESC] but got [{s}]",
                                self.text(n)
                            ),
                        ));
                    }
                }
            }
            "mv_slice" => {
                if let (Some(V::I(from)), Some(V::I(to))) = (literal(1), literal(2)) {
                    if from > to {
                        return Err(bad("Start offset is greater than end offset".into()));
                    }
                    if *from < 0 && *to >= 0 {
                        return Err(bad("Start and end offset have different signs".into()));
                    }
                }
            }
            "cidr_match" => {
                let mut all = Vec::new();
                for (e, _, _) in &args[1..] {
                    if let E::Lit(V::S(s)) = e {
                        all.push(network(s).map_err(|t| EsError::illegal(t.1))?);
                    }
                }
                if all.len() == args.len() - 1 {
                    ready = Ready::Networks(all);
                }
            }
            "network_direction" => {
                if let Some(v) = literal(2) {
                    ready = Ready::Inside(v.each().iter().map(|v| crate::ingest::internal(text(v))).collect());
                }
            }
            _ => {}
        }
        Ok((self.made(f, n, &args, ty, ready), ty))
    }

    /// `CIDR_MATCH` of an address with all of these networks and addresses, told of as `at`.
    pub(super) fn in_networks(&self, at: &Node, ip: E, all: Vec<String>) -> E {
        let arg = |e: E, t: Ty| (e, t, at);
        let args: Vec<Arg> = std::iter::once(arg(ip, Ip))
            .chain(all.into_iter().map(|s| arg(E::Lit(V::S(s)), Keyword)))
            .collect();
        match find("cidr_match") {
            Some(f) => {
                let all = args[1..].iter().map(|a| match &a.0 {
                    E::Lit(V::S(s)) => network(s).ok(),
                    _ => None,
                });
                let ready = all.collect::<Option<_>>().map_or(Ready::Nothing, Ready::Networks);
                self.made(f, at, &args, Boolean, ready)
            }
            None => E::Lit(V::Null),
        }
    }

    fn made(&self, f: &'static Fx, n: &Node, args: &[Arg], ty: Ty, ready: Ready) -> E {
        let call = Call {
            f,
            types: args.iter().map(|a| a.1).collect(),
            ty,
            at: Src::of(n),
            ready,
        };
        E::Call(Arc::new(call), args.iter().map(|a| a.0.clone()).collect())
    }

    /// The options of a function as constants, by the names it has.
    pub(super) fn options(&self, n: &Node, all: &[(String, Node)], names: &[&str]) -> EsResult<Vec<(String, V)>> {
        let mut out = Vec::new();
        for (name, v) in all {
            if !names.contains(&name.as_str()) {
                return Err(self.err(
                    n,
                    format!(
                        "Invalid option [{name}] in [{}], expected one of [{}]",
                        self.text(n),
                        names.join(", ")
                    ),
                ));
            }
            let v = match &v.ast {
                Ast::Val(v, _) => v.clone(),
                Ast::Str(s) => V::S(s.clone()),
                _ => {
                    return Err(self.err(
                        n,
                        format!("Invalid option [{name}] in [{}], expected a constant", self.text(n)),
                    ))
                }
            };
            out.push((name.clone(), v));
        }
        Ok(out)
    }

    /// Reads constant texts as what the arguments take, and refuses what they do not. The last of `params` holds for
    /// all arguments after it too.
    fn takes(&self, n: &Node, args: &mut [Arg], params: &[P], which: fn(usize) -> &'static str) -> EsResult<()> {
        let of = |i: usize| params.get(i).or(params.last());
        for (i, a) in args.iter_mut().enumerate() {
            if let Some(to) = of(i).and_then(|p| cast_for(p.types)) {
                self.cast_text(a, to)?;
            }
        }
        for (i, (_, t, a)) in args.iter().enumerate() {
            let Some(p) = of(i) else { continue };
            if *t != Ty::Null && p.types & set(&[*t]) == 0 {
                return Err(self.type_err(n, which(i), a, *t, p.text));
            }
        }
        for (i, (_, _, a)) in args.iter().enumerate() {
            if of(i).is_some_and(|p| p.constant) && !written_constant(a) {
                return Err(self.not_constant(n, which(i), a));
            }
        }
        Ok(())
    }

    /// [`Self::not_constant`] told of where the argument stands: Elasticsearch finds it out after it has replaced columns
    /// that are constants.
    fn not_constant_there(&self, n: &Node, which: &str, arg: &Node) -> EsError {
        verification(
            self.src,
            arg.at,
            format!(
                "{which}argument of [{}] must be a constant, received [{}]",
                self.text(n),
                self.text(arg)
            ),
        )
    }

    fn parse_options(&self, n: &Node, all: &[(String, Node)]) -> EsResult<Ready> {
        let mut ready = Ready::Nothing;
        for (name, v) in self.options(n, all, &["time_zone", "locale"])? {
            let v = text(&v);
            if name == "time_zone" {
                let zone =
                    crate::tz::Zone::parse(v).ok_or_else(|| EsError::illegal(format!("unsupported timezone [{v}]")))?;
                ready = Ready::Zone(zone);
            } else if !matches!(
                v.to_ascii_lowercase().replace('_', "-").as_str(),
                "en" | "en-us" | "en-gb" | "root" | ""
            ) {
                return Err(unsupported(format!("locale [{v}] is not supported by this server")));
            }
        }
        Ok(ready)
    }

    pub(super) fn not_constant(&self, n: &Node, which: &str, arg: &Node) -> EsError {
        self.err(
            n,
            format!(
                "{which}argument of [{}] must be a constant, received [{}]",
                self.text(n),
                self.text(arg)
            ),
        )
    }

    /// The type of arguments that must be of one type: that of the first that has one.
    fn same_type(&self, n: &Node, args: &[Arg]) -> EsResult<Ty> {
        let ty = args
            .iter()
            .map(|a| a.1)
            .find(|t| *t != Ty::Null)
            .unwrap_or(Ty::Null)
            .keyword();
        for (i, (_, t, a)) in args.iter().enumerate() {
            if *t != Ty::Null && t.keyword() != ty {
                return Err(self.type_err(n, ordinal(i), a, *t, ty.name()));
            }
        }
        Ok(ty)
    }

    /// Numbers of several types as those of the first one, where each of them is one of its type too.
    fn as_first_number(&self, args: &mut [Arg]) {
        let number = |t: Ty| matches!(t, Integer | Long | Double | UnsignedLong);
        let Some(to) = args.iter().map(|a| a.1).find(|t| number(*t)) else {
            return;
        };
        let fits = |t: Ty| match (t, to) {
            (a, b) if a == b => true,
            (Integer | Long | UnsignedLong, Double) | (Integer, Long) | (Integer | Long, UnsignedLong) => true,
            _ => false,
        };
        if !args.iter().all(|a| !number(a.1) || fits(a.1)) {
            return;
        }
        for a in args.iter_mut().filter(|a| number(a.1) && a.1 != to) {
            a.0 = self.widened(&a.0, a.1, to, a.2);
            a.1 = to;
        }
    }

    /// A number as one of a wider type.
    fn widened(&self, e: &E, from: Ty, to: Ty, n: &Node) -> E {
        let name = match to {
            Double => "to_double",
            UnsignedLong => "to_unsigned_long",
            _ => return e.clone(),
        };
        match find(name) {
            Some(f) if from != to => self.fold(self.made(f, n, &[(e.clone(), from, n)], to, Ready::Nothing)),
            _ => e.clone(),
        }
    }

    fn choice(&self, n: &Node, name: &str, mut args: Vec<Arg>) -> EsResult<(E, Ty)> {
        let case = name == "case";
        self.arity(n, name, args.len(), (if case { 2 } else { 1 }, MORE))?;
        self.as_first_number(&mut args);
        let mut ty = Ty::Null;
        let last = args.len() - 1;
        for i in (0..last).step_by(2).filter(|_| case) {
            self.cast_text(&mut args[i], Boolean)?;
        }
        for (i, (_, t, a)) in args.iter().enumerate() {
            if case && i % 2 == 0 && i < last {
                if !matches!(t, Boolean | Ty::Null) {
                    return Err(self.type_err(n, ordinal(i), a, *t, "boolean"));
                }
                continue;
            }
            if ty == Ty::Null {
                ty = t.keyword();
            } else if *t != Ty::Null && t.keyword() != ty {
                return Err(self.type_err(n, ordinal(i), a, *t, ty.name()));
            }
        }
        let at = Src::of(n);
        // (what a condition is found not to be true for is said of the condition)
        let e = args.into_iter().map(|a| a.0).collect();
        Ok((if case { E::Case(e, at) } else { E::Coalesce(e) }, ty))
    }

    fn alike(&self, n: &Node, f: &'static Fx, mut args: Vec<Arg>) -> EsResult<(E, Ty)> {
        self.as_first_number(&mut args);
        let ty = self.same_type(n, &args)?;
        if ty != Ty::Null && !ORDERED.contains(&ty) || ty == UnsignedLong {
            let name = if f.names[0] == "greatest" { "Greatest" } else { "Least" };
            return Err(self.err(n, format!("Cannot use [{}] with function [{name}]", ty.name())));
        }
        Ok((self.made(f, n, &args, ty, Ready::Nothing), ty))
    }

    fn clamp(&self, n: &Node, f: &'static Fx, mut args: Vec<Arg>) -> EsResult<(E, Ty)> {
        let first = args[0].1;
        if first == Ty::Null {
            return Err(self.err(n, "'field' must not be null in clamp()"));
        }
        if !ORDERED.contains(&first) {
            return Err(self.type_err(n, "first ", args[0].2, first, first.name()));
        }
        let number = |t: Ty| matches!(t, Integer | Long | Double | UnsignedLong);
        let mut ty = first.keyword();
        for (i, (_, t, a)) in args.iter().enumerate().skip(1) {
            if *t == Ty::Null || t.keyword() == ty {
                continue;
            }
            if !(number(*t) && number(ty)) {
                return Err(self.type_err(n, ordinal(i), a, *t, ty.name()));
            }
            ty = wider(ty, *t);
        }
        for a in args.iter_mut().filter(|a| number(a.1) && number(ty)) {
            a.0 = self.widened(&a.0, a.1, ty, a.2);
            a.1 = ty;
        }
        Ok((self.made(f, n, &args, ty, Ready::Nothing), ty))
    }

    fn round_to(&self, n: &Node, f: &'static Fx, mut args: Vec<Arg>) -> EsResult<(E, Ty)> {
        for a in &mut args {
            self.cast_text(a, Datetime)?;
        }
        for (_, _, a) in &args[1..] {
            if !written_constant(a) {
                return Err(self.not_constant(n, "second ", a));
            }
        }
        if args.iter().all(|a| a.1 == Ty::Null) {
            return Err(self.err(n, "all arguments must be numeric, date, or data_nanos"));
        }
        let mut ty = Ty::Null;
        for (_, t, _) in &args {
            ty = match (ty, *t) {
                (a, Ty::Null) => a,
                (Ty::Null, b @ (Integer | Long | Double | Datetime | DateNanos)) => b,
                (a, b) if a == b => a,
                (a, b) if a.numeric() && b.numeric() => wider(a, b),
                (Datetime | DateNanos, Datetime | DateNanos) => DateNanos,
                _ => return Err(self.err(n, "all arguments must be numeric, date, or data_nanos")),
            };
        }
        let mut points = Vec::new();
        for (e, t, a) in &args[1..] {
            let E::Lit(v) = e else {
                return Err(self.not_constant(n, "second ", a));
            };
            match v {
                V::I(ms) if ty == DateNanos && *t == Datetime => {
                    points.push(V::I(time::nanos_of(*ms).map_err(EsError::illegal)?))
                }
                V::Null => return Ok((E::Lit(V::Null), ty)),
                v => match self.widened(&E::Lit(v.clone()), *t, ty, a) {
                    E::Lit(v) => points.push(v),
                    _ => return Err(self.not_constant(n, "second ", a)),
                },
            }
        }
        points.sort_by(cmp_v);
        let (e, t, a) = args.swap_remove(0);
        if t == Ty::Null || points.is_empty() {
            return Ok((E::Lit(V::Null), ty));
        }
        let e = match (t, ty) {
            (Datetime, DateNanos) => self.made(find("to_date_nanos").unwrap_or(f), a, &[(e, t, a)], ty, Ready::Nothing),
            _ => self.widened(&e, t, ty, a),
        };
        Ok((self.made(f, n, &[(e, ty, a)], ty, Ready::Points(points)), ty))
    }

    fn bucket(&self, n: &Node, f: &'static Fx, mut args: Vec<Arg>) -> EsResult<(E, Ty)> {
        // (a text is a date as the first argument, and one of the last two may stay a text)
        self.cast_text(&mut args[0], Datetime)?;
        let of_time = matches!(&n.ast, Ast::Call(name, _) if name.eq_ignore_ascii_case("tbucket"));
        if args[0].1.instant() {
            self.cast_text(&mut args[1], DatePeriod)?;
        }
        if of_time {
            self.time_bucket(n, &args)?;
        }
        let (field, by) = (args[0].1, args[1].1);
        if field == Ty::Null || by == Ty::Null {
            let numeric = matches!(field, Integer | Long | Double | UnsignedLong);
            return Ok((E::Lit(V::Null), if numeric { Double } else { field }));
        }
        let count = |wanted: usize| -> EsResult<()> {
            if args.len() == wanted {
                return Ok(());
            }
            Err(self.err(
                n,
                format!(
                    "function expects exactly {} arguments when the first one is of type [{}] and the second of type [{}]",
                    if wanted == 2 { "two" } else { "four" },
                    field.name().to_uppercase(),
                    by.name().to_uppercase()
                ),
            ))
        };
        let whole = matches!(by, Integer | Long | UnsignedLong);
        let numeric = |t: Ty| matches!(t, Integer | Long | Double | UnsignedLong);
        let kinds = if field.instant() {
            if !whole && !by.span() {
                return Err(self.type_err(n, "second ", args[1].2, by, "integral, date_period or time_duration"));
            }
            if whole || args.len() > 2 {
                count(4)?;
                for (i, (_, t, a)) in args.iter().enumerate().skip(2) {
                    if !(t.instant() || t.string() || *t == Ty::Null) {
                        return Err(self.type_err(n, ordinal(i), a, *t, "datetime, date_nanos or string"));
                    }
                }
            } else {
                count(2)?;
            }
            field
        } else if numeric(field) {
            if !numeric(by) {
                return Err(self.type_err(n, "second ", args[1].2, by, "numeric"));
            }
            if by == Double {
                count(2)?;
            } else if args.len() != 2 {
                count(4)?;
                for (i, (_, t, a)) in args.iter().enumerate().skip(2) {
                    if !numeric(*t) && *t != Ty::Null {
                        return Err(self.type_err(n, ordinal(i), a, *t, "numeric"));
                    }
                }
            }
            Double
        } else {
            return Err(self.type_err(n, "first ", args[0].2, field, "datetime or numeric"));
        };
        let mut fixed = Vec::new();
        for (i, (e, t, a)) in args.iter().enumerate().skip(1) {
            match e {
                E::Lit(v) => fixed.push((v.clone(), *t, a)),
                _ => return Err(self.not_constant_there(n, ordinal(i), a)),
            }
        }
        if fixed.iter().any(|v| v.0.is_null()) {
            return Ok((E::Lit(V::Null), kinds));
        }
        if kinds.instant() {
            let unit = if whole {
                let at = |i: usize| -> EsResult<i64> {
                    let (v, t, _) = &fixed[i];
                    match v {
                        V::S(s) => with_zone(|z| time::millis(s, z)).map_err(EsError::illegal),
                        v if *t == DateNanos => Ok(int(v).div_euclid(1_000_000)),
                        v => Ok(int(v)),
                    }
                };
                let (from, to) = (at(1)?, at(2)?);
                with_zone(|z| time::Unit::pick(int(&fixed[0].0), from, to, z))
            } else {
                time::Unit::of(&fixed[0].0).map_err(EsError::illegal)?
            };
            return Ok((self.made(f, n, &args[..1], kinds, Ready::Unit(unit)), kinds));
        }
        let by = if fixed.len() == 3 {
            let (from, to) = (num(&fixed[1].0), num(&fixed[2].0));
            let precise = (to - from) / num(&fixed[0].0).trunc();
            let ten = java_pow(10.0, libm::log10(precise).ceil());
            if precise < ten / 2.0 {
                ten / 2.0
            } else {
                ten
            }
        } else {
            num(&fixed[0].0)
        };
        let width = (E::Lit(V::D(by)), Double, args[1].2);
        let field = args.swap_remove(0);
        Ok((self.made(f, n, &[field, width], Double, Ready::Nothing), Double))
    }

    /// What `TBUCKET` takes: the first of `args` is the time of the rows.
    fn time_bucket(&self, n: &Node, args: &[Arg]) -> EsResult<()> {
        let (_, by, a) = &args[1];
        let whole = matches!(by, Integer | Long | UnsignedLong);
        if !(whole || by.span() || *by == Ty::Null) {
            return Err(self.type_err(n, "", a, *by, "integer, date_period or time_duration"));
        }
        for (i, (_, t, a)) in args.iter().enumerate().skip(2) {
            if !(t.instant() || t.string() || *t == Ty::Null) {
                return Err(self.type_err(n, ordinal(i - 1), a, *t, "datetime, date_nanos or string"));
            }
        }
        let shown = self.text(n);
        Err(self.err(
            n,
            match args.len() {
                _ if by.span() && args.len() > 2 => {
                    format!("[from] and [to] in [{shown}] cannot be used with a duration or period bucket size")
                }
                3 => format!("[from] and [to] in [{shown}] must both be provided or both omitted"),
                2 if whole => format!(
                    "numeric bucket count in [{shown}] requires [from] and [to] parameters or a `@timestamp` range in the query filter"
                ),
                _ => return Ok(()),
            },
        ))
    }

    /// The width of the buckets a call of `BUCKET` makes, as the metadata of its column tells it.
    pub(super) fn width_of(e: &E) -> Option<J> {
        let E::Call(c, a) = e else { return None };
        if c.f.names[0] != "bucket" {
            return None;
        }
        Some(match (&c.ready, a.get(1)) {
            (Ready::Unit(u), _) => {
                let (n, unit) = u.named();
                json!({"interval": n, "unit": unit})
            }
            (_, Some(E::Lit(V::D(by)))) => json!({"interval": by}),
            _ => return None,
        })
    }
}

/// Whether an argument is a constant as it is written: it names no column.
pub(super) fn written_constant(n: &Node) -> bool {
    match &n.ast {
        Ast::Col(_) | Ast::Star => false,
        Ast::Val(..) | Ast::Str(_) | Ast::Options(_) => true,
        Ast::Call(_, a) => a.iter().all(written_constant),
        Ast::Bin(_, a, b) => written_constant(a) && written_constant(b),
        Ast::Not(a) | Ast::Neg(a) | Ast::IsNull(a, _) | Ast::Cast(a, _) | Ast::Like(a, ..) => written_constant(a),
        Ast::In(a, all) => written_constant(a) && all.iter().all(written_constant),
    }
}

fn literal_text(v: Option<&V>) -> &str {
    v.map_or("", text)
}

/// The wider one of two types of numbers.
pub(super) fn wider(a: Ty, b: Ty) -> Ty {
    [Double, UnsignedLong, Long]
        .into_iter()
        .find(|t| a == *t || b == *t)
        .unwrap_or(Integer)
}

// ---------------------------------------------------------------- calls

impl Call {
    fn path_text<'v>(&self, a: &'v [V]) -> &'v str {
        text(&a[1])
    }

    /// The first of its names.
    pub fn name(&self) -> &'static str {
        self.f.names[0]
    }

    /// Whether this is `CIDR_MATCH`.
    pub fn matches_networks(&self) -> bool {
        self.f.names[0] == "cidr_match"
    }

    /// The value for arguments that have been evaluated.
    pub fn run(&self, args: &[V], w: &mut Warnings) -> V {
        let told = |r: R, w: &mut Warnings| {
            r.unwrap_or_else(|t| {
                w.failed(self.at, t);
                V::Null
            })
        };
        match self.f.takes {
            Takes::All => told((self.f.body)(self, args), w),
            Takes::One => {
                for v in args {
                    match v {
                        V::Null => return V::Null,
                        V::M(_) => return told(Err(many_values()), w),
                        _ => {}
                    }
                }
                told((self.f.body)(self, args), w)
            }
            Takes::Each => match &args[0] {
                V::Null => V::Null,
                V::M(_) if args.len() > 1 => told(Err(many_values()), w),
                V::M(all) => V::many(
                    all.iter()
                        .map(|v| told((self.f.body)(self, std::slice::from_ref(v)), w))
                        .filter(|v| !v.is_null())
                        .collect(),
                ),
                _ => told((self.f.body)(self, args), w),
            },
        }
    }
}

// ---------------------------------------------------------------- values

pub(super) fn text(v: &V) -> &str {
    match v {
        V::S(s) => s,
        _ => "",
    }
}
pub(super) fn int(v: &V) -> i64 {
    match *v {
        V::I(i) => i,
        V::U(u) => i64::try_from(u).unwrap_or(i64::MAX),
        V::D(d) => d as i64,
        _ => 0,
    }
}
fn unsigned(v: &V) -> u64 {
    match *v {
        V::U(u) => u,
        V::I(i) => i as u64,
        _ => 0,
    }
}
pub(super) fn num(v: &V) -> f64 {
    v.f64().unwrap_or(f64::NAN)
}
fn ends(v: &V) -> (i64, i64) {
    match *v {
        V::R(from, to) => (from, to),
        _ => (0, 0),
    }
}
fn keyword(s: &str) -> R {
    Ok(V::S(s.to_string()))
}
fn real(d: f64) -> R {
    Ok(V::D(d))
}
fn finite(d: f64, why: &str) -> R {
    match d.is_finite() {
        true => Ok(V::D(d)),
        false => Err(arithmetic(why)),
    }
}
/// A result that must be a number.
pub(super) fn finite_number(d: f64) -> R {
    match d.is_finite() {
        true => Ok(V::D(d)),
        false => Err(arithmetic(format!("not a finite double number: {}", jd(d)))),
    }
}
fn within(x: f64, name: &str, f: fn(f64) -> f64) -> R {
    if x.abs() > 1.0 {
        return Err(arithmetic(format!("{name} input out of range")));
    }
    real(f(x))
}

/// `Math.pow`, which has no value where C's has 1.
fn java_pow(x: f64, y: f64) -> f64 {
    if y.is_nan() || x.abs() == 1.0 && y.is_infinite() {
        return f64::NAN;
    }
    libm::pow(x, y)
}

/// `Math.round`: halves go up.
fn java_round(d: f64) -> i64 {
    let down = d.floor();
    (if d - down >= 0.5 { down + 1.0 } else { down }) as i64
}

fn round(v: &V, decimals: i64, ty: Ty) -> R {
    match *v {
        V::D(d) => {
            let scale = java_pow(10.0, decimals as f64);
            if d.is_nan() || scale == 0.0 || d == 0.0 {
                return real(0.0);
            }
            let middle = d * scale;
            if middle.is_infinite() || scale.is_infinite() {
                return real(d);
            }
            let sign = if middle >= 0.0 { 1.0 } else { -1.0 };
            if middle.abs() < i64::MAX as f64 {
                return real(java_round(middle.abs()) as f64 / scale * sign);
            }
            real((middle.abs() + 0.5).floor() / scale * sign)
        }
        V::I(i) => {
            let Some(by) = whole_scale(decimals) else {
                return Ok(V::I(if decimals >= 0 { i } else { 0 }));
            };
            let rest = i % by;
            let mut r = i - rest;
            if rest.unsigned_abs() >= by.unsigned_abs().div_ceil(2) {
                r = r
                    .checked_add(if i < 0 { -by } else { by })
                    .ok_or_else(|| arithmetic("long overflow"))?;
            }
            if ty == Integer && i32::try_from(r).is_err() {
                return Err(arithmetic("integer overflow"));
            }
            Ok(V::I(r))
        }
        V::U(u) => {
            let Some(by) = whole_scale(decimals).map(|b| b as u64) else {
                let up = decimals == -19 && u >= 5_000_000_000_000_000_000;
                return match (decimals >= 0, up) {
                    (true, _) => Ok(V::U(u)),
                    (_, false) => Ok(V::U(0)),
                    (_, true) if u >= 15_000_000_000_000_000_000 => Err(arithmetic("unsigned_long overflow")),
                    _ => Ok(V::U(10_000_000_000_000_000_000)),
                };
            };
            let rest = u % by;
            let up = if rest >= by.div_ceil(2) { by } else { 0 };
            (u - rest)
                .checked_add(up)
                .map(V::U)
                .ok_or_else(|| arithmetic("unsigned_long overflow"))
        }
        _ => Ok(V::Null),
    }
}

/// Ten to the power of the digits before the point that go; `None`: there are none, or more than a number has.
fn whole_scale(decimals: i64) -> Option<i64> {
    let digits = u32::try_from(decimals.checked_neg()?).ok().filter(|d| *d > 0)?;
    10i64.checked_pow(digits)
}

fn compensated(all: &[V]) -> f64 {
    let mut s = (0.0, 0.0);
    all.iter().for_each(|v| kahan(&mut s, num(v)));
    s.0
}

fn best(v: &V, wanted: std::cmp::Ordering) -> V {
    let mut all = v.each().iter();
    let first = all.next().unwrap_or(&V::Null);
    all.fold(first, |b, v| if cmp_v(v, b) == wanted { v } else { b })
        .clone()
}

/// The greatest or the least of the values of the arguments; none when one of them has none.
fn extreme(a: &[V], wanted: std::cmp::Ordering) -> V {
    if a.iter().any(V::is_null) {
        return V::Null;
    }
    let mut all = a.iter().flat_map(V::each);
    let first = all.next().unwrap_or(&V::Null);
    all.fold(first, |b, v| if cmp_v(v, b) == wanted { v } else { b })
        .clone()
}

fn keys_of(v: &V) -> std::collections::HashSet<String> {
    v.each().iter().map(group_key).collect()
}

fn half(a: i64, b: i64) -> i64 {
    (a & b) + ((a ^ b) >> 1)
}

fn median(all: &[V]) -> V {
    let mut all = all.to_vec();
    all.sort_by(cmp_v);
    let Some(upper) = all.get(all.len() / 2) else {
        return V::Null;
    };
    if all.len() % 2 == 1 {
        return upper.clone();
    }
    match (&all[all.len() / 2 - 1], upper) {
        (V::I(a), V::I(b)) => V::I(half(*a, *b)),
        (V::U(a), V::U(b)) => V::U(((u128::from(*a) + u128::from(*b)) >> 1) as u64),
        (a, b) => V::D((num(a) + num(b)) / 2.0),
    }
}

fn mv_mad(_: &Call, a: &[V]) -> R {
    let all = a[0].each();
    // (halves of negative numbers go towards zero here)
    let middle = |mut v: Vec<V>| -> V {
        v.sort_by(cmp_v);
        let upper = &v[v.len() / 2];
        if v.len() % 2 == 1 {
            return upper.clone();
        }
        match (&v[v.len() / 2 - 1], upper) {
            (V::I(a), V::I(b)) => V::I(((i128::from(*a) + i128::from(*b)) / 2) as i64),
            (V::U(a), V::U(b)) => V::U(((u128::from(*a) + u128::from(*b)) / 2) as u64),
            (a, b) => V::D(num(a) / 2.0 + num(b) / 2.0),
        }
    };
    if all.is_empty() {
        return Ok(V::Null);
    }
    let m = middle(all.to_vec());
    let far: Vec<V> = all
        .iter()
        .map(|v| match (v, &m) {
            (V::I(x), V::I(m)) => V::U(x.abs_diff(*m)),
            (V::U(x), V::U(m)) => V::U(x.abs_diff(*m)),
            (x, m) => V::D((num(x) - num(m)).abs()),
        })
        .collect();
    Ok(match (middle(far), &all[0]) {
        (V::U(u), V::I(_)) => V::I(i64::try_from(u).map_err(|_| arithmetic("long overflow"))?),
        (v, _) => v,
    })
}

fn mv_percentile(c: &Call, a: &[V]) -> R {
    if a[0].is_null() || a[1].is_null() {
        return Ok(V::Null);
    }
    if matches!(a[1], V::M(_)) {
        return Err(many_values());
    }
    let at = num(&a[1]);
    if !(0.0..=100.0).contains(&at) {
        return Err(illegal(format!(
            "Percentile parameter must be a number between 0 and 100, found [{}]",
            jd(at)
        )));
    }
    let mut all = a[0].each().to_vec();
    all.sort_by(cmp_v);
    let index = at / 100.0 * (all.len() - 1) as f64;
    let low = index as usize;
    let part = index - low as f64;
    let (Some(x), y) = (all.get(low), all.get(low + 1)) else {
        return Ok(V::Null);
    };
    let Some(y) = y else { return Ok(x.clone()) };
    Ok(match (x, y) {
        (V::I(x), V::I(y)) => {
            let apart = i128::from(*y) - i128::from(*x);
            if c.ty == Integer || apart <= i128::from(i64::MAX) && part * (apart as f64) < 9e15 {
                V::I(x + (part * apart as f64) as i64)
            } else {
                V::I((*x as f64 * (1.0 - part) + *y as f64 * part) as i64)
            }
        }
        (x, y) => {
            let (x, y) = (num(x), num(y));
            let apart = y - x;
            V::D(if apart.is_finite() {
                x + part * apart
            } else {
                x * (1.0 - part) + y * part
            })
        }
    })
}

// ---------------------------------------------------------------- conversions

fn not_a_number(s: &str) -> Thrown {
    invalid(format!("Cannot parse number [{s}]"))
}

/// `Double.parseDouble`.
pub(crate) fn java_f64(s: &str) -> Option<f64> {
    let t = s.trim_matches(|c: char| c <= ' ');
    let bare = t.trim_start_matches(['+', '-']);
    if matches!(bare, "NaN" | "Infinity") && t.len() - bare.len() <= 1 {
        let sign = if t.starts_with('-') { -1.0 } else { 1.0 };
        return Some(if bare == "NaN" { f64::NAN } else { sign * f64::INFINITY });
    }
    let t = t.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(t);
    if !t
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
    {
        return None;
    }
    t.parse().ok()
}

fn to_whole(v: &V, kind: &'static str) -> R {
    let fits = |i: i64| kind == "long" || i32::try_from(i).is_ok();
    let out = |shown: String| invalid(format!("[{shown}] out of [{kind}] range"));
    let double = |d: f64| -> R {
        let most = if kind == "long" {
            i64::MAX as f64
        } else {
            f64::from(i32::MAX)
        };
        let least = if kind == "long" {
            i64::MIN as f64
        } else {
            f64::from(i32::MIN)
        };
        if d.is_nan() || d > most || d < least || kind == "long" && d >= most {
            return Err(out(jd(d)));
        }
        Ok(V::I(java_round(d)))
    };
    match v {
        V::I(i) if fits(*i) => Ok(V::I(*i)),
        V::I(i) => Err(out(i.to_string())),
        V::U(u) => match i64::try_from(*u) {
            Ok(i) if fits(i) => Ok(V::I(i)),
            _ => Err(out(u.to_string())),
        },
        V::Cell(c) => Ok(V::I(*c as i64)),
        V::B(b) => Ok(V::I(i64::from(*b))),
        V::D(d) => double(*d),
        V::S(s) => match s.parse::<i64>() {
            Ok(i) if fits(i) => Ok(V::I(i)),
            _ => java_f64(s).and_then(|d| double(d).ok()).ok_or_else(|| not_a_number(s)),
        },
        _ => Ok(V::Null),
    }
}

/// A whole number, or a text read in a base of its own.
fn in_base(_: &Call, a: &[V], kind: &'static str) -> R {
    let Some(base) = a.get(1) else {
        return to_whole(&a[0], kind);
    };
    match base {
        V::Null => return Ok(V::Null),
        V::M(_) => return Err(many_values()),
        V::I(10) => return to_whole(&a[0], kind),
        _ => {}
    }
    let (s, base) = (text(&a[0]), int(base));
    if i32::try_from(base).is_err() {
        return Err(invalid(format!("[{base}] out of [integer] range")));
    }
    let digits = if base == 16 {
        s.strip_prefix("0x").unwrap_or(s)
    } else {
        s
    };
    let read = (2..=36)
        .contains(&base)
        .then(|| i64::from_str_radix(digits, base as u32).ok())
        .flatten();
    read.filter(|i| kind == "long" || i32::try_from(*i).is_ok())
        .map(V::I)
        .ok_or_else(|| invalid(format!("Unable to convert [{s}] to number of base [{base}]")))
}

/// Why `new BigDecimal` does not take a text.
fn not_a_decimal(s: &str) -> Thrown {
    let (mut dot, mut digits) = (false, 0);
    let body = s.strip_prefix(['+', '-']).unwrap_or(s);
    let why = body.chars().find_map(|c| match c {
        '0'..='9' => {
            digits += 1;
            None
        }
        '.' if !std::mem::replace(&mut dot, true) => None,
        '.' => Some("Character array contains more than one decimal point.".to_string()),
        'e' | 'E' => Some("null".into()),
        c => Some(format!(
            "Character {c} is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark."
        )),
    });
    let why = why.unwrap_or_else(|| (if s.is_empty() { "null" } else { "No digits found." }).into());
    Thrown("java.lang.NumberFormatException", why)
}

fn to_unsigned(v: &V) -> R {
    const MOST: f64 = 18_446_744_073_709_551_615.0;
    let out = |shown: String| invalid(format!("[{shown}] out of [unsigned_long] range"));
    let double = |d: f64| match (0.0..MOST).contains(&d) {
        true => Ok(V::U(d as u64)),
        false => Err(out(jd(d))),
    };
    match v {
        V::I(i) => u64::try_from(*i).map(V::U).map_err(|_| out(i.to_string())),
        V::U(u) => Ok(V::U(*u)),
        V::B(b) => Ok(V::U(u64::from(*b))),
        V::D(d) => double(*d),
        V::S(s) => {
            if let Ok(u) = s.parse::<u64>() {
                return Ok(V::U(u));
            }
            let digits = s.strip_prefix(['-', '+']).unwrap_or(s);
            if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                if digits.bytes().all(|b| b == b'0') {
                    return Ok(V::U(0));
                }
                return Err(out(s.trim_start_matches('+').to_string()));
            }
            match whole_part(s) {
                Some(Some(u)) => Ok(V::U(u)),
                Some(None) => Err(out(s.to_string())),
                None => Err(not_a_decimal(s)),
            }
        }
        _ => Ok(V::Null),
    }
}

/// The whole part of a decimal number in a text (`-12.5e3`): `None`: it is no number, `Some(None)`: none of 64 bits
/// without a sign.
fn whole_part(s: &str) -> Option<Option<u64>> {
    let (minus, body) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let (mantissa, power) = match body.split_once(['e', 'E']) {
        Some((m, p)) => {
            let digits = p.strip_prefix(['-', '+']).unwrap_or(p);
            let is = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
            (m, i64::from(p.parse::<i32>().ok().filter(|_| is)?))
        }
        None => (body, 0),
    };
    let (whole, part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = || whole.bytes().chain(part.bytes());
    if digits().next().is_none() || !digits().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // the digits before the point, where the power puts it
    let count = whole.len() as i64 + power;
    let mut out = 0u64;
    let mut each = digits().map(|b| b - b'0').enumerate().skip_while(|(_, d)| *d == 0);
    let Some((zeros, first)) = each.next().filter(|(at, _)| (*at as i64) < count) else {
        return Some(Some(0));
    };
    let mut rest = std::iter::once(first)
        .chain(each.map(|(_, d)| d))
        .chain(std::iter::repeat(0));
    if minus || count - zeros as i64 > 20 {
        return Some(None);
    }
    for _ in zeros as i64..count {
        let digit = u64::from(rest.next().unwrap_or(0));
        match out.checked_mul(10).and_then(|o| o.checked_add(digit)) {
            Some(n) => out = n,
            None => return Some(None),
        }
    }
    Some(Some(out))
}

fn to_ip(s: &str, options: &Ready) -> R {
    let how = match options {
        Ready::Options(all) => all.first().map_or("reject", |o| text(&o.1)),
        _ => "reject",
    };
    let mut fixed = String::new();
    if how != "reject" && s.contains('.') && !s.contains(':') {
        let part = |p: &str| {
            let base = if how == "octal" && p.starts_with('0') { 8 } else { 10 };
            // (digits only: a sign is none)
            let n = Some(p).filter(|p| p.bytes().all(|b| b.is_ascii_digit()));
            n.and_then(|p| u32::from_str_radix(p, base).ok())
                .map_or(p.to_string(), |n| n.to_string())
        };
        fixed = s.split('.').map(part).collect::<Vec<_>>().join(".");
    }
    let read = if fixed.is_empty() { s } else { &fixed };
    match crate::ip::parse(read) {
        Some(a) => Ok(V::S(crate::ip::key(&a))),
        None => Err(illegal(format!("'{s}' is not an IP string literal."))),
    }
}

fn to_span(v: &V, ty: Ty) -> R {
    let V::S(s) = v else { return Ok(v.clone()) };
    let name = if ty == DatePeriod {
        "DATE_PERIOD"
    } else {
        "TIME_DURATION"
    };
    match time::span_text(s) {
        Ok(Some((v, t))) if t == ty => Ok(v),
        Ok(_) => Err(illegal(format!("Cannot parse [{s}] to {name}"))),
        Err(why) => Err(illegal(why)),
    }
}

// ---------------------------------------------------------------- texts

/// What `TRIM` takes away: `Character.isWhitespace`.
fn blank(c: char) -> bool {
    matches!(c, '\t'..='\r' | '\u{1c}'..='\u{1f}')
        || c.is_whitespace() && !matches!(c, '\u{a0}' | '\u{2007}' | '\u{202f}' | '\u{85}')
}

/// The byte the character `n` begins at.
fn byte_at(s: &str, n: usize) -> usize {
    s.char_indices().nth(n).map_or(s.len(), |(i, _)| i)
}

/// The place `start` stands for: from 1, or from the end when it is negative.
fn index_start(chars: usize, start: i64) -> usize {
    let at = match start {
        1.. => start - 1,
        0 => 0,
        _ => chars as i64 + start,
    };
    at.clamp(0, chars as i64) as usize
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::with_capacity(2 * bytes.len()), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

fn hash(algorithm: &str, s: &str) -> R {
    use sha2::Digest;
    let b = s.as_bytes();
    Ok(V::S(match algorithm.to_ascii_uppercase().as_str() {
        "MD5" => hex(&md5::Md5::digest(b)),
        "SHA" | "SHA1" | "SHA-1" => hex(&sha1::Sha1::digest(b)),
        "SHA-224" | "SHA224" => hex(&sha2::Sha224::digest(b)),
        "SHA-256" | "SHA256" => hex(&sha2::Sha256::digest(b)),
        "SHA-384" | "SHA384" => hex(&sha2::Sha384::digest(b)),
        "SHA-512" | "SHA512" => hex(&sha2::Sha512::digest(b)),
        "SHA-512/224" | "SHA512/224" => hex(&sha2::Sha512_224::digest(b)),
        "SHA-512/256" | "SHA512/256" => hex(&sha2::Sha512_256::digest(b)),
        "MD2" | "SHA3-224" | "SHA3-256" | "SHA3-384" | "SHA3-512" => {
            crate::memgov::raise(unsupported(format!("hash algorithm [{algorithm}]")))
        }
        _ => return Err(Thrown(ALGORITHM, format!("{algorithm} MessageDigest not available"))),
    }))
}

fn from_base64(s: &str) -> R {
    let bytes = crate::attachment::decode(s).map_err(|e| illegal(e.reason))?;
    (String::from_utf8(bytes).map(V::S))
        .map_err(|_| illegal("decoded value is not valid UTF-8, which is not supported yet"))
}

fn url_encode(s: &str, plus: bool) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b' ' if plus => out.push('+'),
            b'-' | b'.' | b'_' | b'~' => out.push(b as char),
            b if b.is_ascii_alphanumeric() => out.push(b as char),
            b => {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

fn url_decode(s: &str) -> R {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' => {
                let Some(pair) = b.get(i + 1..i + 3) else {
                    return Err(illegal("URLDecoder: Incomplete trailing escape (%) pattern"));
                };
                let mut n = 0;
                for &d in pair {
                    let Some(v) = (d as char).to_digit(16) else {
                        return Err(illegal(format!(
                            "URLDecoder: Illegal hex characters in escape (%) pattern - not a hexadecimal digit: \"{}\" = {d}",
                            d as char
                        )));
                    };
                    n = n * 16 + v;
                }
                out.push(n as u8);
                i += 2;
            }
            c => out.push(c),
        }
        i += 1;
    }
    Ok(V::S(String::from_utf8_lossy(&out).into_owned()))
}

/// The flags of a Java pattern at a place.
#[derive(Clone, Copy, Default)]
struct Flags {
    /// `i`: of ASCII letters alone without `u`
    any_case: bool,
    /// `s`: `.` is any character
    any_dot: bool,
    /// `m`
    lines: bool,
    /// `u`
    unicode: bool,
    /// `x`
    comments: bool,
    /// `d`: a line ends with `\n` alone
    unix: bool,
    /// `U`: the classes are those of Unicode
    wide: bool,
}

impl Flags {
    /// Letters are written with both of their cases here, not folded by the `regex` crate (which knows no other folding
    /// than that of Unicode).
    fn ascii(&self) -> bool {
        self.any_case && !self.unicode
    }

    /// The same for the `regex` crate, all of them.
    fn shown(&self) -> String {
        let (mut on, mut off) = (String::new(), String::new());
        for (is, c) in [
            (self.any_case && self.unicode, 'i'),
            (self.lines, 'm'),
            (self.comments, 'x'),
        ] {
            if is { &mut on } else { &mut off }.push(c);
        }
        match off.is_empty() {
            true => on,
            false => format!("{on}-{off}"),
        }
    }

    fn literal(&self, c: char, out: &mut String) {
        match self.ascii() && c.is_ascii_alphabetic() {
            true => out.extend(['[', c.to_ascii_lowercase(), c.to_ascii_uppercase(), ']']),
            false => out.push(c),
        }
    }
}

/// The classes that Java takes from POSIX: of ASCII, whatever Unicode has under the name, but for the flag `U`. And those
/// it has from its own `Character`.
fn posix(name: &str, any_case: bool, wide: bool) -> Option<&'static str> {
    Some(match name {
        "Lower" | "Upper" if any_case && wide => "\\p{Lowercase}\\p{Uppercase}\\p{Lt}",
        "Lower" if wide => "\\p{Lowercase}",
        "Upper" if wide => "\\p{Uppercase}",
        "Alpha" if wide => "\\p{Alphabetic}",
        "Digit" if wide => "\\p{Nd}",
        "Alnum" if wide => "\\p{Alphabetic}\\p{Nd}",
        "Punct" if wide => "\\p{P}",
        "Graph" if wide => "[^\\p{White_Space}\\p{Cc}\\p{Cn}]",
        "Print" if wide => "[^\\p{Cc}\\p{Cn}\\p{Zl}\\p{Zp}]",
        "Blank" if wide => "\\p{Zs}\\t",
        "Cntrl" if wide => "\\p{Cc}",
        "XDigit" if wide => "\\p{Nd}\\p{Hex_Digit}",
        "Space" if wide => "\\p{White_Space}",
        "javaLowerCase" => "\\p{Lowercase}",
        "javaUpperCase" => "\\p{Uppercase}",
        "javaTitleCase" => "\\p{Lt}",
        "javaAlphabetic" => "\\p{Alphabetic}",
        "javaIdeographic" => "\\p{Ideographic}",
        "javaLetter" => "\\p{L}",
        "javaDigit" => "\\p{Nd}",
        "javaLetterOrDigit" => "\\p{L}\\p{Nd}",
        "javaSpaceChar" => "\\p{Z}",
        "javaWhitespace" => {
            "\\t-\\r\\x1C-\\x1F\\p{Zl}\\p{Zp}\\x20\\u{1680}\\u{2000}-\\u{2006}\\u{2008}-\\u{200A}\\u{205F}\\u{3000}"
        }
        "javaISOControl" => "\\x00-\\x1F\\x7F-\\x9F",
        "Lower" | "Upper" if any_case => "A-Za-z",
        "Lower" => "a-z",
        "Upper" => "A-Z",
        "ASCII" => "\\x00-\\x7F",
        "Alpha" => "A-Za-z",
        "Digit" => "0-9",
        "Alnum" => "0-9A-Za-z",
        "Punct" => "!-/:-@\\[-`\\{-\\~",
        "Graph" => "!-\\~",
        "Print" => " -\\~",
        "Blank" => " \\t",
        "Cntrl" => "\\x00-\\x1F\\x7F",
        "XDigit" => "0-9A-Fa-f",
        "Space" => " \\t\\n\\x0B\\f\\r",
        _ => return None,
    })
}

/// Properties of characters whose names Java has and the `regex` crate has not.
fn of_java(name: &str) -> bool {
    const MADE: &str =
        "javaDefined javaMirrored javaIdentifierIgnorable javaJavaIdentifierStart javaJavaIdentifierPart \
        javaUnicodeIdentifierStart javaUnicodeIdentifierPart javaValidCodePoint javaBmpCodePoint \
        javaSupplementaryCodePoint javaEmoji javaEmojiPresentation javaEmojiModifier javaEmojiModifierBase \
        javaEmojiComponent javaExtendedPictographic L1 LC LD all";
    // (the blocks of characters)
    let block = ["In", "blk=", "block="].iter().any(|b| name.starts_with(b));
    block || MADE.split_whitespace().any(|n| n == name)
}

/// A pattern of Java as one of the `regex` crate, or what is wrong with it. What only Java has is refused.
pub(crate) fn java_regex(pattern: &str) -> EsResult<Result<crate::util::Groups, String>> {
    let wrong = || Ok(Err(format!("the regular expression is not one: {pattern}")));
    let no = |what: &str| unsupported(format!("{what} in the regular expression [{pattern}]"));
    let c: Vec<char> = pattern.chars().collect();
    let mut out = String::with_capacity(pattern.len() + 16);
    let (mut i, mut class) = (0, 0usize);
    // whether what stands before is a quantifier
    let mut counted = false;
    let mut now = Flags::default();
    // those of the groups around, which come back at their ends
    let mut outer: Vec<Flags> = Vec::new();
    while i < c.len() {
        let quantified = std::mem::take(&mut counted);
        match c[i] {
            '\\' => {
                let Some(&e) = c.get(i + 1) else { return wrong() };
                i += 1;
                match e {
                    'Q' => {
                        let rest = &c[i + 1..];
                        let end = rest.windows(2).position(|w| w == ['\\', 'E']);
                        let n = end.unwrap_or(rest.len());
                        for ch in &rest[..n] {
                            match now.ascii() && class == 0 {
                                true if ch.is_ascii_alphabetic() => now.literal(*ch, &mut out),
                                _ => out.push_str(&regex::escape(ch.encode_utf8(&mut [0; 4]))),
                            }
                        }
                        i += n + if end.is_some() { 2 } else { 0 };
                    }
                    'd' | 'D' | 's' | 'S' | 'w' | 'W' if now.wide => out.extend(['\\', e]),
                    'b' | 'B' if class == 0 && now.wide => out.extend(['\\', e]),
                    'd' if class > 0 => out.push_str("0-9"),
                    'd' => out.push_str("[0-9]"),
                    'D' => out.push_str("[^0-9]"),
                    'w' if class > 0 => out.push_str("0-9A-Za-z_"),
                    'w' => out.push_str("[0-9A-Za-z_]"),
                    'W' => out.push_str("[^0-9A-Za-z_]"),
                    's' if class > 0 => out.push_str(" \\t\\n\\x0B\\f\\r"),
                    's' => out.push_str("[ \\t\\n\\x0B\\f\\r]"),
                    'S' => out.push_str("[^ \\t\\n\\x0B\\f\\r]"),
                    'b' if class == 0 => out.push_str("(?-u:\\b)"),
                    'B' if class == 0 => out.push_str("(?-u:\\B)"),
                    'e' => out.push_str("\\x1B"),
                    '0'..='9' | 'k' | 'G' | 'R' | 'X' | 'h' | 'H' | 'v' | 'V' | 'N' | 'c' | 'Z' => {
                        return Err(no(&format!("[\\{e}] is not supported by this server")))
                    }
                    'x' | 'u' if now.ascii() => {
                        return Err(no("a character by its number under [(?i)] is not supported"))
                    }
                    'p' | 'P' if c.get(i + 1) == Some(&'{') => {
                        let Some(n) = c[i..].iter().position(|c| *c == '}') else {
                            return wrong();
                        };
                        let name: String = c[i + 2..i + n].iter().collect();
                        match posix(&name, now.any_case, now.wide) {
                            Some(of) => {
                                let not = if e == 'P' { "^" } else { "" };
                                // (a class within a class is one in both)
                                out.push_str(&format!("[{not}{of}]"));
                            }
                            None if regex::Regex::new(&format!("\\p{{{name}}}")).is_ok() => {
                                out.push_str(&format!("\\{e}{{{name}}}"))
                            }
                            None if of_java(&name) => {
                                return Err(no(&format!(
                                    "the property of characters [{name}] is not supported by this server"
                                )))
                            }
                            None => {
                                let at = i + n;
                                return Ok(Err(format!(
                                    "Unknown character property name {{{name}}} near index {at}\n{pattern}\n{}^",
                                    " ".repeat(at)
                                )));
                            }
                        }
                        i += n;
                    }
                    'A' | 'z' | 't' | 'n' | 'r' | 'f' | 'a' | 'x' | 'u' | 'p' | 'P' => out.extend(['\\', e]),
                    e if e.is_alphabetic() => return wrong(),
                    e => out.push_str(&regex::escape(&e.to_string())),
                }
            }
            '[' => {
                class += 1;
                out.push('[');
                if c.get(i + 1) == Some(&'^') {
                    out.push('^');
                    i += 1;
                }
            }
            ']' if class > 0 => {
                class -= 1;
                out.push(']');
            }
            '&' if class > 0 && c.get(i + 1) == Some(&'&') => {
                return Err(no("an intersection of classes is not supported by this server"))
            }
            '-' | '~' if class > 0 && c.get(i + 1) == Some(&c[i]) => out.extend(['\\', c[i]]),
            '.' if class == 0 && now.any_dot => out.push_str("(?s:.)"),
            '.' if class == 0 && now.unix => out.push_str("[^\\n]"),
            '.' if class == 0 => out.push_str("[^\\n\\r\\x{85}\\x{2028}\\x{2029}]"),
            '(' if class == 0 && c.get(i + 1) == Some(&'?') => {
                let look = c.get(i + 2);
                let behind = look == Some(&'<') && matches!(c.get(i + 3), Some('=' | '!'));
                if behind || matches!(look, Some('=' | '!' | '>')) {
                    return Err(no("a group that looks around is not supported by this server"));
                }
                if look == Some(&'<') {
                    outer.push(now);
                    // (the name is no text)
                    let n = c[i..].iter().position(|c| *c == '>').map_or(c.len() - i, |n| n + 1);
                    out.extend(&c[i..i + n]);
                    i += n;
                    continue;
                }
                let around = now;
                let mut on = true;
                i += 2;
                loop {
                    match c.get(i) {
                        Some('-') if on => on = false,
                        Some('i') => now.any_case = on,
                        Some('s') => now.any_dot = on,
                        Some('m') => now.lines = on,
                        Some('u') => now.unicode = on,
                        Some('x') => now.comments = on,
                        Some('d') => now.unix = on,
                        // (it brings `u` with it)
                        Some('U') => (now.wide, now.unicode) = (on, on),
                        Some(')') => break,
                        Some(':') => {
                            outer.push(around);
                            break;
                        }
                        _ => return wrong(),
                    }
                    i += 1;
                }
                out.push_str(&format!("(?{}{}", now.shown(), c[i]));
            }
            '(' if class == 0 => {
                outer.push(now);
                out.push('(');
            }
            ')' if class == 0 => {
                now = outer.pop().unwrap_or(now);
                out.push(')');
            }
            // (a range of a class, of which each letter has its other case)
            lo if class > 0 && now.ascii() && lo.is_ascii_alphabetic() => {
                let hi = match (c.get(i + 1), c.get(i + 2)) {
                    (Some('-'), Some('\\' | '[')) => {
                        return Err(no(
                            "a range that ends with an escaped character under [(?i)] is not supported",
                        ))
                    }
                    (Some('-'), Some(hi)) if *hi != ']' => {
                        i += 2;
                        *hi
                    }
                    _ => lo,
                };
                if hi < lo {
                    return wrong();
                }
                out.push_str(&format!("{lo}-{}", regex::escape(&hi.to_string())));
                for (from, to) in [('a', 'z'), ('A', 'Z')] {
                    let (from, to) = (from.max(lo), to.min(hi));
                    if from <= to {
                        out.extend([(from as u8 ^ 0x20) as char, '-', (to as u8 ^ 0x20) as char]);
                    }
                }
            }
            q @ ('*' | '+' | '?' | '}') if class == 0 => {
                if q == '+' && quantified {
                    return Err(no("a possessive quantifier is not supported by this server"));
                }
                out.push(q);
                // (`?` after a quantifier makes it lazy, and is none itself)
                counted = !quantified || q != '?';
            }
            ch if class == 0 => now.literal(ch, &mut out),
            ch => out.push(ch),
        }
        i += 1;
    }
    match crate::util::Groups::new(&out) {
        Err(regex::Error::CompiledTooBig(_)) => Err(no("one that is too large")),
        Ok(r) => Ok(Ok(r)),
        Err(_) => wrong(),
    }
}

/// Whether the pattern has the flag `m` somewhere.
fn of_lines(pattern: &str) -> bool {
    pattern.match_indices("(?").any(|(at, _)| {
        let flags = pattern[at + 2..].split([')', ':', '-', '<']).next();
        flags.is_some_and(|f| f.contains('m'))
    })
}

/// Whether there is a `$` in the pattern that is no character of the text.
fn ends_at_a_line(pattern: &str) -> bool {
    let mut left = pattern;
    let mut class = 0usize;
    while let Some(c) = left.chars().next() {
        left = &left[c.len_utf8()..];
        match c {
            '\\' if left.starts_with('Q') => left = left.split_once("\\E").map_or("", |x| x.1),
            '\\' => left = left.chars().next().map_or("", |c| &left[c.len_utf8()..]),
            '[' => class += 1,
            ']' => class = class.saturating_sub(1),
            '$' if class == 0 => return true,
            _ => {}
        }
    }
    false
}

fn replace(c: &Call, a: &[V]) -> R {
    let (s, by) = (text(&a[0]), text(&a[2]));
    let own;
    let (re, pattern) = match &c.ready {
        Ready::Regex(re, p) => (re, p.as_str()),
        _ => {
            own = java_regex(text(&a[1])).unwrap_or_else(|e| crate::memgov::raise(e));
            (&own, text(&a[1]))
        }
    };
    let re = re
        .as_ref()
        .map_err(|why| Thrown("java.util.regex.PatternSyntaxException", why.clone()))?;
    // (`$` also stands before the end of the last line there)
    if ends_at_a_line(pattern) && s.ends_with(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']) {
        crate::memgov::raise(unsupported(
            "[$] in a regular expression over a text that ends with a line",
        ));
    }
    // (a line ends with more than `\\n` there, and none starts at the end of the text)
    let ends = |c: char| matches!(c, '\r' | '\u{85}' | '\u{2028}' | '\u{2029}');
    if (s.ends_with('\n') || s.contains(ends)) && of_lines(pattern) {
        crate::memgov::raise(unsupported(
            "[(?m)] in a regular expression over a text that ends with a line, or has other ends of lines than [\\n],",
        ));
    }
    let found = re.get();
    if !found.is_match(s) {
        return Ok(a[0].clone());
    }
    let mut out = String::with_capacity(s.len() + by.len() + 8);
    let mut last = 0;
    for m in crate::util::java_matches(s, |from| found.captures_at(s, from)) {
        let whole = m.get(0).map_or(0..0, |m| m.range());
        // (a search may look to the end of the text to find a short match)
        crate::util::paced(1 + (s.len() - last + by.len()) / 64);
        out.push_str(&s[last..whole.start]);
        last = whole.end;
        // (what comes after the match is a part of it, too)
        expand(by, &m, re, MOST_BYTES.saturating_sub(s.len() - last), &mut out)?;
    }
    out.push_str(&s[last..]);
    Ok(V::S(out))
}

fn too_long() -> Thrown {
    illegal(format!(
        "Creating strings with more than [{MOST_BYTES}] bytes is not supported"
    ))
}

/// The replacement of one match, by `Matcher.appendReplacement`; `out` does not get longer than `most`.
fn expand(
    by: &str,
    m: &regex::Captures<'_>,
    re: &crate::util::Groups,
    most: usize,
    out: &mut String,
) -> Result<(), Thrown> {
    // (a group may be as long as the text, and stand in the replacement any number of times)
    let put = |s: &str, out: &mut String| {
        if out.len() + s.len() > most {
            return Err(too_long());
        }
        crate::util::paced(s.len() / 64);
        out.push_str(s);
        Ok(())
    };
    let mut c = by.chars().peekable();
    while let Some(ch) = c.next() {
        if out.len() > most {
            return Err(too_long());
        }
        match ch {
            '\\' => match c.next() {
                Some(e) => out.push(e),
                None => return Err(illegal("character to be escaped is missing")),
            },
            '$' => match c.peek() {
                Some('{') => {
                    c.next();
                    let mut name = String::new();
                    loop {
                        match c.next() {
                            Some('}') => break,
                            Some(x) => name.push(x),
                            None => {
                                return Err(illegal("named capturing group is missing trailing '}'"));
                            }
                        }
                    }
                    if !re.has_group(&name) {
                        return Err(illegal(format!("No group with name {{{name}}}")));
                    }
                    put(m.name(&name).map_or("", |m| m.as_str()), out)?;
                }
                Some(d) if d.is_ascii_digit() => {
                    let mut n = 0;
                    let mut first = true;
                    // (as many digits as there are groups for)
                    while let Some(d) = c.peek().and_then(|d| d.to_digit(10)) {
                        let next = n * 10 + d as usize;
                        if !first && next >= m.len() {
                            break;
                        }
                        (n, first) = (next, false);
                        c.next();
                    }
                    if n >= m.len() {
                        return Err(Thrown("java.lang.IndexOutOfBoundsException", format!("No group {n}")));
                    }
                    put(m.get(n).map_or("", |m| m.as_str()), out)?;
                }
                Some(_) => return Err(illegal("Illegal group reference")),
                None => return Err(illegal("Illegal group reference: group index is missing")),
            },
            ch => out.push(ch),
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- JSON

pub(super) enum Segment {
    Key(String),
    Index(usize),
}

/// A path such as `$.a['b c'][0]`.
fn json_path(path: &str) -> Result<Vec<Segment>, Thrown> {
    let bad = |why: String, at: usize| illegal(format!("Invalid JSON path [{path}]: {why} at position {at}"));
    let c: Vec<char> = path.chars().collect();
    let mut i = match (c.first(), c.get(1)) {
        (None, _) | (Some('$'), None) => return Ok(vec![]),
        (Some('$'), Some('.')) => 2,
        (Some('$'), Some('[')) => 1,
        (Some('$'), Some(_)) => return Err(bad("expected [.] or [[] after [$]".into(), 1)),
        _ => 0,
    };
    let mut out = Vec::new();
    let is_blank = |c: char| matches!(c, ' ' | '\t' | '\n' | '\r');
    while i < c.len() {
        if c[i] == '[' {
            let open = i;
            i += 1;
            while c.get(i).copied().is_some_and(is_blank) {
                i += 1;
            }
            match c.get(i).copied() {
                None => return Err(bad("unterminated bracket".into(), open)),
                Some(']') => return Err(bad("empty brackets".into(), open)),
                Some(q @ ('\'' | '"')) => {
                    let mut key = String::new();
                    i += 1;
                    loop {
                        match c.get(i).copied() {
                            None => return Err(bad("unterminated quoted key".into(), open)),
                            Some('\\') if i + 1 < c.len() => {
                                key.push(c[i + 1]);
                                i += 2;
                            }
                            Some(x) if x == q => break,
                            Some(x) => {
                                key.push(x);
                                i += 1;
                            }
                        }
                    }
                    i += 1;
                    while c.get(i).copied().is_some_and(is_blank) {
                        i += 1;
                    }
                    if c.get(i) != Some(&']') {
                        return Err(bad("expected closing bracket after quoted key".into(), open));
                    }
                    out.push(Segment::Key(key));
                    i += 1;
                }
                Some(_) => {
                    let Some(len) = c[i..].iter().position(|c| *c == ']') else {
                        return Err(bad("missing closing bracket for array index".into(), open));
                    };
                    let index: String = c[i..i + len].iter().collect();
                    let index = index.trim_end_matches(is_blank);
                    let Ok(n) = index.parse::<i32>() else {
                        return Err(bad(format!("expected integer array index, got [{index}]"), open));
                    };
                    if index.len() > 1 && index.starts_with('0') {
                        return Err(bad(
                            format!("leading zeros are not allowed in array index [{index}]"),
                            open,
                        ));
                    }
                    let n = usize::try_from(n).map_err(|_| illegal("array index out of bounds"))?;
                    out.push(Segment::Index(n));
                    i += len + 1;
                }
            }
            continue;
        }
        if c[i] == '.' {
            if out.is_empty() {
                return Err(bad("path cannot start with a dot".into(), i));
            }
            match c.get(i + 1) {
                None => return Err(bad("path cannot end with a dot".into(), i)),
                Some('.') => return Err(bad("consecutive dots".into(), i)),
                _ => i += 1,
            }
        } else if !out.is_empty() {
            return Err(bad(format!("expected [.] or [[] before [{}]", c[i]), i));
        }
        let end = c[i..]
            .iter()
            .position(|c| matches!(c, '.' | '[' | ']'))
            .map_or(c.len(), |n| i + n);
        if end == i {
            return Err(bad("empty key name".into(), i));
        }
        out.push(Segment::Key(c[i..end].iter().collect()));
        i = end;
    }
    Ok(out)
}

/// A walk over a JSON text that reads no more of it than it has to.
struct Json<'a> {
    s: &'a str,
    i: usize,
}

impl<'a> Json<'a> {
    fn bad() -> Thrown {
        illegal("invalid JSON input")
    }
    fn peek(&mut self) -> Option<u8> {
        let b = self.s.as_bytes();
        while matches!(b.get(self.i), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.i += 1;
        }
        b.get(self.i).copied()
    }
    fn expect(&mut self, c: u8) -> Result<(), Thrown> {
        if self.peek() != Some(c) {
            return Err(Self::bad());
        }
        self.i += 1;
        Ok(())
    }
    /// The text in quotes that comes next, with the quotes.
    fn quoted(&mut self) -> Result<&'a str, Thrown> {
        let from = self.i;
        self.expect(b'"')?;
        let b = self.s.as_bytes();
        loop {
            match b.get(self.i) {
                Some(b'"') => break,
                Some(b'\\') => self.i += 2,
                Some(_) => self.i += 1,
                None => return Err(Self::bad()),
            }
        }
        self.i += 1;
        self.s.get(from..self.i).ok_or_else(Self::bad)
    }
    /// The next value as it is written.
    fn value(&mut self) -> Result<&'a str, Thrown> {
        let first = self.peek().ok_or_else(Self::bad)?;
        let from = self.i;
        match first {
            b'"' => return self.quoted(),
            b'{' | b'[' => {
                let mut open = Vec::new();
                loop {
                    match self.peek().ok_or_else(Self::bad)? {
                        c @ (b'{' | b'[') => {
                            open.push(c);
                            self.i += 1;
                        }
                        c @ (b'}' | b']') => {
                            if open.pop() != Some(if c == b'}' { b'{' } else { b'[' }) {
                                return Err(Self::bad());
                            }
                            self.i += 1;
                        }
                        b'"' => {
                            self.quoted()?;
                        }
                        _ => self.i += 1,
                    }
                    if open.is_empty() {
                        break;
                    }
                }
                if crate::jsonin::from_str::<serde::de::IgnoredAny>(&self.s[from..self.i]).is_err() {
                    return Err(Self::bad());
                }
            }
            _ => {
                let rest = &self.s.as_bytes()[self.i..];
                let end = rest
                    .iter()
                    .position(|c| matches!(c, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r'));
                self.i += end.unwrap_or(rest.len());
                let word = self.s.get(from..self.i).ok_or_else(Self::bad)?;
                if crate::jsonin::from_str::<serde::de::IgnoredAny>(word).is_err() {
                    return Err(Self::bad());
                }
            }
        }
        self.s.get(from..self.i).ok_or_else(Self::bad)
    }
}

/// Whether this can be the name of a key of a `flattened`.
fn subfield(key: &str) -> Result<(), &'static str> {
    match key {
        "" => Err("field_extract path must not be empty"),
        k if k.contains(['[', ']']) => Err("field_extract path must be a literal flattened sub-field name. Brackets and array indices are not supported"),
        _ => Ok(()),
    }
}

fn json_extract(s: &str, path: &[Segment], written: &str) -> R {
    let gone = || illegal(format!("path [{written}] does not exist"));
    let mut j = Json { s, i: 0 };
    if j.peek().is_none() {
        return Err(illegal("empty JSON input"));
    }
    for step in path {
        match (j.peek().ok_or_else(Json::bad)?, step) {
            (b'{', Segment::Key(key)) => {
                j.i += 1;
                loop {
                    if j.peek() == Some(b'}') {
                        return Err(gone());
                    }
                    let name: String = crate::jsonin::from_str(j.quoted()?).map_err(|_| Json::bad())?;
                    j.expect(b':')?;
                    if name == *key {
                        break;
                    }
                    j.value()?;
                    if j.peek() == Some(b',') {
                        j.i += 1;
                    } else if j.peek() != Some(b'}') {
                        return Err(Json::bad());
                    }
                }
            }
            (b'[', Segment::Index(n)) => {
                let outside = || illegal("array index out of bounds");
                j.i += 1;
                if j.peek() == Some(b']') {
                    return Err(outside());
                }
                for _ in 0..*n {
                    j.value()?;
                    match j.peek() {
                        Some(b',') => j.i += 1,
                        Some(b']') => return Err(outside()),
                        _ => return Err(Json::bad()),
                    }
                }
            }
            _ => {
                j.value()?;
                return Err(gone());
            }
        }
    }
    let v = j.value()?;
    match v.as_bytes().first() {
        Some(b'"') => crate::jsonin::from_str(v).map(V::S).map_err(|_| Json::bad()),
        Some(b'n') => Ok(V::Null),
        _ => keyword(v),
    }
}

// ---------------------------------------------------------------- dates and addresses

fn truncated(unit: time::Unit, v: &V, ty: Ty) -> R {
    let ms = instant(v, ty).0;
    let down = with_zone(|z| unit.floor(ms, z));
    match ty {
        DateNanos => time::nanos_of(down).map(V::I).map_err(illegal),
        _ => Ok(V::I(down)),
    }
}

/// An instant as milliseconds and the nanoseconds past them.
pub(super) fn instant(v: &V, ty: Ty) -> (i64, i64) {
    let i = int(v);
    match ty {
        DateNanos => (i.div_euclid(1_000_000), i.rem_euclid(1_000_000)),
        _ => (i, 0),
    }
}

fn date_format(format: Option<&str>, v: &V, ty: Ty) -> String {
    let (ms, nano) = instant(v, ty);
    let format = format.unwrap_or("strict_date_optional_time");
    // (the digits past the millisecond are not kept by what writes a date)
    if nano != 0 && !format.contains('\'') && format.contains("SSSS") {
        crate::memgov::raise(unsupported(
            "[date_format] of a [date_nanos] with more than three digits of a second",
        ));
    }
    if ty == DateNanos && format.ends_with("_nanos") {
        return with_zone(|z| time::nanos_text(int(v), z));
    }
    with_zone(|z| crate::datemath::format_date(Some(format), ms, z))
}

fn range_within(inner: &V, outer: &V) -> bool {
    match (inner, outer) {
        (V::R(f1, t1), V::R(f2, t2)) => f1 >= f2 && t1 <= t2,
        (V::I(x), V::R(from, to)) => (from..to).contains(&x),
        (V::I(x), V::I(y)) => x == y,
        (V::R(from, to), V::I(x)) => from == x && to == &(x + 1),
        _ => false,
    }
}

fn network(s: &str) -> Result<(crate::ip::Addr, crate::ip::Addr), Thrown> {
    if s.contains('/') {
        return crate::ip::cidr(s).map_err(illegal);
    }
    crate::ip::parse(s)
        .map(|a| (a, a))
        .ok_or_else(|| illegal(format!("'{s}' is not an IP string literal.")))
}

fn cidr_match(c: &Call, a: &[V]) -> R {
    match &a[0] {
        V::Null => return Ok(V::Null),
        V::M(_) => return Err(many_values()),
        _ => {}
    }
    let ip = crate::ip::key_addr(text(&a[0])).unwrap_or_default();
    if let Ready::Networks(all) = &c.ready {
        crate::util::paced(1 + all.len() / 16);
        return Ok(V::B(all.iter().any(|(from, to)| *from <= ip && ip <= *to)));
    }
    for v in &a[1..] {
        match v {
            V::Null => return Ok(V::Null),
            V::M(_) => return Err(many_values()),
            _ => {}
        }
    }
    for v in &a[1..] {
        let (from, to) = network(text(v)).unwrap_or_else(|t| crate::memgov::raise(EsError::illegal(t.1)));
        if from <= ip && ip <= to {
            return Ok(V::B(true));
        }
    }
    Ok(V::B(false))
}

/// Whether the function makes one type of another, which it can do for each type a field has.
pub(super) fn converts(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name.starts_with("to_")
        && !matches!(
            name.as_str(),
            "to_lower" | "to_upper" | "to_base64" | "to_dateperiod" | "to_timeduration" | "to_range"
        )
}
