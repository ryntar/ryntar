//! The range field types: `integer_range`, `long_range`, `float_range`, `double_range`, `date_range`,
//! `ip_range`.
//!
//! A range is kept as its two inclusive bounds in two columns of the field: `col` holds the lower bound,
//! `col + 1` the upper one. Exclusive bounds are made inclusive when the value is read, the way Elasticsearch
//! does (`gt 5` of an integer range is stored as `6`). Numeric and date bounds live in integer columns —
//! floating-point bounds as integers that order like the numbers they stand for, `-0.0` below `+0.0` — and
//! addresses in keyword columns as `ip` keys, so every comparison is a comparison of column values.
//!
//! A document with several ranges keeps the smallest in the columns and the others in the multi-value
//! structures of the two columns, pair by pair: the n-th further value of the lower column and the n-th of
//! the upper one are one range.
//!
//! Queries compare a requested range with the stored ones by `relation`: `intersects`, `within`, `contains`.
use crate::btree::BTreeMap;
use crate::datemath::DateOpts;
use crate::error::{EsError, EsResult};
use crate::index::{Dv, MultiCol, MvVals, ParsedDoc, SegState, Val};
use crate::mapping::{FType, FieldDef};
use rdb_common::sync::Arc;
use rdb_engine::scan::Pred;
use rdb_engine::schema::Value;
use roaring::RoaringBitmap;
use serde_json::{Map, Value as J};

const DEFAULT_DATE_FORMAT: &str = "strict_date_optional_time||epoch_millis";

/// What the bounds of a range field are.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub enum RangeKind {
    Integer,
    Long,
    Float,
    Double,
    Date { format: String },
    Ip,
}

/// How a stored range has to stand to the range of a query for the document to match.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Relation {
    #[default]
    Intersects,
    Within,
    Contains,
}

impl Relation {
    /// `relation` of a range query.
    pub fn parse(name: &str) -> EsResult<Relation> {
        match name.to_lowercase().as_str() {
            "intersects" => Ok(Relation::Intersects),
            "within" => Ok(Relation::Within),
            "contains" => Ok(Relation::Contains),
            "disjoint" => Err(EsError::illegal("[range] query does not support relation [disjoint]")),
            _ => Err(EsError::illegal(format!("{name} is not a valid relation"))),
        }
    }
}

/// A bound in its stored form: a number of an integer column, or an address.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Pt {
    N(i64),
    A(u128),
}

/// A floating-point bound as the integer it is stored as: integers order like the numbers, `-0.0` below `+0.0`.
pub fn float_key(f: f64) -> i64 {
    let b = f.to_bits() as i64;
    if b < 0 {
        b ^ i64::MAX
    } else {
        b
    }
}

/// The number a stored floating-point bound stands for.
pub fn key_float(k: i64) -> f64 {
    f64::from_bits((if k < 0 { k ^ i64::MAX } else { k }) as u64)
}

static LONG_COLUMN: FType = FType::Long;
static IP_COLUMN: FType = FType::Ip;

impl RangeKind {
    /// The kind a mapping type name stands for.
    pub fn of_type(name: &str, format: impl FnOnce() -> String) -> Option<RangeKind> {
        Some(match name {
            "integer_range" => RangeKind::Integer,
            "long_range" => RangeKind::Long,
            "float_range" => RangeKind::Float,
            "double_range" => RangeKind::Double,
            "date_range" => RangeKind::Date { format: format() },
            "ip_range" => RangeKind::Ip,
            _ => return None,
        })
    }

    pub fn name(&self) -> &'static str {
        match self {
            RangeKind::Integer => "integer_range",
            RangeKind::Long => "long_range",
            RangeKind::Float => "float_range",
            RangeKind::Double => "double_range",
            RangeKind::Date { .. } => "date_range",
            RangeKind::Ip => "ip_range",
        }
    }

    /// The type each of the two columns is stored as.
    pub fn column_type(&self) -> &'static FType {
        match self {
            RangeKind::Ip => &IP_COLUMN,
            _ => &LONG_COLUMN,
        }
    }

    fn is_float(&self) -> bool {
        matches!(self, RangeKind::Float | RangeKind::Double)
    }

    /// The bounds of a range that is open at both ends.
    fn limits(&self) -> (Pt, Pt) {
        match self {
            RangeKind::Integer => (Pt::N(i32::MIN as i64), Pt::N(i32::MAX as i64)),
            RangeKind::Long | RangeKind::Date { .. } => (Pt::N(i64::MIN), Pt::N(i64::MAX)),
            RangeKind::Float | RangeKind::Double => {
                (Pt::N(float_key(f64::NEG_INFINITY)), Pt::N(float_key(f64::INFINITY)))
            }
            RangeKind::Ip => (Pt::A(0), Pt::A(u128::MAX)),
        }
    }

    /// The next value above (`up`) or below a bound: what an exclusive bound becomes. Integers wrap around
    /// and floating-point numbers step over the zeros, as in Elasticsearch; addresses have a first and a last.
    fn step(&self, p: Pt, up: bool) -> Result<Pt, String> {
        Ok(match (self, p) {
            (RangeKind::Integer, Pt::N(x)) => {
                let x = x as i32;
                Pt::N(if up { x.wrapping_add(1) } else { x.wrapping_sub(1) } as i64)
            }
            (RangeKind::Float, Pt::N(k)) => {
                let x = key_float(k) as f32;
                Pt::N(float_key(if up { x.next_up() } else { x.next_down() } as f64))
            }
            (RangeKind::Double, Pt::N(k)) => {
                let x = key_float(k);
                Pt::N(float_key(if up { x.next_up() } else { x.next_down() }))
            }
            (_, Pt::N(x)) => Pt::N(if up { x.wrapping_add(1) } else { x.wrapping_sub(1) }),
            (_, Pt::A(a)) => match if up { a.checked_add(1) } else { a.checked_sub(1) } {
                Some(next) => Pt::A(next),
                None if up => {
                    return Err(
                        "Overflow: there is no greater InetAddress than ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff".into(),
                    )
                }
                None => return Err("Underflow: there is no smaller InetAddress than 0:0:0:0:0:0:0:0".into()),
            },
        })
    }

    /// A stored bound as text, for messages.
    fn text(&self, p: Pt) -> String {
        match (self, p) {
            (k, Pt::N(x)) if k.is_float() => key_float(x).to_string(),
            (_, Pt::N(x)) => x.to_string(),
            (_, Pt::A(a)) => format!("/{}", crate::ip::format(&a.to_be_bytes())),
        }
    }

    fn date_opts(&self, now: i64) -> DateOpts {
        DateOpts {
            format: match self {
                RangeKind::Date { format } if format != DEFAULT_DATE_FORMAT => Some(format.clone()),
                _ => None,
            },
            zone: crate::tz::Zone::UTC,
            now,
            // (an older version took a number for milliseconds, or seconds where all formats are)
            texts: !crate::memgov::is_acknowledged()
                || matches!(self, RangeKind::Date { format } if format.split("||").all(|p| p.trim() == "epoch_second")),
        }
    }
}

/// The text of a scalar the way a JSON parser hands it over as a string.
fn scalar_text(v: &J) -> Option<String> {
    match v {
        J::String(s) => Some(s.clone()),
        J::Number(n) if n.is_f64() => n.as_f64().map(crate::util_fmt::java_double_string),
        J::Number(n) => Some(n.to_string()),
        J::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

// ------------------------------------------------------------------ bounds of documents

/// A whole number of a document. With `coerce` strings are read as numbers and fractions are cut off.
fn doc_integer(v: &J, coerce: bool, min: i64, max: i64, type_name: &str) -> Result<i64, String> {
    let from_float = |f: f64, text: &dyn std::fmt::Display| -> Result<i64, String> {
        // (the largest long is not a double: the bound above is the first number out of range)
        if !f.is_finite() || f < min as f64 || f >= max as f64 + 1.0 {
            return Err(format!("Value [{text}] is out of range for {type_name}"));
        }
        if f.fract() != 0.0 && !coerce {
            return Err(format!("{text} cannot be converted to {type_name} without data loss"));
        }
        Ok((f.trunc() as i64).clamp(min, max))
    };
    match v {
        J::Number(n) => match n.as_i64() {
            Some(x) if x >= min && x <= max => Ok(x),
            Some(x) => Err(format!("Numeric value ({x}) out of range of {type_name}")),
            None if n.is_u64() => Err(format!("Numeric value ({n}) out of range of {type_name}")),
            None => from_float(n.as_f64().unwrap_or(f64::NAN), n),
        },
        J::String(_) if !coerce => Err(format!("{type_name} value passed as String")),
        J::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                return Err("empty String".into());
            }
            match t.parse::<i64>() {
                Ok(x) if x >= min && x <= max => Ok(x),
                Ok(_) => Err(format!("Value [{t}] is out of range for {type_name}")),
                Err(_) => match t.parse::<f64>() {
                    Ok(f) => from_float(f, &t),
                    Err(_) => Err(format!("For input string: \"{t}\"")),
                },
            }
        }
        _ => Err("Current token not numeric, can not use numeric value accessors".into()),
    }
}

/// A floating-point number of a document or a query (`single` — it is kept in single precision).
fn finite_float(v: &J, strings: bool, single: bool) -> Result<f64, String> {
    let type_name = if single { "float" } else { "double" };
    let f = match v {
        J::Number(n) => n.as_f64().unwrap_or(f64::NAN),
        J::String(_) if !strings => {
            return Err(format!(
                "{} value passed as String",
                if single { "Float" } else { "Double" }
            ))
        }
        J::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                return Err("empty String".into());
            }
            t.parse::<f64>().map_err(|_| {
                let number = t
                    .trim_start_matches(['+', '-'])
                    .split(|c: char| !c.is_ascii_digit() && c != '.');
                match number.take(1).any(|n| n.matches('.').count() > 1) {
                    true => "multiple points".into(),
                    false => format!("For input string: \"{t}\""),
                }
            })?
        }
        J::Bool(b) if strings => return Err(format!("For input string: \"{b}\"")),
        _ => return Err("Current token not numeric, can not use numeric value accessors".into()),
    };
    let f = if single { f as f32 as f64 } else { f };
    if !f.is_finite() {
        let shown = if f.is_nan() {
            "NaN"
        } else if f > 0.0 {
            "Infinity"
        } else {
            "-Infinity"
        };
        return Err(format!("[{type_name}] supports only finite values, but got [{shown}]"));
    }
    Ok(f)
}

/// A date of a document: the field's format, date math without `now`.
fn doc_date(v: &J, round_up: bool, opts: &DateOpts) -> Result<i64, String> {
    let text = scalar_text(v).ok_or("Current token is not a date")?;
    if text.trim_start().starts_with("now") {
        return Err("could not read the current timestamp: now is not used at indexing time".into());
    }
    if v.is_boolean() {
        return Err(format!("failed to parse date field [{text}]"));
    }
    crate::datemath::resolve(v, round_up, opts)
}

fn doc_address(v: &J) -> Result<u128, String> {
    let text = scalar_text(v).ok_or("Current token is not an address")?;
    crate::ip::parse(&text)
        .map(u128::from_be_bytes)
        .ok_or_else(|| crate::ip::not_literal(&text))
}

/// One bound of a document's range, as written (before an exclusive bound is stepped).
fn doc_point(kind: &RangeKind, coerce: bool, v: &J, round_up: bool, opts: &DateOpts) -> Result<Pt, String> {
    Ok(match kind {
        RangeKind::Integer => Pt::N(doc_integer(v, coerce, i32::MIN as i64, i32::MAX as i64, "Integer")?),
        RangeKind::Long => Pt::N(doc_integer(v, coerce, i64::MIN, i64::MAX, "Long")?),
        RangeKind::Float => Pt::N(float_key(finite_float(v, coerce, true)?)),
        RangeKind::Double => Pt::N(float_key(finite_float(v, coerce, false)?)),
        RangeKind::Date { .. } => Pt::N(doc_date(v, round_up, opts)?),
        RangeKind::Ip => Pt::A(doc_address(v)?),
    })
}

/// The range a document value stands for, as inclusive bounds: an object of `gt` / `gte` / `lt` / `lte`, or
/// for `ip_range` a block in CIDR notation. As in Elasticsearch, the keys are read in order and a later key of
/// a side replaces an earlier one; a `null` changes nothing, except that a side no key gives a bound — it
/// stays at the end of the type — is stepped inwards when its last key is exclusive.
pub fn parse_value(kind: &RangeKind, coerce: bool, v: &J) -> Result<(Pt, Pt), String> {
    let (mut lo, mut hi) = kind.limits();
    match v {
        J::Object(o) => {
            let opts = kind.date_opts(0);
            // whether a key gave the side a bound, and whether the last key of the side was exclusive
            let (mut lo_given, mut hi_given) = (false, false);
            let (mut lo_open, mut hi_open) = (false, false);
            for (key, x) in o {
                let (lower, inclusive) = match key.as_str() {
                    "gt" => (true, false),
                    "gte" => (true, true),
                    "lt" => (false, false),
                    "lte" => (false, true),
                    other => return Err(format!("unknown parameter [{other}]")),
                };
                if lower {
                    lo_open = !inclusive;
                } else {
                    hi_open = !inclusive;
                }
                if x.is_null() {
                    continue;
                }
                // an incomplete date rounds towards the inside of the range for exclusive bounds
                let p = doc_point(kind, coerce, x, lower != inclusive, &opts)?;
                let p = if inclusive { p } else { kind.step(p, lower)? };
                if lower {
                    (lo, lo_given) = (p, true);
                } else {
                    (hi, hi_given) = (p, true);
                }
            }
            if lo_open && !lo_given {
                lo = kind.step(lo, true)?;
            }
            if hi_open && !hi_given {
                hi = kind.step(hi, false)?;
            }
        }
        J::String(s) if matches!(kind, RangeKind::Ip) => {
            let (a, b) = crate::ip::cidr(s)?;
            lo = Pt::A(u128::from_be_bytes(a));
            hi = Pt::A(u128::from_be_bytes(b));
        }
        _ => return Err("expected an object".into()),
    }
    if lo > hi {
        return Err(format!(
            "min value ({}) is greater than max value ({})",
            kind.text(lo),
            kind.text(hi)
        ));
    }
    Ok((lo, hi))
}

/// A range as `stored_fields` print it: its bounds as they were given, `[1 : 5)`.
pub(crate) fn stored(kind: &RangeKind, coerce: bool, v: &J) -> Option<String> {
    let (lo, hi) = parse_value(kind, coerce, v).ok()?;
    let (mut lo, mut hi, mut open) = (lo, hi, (false, false));
    if let J::Object(o) = v {
        let opts = kind.date_opts(0);
        let all = kind.limits();
        (lo, hi) = all;
        for (key, x) in o {
            let (lower, inclusive) = (key.starts_with('g'), key.ends_with('e'));
            let p = match x.is_null() {
                true => None,
                false => Some(doc_point(kind, coerce, x, lower != inclusive, &opts).ok()?),
            };
            match lower {
                true => (lo, open.0) = (p.unwrap_or(lo), !inclusive),
                false => (hi, open.1) = (p.unwrap_or(hi), !inclusive),
            }
        }
    }
    let text = |p: Pt| match (kind, p) {
        (RangeKind::Float, Pt::N(k)) => {
            let x = crate::util_fmt::float_digits(key_float(k) as f32);
            crate::util_fmt::java_double_string(x)
        }
        (RangeKind::Double, Pt::N(k)) => crate::util_fmt::java_double_string(key_float(k)),
        (_, Pt::N(x)) => x.to_string(),
        (_, Pt::A(a)) => crate::ip::format(&a.to_be_bytes()),
    };
    let ends = (if open.0 { '(' } else { '[' }, if open.1 { ')' } else { ']' });
    Some(format!("{}{} : {}{}", ends.0, text(lo), text(hi), ends.1))
}

fn column_val(p: Pt) -> Val {
    match p {
        Pt::N(x) => Val::I(x),
        Pt::A(a) => Val::S(crate::ip::key(&a.to_be_bytes())),
    }
}

/// Indexes the value of a range field: one range, or an array of them. Each range enters the document as
/// one [`Val::Range`], which [`split_columns`] spreads over the two columns once the document is complete.
#[cold]
#[inline(never)]
pub fn index_value(f: &FieldDef, kind: &RangeKind, v: &J, has_subfields: bool, out: &mut ParsedDoc) -> EsResult<()> {
    fn leaves<'a>(v: &'a J, out: &mut Vec<&'a J>) {
        match v {
            J::Array(a) => a.iter().for_each(|x| leaves(x, out)),
            J::Null => {}
            x => out.push(x),
        }
    }
    let mut values = Vec::new();
    leaves(v, &mut values);
    if values.is_empty() {
        return Ok(());
    }
    if !f.copy_to.is_empty() {
        return Err(crate::index::no_copy(f, v));
    }
    if has_subfields {
        // a multi-field would have to read the range as a value of its own type, as in Elasticsearch
        return Err(EsError::document_parsing(format!(
            "[1:1] failed to parse the multi-fields of field [{}] of type [{}] in document: a range is not a value \
             they can index",
            f.path,
            kind.name()
        )));
    }
    let coerce = !f.strict;
    // (the caller has counted the elements of the outer list)
    let more = values.len().saturating_sub(v.as_array().map_or(0, Vec::len));
    out.hold(more * 4 * std::mem::size_of::<Val>())?;
    let mut ranges = Vec::with_capacity(values.len());
    for x in values {
        let r = parse_value(kind, coerce, x).map_err(|reason| {
            EsError::document_parsing(format!(
                "[1:1] failed to parse field [{}] of type [{}] in document: {reason}",
                f.path,
                kind.name()
            ))
        })?;
        ranges.push(r);
    }
    // a document holds a set of ranges, ordered by their bounds
    ranges.sort_unstable();
    ranges.dedup();
    for (i, (lo, hi)) in ranges.into_iter().enumerate() {
        let val = Val::Range(Box::new([column_val(lo), column_val(hi)]));
        if i == 0 {
            out.vals.push((f.col, val));
        } else {
            out.extra.push((f.col, val));
        }
    }
    out.ranges = true;
    Ok(())
}

/// Replaces every [`Val::Range`] of a parsed document by its two bounds in the two columns of the field. The
/// further ranges of a field stay in the order they are in, so the bounds of the two columns pair up.
#[cold]
#[inline(never)]
pub fn split_columns(doc: &mut ParsedDoc) {
    for list in [&mut doc.vals, &mut doc.extra] {
        if !list.iter().any(|(_, v)| matches!(v, Val::Range(_))) {
            continue;
        }
        for (col, v) in std::mem::take(list) {
            match v {
                Val::Range(bounds) => {
                    let [lo, hi] = *bounds;
                    list.push((col, lo));
                    list.push((col + 1, hi));
                }
                v => list.push((col, v)),
            }
        }
    }
}

/// The definitions the two columns of a range field are written by: plain fields of the column type.
#[cold]
#[inline(never)]
pub fn push_column_defs(f: &FieldDef, kind: &RangeKind, out: &mut Vec<FieldDef>) {
    for k in 0..2 {
        let mut d = f.clone();
        d.ty = kind.column_type().clone();
        d.col = f.col + k;
        out.push(d);
    }
}

// ------------------------------------------------------------------ mapping

/// Checks the parameters of a range field and drops from the printed definition those `_mapping` of
/// Elasticsearch does not print: the ones left at their default (`coerce` is printed whenever it is given).
pub fn mapping_options(
    path: &str,
    kind: &RangeKind,
    given: &Map<String, J>,
    extra: &mut BTreeMap<String, J>,
) -> EsResult<()> {
    let is_date = matches!(kind, RangeKind::Date { .. });
    for (k, x) in given {
        let default = match k.as_str() {
            "type" | "fields" | "meta" | "synthetic_source_keep" => continue,
            "copy_to" => {
                // printed as a list
                if let J::String(target) = x {
                    extra.insert(k.clone(), J::Array(vec![J::String(target.clone())]));
                }
                continue;
            }
            "format" if is_date => continue,
            "locale" if is_date => continue,
            "locale" => {
                extra.remove(k);
                continue;
            }
            "format" => {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: field [{path}] of type [range] should not define a dateTimeFormatter \
                     unless it is a DATE type"
                )))
            }
            "coerce" => None,
            "index" | "doc_values" => Some(true),
            "store" => Some(false),
            "boost" => {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: Unknown parameter [boost] on mapper [{path}]"
                )))
            }
            _ => {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: unknown parameter [{k}] on mapper [{path}] of type [{}]",
                    kind.name()
                )))
            }
        };
        // booleans may be given as strings
        let value = match x {
            J::Bool(b) => *b,
            J::String(s) if s == "true" => true,
            J::String(s) if s == "false" => false,
            other => {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: Failed to parse value [{}] as only [true] or [false] are allowed.",
                    crate::ip::value_text(other)
                )))
            }
        };
        if default == Some(value) {
            extra.remove(k);
        } else {
            extra.insert(k.clone(), J::Bool(value));
        }
    }
    Ok(())
}

fn disabled(f: &FieldDef, option: &str) -> bool {
    f.extra.get(option) == Some(&J::Bool(false))
}

// ------------------------------------------------------------------ queries

fn query_error(reason: impl std::fmt::Display) -> EsError {
    EsError::new(
        400,
        "query_shard_exception",
        format!("failed to create query: {reason}"),
    )
}

/// A whole number of a query: fractions and values outside the type are refused.
fn query_integer(v: &J, min: i64, max: i64, type_name: &str) -> Result<i64, String> {
    let text = scalar_text(v).ok_or("Current token is not a number")?;
    let out_of_range = || format!("Value [{text}] is out of range for {type_name}");
    if let J::Number(n) = v {
        if let Some(x) = n.as_i64() {
            return if x >= min && x <= max {
                Ok(x)
            } else {
                Err(out_of_range())
            };
        }
        if n.is_u64() {
            return Err(out_of_range());
        }
    }
    let t = text.trim();
    if t.is_empty() {
        return Err("empty String".into());
    }
    if let Ok(x) = t.parse::<i64>() {
        return if x >= min && x <= max {
            Ok(x)
        } else {
            Err(out_of_range())
        };
    }
    let f: f64 = t.parse().map_err(|_| format!("For input string: \"{text}\""))?;
    if f.is_nan() || f < min as f64 || f > max as f64 || (f == max as f64 && max == i64::MAX) {
        return Err(out_of_range());
    }
    if f.fract() != 0.0 {
        return Err(format!("Value [{text}] has a decimal part"));
    }
    Ok(f as i64)
}

/// One bound of a query's range (before an exclusive bound is stepped).
fn query_point(kind: &RangeKind, v: &J, round_up: bool, date: &DateOpts) -> EsResult<Pt> {
    Ok(match kind {
        RangeKind::Integer => {
            Pt::N(query_integer(v, i32::MIN as i64, i32::MAX as i64, "an integer").map_err(query_error)?)
        }
        RangeKind::Long => Pt::N(query_integer(v, i64::MIN, i64::MAX, "a long").map_err(query_error)?),
        RangeKind::Float => Pt::N(float_key(finite_float(v, true, true).map_err(query_error)?)),
        RangeKind::Double => Pt::N(float_key(finite_float(v, true, false).map_err(query_error)?)),
        RangeKind::Date { format } => {
            // without a `format` of its own the query reads dates as the field does
            let opts = DateOpts {
                format: date.format.clone().or_else(|| Some(format.clone())),
                texts: true,
                ..date.clone()
            };
            Pt::N(crate::datemath::resolve(v, round_up, &opts).map_err(crate::datemath::no_date)?)
        }
        RangeKind::Ip => Pt::A(u128::from_be_bytes(crate::ip::value_addr(v).map_err(query_error)?)),
    })
}

/// The inclusive range a query asks about; `None` when it is empty (exclusive bounds that leave nothing
/// between them). Bounds are `(value, inclusive)`; a missing one leaves the side open.
fn query_range(
    f: &FieldDef,
    kind: &RangeKind,
    lo: Option<(&J, bool)>,
    hi: Option<(&J, bool)>,
    date: &DateOpts,
) -> EsResult<Option<(Pt, Pt)>> {
    if disabled(f, "index") {
        return Err(query_error(format!(
            "Cannot search on field [{}] since it is not indexed.",
            f.path
        )));
    }
    let (min, max) = kind.limits();
    let from = match lo {
        Some((v, inclusive)) => query_point(kind, v, !inclusive, date)?,
        None => min,
    };
    let to = match hi {
        Some((v, inclusive)) => query_point(kind, v, inclusive, date)?,
        None => max,
    };
    if from > to {
        return Err(query_error(format!(
            "Range query `from` value ({}) is greater than `to` value ({})",
            kind.text(from),
            kind.text(to)
        )));
    }
    let from = match lo {
        Some((_, false)) => kind.step(from, true).map_err(query_error)?,
        _ => from,
    };
    let to = match hi {
        Some((_, false)) => kind.step(to, false).map_err(query_error)?,
        _ => to,
    };
    Ok((from <= to).then_some((from, to)))
}

/// Whether a word of a query string can be searched in the field: it is a value of the bounds' type, and
/// the field is indexed.
#[cold]
#[inline(never)]
pub fn fits(f: &FieldDef, kind: &RangeKind, word: &str, date: &DateOpts) -> bool {
    !disabled(f, "index") && query_point(kind, &J::String(word.into()), false, date).is_ok()
}

fn column_value(p: Pt) -> Value {
    match p {
        Pt::N(x) => Value::I64(x),
        Pt::A(a) => Value::Str(crate::ip::key(&a.to_be_bytes()).into_bytes()),
    }
}

#[inline]
fn related(rel: Relation, (lo, hi): (Pt, Pt), (from, to): (Pt, Pt)) -> bool {
    match rel {
        Relation::Intersects => lo <= to && hi >= from,
        Relation::Within => lo >= from && hi <= to,
        Relation::Contains => lo <= from && hi >= to,
    }
}

/// The two columns of a range field in one segment, with the further ranges of multi-valued rows.
pub struct RangeCols {
    lo: Arc<Dv>,
    hi: Arc<Dv>,
    multi: Option<(Arc<MultiCol>, Arc<MultiCol>)>,
}

impl RangeCols {
    pub fn open(st: &SegState, f: &FieldDef) -> EsResult<RangeCols> {
        let multi = match (st.seg.multi.get(&f.col), st.seg.multi.get(&(f.col + 1))) {
            (Some(a), Some(b)) => Some((a.clone(), b.clone())),
            _ => None,
        };
        Ok(RangeCols {
            lo: st.seg.dv(f.col)?,
            hi: st.seg.dv(f.col + 1)?,
            multi,
        })
    }

    fn first(dv: &Dv, row: usize) -> Option<Pt> {
        match dv {
            Dv::I { vals, .. } if dv.has(row) => Some(Pt::N(vals[row])),
            Dv::K { .. } => Self::address(dv.str(row)?),
            _ => None,
        }
    }

    fn address(key: &str) -> Option<Pt> {
        crate::ip::key_addr(key).map(|a| Pt::A(u128::from_be_bytes(a)))
    }

    fn further(m: &MultiCol, dv: &Dv, i: usize) -> Option<Pt> {
        match (m.vals(), dv) {
            (MvVals::I(v), _) => Some(Pt::N(v.get(i))),
            (MvVals::K(codes), Dv::K { dict, .. }) => Self::address(dict.get(codes.get(i) as usize)?),
            _ => None,
        }
    }

    /// Whether the row has a value.
    pub fn has(&self, row: u32) -> bool {
        self.lo.has(row as usize)
    }

    /// Calls `each` with every range of the row, in the order of their bounds.
    pub fn for_each(&self, row: u32, mut each: impl FnMut(Pt, Pt)) {
        let r = row as usize;
        let (Some(lo), Some(hi)) = (Self::first(&self.lo, r), Self::first(&self.hi, r)) else {
            return;
        };
        each(lo, hi);
        if let Some((ml, mh)) = &self.multi {
            for i in ml.range(row) {
                if let (Some(lo), Some(hi)) = (Self::further(ml, &self.lo, i), Self::further(mh, &self.hi, i)) {
                    each(lo, hi);
                }
            }
        }
    }

    /// Rows one of whose further ranges stands in `rel` to the range of a query.
    fn further_matching(&self, rel: Relation, query: (Pt, Pt)) -> RoaringBitmap {
        let mut out = RoaringBitmap::new();
        let Some((ml, mh)) = &self.multi else { return out };
        for (row, range) in ml.iter() {
            crate::util::paced(range.len().max(1));
            let hit =
                range.into_iter().any(
                    |i| match (Self::further(ml, &self.lo, i), Self::further(mh, &self.hi, i)) {
                        (Some(lo), Some(hi)) => related(rel, (lo, hi), query),
                        _ => false,
                    },
                );
            if hit {
                out.push(row);
            }
        }
        out
    }
}

/// Rows of a segment with a range that stands in `rel` to the inclusive range `query`.
fn matching(st: &SegState, f: &FieldDef, rel: Relation, query: (Pt, Pt)) -> EsResult<RoaringBitmap> {
    let (from, to) = (column_value(query.0), column_value(query.1));
    let at_least = |col: u32, v: Value| Pred::range(col, Some((v, true)), None);
    let at_most = |col: u32, v: Value| Pred::range(col, None, Some((v, true)));
    let (lower, upper) = (f.col, f.col + 1);
    let pred = Pred::And(match rel {
        Relation::Intersects => vec![at_most(lower, to), at_least(upper, from)],
        Relation::Within => vec![at_least(lower, from), at_most(upper, to)],
        Relation::Contains => vec![at_most(lower, from), at_least(upper, to)],
    });
    st.seg.reads(lower, crate::usage::DOC_VALUES);
    let mut docs = st.view().filter(&pred).map_err(EsError::from)?;
    // the columns hold the first range of every row; the further ones are compared pair by pair
    if st.seg.multi.contains_key(&lower) {
        let mut extra = RangeCols::open(st, f)?.further_matching(rel, query);
        if let Some(d) = &st.deletes {
            extra -= &**d;
        }
        docs |= extra;
    }
    Ok(docs)
}

/// A `range` query on a range field. Bounds are `(value, inclusive)`.
#[cold]
#[inline(never)]
pub fn range_docs(
    st: &SegState,
    f: &FieldDef,
    kind: &RangeKind,
    lo: Option<(&J, bool)>,
    hi: Option<(&J, bool)>,
    rel: Relation,
    date: &DateOpts,
) -> EsResult<RoaringBitmap> {
    let query = query_range(f, kind, lo, hi, date)?;
    if lo.is_none() && hi.is_none() {
        // without bounds the query asks for the documents that have a value, whatever the relation
        st.seg.reads(f.col, crate::usage::DOC_VALUES);
        return st.view().filter(&Pred::Exists(f.col)).map_err(EsError::from);
    }
    match query {
        Some(query) => matching(st, f, rel, query),
        None => Ok(RoaringBitmap::new()),
    }
}

/// A `terms` (or, with one value, `term`) query on a range field: the documents with a range that holds one
/// of the values.
#[cold]
#[inline(never)]
pub fn terms_docs(st: &SegState, f: &FieldDef, kind: &RangeKind, values: &[&J]) -> EsResult<RoaringBitmap> {
    let date = DateOpts::new(None, None).map_err(EsError::illegal)?;
    let mut points: Vec<(Pt, Pt)> = Vec::with_capacity(values.len());
    for v in values {
        crate::util::paced(1);
        points.extend(query_range(f, kind, Some((v, true)), Some((v, true)), &date)?);
    }
    if let [one] = points[..] {
        return matching(st, f, Relation::Intersects, one);
    }
    // (a day of a date is a range, too) those that touch are one, so each range of a row is looked up among them
    points.sort_unstable();
    let mut apart: Vec<(Pt, Pt)> = Vec::with_capacity(points.len());
    for (from, to) in points {
        match apart.last_mut() {
            Some(last) if from <= last.1 => last.1 = last.1.max(to),
            _ => apart.push((from, to)),
        }
    }
    let mut docs = RoaringBitmap::new();
    if apart.is_empty() {
        return Ok(docs);
    }
    let cols = RangeCols::open(st, f)?;
    for row in 0..st.seg.rows {
        crate::util::paced(1);
        let mut hit = false;
        cols.for_each(row, |lo, hi| {
            let i = apart.partition_point(|p| p.1 < lo);
            hit |= apart.get(i).is_some_and(|p| p.0 <= hi);
        });
        if hit && st.live(row) {
            docs.push(row);
        }
    }
    Ok(docs)
}

// ------------------------------------------------------------------ what a range field refuses

/// The error of an operation that reads one value per document from a range field.
pub fn no_sort(field: &str) -> EsError {
    EsError::illegal(format!("Sorting by range field [{field}] is not supported"))
}

/// The error of an aggregation that does not take range fields.
pub fn no_such_agg(f: &FieldDef, agg: &str) -> EsError {
    EsError::illegal(format!(
        "Field [{}] of type [{}] is not supported for aggregation [{agg}]",
        f.path,
        f.ty.name()
    ))
}

/// Aggregations read doc values: a field mapped with `doc_values: false` has none.
pub fn check_doc_values(f: &FieldDef) -> EsResult<()> {
    if disabled(f, "doc_values") {
        return Err(EsError::illegal(format!(
            "Can't load fielddata on [{}] because fielddata is unsupported on fields of type [{}]. Use doc values \
             instead.",
            f.path,
            f.ty.name()
        )));
    }
    Ok(())
}

// ------------------------------------------------------------------ fields

/// `fields` (and `docvalue_fields`) of a range field for one hit, read from its `_source`: the values go to
/// `out`; those `fields` cannot present go to `ignored` as they are written.
#[cold]
#[inline(never)]
pub fn fetch(
    f: &FieldDef,
    kind: &RangeKind,
    src: &J,
    format: Option<&str>,
    doc_values: bool,
    out: &mut Map<String, J>,
    ignored: &mut Map<String, J>,
) -> EsResult<()> {
    let is_date = matches!(kind, RangeKind::Date { .. });
    if doc_values {
        if format.is_some() {
            return Err(EsError::illegal(format!(
                "Field [{}] of type [{}] does not support custom formats",
                f.path,
                kind.name()
            )));
        }
        check_doc_values(f)?;
    } else if format.is_some() && !is_date {
        // Elasticsearch fails here with an internal error: only date ranges have a formatter to derive from
        return Err(EsError::new(
            500,
            "null_pointer_exception",
            "Cannot invoke \"org.elasticsearch.common.time.DateFormatter.locale()\" because \"defaultFormatter\" is \
             null",
        ));
    }
    let mut values = Vec::new();
    crate::hitfields::source_values(src, &f.path, &mut values);
    if values.is_empty() {
        return Ok(());
    }
    if doc_values {
        if is_date {
            // as in Elasticsearch, which has no doc-value format for date ranges
            return Err(EsError::new(500, "unsupported_operation_exception", ""));
        }
        // Elasticsearch prints the internal binary encoding of the ranges as if it were text
        return Err(EsError::unsupported(format!(
            "docvalue_fields on field [{}] of type [{}]; use [fields]",
            f.path,
            kind.name()
        )));
    }
    let (mut shown, mut unread) = (Vec::new(), Vec::new());
    for v in values {
        match fetch_value(f, kind, v, format) {
            Some(x) => shown.push(x),
            None => unread.push(v.clone()),
        }
    }
    if !shown.is_empty() {
        out.insert(f.path.clone(), J::Array(shown));
    }
    if !unread.is_empty() {
        ignored.insert(f.path.clone(), J::Array(unread));
    }
    Ok(())
}

/// The error of a script that reads a range field from doc values.
pub fn no_script_values(field: &str) -> EsError {
    EsError::new(
        400,
        "script_exception",
        format!("runtime error: the values of range field [{field}] cannot be read by scripts"),
    )
}

/// The value of a range field for `fields`, read from `_source`: the object with every bound parsed and
/// printed by the field's type, or the CIDR block with its address in canonical form. `None` — the value
/// cannot be read (it is left out, as in Elasticsearch).
pub fn fetch_value(f: &FieldDef, kind: &RangeKind, v: &J, format: Option<&str>) -> Option<J> {
    let o = match v {
        J::Object(o) => o,
        J::String(s) if matches!(kind, RangeKind::Ip) => {
            let (address, prefix) = s.trim_end_matches('/').split_once('/')?;
            if crate::ip::cidr(s).is_err() {
                return None;
            }
            let prefix: i64 = prefix.parse().ok()?;
            return crate::ip::parse(address).map(|a| J::String(format!("{}/{prefix}", crate::ip::format(&a))));
        }
        _ => return None,
    };
    let coerce = !f.strict;
    let opts = kind.date_opts(0);
    // keys in the order Elasticsearch prints them (that of a Java hash map)
    let mut out = Map::new();
    for key in ["lt", "gte", "lte", "gt"] {
        let Some(x) = o.get(key) else { continue };
        let p = doc_point(kind, coerce, x, false, &opts).ok()?;
        let printed = match (kind, p) {
            (RangeKind::Date { format: mapped }, Pt::N(ms)) => {
                let pattern = format.or_else(|| mapped.split("||").next().map(str::trim));
                J::String(match pattern {
                    Some("epoch_millis") => ms.to_string(),
                    Some("strict_date_optional_time") | None => {
                        crate::datemath::format_date(None, ms, &crate::tz::Zone::UTC)
                    }
                    pattern => crate::datemath::format_date(pattern, ms, &crate::tz::Zone::UTC),
                })
            }
            (RangeKind::Float, Pt::N(k)) => {
                // single precision, printed the way a float prints
                let x = key_float(k) as f32;
                J::from(crate::util_fmt::float_digits(x))
            }
            (RangeKind::Double, Pt::N(k)) => J::from(key_float(k)),
            (_, Pt::N(x)) => J::from(x),
            (_, Pt::A(a)) => J::String(crate::ip::format(&a.to_be_bytes())),
        };
        out.insert(key.to_string(), printed);
    }
    Some(J::Object(out))
}

// ------------------------------------------------------------------ aggregations

impl RangeCols {
    /// The ranges of a row as one key: two rows have the same key when they hold the same set of ranges
    /// (what `cardinality` counts).
    pub fn row_key(&self, row: u32) -> Option<Arc<str>> {
        let mut key = String::new();
        self.for_each(row, |lo, hi| {
            use std::fmt::Write;
            let _ = match (lo, hi) {
                (Pt::N(a), Pt::N(b)) => write!(key, "{a:x}:{b:x};"),
                (Pt::A(a), Pt::A(b)) => write!(key, "{a:x}:{b:x};"),
                _ => Ok(()),
            };
        });
        (!key.is_empty()).then(|| Arc::from(key))
    }

    /// The ranges of a row as the numbers a histogram cuts into buckets.
    pub fn row_numbers(&self, kind: &RangeKind, row: u32, out: &mut Vec<(f64, f64)>) {
        let float = kind.is_float();
        self.for_each(row, |lo, hi| {
            if let (Pt::N(a), Pt::N(b)) = (lo, hi) {
                out.push(if float {
                    (key_float(a), key_float(b))
                } else {
                    (a as f64, b as f64)
                });
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn n(kind: &RangeKind, v: J) -> Result<(i64, i64), String> {
        parse_value(kind, true, &v).map(|(lo, hi)| match (lo, hi) {
            (Pt::N(a), Pt::N(b)) => (a, b),
            _ => panic!("not numbers"),
        })
    }

    fn date() -> RangeKind {
        RangeKind::Date {
            format: DEFAULT_DATE_FORMAT.into(),
        }
    }

    #[test]
    fn float_keys_order_like_the_numbers() {
        let xs = [
            f64::NEG_INFINITY,
            -1e300,
            -1.5,
            -f64::MIN_POSITIVE,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            2.5,
            1e300,
            f64::INFINITY,
        ];
        for w in xs.windows(2) {
            assert!(float_key(w[0]) < float_key(w[1]), "{} < {}", w[0], w[1]);
        }
        for x in xs {
            assert_eq!(key_float(float_key(x)).to_bits(), x.to_bits());
        }
    }

    #[test]
    fn integer_bounds_become_inclusive() {
        let k = RangeKind::Integer;
        assert_eq!(n(&k, json!({"gte": 1, "lte": 10})), Ok((1, 10)));
        assert_eq!(n(&k, json!({"gt": 5, "lt": 10})), Ok((6, 9)));
        assert_eq!(n(&k, json!({})), Ok((i32::MIN as i64, i32::MAX as i64)));
        assert_eq!(n(&k, json!({"gte": null, "lte": 5})), Ok((i32::MIN as i64, 5)));
        assert_eq!(
            n(&k, json!({"gt": null, "lt": null})),
            Ok((i32::MIN as i64 + 1, i32::MAX as i64 - 1))
        );
        // a null keeps the bound an earlier key has set
        assert_eq!(n(&k, json!({"gte": 5, "gt": null})), Ok((5, i32::MAX as i64)));
        assert_eq!(n(&k, json!({"gt": 5, "gte": null})), Ok((6, i32::MAX as i64)));
        assert_eq!(n(&k, json!({"lt": 9, "lte": null})), Ok((i32::MIN as i64, 8)));
        assert_eq!(n(&k, json!({"gte": 5, "gt": 7})), Ok((8, i32::MAX as i64)));
        // strings and fractions are coerced; the fraction is cut off
        assert_eq!(n(&k, json!({"gte": "5", "lte": " 20"})), Ok((5, 20)));
        assert_eq!(n(&k, json!({"gte": 1.5, "lte": "3.9"})), Ok((1, 3)));
        // an exclusive bound at the end of the type wraps around
        assert_eq!(n(&k, json!({"gt": i32::MAX})), Ok((i32::MIN as i64, i32::MAX as i64)));
        assert_eq!(n(&RangeKind::Long, json!({"lt": i64::MIN})), Ok((i64::MIN, i64::MAX)));
        // the later key of a side wins
        assert_eq!(
            n(&RangeKind::Long, json!({"lte": 5, "lt": 3, "gt": 0, "gte": 0})),
            Ok((0, 2))
        );
        assert_eq!(
            n(&RangeKind::Long, json!({"gte": 0, "gt": 0, "lt": 3, "lte": 5})),
            Ok((1, 5))
        );
    }

    #[test]
    fn malformed_ranges_are_refused() {
        let k = RangeKind::Integer;
        assert!(n(&k, json!({"gte": 10, "lte": 5}))
            .unwrap_err()
            .starts_with("min value (10)"));
        assert!(n(&k, json!({"gt": 5, "lt": 6}))
            .unwrap_err()
            .starts_with("min value (6)"));
        for bad in [
            json!(5),
            json!("1-5"),
            json!({"from": 1, "to": 5}),
            json!({"gte": 3000000000u64}),
            json!({"gte": true}),
            json!({"gte": [1]}),
            json!({"gte": ""}),
            json!({"gte": "abc"}),
        ] {
            assert!(n(&k, bad.clone()).is_err(), "{bad}");
        }
        assert!(n(&RangeKind::Long, json!({"gte": 1e30})).is_err());
        assert!(n(&RangeKind::Long, json!({"gte": "9223372036854775808"})).is_err());
        assert!(n(&RangeKind::Float, json!({"gte": 1e40})).is_err());
        assert!(n(&RangeKind::Double, json!({"gte": "NaN"})).is_err());
        // without coercion strings and fractions are errors
        assert!(parse_value(&RangeKind::Long, false, &json!({"gte": "5"})).is_err());
        assert!(parse_value(&RangeKind::Long, false, &json!({"gte": 5.5})).is_err());
        assert!(parse_value(&RangeKind::Float, false, &json!({"gte": "1.5"})).is_err());
        assert!(parse_value(&RangeKind::Float, false, &json!({"gte": 1})).is_ok());
    }

    #[test]
    fn float_bounds_step_to_the_next_number() {
        let (lo, hi) = n(&RangeKind::Float, json!({"gte": -1, "lt": 0})).unwrap();
        assert_eq!(key_float(lo), -1.0);
        assert_eq!(key_float(hi), (0.0f32).next_down() as f64);
        let (lo, hi) = n(&RangeKind::Double, json!({"gt": -0.0, "lte": "1e3"})).unwrap();
        assert_eq!(key_float(lo), f64::MIN_POSITIVE * f64::EPSILON);
        assert_eq!(key_float(hi), 1000.0);
        let (lo, hi) = n(&RangeKind::Float, json!({"gt": 3.4028235e38})).unwrap();
        assert_eq!((key_float(lo), key_float(hi)), (f64::INFINITY, f64::INFINITY));
    }

    #[test]
    fn date_bounds_round_by_their_side() {
        let day = 86_400_000;
        let jan1 = 1_577_836_800_000i64;
        assert_eq!(
            n(&date(), json!({"gte": "2020-01-01", "lte": "2020-01-01"})),
            Ok((jan1, jan1 + day - 1))
        );
        assert_eq!(
            n(&date(), json!({"gt": "2020-01-01", "lt": "2020-01-03"})),
            Ok((jan1 + day, jan1 + 2 * day - 1))
        );
        assert_eq!(
            n(&date(), json!({"gte": jan1, "lt": "2020-01-01||+1M"})),
            Ok((jan1, jan1 + 31 * day - 1))
        );
        assert!(n(&date(), json!({"gte": "now-1d"})).is_err());
        assert!(n(&date(), json!({"gte": true})).is_err());
        let custom = RangeKind::Date {
            format: "yyyy-MM-dd".into(),
        };
        assert!(n(&custom, json!({"gte": "2020/01/01"})).is_err());
        assert!(n(&custom, json!({"gte": 5})).is_err());
    }

    #[test]
    fn address_ranges() {
        let a = |s: &str| Pt::A(u128::from_be_bytes(crate::ip::parse(s).unwrap()));
        let k = RangeKind::Ip;
        assert_eq!(
            parse_value(&k, true, &json!("10.0.0.0/8")),
            Ok((a("10.0.0.0"), a("10.255.255.255")))
        );
        assert_eq!(
            parse_value(&k, true, &json!({"gt": "10.0.0.1", "lt": "10.0.0.9"})),
            Ok((a("10.0.0.2"), a("10.0.0.8")))
        );
        assert_eq!(
            parse_value(&k, true, &json!({"lt": "0.0.0.0"})),
            Ok((Pt::A(0), a("::fffe:ffff:ffff")))
        );
        for bad in [
            json!("10.0.0.1"),
            json!("10.0.0.1/40"),
            json!({"gte": "10.0.0.9", "lte": "10.0.0.1"}),
            json!({"gte": "10.0.0.0/8"}),
            json!({"gt": "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"}),
            json!({"lt": "::"}),
            json!({"gte": 5}),
        ] {
            assert!(parse_value(&k, true, &bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn relations() {
        let r = |a: i64, b: i64| (Pt::N(a), Pt::N(b));
        assert!(related(Relation::Intersects, r(1, 10), r(10, 20)));
        assert!(!related(Relation::Intersects, r(1, 10), r(11, 20)));
        assert!(related(Relation::Within, r(3, 4), r(1, 10)));
        assert!(!related(Relation::Within, r(1, 10), r(3, 4)));
        assert!(related(Relation::Contains, r(1, 10), r(3, 4)));
        assert!(!related(Relation::Contains, r(3, 4), r(1, 10)));
        assert_eq!(Relation::parse("WITHIN").unwrap(), Relation::Within);
        assert!(Relation::parse("disjoint").is_err());
        assert!(Relation::parse("foo").is_err());
    }

    #[test]
    fn query_values() {
        assert_eq!(query_integer(&json!("3"), -10, 10, "an integer"), Ok(3));
        assert_eq!(query_integer(&json!("7.0"), -10, 10, "an integer"), Ok(7));
        assert!(query_integer(&json!(3.7), -10, 10, "an integer")
            .unwrap_err()
            .contains("decimal part"));
        assert!(query_integer(&json!(11), -10, 10, "an integer")
            .unwrap_err()
            .contains("out of range"));
        assert!(query_integer(&json!("abc"), -10, 10, "an integer").is_err());
        assert!(query_integer(&json!(true), -10, 10, "an integer").is_err());
        assert!(query_integer(&json!(9223372036854775808u64), i64::MIN, i64::MAX, "a long").is_err());
        assert!(query_integer(&json!(1e30), i64::MIN, i64::MAX, "a long").is_err());
        assert_eq!(
            query_integer(&json!("9223372036854775807"), i64::MIN, i64::MAX, "a long"),
            Ok(i64::MAX)
        );
    }

    #[test]
    fn fetched_values() {
        let field = |kind: &RangeKind| {
            let mut m = crate::mapping::Mapping::new();
            m.update(&json!({"properties": {"r": {"type": kind.name()}}})).unwrap();
            m.get("r").unwrap().clone()
        };
        let shown = |kind: RangeKind, v: J, format: Option<&str>| fetch_value(&field(&kind), &kind, &v, format);
        assert_eq!(
            shown(RangeKind::Integer, json!({"gte": 1.5, "lte": "3"}), None),
            Some(json!({"gte": 1, "lte": 3}))
        );
        assert_eq!(
            shown(RangeKind::Float, json!({"gte": 1, "lt": 2.5}), None),
            Some(json!({"lt": 2.5, "gte": 1.0}))
        );
        assert_eq!(shown(RangeKind::Double, json!({"gte": null}), None), None);
        assert_eq!(
            shown(date(), json!({"gte": "2020-01-01", "lt": "2020-02-01||+1M"}), None),
            Some(json!({"lt": "2020-03-01T00:00:00.000Z", "gte": "2020-01-01T00:00:00.000Z"}))
        );
        assert_eq!(
            shown(date(), json!({"gte": "2020-01-01"}), Some("epoch_millis")),
            Some(json!({"gte": "1577836800000"}))
        );
        assert_eq!(
            shown(RangeKind::Ip, json!("2001:DB8::1/32"), None),
            Some(json!("2001:db8::1/32"))
        );
        assert_eq!(
            shown(RangeKind::Ip, json!({"gte": "::ffff:1.2.3.4"}), None),
            Some(json!({"gte": "1.2.3.4"}))
        );
        let f = field(&RangeKind::Long);
        let run = |src: J, format, doc_values| {
            let (mut out, mut ignored) = (Map::new(), Map::new());
            fetch(&f, &RangeKind::Long, &src, format, doc_values, &mut out, &mut ignored).map(|_| (out, ignored))
        };
        assert_eq!(run(json!({"r": {}}), Some("000"), false).unwrap_err().status, 500);
        assert_eq!(run(json!({"r": {}}), None, true).unwrap_err().status, 400);
        assert!(run(json!({"x": 1}), None, true).is_ok());
        let (out, ignored) = run(json!({"r": [{"gte": 1}, {"gte": null, "lte": 5}]}), None, false).unwrap();
        assert_eq!(J::Object(out), json!({"r": [{"gte": 1}]}));
        assert_eq!(J::Object(ignored), json!({"r": [{"gte": null, "lte": 5}]}));
    }
}
