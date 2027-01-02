//! The type `aggregate_metric_double`: metrics of several values (`min`, `max`, `sum`, `value_count`) in one field, as
//! downsampling writes them.
//!
//! Each metric is a column of its own, that of a hidden field (`field#min`). The column of the field itself has the one
//! metric there is or the average (`sum / value_count`), which searches and sorts read; a field with neither has a mark
//! there, for `exists`, and nothing is found or sorted by it.
use crate::error::{EsError, EsResult, DOC_COL, DOC_LINE};
use crate::mapping::{json_word, FType, FieldDef};
use serde_json::{Map, Value as J};

pub(crate) const TYPE: &str = "aggregate_metric_double";
/// In the order Elasticsearch has them.
pub(crate) const METRICS: [&str; 4] = ["min", "max", "sum", "value_count"];

pub(crate) fn is(f: &FieldDef) -> bool {
    f.declared.as_deref() == Some(TYPE)
}

/// The hidden field of a metric.
pub(crate) fn part(path: &str, metric: &str) -> String {
    format!("{path}#{metric}")
}

pub(crate) fn part_type(metric: &str) -> FType {
    match metric {
        "value_count" => FType::Long,
        _ => FType::Double,
    }
}

/// The metrics a definition names, in their order.
pub(crate) fn metrics_of(given: Option<&J>) -> Vec<&'static str> {
    let named = |m: &&str| given.and_then(J::as_array).is_some_and(|a| a.iter().any(|x| x == *m));
    METRICS.into_iter().filter(named).collect()
}

pub(crate) fn metrics(f: &FieldDef) -> Vec<&'static str> {
    metrics_of(f.extra.get("metrics"))
}

/// Whether its own column has a value that can be searched and sorted by.
pub(crate) fn has_value(f: &FieldDef) -> bool {
    let m = metrics(f);
    m.len() == 1 || m.contains(&"sum") && m.contains(&"value_count")
}

/// Whether a document without a value sorts as 0, whatever the request says: where there is one metric.
pub(crate) fn sorts_as_zero(f: &FieldDef) -> bool {
    is(f) && metrics(f).len() == 1
}

pub(crate) fn no_sort(f: &FieldDef) -> EsError {
    EsError::illegal(format!(
        "Sorting by field [{}] of type [{TYPE}] is not supported unless it has configured a single metric or the [sum, value_count] metrics",
        f.path
    ))
}

/// Checks the parameters of the mapping.
pub(crate) fn check(name: &str, path: &str, o: &Map<String, J>) -> EsResult<()> {
    let cast = |v: &J, to: &str| {
        let of = match v {
            J::String(_) => "java.lang.String",
            J::Bool(_) => "java.lang.Boolean",
            J::Number(n) if n.is_f64() => "java.lang.Double",
            J::Number(n) if n.as_i64().is_some_and(|n| i32::try_from(n).is_ok()) => "java.lang.Integer",
            J::Number(_) => "java.lang.Long",
            J::Array(_) => "java.util.ArrayList",
            _ => "java.util.LinkedHashMap",
        };
        EsError::new(
            400,
            "class_cast_exception",
            format!(
                "class {of} cannot be cast to class {to} ({of} and {to} are in module java.base of loader 'bootstrap')"
            ),
        )
    };
    let known = |m: &str| match METRICS.contains(&m) {
        true => Ok(()),
        false => Err(EsError::illegal(format!("Metric [{m}] is not supported."))),
    };
    match o.get("metrics") {
        Some(J::Null) => {
            return Err(EsError::mapper_parsing(format!(
                "[metrics] on mapper [{name}] of type [{TYPE}] must not have a [null] value"
            )))
        }
        Some(J::Array(a)) if !a.is_empty() => {
            for m in a {
                known(m.as_str().ok_or_else(|| cast(m, "java.lang.String"))?)?;
            }
        }
        Some(J::Array(_)) | None => {
            return Err(EsError::illegal(format!(
                "Property [metrics] is required for field [{path}]."
            )))
        }
        Some(v) => return Err(cast(v, "java.util.List")),
    }
    match o.get("default_metric").filter(|m| !m.is_null()) {
        Some(m) => known(&json_word(m)),
        None => Ok(()),
    }
}

fn token(v: &J) -> &'static str {
    match v {
        J::Null => "VALUE_NULL",
        J::Bool(_) => "VALUE_BOOLEAN",
        J::Number(_) => "VALUE_NUMBER",
        J::String(_) => "VALUE_STRING",
        J::Array(_) => "START_ARRAY",
        J::Object(_) => "START_OBJECT",
    }
}

/// A value of the field: those of its metrics, and that of its own column.
pub(crate) struct Value {
    pub parts: Vec<(&'static str, J)>,
    pub own: f64,
}

/// Reads the value of a document.
pub(crate) fn read(f: &FieldDef, v: &J) -> EsResult<Value> {
    let path = &f.path;
    // (the whole value is read by then: there is nothing to show of it)
    let whole = |why: String| EsError::doc_field_shown(path, TYPE, v, "null", EsError::illegal(why));
    let expected = |what: &str, at: &str, v: &J| {
        let why = format!(
            "Failed to parse object: expecting token of type [{what}] but found [{}]",
            token(v)
        );
        let mut e = EsError::parsing(why);
        e.extra.push(("line".into(), J::from(DOC_LINE)));
        e.extra.push(("col".into(), J::from(DOC_COL)));
        let mut out = EsError::doc_field(path, TYPE, v, e.clone());
        out.inner = Some(Box::new(e));
        out.doc_at = Some(Box::new((at.to_string(), v.clone())));
        out
    };
    let Some(o) = v.as_object() else {
        return Err(expected("START_OBJECT", path, v));
    };
    let metrics = metrics(f);
    let mut got: [Option<f64>; 4] = [None; 4];
    for (k, x) in o {
        let at = format!("{path}.{k}");
        let Some(i) = METRICS.iter().position(|m| m == k) else {
            return Err(whole(format!(
                "No enum constant org.elasticsearch.xpack.aggregatemetric.mapper.AggregateMetricDoubleFieldMapper.Metric.{k}"
            )));
        };
        if !metrics.contains(&METRICS[i]) {
            return Err(whole(format!(
                "Aggregate metric [{k}] does not exist in the mapping of field [{path}]"
            )));
        }
        let Some(n) = x.as_f64().filter(|_| x.is_number()) else {
            return Err(expected("VALUE_NUMBER", &at, x));
        };
        let bad = |why: String| {
            let mut e = EsError::doc_field(path, TYPE, x, EsError::illegal(why));
            e.doc_at = Some(Box::new((at.clone(), x.clone())));
            e
        };
        if *k == "value_count" {
            if n.fract() != 0.0 {
                let n = crate::util_fmt::java_double_string(n);
                return Err(bad(format!(
                    "failed to parse [{k}] sub field: {n} cannot be converted to Integer without data loss"
                )));
            }
            if n > i32::MAX as f64 || n < i32::MIN as f64 {
                return Err(bad(format!(
                    "failed to parse [{k}] sub field: Numeric value ({x}) out of range of int ({} - {})",
                    i32::MIN,
                    i32::MAX
                )));
            }
        } else if !n.is_finite() {
            return Err(bad(format!(
                "failed to parse [{k}] sub field: [double] supports only finite values, but got [Infinity]"
            )));
        }
        got[i] = Some(n);
    }
    if metrics.iter().any(|m| got[place(m)].is_none()) {
        return Err(whole(format!(
            "Aggregate metric field [{path}] must contain all metrics [{}]",
            metrics.join(", ")
        )));
    }
    if let (Some(min), Some(max)) = (got[0], got[1]) {
        if max < min {
            return Err(whole(format!(
                "Aggregate metric field [{path}] max value cannot be smaller than min value"
            )));
        }
    }
    if got[3].is_some_and(|n| n < 0.0) {
        return Err(whole(format!(
            "Aggregate metric [value_count] of field [{path}] cannot be a negative number"
        )));
    }
    let own = match (metrics.as_slice(), got[2], got[3]) {
        ([one], ..) => got[place(one)].unwrap_or(0.0),
        (_, Some(sum), Some(n)) if n > 0.0 => sum / n,
        _ => 0.0,
    };
    let parts = metrics
        .into_iter()
        .map(|m| {
            let n = got[place(m)].unwrap_or(0.0);
            (
                m,
                if m == "value_count" {
                    J::from(n as i64)
                } else {
                    J::from(n)
                },
            )
        })
        .collect();
    Ok(Value { parts, own })
}

fn place(metric: &str) -> usize {
    METRICS.iter().position(|m| *m == metric).unwrap_or(0)
}

pub(crate) fn no_doc_values() -> EsError {
    EsError::new(
        500,
        "unsupported_operation_exception",
        format!("String representation of doc values for [{TYPE}] fields is not supported"),
    )
}

/// The values of the field in a document, as `fields` shows them.
pub(crate) fn shown(f: &FieldDef, src: &J) -> Vec<J> {
    let mut all = Vec::new();
    let mut at = vec![(src, f.path.as_str())];
    while let Some((v, rest)) = at.pop() {
        match v {
            J::Array(a) => at.extend(a.iter().rev().map(|v| (v, rest))),
            J::Object(_) if rest.is_empty() => {
                if read(f, v).is_ok() {
                    all.push(v.clone());
                }
            }
            J::Object(o) => {
                for (k, v) in o {
                    match rest.strip_prefix(k.as_str()) {
                        Some("") => at.push((v, "")),
                        Some(more) if more.starts_with('.') => at.push((v, &more[1..])),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    all
}

/// The refusal of a query for words over a field without any.
pub(crate) fn not_on(what: &str, path: &str, ty: &str) -> EsError {
    let on = match what {
        "regexp" | "fuzzy" => "keyword and text",
        _ => "keyword, text and wildcard",
    };
    let why = format!("Can only use {what} queries on {on} fields - not on [{path}] which is of type [{ty}]");
    match what {
        "fuzzy" => {
            let cause = EsError::illegal(why.clone());
            EsError::because(
                400,
                "query_shard_exception",
                format!("failed to create query: {why}"),
                cause,
            )
        }
        _ => EsError::new(400, "query_shard_exception", why),
    }
}

/// Why a query cannot ask for the field.
pub(crate) fn refused(f: &FieldDef, q: &crate::query::Q) -> Option<EsError> {
    use crate::query::Q;
    if !is(f) {
        return None;
    }
    let only = |what: &str| Some(not_on(what, &f.path, TYPE));
    match q {
        Q::Prefix { .. } => only("prefix"),
        Q::Fuzzy { .. } => only("fuzzy"),
        Q::MultiTerm { name, .. } => only(name),
        _ => None,
    }
}
