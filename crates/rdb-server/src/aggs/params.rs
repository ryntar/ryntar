//! What each aggregation takes between its braces: the parameters by name and the kind of value of each, as the
//! object parsers of Elasticsearch declare them. [`read`] runs before an aggregation is built, so that nothing in
//! a request is dropped without a word: an unknown parameter and a value of the wrong kind are refused, and what
//! Elasticsearch coerces (`"size": "10"`, `"keyed": "true"`) becomes the value it stands for.

use crate::error::{EsError, EsResult};
use serde_json::{json, Map, Value as J};
use std::borrow::Cow;

/// What a parameter takes.
#[derive(Clone, Copy)]
enum T {
    /// a string
    Text,
    /// a string or a number
    Scalar,
    /// `true`, `false` or their names
    Flag,
    /// an `int`, not below the number; the name Elasticsearch gives it in its errors
    Int(i64, &'static str),
    /// the same of a `long`
    Long(i64, &'static str),
    /// a number, given as one or as a string
    Num,
    /// a number, or `null`
    MaybeNum,
    /// a number that is not below zero (`false`), or above it (`true`)
    Above(bool),
    /// a number or a list of them
    Nums,
    /// any scalar value and `null`: the `missing` value of an aggregation
    Missing,
    /// the name of a type of values
    ValueType,
    /// an object, or a list of them
    Order,
    /// the parameters of an object with a name of its own in errors
    Object(&'static str, &'static [(&'static str, T)]),
    /// a list of such objects, or a single one
    Objects(&'static str, &'static [(&'static str, T)]),
    /// the sources of a `composite`
    Sources,
    /// a script, see [`super::scripts`]
    Script,
    /// whatever the aggregation makes of it
    Any,
}

use T::*;

const SIZE: (&str, T) = ("size", Int(1, "size"));
const SHARD_SIZE: (&str, T) = ("shard_size", Int(1, "shardSize"));
const MIN_DOCS: (&str, T) = ("min_doc_count", Long(0, "minDocCount"));
const SHARD_MIN_DOCS: (&str, T) = ("shard_min_doc_count", Long(0, "shardMinDocCount"));

/// The parameters of an aggregation over the values of a field.
const VALUES: &[(&str, T)] = &[
    ("field", Text),
    ("missing", Missing),
    ("value_type", ValueType),
    ("script", Script),
];
const FORMAT: (&str, T) = ("format", Text);

const DOUBLE_BOUNDS: T = Object("double_bounds", &[("min", MaybeNum), ("max", MaybeNum)]);
const LONG_BOUNDS: T = Object("long_bounds", &[("min", Any), ("max", Any)]);
const TDIGEST: T = Object("tdigest", &[("compression", Above(false)), ("execution_hint", Text)]);
const RANGES: T = Objects("range", &[("key", Scalar), ("from", Any), ("to", Any)]);

const VALUE_SOURCE: &[(&str, T)] = &[
    ("field", Text),
    ("missing", Missing),
    ("script", Script),
    ("value_type", ValueType),
    ("format", Text),
    ("time_zone", Any),
];
const FILTERED_SOURCE: &[(&str, T)] = &[
    ("field", Text),
    ("missing", Missing),
    ("script", Script),
    ("filter", Any),
];
const PLAIN_SOURCE: &[(&str, T)] = &[("field", Text), ("missing", Missing), ("script", Script)];

/// The flags of a heuristic of `significant_terms`.
const AGAINST: &[(&str, T)] = &[("include_negatives", Flag), ("background_is_superset", Flag)];

const SOURCE: &[(&str, T)] = &[
    ("field", Text),
    ("missing_bucket", Flag),
    ("missing_order", Text),
    ("order", Text),
    ("value_type", ValueType),
    ("script", Script),
];

/// The parameters of `kind` besides [`VALUES`], and whether those (and the `format`) are its parameters too.
/// `None`: the aggregation has a parser of its own, see [`coerced`].
fn declared(kind: &str) -> Option<(bool, bool, &'static [(&'static str, T)])> {
    Some(match kind {
        "terms" => (
            true,
            true,
            &[
                SIZE,
                SHARD_SIZE,
                MIN_DOCS,
                SHARD_MIN_DOCS,
                ("show_term_doc_count_error", Flag),
                ("execution_hint", Text),
                ("collect_mode", Text),
                ("order", Order),
                ("include", Any),
                ("exclude", Any),
            ],
        ),
        "multi_terms" => (
            false,
            false,
            &[
                SIZE,
                SHARD_SIZE,
                MIN_DOCS,
                SHARD_MIN_DOCS,
                ("show_term_doc_count_error", Flag),
                ("collect_mode", Text),
                ("order", Order),
                ("terms", Objects("field_config", VALUE_SOURCE)),
            ],
        ),
        "sum" | "min" | "max" | "avg" | "stats" | "value_count" | "missing" => (true, true, &[]),
        "extended_stats" => (true, true, &[("sigma", Num)]),
        "cardinality" => (
            true,
            false,
            &[
                ("execution_hint", Text),
                ("precision_threshold", Long(0, "precisionThreshold")),
                ("rehash", Scalar),
            ],
        ),
        "cumulative_sum" | "cumulative_cardinality" => (false, false, &[("buckets_path", Any), FORMAT]),
        "bucket_script" => (
            false,
            false,
            &[("buckets_path", Any), ("script", Any), FORMAT, ("gap_policy", Text)],
        ),
        "bucket_sort" => (
            false,
            false,
            &[
                ("sort", Any),
                ("from", Int(i64::MIN, "")),
                ("size", Int(i64::MIN, "")),
                ("gap_policy", Text),
            ],
        ),
        "normalize" => (false, false, &[("buckets_path", Any), ("method", Text), FORMAT]),
        "moving_fn" => (
            false,
            false,
            &[
                ("buckets_path", Any),
                ("window", Int(i64::MIN, "")),
                ("shift", Int(i64::MIN, "")),
                ("script", Any),
                FORMAT,
                ("gap_policy", Text),
            ],
        ),
        "bucket_correlation" => (
            false,
            false,
            &[("buckets_path", Any), ("function", Any), ("gap_policy", Text)],
        ),
        "change_point" => (false, false, &[("buckets_path", Any), ("gap_policy", Text)]),
        "bucket_count_ks_test" => (
            false,
            false,
            &[
                ("buckets_path", Any),
                ("alternative", Any),
                ("fractions", Any),
                ("sampling_method", Text),
                ("gap_policy", Text),
            ],
        ),
        "percentiles" => (
            true,
            true,
            &[("percents", Nums), ("keyed", Flag), ("tdigest", TDIGEST), ("hdr", Any)],
        ),
        "percentile_ranks" => (
            true,
            true,
            &[("values", Nums), ("keyed", Flag), ("tdigest", TDIGEST), ("hdr", Any)],
        ),
        "boxplot" => (true, true, &[("compression", Above(false)), ("execution_hint", Text)]),
        "median_absolute_deviation" => (true, true, &[("compression", Above(true)), ("execution_hint", Text)]),
        "weighted_avg" => (
            false,
            true,
            &[
                ("value", Object("field_config", PLAIN_SOURCE)),
                ("weight", Object("field_config", PLAIN_SOURCE)),
                ("value_type", ValueType),
            ],
        ),
        "t_test" => (
            false,
            true,
            &[
                ("a", Object("field_config", FILTERED_SOURCE)),
                ("b", Object("field_config", FILTERED_SOURCE)),
                ("type", Text),
                ("tails", Int(i64::MIN, "tails")),
                ("value_type", ValueType),
            ],
        ),
        "geo_bounds" => (true, false, &[("wrap_longitude", Flag)]),
        "geo_centroid" => (true, false, &[]),
        "range" => (true, true, &[("keyed", Flag), ("ranges", RANGES)]),
        "date_range" => (true, true, &[("keyed", Flag), ("ranges", RANGES), ("time_zone", Any)]),
        "histogram" => (
            true,
            true,
            &[
                MIN_DOCS,
                ("order", Order),
                ("keyed", Flag),
                ("interval", Num),
                ("offset", Num),
                ("hard_bounds", DOUBLE_BOUNDS),
                ("extended_bounds", DOUBLE_BOUNDS),
            ],
        ),
        "date_histogram" => (
            true,
            true,
            &[
                MIN_DOCS,
                ("order", Order),
                ("keyed", Flag),
                ("time_zone", Any),
                ("calendar_interval", Text),
                ("fixed_interval", Text),
                ("offset", Scalar),
                ("hard_bounds", LONG_BOUNDS),
                ("extended_bounds", LONG_BOUNDS),
            ],
        ),
        "composite" => (false, false, &[SIZE, ("sources", Sources), ("after", Any)]),
        _ => return None,
    })
}

/// The numbers and flags that the aggregations with a parser of their own take in the form of a string as well.
fn coerced(kind: &str) -> &'static [(&'static str, T)] {
    match kind {
        "rare_terms" => &[("max_doc_count", Int(i64::MIN, "")), ("precision", Num)],
        "significant_terms" | "significant_text" => &[
            SIZE,
            SHARD_SIZE,
            MIN_DOCS,
            SHARD_MIN_DOCS,
            ("filter_duplicate_text", Flag),
            ("jlh", Object("jlh", &[])),
            ("percentage", Object("percentage", &[])),
            ("chi_square", Object("chi_square", AGAINST)),
            ("mutual_information", Object("mutual_information", AGAINST)),
            ("gnd", Object("gnd", &[("background_is_superset", Flag)])),
        ],
        "sampler" => &[("shard_size", Int(i64::MIN, ""))],
        "diversified_sampler" => &[
            ("shard_size", Int(i64::MIN, "")),
            ("max_docs_per_value", Int(i64::MIN, "")),
        ],
        "auto_date_histogram" => &[("buckets", Int(i64::MIN, ""))],
        "variable_width_histogram" => &[
            ("buckets", Int(i64::MIN, "")),
            ("shard_size", Int(i64::MIN, "")),
            ("initial_buffer", Int(i64::MIN, "")),
        ],
        "geohash_grid" | "geotile_grid" | "geohex_grid" => &[SIZE, ("shard_size", Int(i64::MIN, ""))],
        "geo_distance" => &[("keyed", Flag)],
        "ip_range" => &[("keyed", Flag)],
        "ip_prefix" => &[
            ("prefix_length", Int(i64::MIN, "")),
            ("min_doc_count", Int(i64::MIN, "")),
            ("is_ipv6", Flag),
            ("append_prefix_length", Flag),
            ("keyed", Flag),
        ],
        "string_stats" => &[("show_distribution", Flag), ("field", Text), ("missing", Missing)],
        "rate" => &[("field", Text), ("unit", Text), ("mode", Text), ("format", Text)],
        "top_hits" => &[
            ("size", Int(0, "size")),
            ("from", Int(0, "from")),
            ("version", Flag),
            ("seq_no_primary_term", Flag),
            ("explain", Flag),
            ("track_scores", Flag),
        ],
        "top_metrics" => &[
            ("size", Int(i64::MIN, "")),
            (
                "metrics",
                Objects(
                    "field_config",
                    &[("field", Text), ("missing", Missing), ("script", Any)],
                ),
            ),
        ],
        "time_series" => &[("keyed", Flag), ("size", Int(i64::MIN, ""))],
        _ => &[],
    }
}

/// The body `v` of the aggregation `name` of type `kind` with its values as they are meant.
pub(super) fn read<'a>(kind: &str, name: &str, v: &'a J) -> EsResult<Cow<'a, J>> {
    let Some(o) = v.as_object() else {
        return Ok(Cow::Borrowed(v));
    };
    by_token(kind, name, o)?;
    let changed = match declared(kind) {
        Some((values, format, own)) => {
            let known = |key: &str| {
                let common: &[(&str, T)] = if values { VALUES } else { &[] };
                let format: &[(&str, T)] = if format { &[FORMAT] } else { &[] };
                find(own, key)
                    .or_else(|| find(common, key))
                    .or_else(|| find(format, key))
            };
            let changed = object(kind, kind, name, o, known).map_err(|mut e| {
                // (one that has no other parameters than these)
                let lost = o.keys().find(|k| !values && known(k).is_none());
                if let Some(k) = lost.filter(|k| e.reason.ends_with(&format!("unknown field [{k}]"))) {
                    let names: Vec<&str> = own.iter().map(|x| x.0).collect();
                    e.reason += &crate::query::did_you_mean(k, &names);
                }
                e
            })?;
            // (with the place of the parameter)
            if let Some(g) = o.get("gap_policy") {
                let g = serde_json::json!({ "gap_policy": g });
                crate::pipeline::Gap::parse(&g).map_err(|e| failed(kind, "gap_policy", e))?;
            }
            changed
        }
        None => {
            let own = coerced(kind);
            object(kind, kind, name, o, |key| Some(find(own, key).unwrap_or(Any)))?
        }
    };
    Ok(changed.map_or(Cow::Borrowed(v), |m| Cow::Owned(J::Object(m))))
}

/// The aggregations that go by what comes next in the text of a request: each key with the kinds of value it has, and what
/// is said of any other.
fn by_token(kind: &str, name: &str, o: &Map<String, J>) -> EsResult<()> {
    const PATH: (&str, &str) = ("buckets_path", "VALUE_STRING START_ARRAY START_OBJECT");
    const GAP: (&str, &str) = ("gap_policy", "VALUE_STRING");
    const TEXT: (&str, &str) = ("format", "VALUE_STRING");
    // (and the kinds of value any key may have, as far as the kind alone tells)
    let (known, some): (&[(&str, &str)], &str) = match kind {
        "serial_diff" => (
            &[PATH, GAP, TEXT, ("lag", "VALUE_NUMBER")],
            "VALUE_STRING VALUE_NUMBER START_ARRAY",
        ),
        "derivative" => (&[PATH, GAP, TEXT, ("unit", "VALUE_STRING")], "VALUE_STRING START_ARRAY"),
        "bucket_selector" => (
            &[PATH, GAP, ("script", "VALUE_STRING START_OBJECT")],
            "VALUE_STRING START_ARRAY START_OBJECT",
        ),
        "avg_bucket" | "max_bucket" | "min_bucket" | "sum_bucket" | "stats_bucket" => (&[PATH, GAP, TEXT], ""),
        "extended_stats_bucket" => (&[PATH, GAP, TEXT, ("sigma", "VALUE_NUMBER")], ""),
        "percentiles_bucket" => (
            &[PATH, GAP, TEXT, ("percents", "START_ARRAY"), ("keyed", "VALUE_BOOLEAN")],
            "",
        ),
        _ => return Ok(()),
    };
    for (key, v) in o {
        let token = crate::vectors::token_name(v);
        let of = |kinds: &str| kinds.split(' ').any(|k| k == token);
        if known.iter().any(|(k, kinds)| k == key && of(kinds)) {
            if let (true, Some(lag)) = (key == "lag", v.as_f64().filter(|x| *x < 1.0)) {
                return Err(EsError::parsing(format!(
                    "Lag must be a positive, non-zero integer.  Value supplied was{} in [{name}]: [lag].",
                    lag as i64
                ))
                .at_value(key));
            }
            continue;
        }
        return Err(EsError::parsing(match some {
            "" => format!("Unexpected token {token} [{key}] in [{name}]"),
            some if of(some) => format!("Unknown key for a {token} in [{name}]: [{key}]."),
            _ => format!("Unexpected token {token} in [{name}]."),
        })
        .at_value(key));
    }
    Ok(())
}

fn find(list: &[(&str, T)], key: &str) -> Option<T> {
    list.iter().find(|(k, _)| *k == key).map(|x| x.1)
}

/// The parameters `o` of the parser `parser` (within the aggregation `name` of type `agg`), with those replaced that
/// stand for another value; `None`: they are as they are meant.
fn object(
    agg: &str,
    parser: &str,
    name: &str,
    o: &Map<String, J>,
    declared: impl Fn(&str) -> Option<T>,
) -> EsResult<Option<Map<String, J>>> {
    let mut out: Option<Map<String, J>> = None;
    for (key, v) in o {
        let Some(t) = declared(key) else {
            let hint = match (parser, key.as_str()) {
                ("date_histogram", "interval") => " did you mean [fixed_interval]?",
                _ => "",
            };
            return Err(EsError::x_content(format!("[{{pos}}] [{parser}] unknown field [{key}]{hint}")).at_key(key));
        };
        if let Some(new) = value(agg, parser, name, key, v, t)? {
            out.get_or_insert_with(|| o.clone()).insert(key.clone(), new);
        }
    }
    Ok(out)
}

/// `[agg] failed to parse field [key]` around its cause.
pub(super) fn failed(parser: &str, key: &str, cause: EsError) -> EsError {
    // (a cause with a place of its own places its wrapper as well)
    let placed = cause.at.is_some()
        || cause.wrap
        || matches!(cause.typ.as_str(), "parsing_exception" | "x_content_parse_exception");
    if placed {
        return EsError::wrapped(cause, &format!("[{parser}] failed to parse field [{key}]"));
    }
    let mut e = EsError::x_content(format!("[{{pos}}] [{parser}] failed to parse field [{key}]"));
    e.extra = vec![("caused_by".into(), J::Object(cause.cause()))];
    e.at_value(key)
}

pub(super) fn not_a_number(s: &str) -> EsError {
    EsError::new(400, "number_format_exception", format!("For input string: \"{s}\""))
}

/// The number of a text, as `Double.parseDouble` reads it: `NaN` and `Infinity` are two, `inf` is none.
pub(super) fn number_text(s: &str) -> EsResult<f64> {
    crate::util_fmt::parse_java_double(s).ok_or_else(|| not_a_number(s))
}

/// The value `v` stands for, `None`: itself.
fn value(agg: &str, parser: &str, name: &str, key: &str, v: &J, t: T) -> EsResult<Option<J>> {
    let kind = || {
        let token = match v {
            J::Array(_) => "START_ARRAY",
            other => crate::vectors::token_name(other),
        };
        EsError::x_content(format!(
            "[{{pos}}] [{parser}] {key} doesn't support values of type: {token}"
        ))
        .at_value(key)
    };
    let fail = |cause: EsError| failed(parser, key, cause);
    let number =
        |x: &J| -> EsResult<Option<f64>> {
            Ok(match x {
                J::Number(n) => n.as_f64(),
                J::String(s) => Some(s.trim().parse::<f64>().ok().filter(|x| x.is_finite()).ok_or_else(
                    || match t {
                        Long(..) => fail(EsError::illegal(not_a_number(s).reason)),
                        _ => fail(not_a_number(s)),
                    },
                )?),
                _ => return Err(kind()),
            })
        };
    Ok(match (t, v) {
        (Any, _) => None,
        (Script, J::String(_) | J::Object(_)) => {
            script(parser, v)?;
            None
        }
        (Text, J::String(_)) | (Scalar, J::String(_) | J::Number(_)) => None,
        (Missing, J::Object(_) | J::Array(_)) => return Err(kind()),
        (Missing, _) => None,
        (ValueType, J::String(s)) => {
            const KNOWN: [&str; 12] = [
                "string", "byte", "short", "integer", "long", "float", "double", "number", "numeric", "date", "ip",
                "boolean",
            ];
            if !KNOWN.contains(&s.as_str()) {
                return Err(fail(EsError::illegal(format!("Unknown value type [{s}]"))));
            }
            None
        }
        (Flag, J::Bool(_)) => None,
        (Flag, J::String(s)) => match s.as_str() {
            "true" => Some(J::Bool(true)),
            "false" => Some(J::Bool(false)),
            _ => {
                return Err(fail(EsError::illegal(format!(
                    "Failed to parse value [{s}] as only [true] or [false] are allowed."
                ))))
            }
        },
        (Int(least, label) | Long(least, label), J::Number(_) | J::String(_)) => {
            let int = matches!(t, Int(..));
            let most = if int { i32::MAX as i64 } else { i64::MAX };
            // (a fraction is cut off, also of a string)
            let n = match v.as_i64().or_else(|| v.as_str()?.trim().parse().ok()) {
                Some(n) => Some(n),
                None => number(v)?
                    .map(f64::trunc)
                    .filter(|x| x.abs() < 9.2e18)
                    .map(|x| x as i64),
            };
            let n = n.filter(|n| *n <= most && *n >= -most - 1).ok_or_else(|| {
                let text = v.as_str().map_or_else(|| v.to_string(), String::from);
                let what = if int { "an integer" } else { "a long" };
                fail(EsError::illegal(format!("Value [{text}] is out of range for {what}")))
            })?;
            if n < least {
                let bound = if least > 0 { "0" } else { "or equal to 0" };
                return Err(fail(EsError::illegal(format!(
                    "[{label}] must be greater than {bound}. Found [{n}] in [{name}]"
                ))));
            }
            (v.as_i64() != Some(n)).then(|| json!(n))
        }
        (MaybeNum, J::Null) => None,
        (Num | MaybeNum | Above(_), J::Number(_) | J::String(_)) => {
            let x = number(v)?.unwrap_or(f64::NAN);
            if let Above(strict) = t {
                if x < 0.0 || strict && x == 0.0 {
                    let bound = if strict { "0" } else { "or equal to 0" };
                    let place = if parser == agg {
                        format!(" in [{name}]")
                    } else {
                        String::new()
                    };
                    return Err(fail(EsError::illegal(format!(
                        "[{key}] must be greater than {bound}. Found [{}]{place}",
                        crate::util_fmt::java_double_string(x)
                    ))));
                }
            }
            v.is_string().then(|| json!(x))
        }
        (Nums, J::Number(_) | J::String(_)) => Some(json!([number(v)?])),
        (Nums, J::Array(a)) => {
            if a.iter()
                .any(|x| matches!(x, J::Array(_) | J::Object(_) | J::Null | J::Bool(_)))
            {
                return Err(kind());
            }
            match a.iter().any(J::is_string) {
                true => Some(J::Array(
                    a.iter().map(|x| Ok(json!(number(x)?))).collect::<EsResult<_>>()?,
                )),
                false => None,
            }
        }
        (Order, J::Object(o)) => {
            directions(parser, key, o)?;
            None
        }
        (Order, J::Array(a)) => {
            for x in a {
                match x {
                    J::Object(o) => directions(parser, key, o)?,
                    _ => {
                        let token = crate::vectors::token_name(x);
                        return Err(fail(EsError::parsing(format!(
                            "Unexpected token [{token}] for [order]"
                        ))));
                    }
                }
            }
            None
        }
        (Object(inner, list), J::Object(o)) => object(agg, inner, name, o, |k| find(list, k))
            .map_err(|e| under(parser, key, e))?
            .map(J::Object),
        (Objects(inner, list), J::Object(_) | J::Array(_)) => each(v, |x| match x {
            J::Object(o) => Ok(object(agg, inner, name, o, |k| find(list, k))
                .map_err(|e| under(parser, key, e))?
                .map(J::Object)),
            other => Err(fail(EsError::x_content(format!(
                "[{inner}] Expected START_OBJECT but was: {}",
                crate::vectors::token_name(other)
            )))),
        })?,
        (Sources, J::Object(_) | J::Array(_)) => each(v, |x| source(agg, name, x).map_err(|e| under(parser, key, e)))?,
        _ => return Err(kind()),
    })
}

/// Checks the definition of a script.
pub(super) fn script(parser: &str, v: &J) -> EsResult<()> {
    let o = match v {
        J::String(_) => return Ok(()),
        J::Object(o) => o,
        other => {
            let token = match other {
                J::Array(_) => "START_ARRAY",
                other => crate::vectors::token_name(other),
            };
            return Err(EsError::x_content(format!(
                "[{{pos}}] [{parser}] script doesn't support values of type: {token}"
            ))
            .at_value("script"));
        }
    };
    if !o.contains_key(crate::painless::STORED) {
        crate::painless::shape(v).map_err(|e| under(parser, "script", e))?;
    }
    if !o.contains_key("source") && !o.contains_key("inline") {
        let why = "must specify either [source] for an inline script or [id] for a stored script";
        return Err(failed(parser, "script", EsError::illegal(why)));
    }
    Ok(())
}

/// An error of the parser of a value, unless it is about what this server does not do.
fn under(parser: &str, key: &str, e: EsError) -> EsError {
    match e.typ.as_str() {
        "x_content_parse_exception" | "parsing_exception" => failed(parser, key, e),
        _ => e,
    }
}

/// The list `v` (a single value stands for a list of one) with its items as `f` reads them.
fn each(v: &J, f: impl Fn(&J) -> EsResult<Option<J>>) -> EsResult<Option<J>> {
    let (list, mut changed) = match v {
        J::Array(a) => (a.as_slice(), false),
        one => (std::slice::from_ref(one), true),
    };
    let mut out: Vec<Option<J>> = Vec::with_capacity(list.len());
    for x in list {
        let new = f(x)?;
        changed |= new.is_some();
        out.push(new);
    }
    Ok(changed.then(|| {
        J::Array(
            out.into_iter()
                .zip(list)
                .map(|(new, old)| new.unwrap_or_else(|| old.clone()))
                .collect(),
        )
    }))
}

/// A source of a `composite`: `{name: {type: {parameters}}}`.
fn source(agg: &str, name: &str, v: &J) -> EsResult<Option<J>> {
    let one = |v: &J| {
        v.as_object()
            .filter(|o| o.len() == 1)
            .and_then(|o| o.iter().next())
            .map(|(k, v)| (k.clone(), v.clone()))
    };
    // (what is not such an object is refused where the sources are read)
    let Some((src, def)) = one(v) else { return Ok(None) };
    let Some((ty, body)) = one(&def) else { return Ok(None) };
    let own: &[(&str, T)] = match ty.as_str() {
        "terms" => &[],
        "histogram" => &[("interval", Num)],
        "date_histogram" => &[
            ("format", Text),
            ("time_zone", Any),
            ("calendar_interval", Text),
            ("fixed_interval", Text),
            ("offset", Scalar),
        ],
        "geotile_grid" => &[("precision", Any), ("bounds", Any)],
        other => return Err(EsError::parsing(format!("invalid source type: {other}")).at_value(other)),
    };
    let Some(o) = body.as_object() else { return Ok(None) };
    let new = object(agg, &ty, name, o, |k| find(own, k).or_else(|| find(SOURCE, k)))?;
    if let Some(d) = o.get("order").and_then(J::as_str) {
        if !d.eq_ignore_ascii_case("asc") && !d.eq_ignore_ascii_case("desc") {
            let why = format!(
                "No enum constant org.elasticsearch.search.sort.SortOrder.{}",
                d.to_uppercase()
            );
            return Err(failed(&ty, "order", EsError::illegal(why)));
        }
    }
    Ok(new.map(|m| json!({ src: { ty: m } })))
}

/// The directions of an `order`.
fn directions(parser: &str, key: &str, o: &Map<String, J>) -> EsResult<()> {
    for d in o.values() {
        let known = |s: &str| s.eq_ignore_ascii_case("asc") || s.eq_ignore_ascii_case("desc");
        if !d.as_str().is_some_and(known) {
            let text = d.as_str().map_or_else(|| d.to_string(), String::from);
            let why = EsError::parsing(format!("Unknown order direction [{text}]"));
            return Err(failed(parser, key, why));
        }
    }
    Ok(())
}
