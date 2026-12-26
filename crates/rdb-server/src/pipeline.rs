//! Pipeline aggregations: computed from the output of other aggregations, after the reduce.
//!
//! Parent pipelines live inside a multi-bucket aggregation and walk its buckets in order (`cumulative_sum`,
//! `derivative`, `serial_diff`, `moving_fn`, `bucket_selector`, `normalize`). Sibling pipelines stand next to
//! a multi-bucket aggregation and summarize one of its metrics (`avg_bucket`, `max_bucket`, `min_bucket`,
//! `sum_bucket`, `stats_bucket`, `extended_stats_bucket`, `percentiles_bucket`).
use crate::error::{EsError, EsResult};
use crate::script::{NoDoc, Program, Source, Val};
use serde_json::{json, Map, Value as J};

#[derive(Debug)]
pub struct Pipe {
    pub op: Op,
    /// `buckets_path` of the single-path pipelines
    pub path: String,
    /// `buckets_path` as a map of script variables (`bucket_selector`)
    pub paths: Vec<(String, String)>,
    pub gap: Gap,
}

/// `gap_policy`: what stands for the value of a bucket that has none, or no documents.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Gap {
    Skip,
    Zeros,
    Keep,
}

impl Gap {
    pub fn parse(v: &J) -> EsResult<Gap> {
        match v.get("gap_policy").and_then(|x| x.as_str()) {
            None | Some("skip") => Ok(Gap::Skip),
            Some("insert_zeros") => Ok(Gap::Zeros),
            Some("keep_values") => Ok(Gap::Keep),
            Some(other) => Err(EsError::parsing(format!(
                "Invalid gap policy: [{other}], accepted values: [insert_zeros, skip, keep_values]"
            ))
            .at_value("gap_policy")),
        }
    }

    /// `BucketHelpers.resolveBucketValue`: the value at `path` of a bucket. NaN: the bucket has no such value;
    /// `None`: it has no such aggregation (the first bucket and a `derivative`).
    pub fn value(self, b: &Map<String, J>, path: &str) -> Option<f64> {
        let v = bucket_value(b, path)?;
        // (the number of documents is never missing)
        if path == "_count" {
            return Some(v);
        }
        Some(self.of(b, v))
    }

    /// `GapPolicy.processValue`: for a value of bucket `b`, found below it. A metric of a bucket without
    /// documents is a gap even when it has a value (a sum is 0 there).
    fn of(self, b: &Map<String, J>, v: f64) -> f64 {
        let empty = b.get("doc_count").and_then(|n| n.as_u64()) == Some(0);
        match self {
            Gap::Zeros if !v.is_finite() || empty => 0.0,
            Gap::Skip if v.is_infinite() || empty => f64::NAN,
            Gap::Keep if !v.is_finite() => f64::NAN,
            _ => v,
        }
    }

    /// Whether a script or a sort leaves out a bucket with this value.
    pub fn skips(self, v: Option<f64>) -> bool {
        self != Gap::Zeros && v.is_none_or(f64::is_nan)
    }
}

#[derive(Debug)]
pub enum Op {
    CumulativeSum,
    /// the distinct values of a `cardinality` of every bucket so far
    CumulativeCardinality,
    /// the percentiles of the digests of the buckets in a window
    MovingPercentiles {
        window: usize,
        shift: i64,
        keyed: bool,
    },
    /// `unit` in milliseconds adds `normalized_value`
    Derivative {
        unit_ms: Option<f64>,
    },
    SerialDiff {
        lag: usize,
    },
    MovingFn {
        window: usize,
        shift: i64,
        func: MovFn,
    },
    Selector(Program, Source),
    Normalize(Norm),
    Sibling(Sibling),
}

#[derive(Debug)]
pub enum MovFn {
    Max,
    Min,
    Sum,
    UnweightedAvg,
    LinearWeightedAvg,
    StdDev,
    Ewma(f64),
}

#[derive(Clone, Copy, Debug)]
pub enum Norm {
    Rescale01,
    Rescale0100,
    PercentOfSum,
    Mean,
    ZScore,
    Softmax,
}

#[derive(Debug)]
pub enum Sibling {
    Avg,
    Max,
    Min,
    Sum,
    Stats,
    ExtStats { sigma: f64 },
    Percentiles { percents: Vec<f64>, keyed: bool },
}

impl Pipe {
    pub fn is_sibling(&self) -> bool {
        matches!(self.op, Op::Sibling(_))
    }

    /// The name of a pipeline that must sit in a histogram (it walks the buckets in order), and whether that must
    /// have its empty buckets too.
    pub fn sequential_name(&self) -> Option<(&'static str, bool)> {
        Some(match self.op {
            Op::CumulativeCardinality => ("cumulative_cardinality", false),
            Op::MovingPercentiles { .. } => ("moving_percentiles", false),
            Op::SerialDiff { .. } => ("serial_diff", false),
            Op::CumulativeSum => ("cumulative_sum", true),
            Op::Derivative { .. } => ("derivative", true),
            Op::MovingFn { .. } => ("moving_fn", true),
            _ => return None,
        })
    }
}

fn single_path(kind: &str, v: &J) -> EsResult<String> {
    v.get("buckets_path")
        .and_then(|x| x.as_str())
        .map(String::from)
        .ok_or_else(|| {
            EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: 1: buckets_path must be a single path for [{kind}];"),
            )
        })
}

/// Parses a pipeline aggregation; `None` when `kind` is not one of those handled here.
pub fn parse(kind: &str, v: &J) -> EsResult<Option<Pipe>> {
    let gap = Gap::parse(v)?;
    let op = match kind {
        "cumulative_sum" => Op::CumulativeSum,
        "cumulative_cardinality" => Op::CumulativeCardinality,
        "moving_percentiles" => {
            for k in v.as_object().into_iter().flat_map(|o| o.keys()) {
                if !matches!(
                    k.as_str(),
                    "buckets_path" | "window" | "shift" | "gap_policy" | "format"
                ) {
                    return Err(
                        EsError::x_content(format!("[{{pos}}] [moving_percentiles] unknown field [{k}]")).at_key(k),
                    );
                }
            }
            let window = v
                .get("window")
                .and_then(|x| x.as_i64())
                .ok_or_else(|| EsError::request("Required [window]"))?;
            if window <= 0 {
                return Err(EsError::illegal("[window] must be a positive, non-zero integer."));
            }
            Op::MovingPercentiles {
                window: window as usize,
                shift: v.get("shift").and_then(|x| x.as_i64()).unwrap_or(0),
                keyed: true,
            }
        }
        "derivative" => Op::Derivative {
            unit_ms: match v.get("unit") {
                None => None,
                Some(J::String(u)) => Some(
                    crate::aggs::calendar_unit(u)
                        .or_else(|| crate::util::parse_duration(u).map(|d| d.as_millis() as f64))
                        .ok_or_else(|| {
                            EsError::illegal(format!(
                                "failed to parse setting [DerivativePipelineAggregationBuilder.unit] with value [{u}] as a time value: unit is missing or unrecognized"
                            ))
                        })?,
                ),
                Some(_) => return Err(EsError::parsing("[derivative] unexpected value of [unit]").at_value("unit")),
            },
        },
        "serial_diff" => {
            let lag = v.get("lag").and_then(|x| x.as_i64()).unwrap_or(1);
            if lag <= 0 {
                return Err(EsError::illegal(
                    "Lag must be a positive, non-zero integer.  Value supplied was",
                ));
            }
            Op::SerialDiff { lag: lag as usize }
        }
        "moving_fn" => {
            let window = v
                .get("window")
                .and_then(|x| x.as_i64())
                .ok_or_else(|| EsError::parsing("[moving_fn] requires [window]"))?;
            if window <= 0 {
                return Err(EsError::illegal("[window] must be a positive, non-zero integer."));
            }
            let script = v
                .get("script")
                .ok_or_else(|| EsError::parsing("[moving_fn] requires [script]"))?;
            let src = match script {
                J::String(s) => s.as_str(),
                other => other
                    .get("source")
                    .and_then(|x| x.as_str())
                    .ok_or_else(|| EsError::parsing("[moving_fn] [script] requires [source]"))?,
            };
            Op::MovingFn {
                window: window as usize,
                shift: v.get("shift").and_then(|x| x.as_i64()).unwrap_or(0),
                func: moving_function(src, script.get("params"))?,
            }
        }
        "bucket_selector" => {
            let script = v
                .get("script")
                .ok_or_else(|| EsError::parsing("[bucket_selector] requires [script]"))?;
            let paths = match v.get("buckets_path") {
                Some(J::Object(m)) => m
                    .iter()
                    .map(|(k, p)| {
                        p.as_str()
                            .map(|p| (k.clone(), p.to_string()))
                            .ok_or_else(|| EsError::parsing("[buckets_path] values must be strings"))
                    })
                    .collect::<EsResult<Vec<_>>>()?,
                Some(J::String(p)) => vec![("_value".to_string(), p.clone())],
                _ => return Err(EsError::parsing("[bucket_selector] requires [buckets_path]")),
            };
            let script = Source::parse(script)?;
            return Ok(Some(Pipe {
                op: Op::Selector(script.compile()?, script),
                path: String::new(),
                paths,
                gap,
            }));
        }
        "normalize" => Op::Normalize(match v.get("method").and_then(|x| x.as_str()) {
            Some("rescale_0_1") => Norm::Rescale01,
            Some("rescale_0_100") => Norm::Rescale0100,
            Some("percent_of_sum") => Norm::PercentOfSum,
            Some("mean") => Norm::Mean,
            Some("z-score") | Some("zscore") => Norm::ZScore,
            Some("softmax") => Norm::Softmax,
            Some(other) => return Err(EsError::illegal(format!("invalid method [{other}]"))),
            None => return Err(EsError::parsing("[normalize] requires [method]")),
        }),
        "avg_bucket" => Op::Sibling(Sibling::Avg),
        "max_bucket" => Op::Sibling(Sibling::Max),
        "min_bucket" => Op::Sibling(Sibling::Min),
        "sum_bucket" => Op::Sibling(Sibling::Sum),
        "stats_bucket" => Op::Sibling(Sibling::Stats),
        "extended_stats_bucket" => Op::Sibling(Sibling::ExtStats {
            sigma: match v.get("sigma") {
                None => 2.0,
                Some(J::Number(n)) => match n.as_f64() {
                    Some(x) if x >= 0.0 => x,
                    _ => return Err(EsError::illegal("sigma must be a non-negative double")),
                },
                Some(_) => return Err(EsError::parsing("Unexpected value of [sigma] in [extended_stats_bucket]")),
            },
        }),
        "percentiles_bucket" => {
            let percents = match v.get("percents") {
                None => vec![1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0],
                Some(J::Array(a)) => a
                    .iter()
                    .map(|x| {
                        x.as_f64()
                            .filter(|p| (0.0..=100.0).contains(p))
                            .ok_or_else(|| EsError::illegal("[percents] must be numbers in [0, 100]"))
                    })
                    .collect::<EsResult<_>>()?,
                Some(_) => return Err(EsError::parsing("[percents] must be an array")),
            };
            Op::Sibling(Sibling::Percentiles {
                percents,
                keyed: v.get("keyed").and_then(|x| x.as_bool()).unwrap_or(true),
            })
        }
        _ => return Ok(None),
    };
    Ok(Some(Pipe {
        op,
        path: single_path(kind, v)?,
        paths: Vec::new(),
        gap,
    }))
}

/// `MovingFunctions.<name>(values, ...)` — the predefined window functions.
fn moving_function(src: &str, params: Option<&J>) -> EsResult<MovFn> {
    let compact: String = src.chars().filter(|c| !c.is_whitespace()).collect();
    let body = compact.strip_prefix("return").unwrap_or(&compact).trim_end_matches(';');
    let call = body
        .strip_prefix("MovingFunctions.")
        .ok_or_else(|| EsError::unsupported("[moving_fn] scripts other than a call of a MovingFunctions function"))?;
    let (name, args) = call
        .split_once('(')
        .and_then(|(n, rest)| rest.strip_suffix(')').map(|a| (n, a)))
        // the closing parenthesis must end this call: `max(values)+min(values)` is not one call
        .filter(|(_, a)| {
            a.chars().try_fold(0i32, |d, c| {
                Some(d + (c == '(') as i32 - (c == ')') as i32).filter(|d| *d >= 0)
            }) == Some(0)
        })
        .ok_or_else(|| EsError::parsing("[moving_fn] malformed script"))?;
    Ok(match name {
        "max" => MovFn::Max,
        "min" => MovFn::Min,
        "sum" => MovFn::Sum,
        "unweightedAvg" => MovFn::UnweightedAvg,
        "linearWeightedAvg" => MovFn::LinearWeightedAvg,
        "stdDev" => MovFn::StdDev,
        "ewma" => {
            let alpha = args.split(',').nth(1).unwrap_or("");
            let a = alpha
                .parse::<f64>()
                .ok()
                .or_else(|| {
                    alpha
                        .strip_prefix("params.")
                        .or_else(|| {
                            alpha
                                .strip_prefix("params[")?
                                .strip_suffix(']')?
                                .get(1..)?
                                .strip_suffix(['\'', '"'])
                        })
                        .and_then(|p| params.and_then(|m| m.get(p)).and_then(|x| x.as_f64()))
                })
                .ok_or_else(|| EsError::parsing("[moving_fn] ewma requires a numeric alpha"))?;
            MovFn::Ewma(a)
        }
        other => {
            return Err(EsError::unsupported(format!(
                "[moving_fn] function [MovingFunctions.{other}]"
            )))
        }
    })
}

impl MovFn {
    /// Value over a window (oldest first). An empty window sums to zero and has no other value.
    fn apply(&self, w: &[f64]) -> Option<f64> {
        if w.is_empty() {
            return matches!(self, MovFn::Sum).then_some(0.0);
        }
        let n = w.len() as f64;
        Some(match self {
            MovFn::Max => w.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            MovFn::Min => w.iter().copied().fold(f64::INFINITY, f64::min),
            MovFn::Sum => w.iter().sum(),
            MovFn::UnweightedAvg => w.iter().sum::<f64>() / n,
            MovFn::LinearWeightedAvg => {
                let (mut sum, mut div) = (0.0, 0.0);
                for (i, v) in w.iter().enumerate() {
                    sum += v * (i + 1) as f64;
                    div += (i + 1) as f64;
                }
                sum / div
            }
            MovFn::StdDev => {
                let avg = w.iter().sum::<f64>() / n;
                (w.iter().map(|v| (v - avg) * (v - avg)).sum::<f64>() / n).sqrt()
            }
            MovFn::Ewma(alpha) => {
                let mut acc = w[0];
                for v in &w[1..] {
                    acc = alpha * v + (1.0 - alpha) * acc;
                }
                acc
            }
        })
    }
}

fn num(v: f64) -> J {
    if v.is_finite() {
        serde_json::Number::from_f64(v).map(J::Number).unwrap_or(J::Null)
    } else {
        J::Null
    }
}

/// Puts what a pipeline computed into a bucket. Pipelines and buckets multiply: each value is counted.
pub(crate) fn put(b: &mut Map<String, J>, name: &str, v: J) {
    crate::memgov::made(2 * name.len() + crate::util::json_heap(&v) + 256, "<reduce_aggs>");
    b.insert(name.to_string(), v);
}

/// Applies a parent pipeline to the buckets of its aggregation. `value_of(bucket, path)` reads a metric.
pub fn apply_parent(p: &Pipe, name: &str, buckets: &mut Vec<Map<String, J>>) -> EsResult<()> {
    if let Op::Selector(prog, script) = &p.op {
        // (the script sees the gaps: no bucket is left out because of one; a path replaces the parameter of
        // its name)
        let set = |vars: &mut std::collections::HashMap<String, Val>, b: &Map<String, J>| {
            for (var, path) in &p.paths {
                crate::script::set_var(vars, var, p.gap.value(b, path).map_or(Val::Null, Val::Num));
            }
        };
        let mut vars = script.params.clone();
        let mut keep = Vec::with_capacity(buckets.len());
        for (i, b) in buckets.iter().enumerate() {
            crate::util::paced(64);
            set(&mut vars, b);
            let kept = prog.eval(&vars, &NoDoc).map_err(|e| {
                let mut vars = script.params.clone();
                EsError::reduce_failure(script.runtime_error(
                    |see| {
                        for b in &buckets[..=i] {
                            set(&mut vars, b);
                            if !see(&vars) {
                                break;
                            }
                        }
                    },
                    e,
                ))
            })?;
            keep.push(match kept {
                Val::Bool(b) => b,
                other => {
                    return Err(EsError::reduce_failure(EsError::new(
                        400,
                        "aggregation_execution_exception",
                        format!(
                            "bucket_selector script must return a boolean, got [{}]",
                            other.to_json()
                        ),
                    )))
                }
            });
        }
        let mut it = keep.into_iter();
        buckets.retain(|_| it.next().unwrap_or(false));
        return Ok(());
    }
    if let Op::MovingPercentiles { window, shift, keyed } = p.op {
        return crate::aggs::moving_percentiles(buckets, name, &p.path, window, shift, keyed);
    }
    if let Op::CumulativeCardinality = p.op {
        let mut union: Option<crate::aggs::CardUnion> = None;
        for b in buckets.iter_mut() {
            let card = crate::aggs::kept_card(b, &p.path)?;
            let u = union.get_or_insert_with(|| crate::aggs::CardUnion::new(&card));
            u.add(card);
            put(b, name, json!({ "value": u.estimate() }));
        }
        return Ok(());
    }
    // (these two do not read the `gap_policy`)
    let gap = match &p.op {
        Op::CumulativeSum => Gap::Zeros,
        Op::Normalize(_) => Gap::Skip,
        _ => p.gap,
    };
    let values: Vec<Option<f64>> = buckets.iter().map(|b| gap.value(b, &p.path)).collect();
    let keys: Vec<Option<f64>> = buckets.iter().map(|b| b.get("key").and_then(|k| k.as_f64())).collect();
    let mut set = |i: usize, v: J| {
        put(&mut buckets[i], name, v);
    };
    let present = |v: &Option<f64>| v.filter(|v| !v.is_nan());
    match &p.op {
        Op::CumulativeSum => {
            let mut sum = 0.0;
            for (i, v) in values.iter().enumerate() {
                sum += v.unwrap_or(0.0);
                set(i, json!({ "value": num(sum) }));
            }
        }
        Op::Derivative { unit_ms } => {
            // (a gap is NaN, and so are the derivatives on both sides of it: they print `null`)
            for i in 1..values.len() {
                let (Some(v), Some(before)) = (values[i], values[i - 1]) else {
                    continue;
                };
                let mut out = json!({ "value": num(v - before) });
                if let (Some(unit), Some(k), Some(pk)) = (unit_ms, keys[i], keys[i - 1]) {
                    let span = (k - pk) / unit;
                    if span > 0.0 {
                        out["normalized_value"] = num((v - before) / span);
                    }
                }
                set(i, out);
            }
        }
        Op::SerialDiff { lag } => {
            for i in *lag..values.len() {
                if let (Some(v), Some(before)) = (present(&values[i]), present(&values[i - lag])) {
                    set(i, json!({ "value": num(v - before) }));
                }
            }
        }
        Op::MovingFn { window, shift, func } => {
            // the window moves over the values alone: a bucket without one takes no part and gets no result
            let all: Vec<f64> = values.iter().filter_map(present).collect();
            let at = |i: i64| i.clamp(0, all.len() as i64) as usize;
            let with_value = (0..values.len()).filter(|i| present(&values[*i]).is_some());
            for (n, i) in with_value.enumerate() {
                crate::util::in_time();
                // it ends just before the bucket, moved right by `shift`
                let end = (n as i64).saturating_add(*shift);
                let start = end.saturating_sub((*window).try_into().unwrap_or(i64::MAX));
                let w = &all[at(start)..at(end)];
                set(i, json!({ "value": func.apply(w).map_or(J::Null, num) }));
            }
        }
        Op::Normalize(method) => {
            let present: Vec<f64> = values.iter().filter_map(present).collect();
            let n = present.len() as f64;
            let sum: f64 = present.iter().sum();
            let (min, max) = present.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), v| {
                (lo.min(*v), hi.max(*v))
            });
            let mean = sum / n;
            let sd = (present.iter().map(|v| (v - mean) * (v - mean)).sum::<f64>() / n).sqrt();
            let exp_sum: f64 = present.iter().map(|v| v.exp()).sum();
            for (i, v) in values.iter().enumerate() {
                let Some(v) = v.filter(|v| !v.is_nan()) else {
                    set(i, json!({ "value": null }));
                    continue;
                };
                let x = match method {
                    Norm::Rescale01 => (v - min) / (max - min),
                    Norm::Rescale0100 => 100.0 * (v - min) / (max - min),
                    Norm::PercentOfSum => v / sum,
                    Norm::Mean => (v - mean) / (max - min),
                    Norm::ZScore => (v - mean) / sd,
                    Norm::Softmax => v.exp() / exp_sum,
                };
                set(i, json!({ "value": num(x) }));
            }
        }
        Op::Selector(..) | Op::Sibling(_) | Op::CumulativeCardinality | Op::MovingPercentiles { .. } => {}
    }
    Ok(())
}

/// The value at `metric[.sub]`, `_count` or `_key` of a rendered bucket, also below single-bucket aggregations
/// in it (`agg>metric`). NaN: the metric has no value (it prints `null`); `None`: there is no such metric.
pub(crate) fn bucket_value(b: &Map<String, J>, path: &str) -> Option<f64> {
    if let Some((first, rest)) = path.split_once('>') {
        let single = b
            .get(first.trim())?
            .as_object()
            .filter(|o| o.contains_key("doc_count"))?;
        return bucket_value(single, rest.trim());
    }
    if path == "_count" {
        return b.get("doc_count").and_then(|x| x.as_f64());
    }
    if path == "_key" {
        return b.get("key").and_then(|x| x.as_f64());
    }
    // `agg.metric` or `agg[metric]`
    let (name, sub) = match path.find(['.', '[']) {
        Some(i) => (&path[..i], Some(path[i + 1..].trim_end_matches(']'))),
        None => (path, None),
    };
    let number = |x: &J| if x.is_null() { Some(f64::NAN) } else { x.as_f64() };
    let v = b.get(name)?;
    let Some(s) = sub else {
        return v.get("value").and_then(number);
    };
    let x = v
        .get(s)
        .or_else(|| v.get("values").and_then(|x| x.get(s)))
        .or_else(|| v.get("doc_count").filter(|_| s == "_count"))
        // a `top_metrics`: the metric of its first row
        .or_else(|| v.get("top")?.get(0)?.get("metrics")?.get(s));
    match x {
        Some(x) => number(x),
        None => v.get("top").map(|_| f64::NAN),
    }
}

/// Values of `agg>...>metric` over the buckets of the sibling aggregation `agg`, with the bucket keys.
fn sibling_values(siblings: &Map<String, J>, path: &str, gap: Gap) -> EsResult<Vec<(String, f64)>> {
    let invalid = || {
        EsError::new(
            400,
            "action_request_validation_exception",
            format!("Validation Failed: 1: No aggregation found for path [{path}];"),
        )
    };
    // (`agg._count`: the metric is what stands after the last point)
    let short = || path.rsplit_once('.').filter(|(a, m)| !a.is_empty() && !m.is_empty());
    let (first, rest) = path.split_once('>').or_else(short).ok_or_else(|| {
        EsError::illegal(format!(
            "buckets_path must reference a multi-bucket aggregation and a metric in it (agg>metric), got [{path}]"
        ))
    })?;
    let (mut agg, mut rest) = (siblings.get(first).ok_or_else(invalid)?, rest);
    // single-bucket aggregations on the way to the buckets
    while agg.get("buckets").is_none() && agg.get("doc_count").is_some() {
        let Some((next, more)) = rest.split_once('>') else {
            break;
        };
        agg = agg.get(next).ok_or_else(invalid)?;
        rest = more;
    }
    let buckets: Vec<(String, &Map<String, J>)> = match agg.get("buckets") {
        Some(J::Array(a)) => a
            .iter()
            .filter_map(|b| b.as_object())
            .inspect(|b| {
                let len = |k: &str| b.get(k).and_then(|k| k.as_str()).map_or(0, str::len);
                crate::memgov::made(len("key") + len("key_as_string") + 64, "<reduce_aggs>");
            })
            .map(|b| {
                let key = match (b.get("key_as_string"), b.get("key")) {
                    (Some(J::String(s)), _) | (None, Some(J::String(s))) => s.clone(),
                    (_, Some(J::Object(k))) => crate::tseries::key_text(k),
                    (_, Some(other)) => other.to_string(),
                    _ => String::new(),
                };
                (key, b)
            })
            .collect(),
        Some(J::Object(m)) => m
            .iter()
            .inspect(|(k, _)| crate::memgov::made(k.len() + 64, "<reduce_aggs>"))
            .filter_map(|(k, b)| b.as_object().map(|b| (k.clone(), b)))
            .collect(),
        _ => {
            return Err(EsError::illegal(format!(
                "buckets_path must reference a multi-bucket aggregation, [{first}] is not one"
            )))
        }
    };
    let values = buckets.into_iter().filter_map(|(key, b)| {
        let v = gap.value(b, rest).filter(|v| !v.is_nan())?;
        Some((key, v))
    });
    Ok(values.collect())
}

/// Computes a sibling pipeline from the rendered aggregations next to it.
pub fn apply_sibling(p: &Pipe, siblings: &Map<String, J>) -> EsResult<J> {
    let Op::Sibling(kind) = &p.op else {
        return Ok(J::Null);
    };
    let vals = sibling_values(siblings, &p.path, p.gap)?;
    let nums: Vec<f64> = vals.iter().map(|v| v.1).collect();
    let n = nums.len() as f64;
    let sum: f64 = nums.iter().sum();
    let extreme = |best: fn(f64, f64) -> bool| -> J {
        let mut top: Option<f64> = None;
        for v in &nums {
            if top.is_none_or(|t| best(*v, t)) {
                top = Some(*v);
            }
        }
        match top {
            Some(t) => {
                let keys: Vec<&String> = vals.iter().filter(|v| v.1 == t).map(|v| &v.0).collect();
                json!({"value": num(t), "keys": keys})
            }
            None => json!({"value": null, "keys": []}),
        }
    };
    let (min, max) = nums.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), v| {
        (lo.min(*v), hi.max(*v))
    });
    Ok(match kind {
        Sibling::Avg => json!({"value": if nums.is_empty() { J::Null } else { num(sum / n) }}),
        Sibling::Sum => json!({ "value": num(sum) }),
        Sibling::Max => extreme(|a, b| a > b),
        Sibling::Min => extreme(|a, b| a < b),
        Sibling::Stats => {
            if nums.is_empty() {
                json!({"count": 0, "min": null, "max": null, "avg": null, "sum": 0.0})
            } else {
                json!({"count": nums.len(), "min": num(min), "max": num(max), "avg": num(sum / n), "sum": num(sum)})
            }
        }
        Sibling::ExtStats { sigma } => {
            if nums.is_empty() {
                return Ok(json!({
                    "count": 0, "min": null, "max": null, "avg": null, "sum": 0.0, "sum_of_squares": null,
                    "variance": null, "variance_population": null, "variance_sampling": null,
                    "std_deviation": null, "std_deviation_population": null, "std_deviation_sampling": null,
                    "std_deviation_bounds": {"upper": null, "lower": null, "upper_population": null,
                        "lower_population": null, "upper_sampling": null, "lower_sampling": null}
                }));
            }
            let avg = sum / n;
            let sq: f64 = nums.iter().map(|v| v * v).sum();
            // (`InternalExtendedStats`, operation for operation: another order ends in other last digits)
            let around = sq - sum * sum / n;
            let var = (around / n).max(0.0);
            let var_s = if n > 1.0 {
                (around / (n - 1.0)).max(0.0)
            } else {
                f64::NAN
            };
            let (sd, sd_s) = (var.sqrt(), var_s.sqrt());
            json!({
                "count": nums.len(), "min": num(min), "max": num(max), "avg": num(avg), "sum": num(sum),
                "sum_of_squares": num(sq), "variance": num(var), "variance_population": num(var),
                "variance_sampling": num(var_s), "std_deviation": num(sd), "std_deviation_population": num(sd),
                "std_deviation_sampling": num(sd_s),
                "std_deviation_bounds": {
                    "upper": num(avg + sigma * sd), "lower": num(avg - sigma * sd),
                    "upper_population": num(avg + sigma * sd), "lower_population": num(avg - sigma * sd),
                    "upper_sampling": num(avg + sigma * sd_s), "lower_sampling": num(avg - sigma * sd_s)
                }
            })
        }
        Sibling::Percentiles { percents, keyed } => {
            let mut sorted = nums.clone();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            // nearest rank, as Elasticsearch computes percentiles of buckets
            let at = |pct: f64| -> J {
                if sorted.is_empty() {
                    return J::Null;
                }
                let i = ((pct / 100.0) * (sorted.len() - 1) as f64).round() as usize;
                num(sorted[i.min(sorted.len() - 1)])
            };
            let label = crate::util_fmt::java_double_string;
            if *keyed {
                json!({"values": percents.iter().map(|p| (label(*p), at(*p))).collect::<Map<String, J>>()})
            } else {
                json!({"values": percents.iter().map(|p| json!({"key": p, "value": at(*p)})).collect::<Vec<_>>()})
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn buckets(vals: &[Option<f64>]) -> Vec<Map<String, J>> {
        vals.iter()
            .enumerate()
            .map(|(i, v)| {
                let b = json!({"key": i as f64 * 10.0, "doc_count": 1, "m": {"value": v}});
                b.as_object().unwrap().clone()
            })
            .collect()
    }

    fn run(kind: &str, def: J, vals: &[Option<f64>]) -> Vec<J> {
        let p = parse(kind, &def).unwrap().unwrap();
        let mut bs = buckets(vals);
        apply_parent(&p, "out", &mut bs).unwrap();
        bs.iter()
            .map(|b| b.get("out").map_or(json!("none"), |o| o["value"].clone()))
            .collect()
    }

    #[test]
    fn parent_pipelines_walk_the_buckets() {
        let vals = [Some(1.0), Some(4.0), None, Some(9.0)];
        let path = json!({"buckets_path": "m"});
        assert_eq!(
            run("cumulative_sum", path.clone(), &vals),
            vec![json!(1.0), json!(5.0), json!(5.0), json!(14.0)]
        );
        assert_eq!(
            run("derivative", path.clone(), &vals),
            vec![json!("none"), json!(3.0), J::Null, J::Null]
        );
        assert_eq!(
            run(
                "derivative",
                json!({"buckets_path": "m", "gap_policy": "insert_zeros"}),
                &vals
            ),
            vec![json!("none"), json!(3.0), json!(-4.0), json!(9.0)]
        );
        assert_eq!(
            run("serial_diff", json!({"buckets_path": "m", "lag": 3}), &vals),
            vec![json!("none"), json!("none"), json!("none"), json!(8.0)]
        );
        let mf = |f: &str| {
            run(
                "moving_fn",
                json!({"buckets_path": "m", "window": 2, "script": f}),
                &vals,
            )
        };
        assert_eq!(
            mf("MovingFunctions.sum(values)"),
            vec![json!(0.0), json!(1.0), json!("none"), json!(5.0)]
        );
        assert_eq!(mf("MovingFunctions.min(values)")[0], J::Null);
        assert_eq!(mf("MovingFunctions.max(values)")[3], json!(4.0));
        assert_eq!(mf("MovingFunctions.unweightedAvg(values)")[3], json!(2.5));
        assert_eq!(mf("MovingFunctions.linearWeightedAvg(values)")[3], json!(3.0));
        assert_eq!(
            run(
                "normalize",
                json!({"buckets_path": "m", "method": "percent_of_sum"}),
                &vals
            )[1],
            json!(4.0 / 14.0)
        );
        assert_eq!(
            run(
                "normalize",
                json!({"buckets_path": "m", "method": "rescale_0_1"}),
                &vals
            )[3],
            json!(1.0)
        );
        // a unit turns the derivative into a rate per unit of the key
        let p = parse("derivative", &json!({"buckets_path": "m", "unit": "5ms"}))
            .unwrap()
            .unwrap();
        let mut bs = buckets(&vals[..2]);
        apply_parent(&p, "d", &mut bs).unwrap();
        assert_eq!(bs[1]["d"], json!({"value": 3.0, "normalized_value": 1.5}));
        // bucket_selector keeps the buckets its script accepts; a bucket without the value goes
        let sel = parse(
            "bucket_selector",
            &json!({"buckets_path": {"v": "m"}, "script": "params.v > 2"}),
        )
        .unwrap()
        .unwrap();
        let mut bs = buckets(&vals);
        apply_parent(&sel, "s", &mut bs).unwrap();
        assert_eq!(
            bs.iter().map(|b| b["key"].clone()).collect::<Vec<_>>(),
            vec![json!(10.0), json!(30.0)]
        );
        assert!(parse(
            "moving_fn",
            &json!({"buckets_path": "m", "window": 0, "script": "MovingFunctions.sum(values)"})
        )
        .is_err());
        assert!(parse(
            "moving_fn",
            &json!({"buckets_path": "m", "window": 2, "script": "values.length"})
        )
        .is_err());
        assert!(parse("serial_diff", &json!({"buckets_path": "m", "lag": 0})).is_err());
        assert!(parse("cumulative_sum", &json!({})).is_err());
        assert!(parse("terms", &json!({})).unwrap().is_none());
    }

    /// A metric of a bucket without documents is a gap, also when it has a value (the sum 0); a bucket
    /// without the metric at all is none for every policy. (The derivatives as Elasticsearch 9.5.7 printed
    /// them, the rest by its `BucketHelpers`.)
    #[test]
    fn gaps() {
        let by = json!([
            {"key": 0.0, "doc_count": 1, "s": {"value": 1.0}},
            {"key": 2.0, "doc_count": 2, "s": {"value": 5.5}, "f": {"doc_count": 2, "s": {"value": 4.0}}},
            {"key": 4.0, "doc_count": 0, "s": {"value": 0.0}, "f": {"doc_count": 0, "s": {"value": 0.0}}},
            {"key": 6.0, "doc_count": 1, "s": {"value": 7.0}}
        ]);
        let buckets = || -> Vec<Map<String, J>> { serde_json::from_value(by.clone()).unwrap() };
        let run = |kind: &str, def: J| -> Vec<J> {
            let mut bs = buckets();
            apply_parent(&parse(kind, &def).unwrap().unwrap(), "out", &mut bs).unwrap();
            let out = bs
                .iter()
                .map(|b| b.get("out").map_or(json!("none"), |o| o["value"].clone()));
            out.collect()
        };
        let der = |policy: &str| run("derivative", json!({"buckets_path": "s", "gap_policy": policy}));
        assert_eq!(der("skip"), vec![json!("none"), json!(4.5), J::Null, J::Null]);
        assert_eq!(
            der("keep_values"),
            vec![json!("none"), json!(4.5), json!(-5.5), json!(7.0)]
        );
        assert_eq!(der("insert_zeros"), der("keep_values"));
        let deep = run(
            "derivative",
            json!({"buckets_path": "f>s", "gap_policy": "insert_zeros"}),
        );
        assert_eq!(deep, vec![json!("none"), json!("none"), json!(-4.0), json!("none")]);
        assert_eq!(
            run("normalize", json!({"buckets_path": "s", "method": "percent_of_sum"}))[2..],
            [J::Null, json!(7.0 / 13.5)]
        );
        let b = &buckets()[2];
        assert_eq!(Gap::Skip.value(b, "_count"), Some(0.0));
        assert!(Gap::Skip.skips(Gap::Skip.value(b, "s")) && !Gap::Zeros.skips(None));
        let siblings = json!({"by": {"buckets": by}});
        let min = |policy: &str| {
            let p = parse("min_bucket", &json!({"buckets_path": "by>s", "gap_policy": policy}));
            apply_sibling(&p.unwrap().unwrap(), siblings.as_object().unwrap()).unwrap()["value"].clone()
        };
        assert_eq!((min("skip"), min("keep_values")), (json!(1.0), json!(0.0)));
    }

    /// `params` of the scripts of pipelines; a path takes the place of the parameter of its name, as in
    /// `BucketSelectorPipelineAggregator`.
    #[test]
    fn script_params() {
        let run = |kind: &str, def: J| {
            let mut bs = buckets(&[Some(1.0), Some(4.0), Some(9.0)]);
            apply_parent(&parse(kind, &def).unwrap().unwrap(), "out", &mut bs).unwrap();
            bs
        };
        let script = json!({"source": "params.v > params.min", "params": {"min": 3, "v": 0}});
        let kept = run("bucket_selector", json!({"buckets_path": {"v": "m"}, "script": script}));
        assert_eq!(kept.len(), 2);
        for a in ["params.a", "params['a']"] {
            let script = json!({"source": format!("MovingFunctions.ewma(values, {a})"), "params": {"a": 0.5}});
            let moved = run("moving_fn", json!({"buckets_path": "m", "window": 2, "script": script}));
            assert_eq!(moved[2]["out"]["value"], 2.5);
        }
    }

    #[test]
    fn sibling_pipelines_summarize_a_metric() {
        let siblings = json!({"by": {"buckets": [
            {"key": "a", "doc_count": 2, "m": {"value": 1.0}, "one": {"doc_count": 2, "deep": {"value": 7.0}}},
            {"key": "b", "doc_count": 5, "m": {"value": 4.0}, "one": {"doc_count": 5, "deep": {"value": 3.0}}},
            {"key": "c", "doc_count": 1, "m": {"value": null}},
            {"key": "d", "doc_count": 1, "m": {"value": 4.0}}
        ]}});
        let s = siblings.as_object().unwrap();
        let run = |kind: &str, def: J| apply_sibling(&parse(kind, &def).unwrap().unwrap(), s).unwrap();
        let path = json!({"buckets_path": "by>m"});
        assert_eq!(run("avg_bucket", path.clone()), json!({"value": 3.0}));
        assert_eq!(run("sum_bucket", path.clone()), json!({"value": 9.0}));
        assert_eq!(
            run("max_bucket", path.clone()),
            json!({"value": 4.0, "keys": ["b", "d"]})
        );
        assert_eq!(run("min_bucket", path.clone()), json!({"value": 1.0, "keys": ["a"]}));
        assert_eq!(
            run("stats_bucket", path.clone()),
            json!({"count": 3, "min": 1.0, "max": 4.0, "avg": 3.0, "sum": 9.0})
        );
        assert_eq!(
            run("avg_bucket", json!({"buckets_path": "by>_count"})),
            json!({"value": 2.25})
        );
        assert_eq!(
            run("sum_bucket", json!({"buckets_path": "by>one>deep"})),
            json!({"value": 10.0})
        );
        assert_eq!(
            run(
                "avg_bucket",
                json!({"buckets_path": "by>m", "gap_policy": "insert_zeros"})
            ),
            json!({"value": 2.25})
        );
        assert_eq!(
            run(
                "percentiles_bucket",
                json!({"buckets_path": "by>m", "percents": [50, 100]})
            ),
            json!({"values": {"50.0": 4.0, "100.0": 4.0}})
        );
        assert_eq!(run("extended_stats_bucket", path)["variance"], json!(2.0));
        assert!(apply_sibling(
            &parse("avg_bucket", &json!({"buckets_path": "nope>m"}))
                .unwrap()
                .unwrap(),
            s
        )
        .is_err());
        assert!(apply_sibling(&parse("avg_bucket", &json!({"buckets_path": "m"})).unwrap().unwrap(), s).is_err());
    }
}
