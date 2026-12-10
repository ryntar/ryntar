//! Pipeline aggregations: computed from the output of other aggregations, after the reduce.
//!
//! Parent pipelines live inside a multi-bucket aggregation and walk its buckets in order (`cumulative_sum`,
//! `derivative`, `serial_diff`, `moving_fn`, `bucket_selector`, `normalize`). Sibling pipelines stand next to
//! a multi-bucket aggregation and summarize one of its metrics (`avg_bucket`, `max_bucket`, `min_bucket`,
//! `sum_bucket`, `stats_bucket`, `extended_stats_bucket`, `percentiles_bucket`).
use crate::error::{EsError, EsResult};
use crate::script::{NoDoc, Script, Val};
use serde_json::{json, Map, Value as J};

#[derive(Debug)]
pub struct Pipe {
    pub op: Op,
    /// `buckets_path` of the single-path pipelines
    pub path: String,
    /// `buckets_path` as a map of script variables (`bucket_selector`)
    pub paths: Vec<(String, String)>,
    /// `gap_policy: insert_zeros` (otherwise buckets without a value are skipped)
    pub zeros: bool,
}

#[derive(Debug)]
pub enum Op {
    CumulativeSum,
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
    Selector(Script),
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
    let zeros = match v.get("gap_policy").and_then(|x| x.as_str()) {
        None | Some("skip") => false,
        Some("insert_zeros") => true,
        Some("keep_values") => false,
        Some(other) => {
            return Err(EsError::parsing(format!(
                "Invalid gap policy: [{other}], accepted values: [insert_zeros, skip, keep_values]"
            )))
        }
    };
    let op = match kind {
        "cumulative_sum" => Op::CumulativeSum,
        "derivative" => Op::Derivative {
            unit_ms: match v.get("unit").and_then(|x| x.as_str()) {
                None => None,
                Some(u) => Some(
                    crate::util::parse_duration(u)
                        .or_else(|| crate::util::parse_duration(&format!("1{u}")))
                        .map(|d| d.as_millis() as f64)
                        .filter(|ms| *ms > 0.0)
                        .ok_or_else(|| EsError::illegal(format!("failed to parse [unit] of [derivative]: [{u}]")))?,
                ),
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
            return Ok(Some(Pipe {
                op: Op::Selector(Script::parse(script)?),
                path: String::new(),
                paths,
                zeros,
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
            sigma: v.get("sigma").and_then(|x| x.as_f64()).unwrap_or(2.0),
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
        zeros,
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

/// Applies a parent pipeline to the buckets of its aggregation. `value_of(bucket, path)` reads a metric.
pub fn apply_parent(
    p: &Pipe,
    name: &str,
    buckets: &mut Vec<Map<String, J>>,
    value_of: &dyn Fn(&Map<String, J>, &str) -> Option<f64>,
) -> EsResult<()> {
    if let Op::Selector(script) = &p.op {
        let mut keep = Vec::with_capacity(buckets.len());
        for b in buckets.iter() {
            let mut params = script.params.clone();
            let mut missing = false;
            for (var, path) in &p.paths {
                match value_of(b, path) {
                    Some(v) if !v.is_nan() => {
                        params.insert(var.clone(), Val::Num(v));
                    }
                    _ if p.zeros => {
                        params.insert(var.clone(), Val::Num(0.0));
                    }
                    _ => missing = true,
                }
            }
            // gap_policy skip: a bucket without one of the values is dropped
            keep.push(if missing {
                false
            } else {
                match script.prog.eval(&params, &NoDoc)? {
                    Val::Bool(b) => b,
                    other => {
                        return Err(EsError::new(
                            400,
                            "aggregation_execution_exception",
                            format!(
                                "bucket_selector script must return a boolean, got [{}]",
                                other.to_json()
                            ),
                        ))
                    }
                }
            });
        }
        let mut it = keep.into_iter();
        buckets.retain(|_| it.next().unwrap_or(false));
        return Ok(());
    }
    // the metric of every bucket; a missing one is a gap
    let values: Vec<Option<f64>> = buckets
        .iter()
        .map(|b| match value_of(b, &p.path) {
            Some(v) if !v.is_nan() => Some(v),
            _ if p.zeros => Some(0.0),
            _ => None,
        })
        .collect();
    let keys: Vec<Option<f64>> = buckets.iter().map(|b| b.get("key").and_then(|k| k.as_f64())).collect();
    let mut set = |i: usize, v: J| {
        buckets[i].insert(name.to_string(), v);
    };
    match &p.op {
        Op::CumulativeSum => {
            let mut sum = 0.0;
            for (i, v) in values.iter().enumerate() {
                sum += v.unwrap_or(0.0);
                set(i, json!({ "value": num(sum) }));
            }
        }
        Op::Derivative { unit_ms } => {
            let mut prev: Option<(f64, Option<f64>)> = None;
            for (i, v) in values.iter().enumerate() {
                let Some(v) = v else { continue };
                if let Some((pv, pk)) = prev {
                    let mut out = json!({ "value": num(v - pv) });
                    if let (Some(unit), Some(k), Some(pk)) = (unit_ms, keys[i], pk) {
                        let span = k - pk;
                        if span != 0.0 {
                            out["normalized_value"] = num((v - pv) / (span / unit));
                        }
                    }
                    set(i, out);
                }
                prev = Some((*v, keys[i]));
            }
        }
        Op::SerialDiff { lag } => {
            for i in *lag..values.len() {
                if let (Some(v), Some(before)) = (values[i], values[i - lag]) {
                    set(i, json!({ "value": num(v - before) }));
                }
            }
        }
        Op::MovingFn { window, shift, func } => {
            for i in 0..values.len() {
                // the window ends just before the bucket, moved right by `shift`
                let end = (i as i64 + shift).clamp(0, values.len() as i64) as usize;
                let start = end.saturating_sub(*window);
                let w: Vec<f64> = values[start..end].iter().flatten().copied().collect();
                set(i, json!({ "value": func.apply(&w).map_or(J::Null, num) }));
            }
        }
        Op::Normalize(method) => {
            let present: Vec<f64> = values.iter().flatten().copied().collect();
            if present.is_empty() {
                return Ok(());
            }
            let n = present.len() as f64;
            let sum: f64 = present.iter().sum();
            let (min, max) = present.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), v| {
                (lo.min(*v), hi.max(*v))
            });
            let mean = sum / n;
            let sd = (present.iter().map(|v| (v - mean) * (v - mean)).sum::<f64>() / n).sqrt();
            let exp_sum: f64 = present.iter().map(|v| v.exp()).sum();
            for (i, v) in values.iter().enumerate() {
                let Some(v) = v else { continue };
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
        Op::Selector(_) | Op::Sibling(_) => {}
    }
    Ok(())
}

/// The value at `metric[.sub]`, `_count` or `_key` of a rendered bucket.
pub(crate) fn bucket_value(b: &Map<String, J>, path: &str) -> Option<f64> {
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
    let v = b.get(name)?;
    match sub {
        Some(s) => v
            .get(s)
            .or_else(|| v.get("values").and_then(|x| x.get(s)))
            // a `top_metrics`: the metric of its first row
            .or_else(|| v.get("top")?.get(0)?.get("metrics")?.get(s))
            .and_then(|x| x.as_f64()),
        None => v.get("value").and_then(|x| x.as_f64()),
    }
}

/// Values of `agg>...>metric` over the buckets of the sibling aggregation `agg`, with the bucket keys.
fn sibling_values(siblings: &Map<String, J>, path: &str, zeros: bool) -> EsResult<Vec<(String, f64)>> {
    let invalid = || {
        EsError::new(
            400,
            "action_request_validation_exception",
            format!("Validation Failed: 1: No aggregation found for path [{path}];"),
        )
    };
    let (first, rest) = path.split_once('>').ok_or_else(|| {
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
            .map(|b| {
                let key = match (b.get("key_as_string"), b.get("key")) {
                    (Some(J::String(s)), _) | (None, Some(J::String(s))) => s.clone(),
                    (_, Some(other)) => other.to_string(),
                    _ => String::new(),
                };
                (key, b)
            })
            .collect(),
        Some(J::Object(m)) => m
            .iter()
            .filter_map(|(k, b)| b.as_object().map(|b| (k.clone(), b)))
            .collect(),
        _ => {
            return Err(EsError::illegal(format!(
                "buckets_path must reference a multi-bucket aggregation, [{first}] is not one"
            )))
        }
    };
    let parts: Vec<&str> = rest.split('>').collect();
    let mut out = Vec::new();
    for (key, b) in buckets {
        // single-bucket aggregations on the way to the metric
        let mut cur = b;
        let mut found = true;
        for part in &parts[..parts.len() - 1] {
            match cur.get(*part).and_then(|x| x.as_object()) {
                Some(next) => cur = next,
                None => {
                    found = false;
                    break;
                }
            }
        }
        let v = if found {
            bucket_value(cur, parts[parts.len() - 1]).filter(|v| !v.is_nan())
        } else {
            None
        };
        match v {
            Some(v) => out.push((key, v)),
            None if zeros => out.push((key, 0.0)),
            None => {}
        }
    }
    Ok(out)
}

/// Computes a sibling pipeline from the rendered aggregations next to it.
pub fn apply_sibling(p: &Pipe, siblings: &Map<String, J>) -> EsResult<J> {
    let Op::Sibling(kind) = &p.op else {
        return Ok(J::Null);
    };
    let vals = sibling_values(siblings, &p.path, p.zeros)?;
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
            let var = (sq / n - avg * avg).max(0.0);
            let var_s = if n > 1.0 {
                (sq - n * avg * avg).max(0.0) / (n - 1.0)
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
            let label = |pct: f64| {
                if pct.fract() == 0.0 {
                    format!("{pct:.1}")
                } else {
                    pct.to_string()
                }
            };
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
                let mut b = json!({"key": i as f64 * 10.0, "doc_count": 1});
                if let Some(v) = v {
                    b["m"] = json!({ "value": v });
                }
                b.as_object().unwrap().clone()
            })
            .collect()
    }

    fn run(kind: &str, def: J, vals: &[Option<f64>]) -> Vec<J> {
        let p = parse(kind, &def).unwrap().unwrap();
        let mut bs = buckets(vals);
        apply_parent(&p, "out", &mut bs, &|b, path| bucket_value(b, path)).unwrap();
        bs.iter()
            .map(|b| b.get("out").map_or(J::Null, |o| o["value"].clone()))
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
            vec![J::Null, json!(3.0), J::Null, json!(5.0)]
        );
        assert_eq!(
            run(
                "derivative",
                json!({"buckets_path": "m", "gap_policy": "insert_zeros"}),
                &vals
            ),
            vec![J::Null, json!(3.0), json!(-4.0), json!(9.0)]
        );
        assert_eq!(
            run("serial_diff", json!({"buckets_path": "m", "lag": 3}), &vals),
            vec![J::Null, J::Null, J::Null, json!(8.0)]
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
            vec![json!(0.0), json!(1.0), json!(5.0), json!(4.0)]
        );
        assert_eq!(mf("MovingFunctions.min(values)")[0], J::Null);
        assert_eq!(mf("MovingFunctions.max(values)")[2], json!(4.0));
        assert_eq!(mf("MovingFunctions.unweightedAvg(values)")[2], json!(2.5));
        assert_eq!(mf("MovingFunctions.linearWeightedAvg(values)")[2], json!(3.0));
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
        apply_parent(&p, "d", &mut bs, &|b, path| bucket_value(b, path)).unwrap();
        assert_eq!(bs[1]["d"], json!({"value": 3.0, "normalized_value": 1.5}));
        // bucket_selector keeps the buckets its script accepts; a bucket without the value goes
        let sel = parse(
            "bucket_selector",
            &json!({"buckets_path": {"v": "m"}, "script": "params.v > 2"}),
        )
        .unwrap()
        .unwrap();
        let mut bs = buckets(&vals);
        apply_parent(&sel, "s", &mut bs, &|b, path| bucket_value(b, path)).unwrap();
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

    #[test]
    fn sibling_pipelines_summarize_a_metric() {
        let siblings = json!({"by": {"buckets": [
            {"key": "a", "doc_count": 2, "m": {"value": 1.0}, "one": {"doc_count": 2, "deep": {"value": 7.0}}},
            {"key": "b", "doc_count": 5, "m": {"value": 4.0}, "one": {"doc_count": 5, "deep": {"value": 3.0}}},
            {"key": "c", "doc_count": 1},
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
