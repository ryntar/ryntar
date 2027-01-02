//! Queries that compute or reshape scores: `function_score`, `script_score`, `script`, `distance_feature`,
//! `boosting`, `pinned`, `terms_set`.
use crate::error::{EsError, EsResult};
use crate::index::{Dv, SegState};
use crate::mapping::{FType, FieldDef};
use crate::painless::context;
use crate::query::{Res, ShardCtx, Q};
use crate::rowscript::{no_query, RowScript, SegScript, PIECE};
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use serde_json::Value as J;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mode {
    Multiply,
    Sum,
    Avg,
    First,
    Max,
    Min,
    Replace,
}

#[derive(Clone, Debug)]
pub struct FunctionScore {
    pub query: Q,
    pub functions: Arc<[Func]>,
    pub score_mode: Mode,
    pub boost_mode: Mode,
    pub max_boost: f32,
    pub min_score: Option<f32>,
    pub boost: f32,
}

#[derive(Debug)]
pub struct Func {
    pub filter: Option<Q>,
    pub weight: Option<f32>,
    pub kind: FuncKind,
}

impl FuncKind {
    /// The field whose values the function reads.
    pub fn field(&self) -> Option<&str> {
        match self {
            FuncKind::FieldValue { field, .. } | FuncKind::Decay { field, .. } => Some(field),
            FuncKind::Random { field, .. } => field.as_deref(),
            FuncKind::Weight | FuncKind::Script(_) => None,
        }
    }
}

// (one a query has, not one a document)
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum FuncKind {
    /// only a `weight`
    Weight,
    FieldValue {
        field: String,
        factor: f64,
        modifier: Modifier,
        missing: Option<f64>,
    },
    Script(Arc<RowScript>),
    Random {
        seed: u32,
        /// (only with a seed of the request)
        field: Option<String>,
    },
    Decay {
        shape: Shape,
        field: String,
        /// `origin`, `scale`, `offset` and `decay`, which are read as the field is ([`Fall`])
        params: serde_json::Map<String, J>,
        /// how the distances of a document with several values combine
        mode: DecayMode,
    },
}

/// `multi_value_mode` of a decay function.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum DecayMode {
    Min,
    Max,
    Avg,
    Sum,
    Median,
}

impl DecayMode {
    /// Combines the distances `fill` puts into the list; `None` without any. The list is used again and again.
    // (not a part of the loop over the rows, which other functions share)
    #[inline(never)]
    fn of(self, fill: impl FnOnce(&mut Vec<f64>)) -> Option<f64> {
        thread_local! {
            static DISTANCES: std::cell::RefCell<Vec<f64>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        DISTANCES.with_borrow_mut(|ds| {
            ds.clear();
            fill(ds);
            (!ds.is_empty()).then(|| self.pick(ds))
        })
    }

    fn pick(self, v: &mut [f64]) -> f64 {
        let ds = &*v;
        match self {
            DecayMode::Min => ds.iter().copied().fold(f64::INFINITY, f64::min),
            DecayMode::Max => ds.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            DecayMode::Sum => ds.iter().sum(),
            DecayMode::Avg => ds.iter().sum::<f64>() / ds.len() as f64,
            DecayMode::Median => {
                v.sort_by(|a, b| a.total_cmp(b));
                let n = v.len();
                if n == 0 {
                    f64::INFINITY
                } else if n % 2 == 1 {
                    v[n / 2]
                } else {
                    (v[n / 2 - 1] + v[n / 2]) / 2.0
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Modifier {
    None,
    Log,
    Log1p,
    Log2p,
    Ln,
    Ln1p,
    Ln2p,
    Square,
    Sqrt,
    Reciprocal,
}

#[derive(Clone, Copy, Debug)]
pub enum Shape {
    Gauss,
    Exp,
    Linear,
}

fn bad(reason: impl Into<String>) -> EsError {
    EsError::parsing(reason)
}

/// `score_mode` or `boost_mode`.
fn parse_mode(v: Option<&J>, default: Mode, boost_mode: bool) -> EsResult<Mode> {
    let name = if boost_mode { "boost_mode" } else { "score_mode" };
    let text = match v {
        None | Some(J::Null) => return Ok(default),
        Some(v @ (J::Array(_) | J::Object(_))) => {
            let what = if v.is_array() { "array" } else { "object" };
            return Err(bad(format!(
                "failed to parse [function_score] query. {what} [{name}] is not supported"
            ))
            .at_value(name));
        }
        Some(v) => crate::query::json_text(v),
    };
    Ok(match text.to_lowercase().as_str() {
        "multiply" => Mode::Multiply,
        "sum" => Mode::Sum,
        "avg" => Mode::Avg,
        "max" => Mode::Max,
        "min" => Mode::Min,
        "first" if !boost_mode => Mode::First,
        "replace" if boost_mode => Mode::Replace,
        _ => {
            let of = match boost_mode {
                true => "CombineFunction",
                false => "FunctionScoreQuery.ScoreMode",
            };
            return Err(no_constant(of, &text.to_uppercase()));
        }
    })
}

fn no_constant(list: &str, name: &str) -> EsError {
    EsError::illegal(format!(
        "No enum constant org.elasticsearch.common.lucene.search.function.{list}.{name}"
    ))
}

/// A value as the text it is in the request.
fn text(v: &J) -> Option<String> {
    match v {
        J::String(s) => Some(s.clone()),
        J::Number(_) | J::Bool(_) => Some(v.to_string()),
        _ => None,
    }
}

/// The options of a function, each with its last value (a list gives the values in it).
struct Options<'a>(Vec<(&'a str, &'a J)>);

impl<'a> Options<'a> {
    fn of(name: &str, v: &'a serde_json::Map<String, J>, known: &[&str]) -> EsResult<Options<'a>> {
        let mut all = Vec::new();
        for (k, v) in v {
            if !known.contains(&k.as_str()) {
                return Err(bad(format!("{name} query does not support [{k}]")));
            }
            let last = match v {
                J::Array(a) => a.last(),
                v => Some(v),
            };
            all.extend(last.filter(|v| !v.is_null()).map(|v| (k.as_str(), v)));
        }
        Ok(Options(all))
    }

    fn get(&self, k: &str) -> Option<&'a J> {
        self.0.iter().find(|x| x.0 == k).map(|x| x.1)
    }

    fn double(&self, k: &str) -> EsResult<Option<f64>> {
        self.get(k).map(|v| number(v, k)).transpose()
    }
}

fn field_value(o: &serde_json::Map<String, J>) -> EsResult<FuncKind> {
    let o = Options::of("field_value_factor", o, &["field", "factor", "modifier", "missing"])?;
    let modifier = o.get("modifier").and_then(text).map(|m| m.to_uppercase());
    let modifier = match modifier.as_deref() {
        None | Some("NONE") => Modifier::None,
        Some("LOG") => Modifier::Log,
        Some("LOG1P") => Modifier::Log1p,
        Some("LOG2P") => Modifier::Log2p,
        Some("LN") => Modifier::Ln,
        Some("LN1P") => Modifier::Ln1p,
        Some("LN2P") => Modifier::Ln2p,
        Some("SQUARE") => Modifier::Square,
        Some("SQRT") => Modifier::Sqrt,
        Some("RECIPROCAL") => Modifier::Reciprocal,
        Some(other) => return Err(no_constant("FieldValueFactorFunction.Modifier", other)),
    };
    Ok(FuncKind::FieldValue {
        factor: o.double("factor")?.unwrap_or(1.0) as f32 as f64,
        modifier,
        missing: o.double("missing")?,
        field: o
            .get("field")
            .and_then(text)
            .ok_or_else(|| bad("[field_value_factor] required field 'field' missing"))?,
    })
}

fn random(o: &serde_json::Map<String, J>) -> EsResult<FuncKind> {
    let o = Options::of("random_score", o, &["seed", "field"])?;
    let seed = match o.get("seed") {
        None => None,
        Some(J::String(s)) => Some(crate::util::murmur3_x86_32(s.as_bytes(), 0) as u32),
        Some(J::Number(n)) => match n.as_i64() {
            Some(n) => Some(n as u32),
            None => {
                let why = "random_score seed must be an int, long or string, not 'VALUE_NUMBER'";
                return Err(bad(why));
            }
        },
        Some(v) => {
            return Err(bad(format!(
                "random_score seed must be an int/long or string, not '{}'",
                crate::vectors::token_name(v)
            )))
        }
    };
    Ok(FuncKind::Random {
        // (without one: a different order on every request)
        seed: seed.unwrap_or_else(|| crate::util::now_ms() as u32),
        field: o.get("field").and_then(text).filter(|_| seed.is_some()),
    })
}

fn decay(shape: Shape, o: &serde_json::Map<String, J>) -> EsResult<FuncKind> {
    let (mut mode, mut of) = (DecayMode::Min, None);
    for (k, v) in o {
        match v {
            J::Object(params) => of = Some((k, params)),
            J::String(_) | J::Number(_) | J::Bool(_) if k == "multi_value_mode" => {
                let name = text(v).unwrap_or_default();
                mode = match name.to_ascii_lowercase().as_str() {
                    "min" => DecayMode::Min,
                    "max" => DecayMode::Max,
                    "avg" => DecayMode::Avg,
                    "sum" => DecayMode::Sum,
                    "median" => DecayMode::Median,
                    _ => return Err(EsError::illegal(format!("Illegal sort mode: {name}"))),
                }
            }
            _ => return Err(bad(MALFORMED)),
        }
    }
    let (field, params) = of.ok_or_else(|| bad(MALFORMED))?;
    Ok(FuncKind::Decay {
        shape,
        field: field.clone(),
        params: params.clone(),
        mode,
    })
}

const MALFORMED: &str = "malformed score function score parameters.";

/// One function: the object holds at most one of the function keys, plus `filter` and `weight`. `top_level`: the query
/// itself, where a weight is a function of its own.
fn parse_func(o: &serde_json::Map<String, J>, top_level: bool) -> EsResult<Option<Func>> {
    let mut kind: Option<(FuncKind, &str)> = None;
    let twice = |was: &str, now: &str| {
        bad(match top_level {
            true => format!(
                "failed to parse [function_score] query. already found function [{was}], now encountering [{now}]. use [functions] array if you want to define several functions."
            ),
            false => format!(
                "failed to parse function_score functions. already found [{was}], now encountering [{now}]."
            ),
        })
    };
    let mut weighed = false;
    for (k, v) in o {
        let k = k.as_str();
        match k {
            "weight" => {
                if let (true, Some((_, was))) = (top_level, &kind) {
                    return Err(twice(was, k));
                }
                weighed = true;
                continue;
            }
            "filter" if !top_level => continue,
            "field_value_factor" | "script_score" | "random_score" | "gauss" | "exp" | "linear" => {}
            _ if top_level => continue,
            _ => return Err(no_field(k)),
        }
        let J::Object(of) = v else {
            return Err(no_field(k));
        };
        match &kind {
            Some((_, was)) => return Err(twice(was, k)),
            None if top_level && weighed => return Err(twice("weight", k)),
            None => {}
        }
        let it = match k {
            "field_value_factor" => field_value(of)?,
            "random_score" => random(of)?,
            "gauss" => decay(Shape::Gauss, of)?,
            "exp" => decay(Shape::Exp, of)?,
            "linear" => decay(Shape::Linear, of)?,
            _ => {
                if let Some(k) = of.keys().find(|k| *k != "script") {
                    return Err(bad(format!("script_score query does not support [{k}]")));
                }
                let script = of.get("script");
                let script = script.ok_or_else(|| bad("script_score requires 'script' field"))?;
                FuncKind::Script(RowScript::of_query(script, &context::SCORES)?)
            }
        };
        kind = Some((it, k));
    }
    let weight = match o.get("weight") {
        None => None,
        Some(w) => crate::query::float_option("function_score", &serde_json::json!({ "weight": w }), "weight")?,
    };
    if weight.is_some_and(|w| w < 0.0) {
        return Err(EsError::illegal("[weight] cannot be negative for a filtering function"));
    }
    let filter = match o.get("filter") {
        Some(f) if !top_level => Some(crate::query::parse_inner(f)?),
        _ => None,
    };
    Ok(match (kind, weight) {
        (Some((kind, _)), weight) => Some(Func { filter, weight, kind }),
        (None, Some(w)) => Some(Func {
            filter,
            weight: Some(w),
            kind: FuncKind::Weight,
        }),
        (None, None) if !top_level => {
            return Err(bad(
                "failed to parse [function_score] query. an entry in functions list is missing a function.",
            ))
        }
        (None, None) => None,
    })
}

fn no_field(k: &str) -> EsError {
    bad(format!(
        "failed to parse [function_score] query. field [{k}] is not supported"
    ))
}

impl FunctionScore {
    pub fn parse(body: &J) -> EsResult<FunctionScore> {
        let o = body
            .as_object()
            .ok_or_else(|| bad("[function_score] query malformed"))?;
        // (the first of what gives the functions: a list, or one of them)
        let mut given: Option<&str> = None;
        for k in o.keys().map(String::as_str) {
            match k {
                "query" | "score_mode" | "boost_mode" | "max_boost" | "min_score" | "boost" | "_name" => continue,
                "functions" | "weight" | "field_value_factor" | "script_score" | "random_score" | "gauss" | "exp"
                | "linear" => {}
                _ => return Err(no_field(k)),
            }
            let Some(was) = given.replace(k) else { continue };
            if (was == "functions") != (k == "functions") {
                let name = |k: &str| match k {
                    "functions" => "[functions] array".to_string(),
                    k => format!("[{k}]"),
                };
                let now = format!("[{k}]");
                return Err(bad(format!(
                    "failed to parse [function_score] query. [you can either define [functions] array or a single function, not both. already found {}, now encountering {now}.]",
                    name(was)
                )));
            }
        }
        let mut functions: Vec<Func> = Vec::new();
        match o.get("functions") {
            Some(J::Array(a)) => {
                for f in a {
                    let fo = f
                        .as_object()
                        .ok_or_else(|| bad("[functions] entries must be objects"))?;
                    functions.extend(parse_func(fo, false)?);
                }
            }
            Some(_) => return Err(no_field("functions")),
            None => functions.extend(parse_func(o, true)?),
        }
        let mut score_mode = parse_mode(o.get("score_mode"), Mode::Multiply, false)?;
        // (one function for all documents: there is nothing to combine, nor to divide by its weight)
        if let [one] = &mut functions[..] {
            if matches!(one.filter, None | Some(Q::MatchAll(_))) {
                one.filter = None;
                score_mode = Mode::First;
            }
        }
        let number = |k: &str| crate::query::float_option("function_score", body, k);
        Ok(FunctionScore {
            query: match o.get("query") {
                Some(q) => crate::query::parse_inner(q)?,
                None => Q::MatchAll(1.0),
            },
            functions: functions.into(),
            score_mode,
            boost_mode: parse_mode(o.get("boost_mode"), Mode::Multiply, true)?,
            max_boost: number("max_boost")?.unwrap_or(f32::MAX),
            min_score: number("min_score")?,
            boost: crate::query::valid_boost(number("boost")?.unwrap_or(1.0), "function_score")?,
        })
    }

    /// Refuses a function that cannot be made in this index, whatever its documents are.
    pub fn check(&self, ctx: &ShardCtx<'_>) -> EsResult<()> {
        for f in self.functions.iter() {
            crate::util::paced(1);
            match &f.kind {
                FuncKind::FieldValue { field, missing, .. } => valued(ctx, field, *missing).map(drop)?,
                FuncKind::Decay {
                    shape, field, params, ..
                } => Fall::of(ctx, *shape, field, params).map(drop)?,
                FuncKind::Random { field: Some(f), .. } => {
                    let known = ctx.mapping.get(f).is_some() || ctx.runtime_field(f).is_some();
                    if !known && !ctx.mapping.fields.is_empty() {
                        return Err(no_query(EsError::illegal(format!(
                            "Field [{f}] is not mapped on [[{}/{}]] and cannot be used as a source of random numbers.",
                            ctx.index.name, ctx.index.uuid
                        ))));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// The field a `field_value_factor` reads; `None`: it is not mapped, and each document has the value `missing`.
fn valued<'a>(ctx: &'a ShardCtx<'_>, field: &str, missing: Option<f64>) -> EsResult<Option<&'a FieldDef>> {
    match ctx.mapping.get(field) {
        Some(fd) if fd.ty.is_numeric() => Ok(Some(fd)),
        Some(fd) => Err(no_query(EsError::illegal(format!(
            "Field [{field}] is of type [{}], but only numeric types are supported.",
            fd.ty.name()
        )))),
        None if ctx.runtime_field(field).is_some() => Err(no_runtime("field_value_factor", field)),
        None if missing.is_some() => Ok(None),
        None => Err(no_query(EsError::new(
            400,
            "exception",
            format!("Unable to find a field mapper for field [{field}]. No 'missing' value defined."),
        ))),
    }
}

fn no_runtime(function: &str, field: &str) -> EsError {
    EsError::unsupported(format!("[{function}] over the runtime field [{field}]"))
}

/// A decay function in an index: where its values fall from, and how.
struct Fall {
    from: From,
    offset: f64,
    curve: Curve,
}

enum From {
    Number(f64),
    Point((f64, f64)),
}

impl Fall {
    fn of(ctx: &ShardCtx<'_>, shape: Shape, field: &str, params: &serde_json::Map<String, J>) -> EsResult<Fall> {
        let Some(fd) = ctx.mapping.get(field) else {
            return Err(match ctx.runtime_field(field) {
                Some(_) => no_runtime("decay", field),
                None => bad(format!("unknown field [{field}]")),
            });
        };
        Fall::over(fd, shape, params).map_err(no_query)
    }

    fn over(fd: &FieldDef, shape: Shape, params: &serde_json::Map<String, J>) -> EsResult<Fall> {
        let unset = |why: &str| EsError::new(400, "parse_exception", why);
        let known = ["origin", "scale", "offset", "decay"];
        let get = |k: &str| params.get(k).filter(|v| !v.is_null());
        let options = || {
            if let Some(k) = params.keys().find(|k| !known.contains(&k.as_str())) {
                return Err(unset(&format!("parameter [{k}] not supported!")));
            }
            get("decay").map_or(Ok(0.5), |d| number(d, "decay"))
        };
        let (from, scale, offset, decay) = match &fd.ty {
            FType::GeoPoint => {
                let decay = options()?;
                let of = |k: &str| get(k).map(far).transpose();
                let from = match get("origin") {
                    Some(o) => {
                        crate::geo::parse_point(o).ok_or_else(|| unset("failed to parse [origin] as a geo point"))?
                    }
                    None => (0.0, 0.0),
                };
                let scale = of("scale")?.ok_or_else(|| unset("[origin] and [scale] must be set for geo fields."))?;
                (From::Point(from), scale, of("offset")?, decay)
            }
            FType::Date { format } => {
                let decay = options()?;
                let of = |k: &str| get(k).map(|v| time(v, k)).transpose();
                let mut opts = crate::datemath::DateOpts::new(Some(format), None).map_err(EsError::illegal)?;
                opts.texts = true;
                let from = match get("origin") {
                    Some(o) => crate::datemath::resolve(o, false, &opts).map_err(|e| unset(&e))?,
                    None => opts.now,
                };
                let scale = of("scale")?.ok_or_else(|| unset("[scale] must be set for date fields."))?;
                (From::Number(from as f64), scale, of("offset")?, decay)
            }
            t if t.is_numeric() => {
                let decay = options()?;
                let of = |k: &str| get(k).map(|v| number(v, k)).transpose();
                let (Some(from), Some(scale)) = (of("origin")?, of("scale")?) else {
                    let why = "both [scale] and [origin] must be set for numeric fields.";
                    return Err(unset(why));
                };
                (From::Number(from), scale, of("offset")?, decay)
            }
            t => {
                return Err(EsError::illegal(format!(
                    "field [{}] is of type [{}], but only numeric types are supported.",
                    fd.path,
                    t.name()
                )))
            }
        };
        Ok(Fall {
            from,
            curve: Curve::checked(shape, scale, decay)?,
            offset: offset_ok(offset.unwrap_or(0.0))?,
        })
    }
}

/// A length of time of a decay function in milliseconds.
fn time(v: &J, what: &str) -> EsResult<f64> {
    let given = text(v).unwrap_or_default();
    // (a sign before a length is read, and refused as the number it makes)
    let (sign, length) = match given.strip_prefix('-') {
        Some(rest) => (-1.0, J::from(rest)),
        None => (1.0, v.clone()),
    };
    duration_ms(&length, what).map(|ms| sign * ms).map_err(|_| {
        EsError::illegal(format!(
            "failed to parse setting [DecayFunctionParser.{what}] with value [{given}] as a time value: unit is missing or unrecognized"
        ))
    })
}

/// A function bound to the columns of one segment.
enum Bound<'a> {
    Weight,
    Field {
        dv: Arc<Dv>,
        field: &'a str,
        factor: f64,
        modifier: Modifier,
        missing: Option<f64>,
    },
    Script(SegScript),
    Random(u32),
    /// decay over a number or a date: |value - origin| in the units of the column
    DecayNum {
        dv: Arc<Dv>,
        multi: Option<Arc<crate::index::MultiCol>>,
        origin: f64,
        offset: f64,
        curve: Curve,
        mode: DecayMode,
    },
    /// decay over the distance from a point, in meters
    DecayGeo {
        pts: crate::index::GeoPts,
        origin: (f64, f64),
        offset: f64,
        curve: Curve,
        mode: DecayMode,
        /// no row has more than one point
        single: bool,
    },
}

/// A decay curve with its constant precomputed from `scale` and `decay`.
#[derive(Clone, Copy)]
struct Curve {
    shape: Shape,
    k: f64,
}

impl Curve {
    fn new(shape: Shape, scale: f64, decay: f64) -> Curve {
        let k = match shape {
            // exp(-d² / 2σ²) with σ² = -scale² / (2 ln decay): k = ln(decay) / scale²
            Shape::Gauss => decay.ln() / (scale * scale),
            Shape::Exp => decay.ln() / scale,
            // (s - d) / s with s = scale / (1 - decay)
            Shape::Linear => scale / (1.0 - decay),
        };
        Curve { shape, k }
    }

    /// A curve for a user's `scale`: it must be a finite number above 0, or every score would be NaN.
    fn checked(shape: Shape, scale: f64, decay: f64) -> EsResult<Curve> {
        if !(scale.is_finite() && scale > 0.0) {
            return Err(EsError::illegal("function_score : scale must be > 0.0."));
        }
        if !(decay > 0.0 && decay < 1.0) {
            let why = "function_score : decay must be in the range [0..1].";
            return Err(EsError::illegal(why));
        }
        Ok(Curve::new(shape, scale, decay))
    }

    fn at(&self, distance: f64) -> f64 {
        match self.shape {
            Shape::Gauss => (self.k * distance * distance).exp(),
            Shape::Exp => (self.k * distance).exp(),
            Shape::Linear => ((self.k - distance) / self.k).max(0.0),
        }
    }
}

/// A decay `offset` must be a finite number of at least 0.
fn offset_ok(offset: f64) -> EsResult<f64> {
    if !(offset.is_finite() && offset >= 0.0) {
        return Err(EsError::illegal("function_score : offset must be > 0.0"));
    }
    Ok(offset)
}

fn duration_ms(v: &J, what: &str) -> EsResult<f64> {
    if v.as_i64() == Some(0) || v.as_str().is_some_and(|s| s.parse() == Ok(0u64)) {
        return Ok(0.0);
    }
    v.as_str()
        .and_then(crate::util::parse_duration)
        .map(|d| d.as_millis() as f64)
        .ok_or_else(|| EsError::illegal(format!("failed to parse [{what}] as a time value: [{v}]")))
}

/// A number of a request, also given as a text.
fn number(v: &J, what: &str) -> EsResult<f64> {
    match v {
        J::Number(n) => Ok(n.as_f64().unwrap_or(f64::NAN)),
        J::String(s) => crate::util_fmt::parse_java_double(s).ok_or_else(|| no_number(s)),
        // (the error of a value of another kind)
        v => crate::query::float_option("function_score", &serde_json::json!({ what: v }), what)
            .map(|x| f64::from(x.unwrap_or(f32::NAN))),
    }
}

fn no_number(s: &str) -> EsError {
    EsError::new(400, "number_format_exception", format!("For input string: \"{s}\""))
}

fn meters(v: &J, what: &str) -> EsResult<f64> {
    crate::geo::parse_distance(v)
        .ok_or_else(|| EsError::illegal(format!("failed to parse [{what}] as a distance: [{v}]")))
}

fn far(v: &J) -> EsResult<f64> {
    crate::geo::parse_distance(v).ok_or_else(|| no_number(&text(v).unwrap_or_default()))
}

fn bind<'a>(f: &'a Func, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Bound<'a>> {
    Ok(match &f.kind {
        FuncKind::Weight => Bound::Weight,
        FuncKind::FieldValue {
            field,
            factor,
            modifier,
            missing,
        } => Bound::Field {
            dv: match valued(ctx, field, *missing)? {
                Some(fd) => st.seg.dv(fd.col)?,
                None => Arc::new(Dv::Missing),
            },
            field,
            factor: *factor,
            modifier: *modifier,
            missing: *missing,
        },
        FuncKind::Script(s) => Bound::Script(s.bind(ctx, st)?),
        FuncKind::Random { seed, .. } => Bound::Random(*seed),
        FuncKind::Decay {
            shape,
            field,
            params,
            mode,
        } => {
            let Fall { from, offset, curve } = Fall::of(ctx, *shape, field, params)?;
            let fd = ctx.mapping.get(field);
            let fd = fd.ok_or_else(|| bad(format!("unknown field [{field}]")))?;
            match from {
                From::Point(origin) => Bound::DecayGeo {
                    pts: crate::index::GeoPts::open(&st.seg, fd.col)?,
                    origin,
                    offset,
                    curve,
                    mode: *mode,
                    single: !st.seg.multi.contains_key(&fd.col) && !st.seg.multi.contains_key(&(fd.col + 1)),
                },
                From::Number(origin) => Bound::DecayNum {
                    dv: st.seg.dv(fd.col)?,
                    multi: st.seg.multi.get(&fd.col).cloned(),
                    mode: *mode,
                    origin,
                    offset,
                    curve,
                },
            }
        }
    })
}

/// Results of a modifier for values seen shortly before: many documents share a few values (0 above all), and a logarithm
/// takes ten times as long as a look here.
struct Known([(u64, f64); 64]);

impl Known {
    fn new() -> Known {
        // (these bits are a NaN, and every modifier makes a NaN of it)
        Known([(u64::MAX, f64::NAN); 64])
    }

    #[inline]
    fn of(&mut self, modifier: Modifier, v: f64) -> f64 {
        if matches!(
            modifier,
            Modifier::None | Modifier::Square | Modifier::Sqrt | Modifier::Reciprocal
        ) {
            return modifier.of(v);
        }
        let bits = v.to_bits();
        let at = &mut self.0[(bits.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize];
        if at.0 != bits {
            *at = (bits, modifier.of(v));
        }
        at.1
    }
}

impl Modifier {
    #[inline]
    fn of(self, v: f64) -> f64 {
        match self {
            Modifier::None => v,
            Modifier::Log => v.log10(),
            Modifier::Log1p => (v + 1.0).log10(),
            Modifier::Log2p => (v + 2.0).log10(),
            Modifier::Ln => v.ln(),
            Modifier::Ln1p => v.ln_1p(),
            Modifier::Ln2p => (v + 2.0).ln(),
            Modifier::Square => v * v,
            Modifier::Sqrt => v.sqrt(),
            Modifier::Reciprocal => 1.0 / v,
        }
    }

    /// The refusal of a negative result for the value `v`.
    fn negative(self, got: f64, v: f64) -> EsError {
        let shown = crate::util_fmt::java_double_string;
        let (got, v) = (shown(got), shown(v));
        let hint = match self {
            Modifier::Log => "; consider using log1p or log2p instead of log to avoid negative scores",
            Modifier::Ln => "; consider using ln1p or ln2p instead of ln to avoid negative scores",
            _ => "",
        };
        EsError::illegal(format!(
            "field value function must not produce negative scores, but got: [{got}] for field value: [{v}]{hint}"
        ))
    }
}

impl Bound<'_> {
    /// The value of the function for a row (before its weight).
    /// `quick`: the value of a script computed ahead for the row (see [`crate::script::Fast::eval_many`]).
    fn value(&self, st: &SegState, row: u32, query_score: f32, quick: Option<f64>) -> EsResult<f64> {
        Ok(match self {
            Bound::Weight => 1.0,
            Bound::Field {
                dv,
                field,
                factor,
                modifier,
                missing,
            } => {
                let v = match (dv.f64(row as usize), missing) {
                    (Some(v), _) => v,
                    (None, Some(m)) => *m,
                    (None, None) => return Err(EsError::illegal(format!("Missing value for field [{field}]"))),
                };
                let got = modifier.of(v * factor);
                if got < 0.0 {
                    return Err(modifier.negative(got, v));
                }
                got
            }
            Bound::Script(s) => {
                let quick = quick.or_else(|| s.fast.as_ref().and_then(|f| f.eval(row, query_score as f64)));
                let x = match quick {
                    Some(x) => x,
                    None => s.on(|b| s.number(b, row, query_score))?,
                };
                if x < 0.0 {
                    return Err(EsError::illegal(format!(
                        "script score function must not produce negative scores, but got: [{}]",
                        crate::util_fmt::java_double_string(x)
                    )));
                }
                x
            }
            Bound::Random(seed) => {
                let h = crate::util::murmur3_x86_32(st.seg.idt.id(row).as_bytes(), *seed) as u32;
                h as f64 / (u32::MAX as f64 + 1.0)
            }
            Bound::DecayNum {
                dv,
                multi,
                origin,
                offset,
                curve,
                mode,
            } => match dv.f64(row as usize) {
                Some(v) => {
                    let dist = |v: f64| ((v - origin).abs() - offset).max(0.0);
                    let more = multi.as_ref().map(|m| m.range(row)).filter(|r| !r.is_empty());
                    match (more, multi.as_deref()) {
                        (Some(r), Some(m)) => {
                            let d = mode.of(|ds| {
                                ds.push(dist(v));
                                match m.vals() {
                                    crate::index::MvVals::I(x) => ds.extend(x.slice(r).map(|y| dist(y as f64))),
                                    crate::index::MvVals::F(x) => ds.extend(x.slice(r).map(dist)),
                                    crate::index::MvVals::K(_) => {}
                                }
                            });
                            d.map_or(1.0, |d| curve.at(d))
                        }
                        _ => curve.at(dist(v)),
                    }
                }
                None => 1.0,
            },
            Bound::DecayGeo {
                pts,
                origin,
                offset,
                curve,
                mode,
                ..
            } => {
                // the distances of the document's points, combined by `multi_value_mode`
                let d = mode.of(|ds| {
                    pts.each(row, |la, lo| {
                        let (la, lo) = crate::geo::quantize(la, lo);
                        ds.push((crate::geo::sloppy_m(origin.0, origin.1, la, lo) - offset).max(0.0))
                    })
                });
                d.map_or(1.0, |d| curve.at(d))
            }
        })
    }
}

fn combine(mode: Mode, a: f64, b: f64) -> f64 {
    match mode {
        Mode::Multiply => a * b,
        Mode::Sum => a + b,
        Mode::Avg => (a + b) / 2.0,
        // (as `Math.max` and `Math.min`: what is no number stays none)
        Mode::Max | Mode::Min if a.is_nan() || b.is_nan() => f64::NAN,
        Mode::Max => rdb_common::float::higher(a, b),
        Mode::Min => rdb_common::float::lower(a, b),
        Mode::Replace | Mode::First => b,
    }
}

pub fn eval_function_score(ctx: &ShardCtx<'_>, fs: &FunctionScore, st: &SegState, need: bool) -> EsResult<Res> {
    let mut base = ctx.eval(&fs.query, st, true)?;
    // (what finds nothing has no functions, whatever they are)
    if matches!(fs.query, Q::MatchNone) || ctx.elsewhere(&fs.query) {
        return Ok(base);
    }
    // (the boost is that of the query: what the functions give is not multiplied by it)
    if fs.boost != 1.0 && (need || fs.min_score.is_some()) {
        let mut scores = base.scores.take().unwrap_or_else(|| vec![1.0; st.seg.rows as usize]);
        scores.iter_mut().for_each(|s| *s *= fs.boost);
        base.scores = Some(scores);
    }
    // (a function may read, or refuse, what only the rows have that count)
    base.docs = only_among(st, base.docs);
    if !need && fs.min_score.is_none() {
        return Ok(Res {
            docs: base.docs,
            scores: None,
        });
    }
    let rows = st.seg.rows as usize;
    let mut bound = Vec::with_capacity(fs.functions.len());
    crate::memgov::check_search("<function_score>")?;
    for f in fs.functions.iter() {
        crate::util::in_time();
        let filter = match &f.filter {
            Some(q) => Some(among(st, &base.docs, || ctx.eval(q, st, false))?.docs),
            None => None,
        };
        bound.push((filter, f.weight, bind(f, ctx, st)?));
    }
    if let Some(scores) = geo_decay_only(fs, &bound, &base.docs, base.scores.as_deref(), rows) {
        return Ok(Res {
            docs: base.docs,
            scores: need.then_some(scores),
        });
    }
    if let Some(scores) = arithmetic_only(fs, &bound, &base.docs, base.scores.as_deref(), rows) {
        return Ok(Res {
            docs: base.docs,
            scores: need.then_some(scores),
        });
    }
    let mut docs = base.docs;
    let mut scores = vec![0f32; rows];
    let mut dropped: Vec<u32> = Vec::new();
    // the rows go in batches: the scripts are run for a batch at a time
    let (mut rows_it, mut chunk) = (docs.iter(), Vec::with_capacity(512));
    loop {
        chunk.clear();
        chunk.extend(rows_it.by_ref().take(512));
        if chunk.is_empty() {
            break;
        }
        crate::util::in_time();
        let chunk = &chunk[..];
        // (the values of the rows the filter admits, and how many were taken; where the script failed there are no more,
        // and the row gives the error when its turn comes)
        let mut pre: Vec<(Vec<f64>, usize)> = bound
            .iter()
            .enumerate()
            .map(|(i, (filter, _, b))| match b {
                // (a function after the first that counts is asked only where that one is not)
                Bound::Script(s) if i == 0 || fs.score_mode != Mode::First => {
                    let of = |r: u32| base.scores.as_ref().map_or(1.0, |s| s[r as usize]);
                    let Some(filter) = filter else {
                        return (s.numbers(chunk, of).0, 0);
                    };
                    let rows: Vec<u32> = chunk.iter().copied().filter(|r| filter.contains(*r)).collect();
                    (s.numbers(&rows, of).0, 0)
                }
                _ => (Vec::new(), 0),
            })
            .collect();
        for &row in chunk {
            crate::util::paced(bound.len());
            let qs = base.scores.as_ref().map_or(1.0, |s| s[row as usize]);
            // values of the functions whose filter admits the row, combined by score_mode
            let (mut acc, mut weights) = (None::<f64>, 0f64);
            for (i, (filter, weight, b)) in bound.iter().enumerate() {
                if filter.as_ref().is_some_and(|f| !f.contains(row)) {
                    continue;
                }
                let w = weight.unwrap_or(1.0) as f64;
                let (values, taken) = &mut pre[i];
                let v = b.value(st, row, qs, values.get(*taken).copied())?;
                *taken += 1;
                weights += w;
                acc = Some(match (acc, fs.score_mode) {
                    (None, _) => v * w,
                    (Some(a), Mode::First) => a,
                    (Some(a), Mode::Avg) => a + v * w,
                    (Some(a), mode) => combine(mode, a, v * w),
                });
                if fs.score_mode == Mode::First {
                    break;
                }
            }
            let factor = match (acc, fs.score_mode) {
                (None, _) => 1.0,
                // (functions without any weight change nothing)
                (Some(_), Mode::Avg | Mode::Sum) if weights == 0.0 => 1.0,
                (Some(a), Mode::Avg) => a / weights,
                (Some(a), _) => a,
            };
            let factor = combine(Mode::Min, factor, fs.max_boost as f64);
            // (without functions the score of the query stays)
            let own = bound.is_empty().then_some(qs);
            let score = own.unwrap_or_else(|| combine(fs.boost_mode, qs as f64, factor) as f32);
            if score < 0.0 || score.is_nan() {
                return Err(EsError::illegal(format!(
                    "function score query returned an invalid score: {} for doc: {row}; score must be a non-negative real number",
                    crate::util_fmt::java_double_string(score as f64)
                )));
            }
            if fs.min_score.is_some_and(|m| score < m) {
                dropped.push(row);
            } else {
                scores[row as usize] = score;
            }
        }
    }
    for r in dropped {
        docs.remove(r);
    }
    Ok(Res {
        docs,
        scores: need.then_some(scores),
    })
}

/// The scores of `function_score` over all rows of a segment with one function and no filter, a
/// `field_value_factor` or a script: as the general loop has them, in parallel parts. `None`
/// also where a row has an error.
fn arithmetic_only(
    fs: &FunctionScore,
    bound: &[(Option<RoaringBitmap>, Option<f32>, Bound<'_>)],
    docs: &RoaringBitmap,
    base: Option<&[f32]>,
    rows: usize,
) -> Option<Vec<f32>> {
    use rayon::prelude::*;
    const PART: usize = 1 << 12;
    let [(None, weight, one)] = bound else {
        return None;
    };
    if !matches!(one, Bound::Script(_) | Bound::Field { .. }) {
        return None;
    }
    if fs.min_score.is_some() || docs.len() < 4 * PART as u64 {
        return None;
    }
    let whole = docs.len() == rows as u64;
    let w = weight.unwrap_or(1.0) as f64;
    let mut scores = vec![0f32; rows];
    let part = |(p, out): (usize, &mut [f32])| -> Option<()> {
        let mut known = Known::new();
        // (a script is opened for each call: see `SegScript::on`)
        let most = if matches!(one, Bound::Script(_)) { PART } else { 512 };
        for (i, out) in out.chunks_mut(most).enumerate() {
            crate::util::in_time();
            let from = p * PART + i * most;
            let within = from as u32..(from + out.len()) as u32;
            let some: Vec<u32> = match whole {
                true => Vec::new(),
                false => docs.range(within.clone()).collect(),
            };
            if !whole && some.is_empty() {
                continue;
            }
            let of = |row: usize| base.map_or(1.0, |s| s[row]);
            let vals: Vec<f64> = match one {
                Bound::Script(s) => {
                    let all: Vec<u32> = if whole { within.collect() } else { Vec::new() };
                    match s.numbers(if whole { &all } else { &some }, |r| of(r as usize)) {
                        (v, None) => v,
                        _ => return None,
                    }
                }
                Bound::Field {
                    dv,
                    factor,
                    modifier,
                    missing,
                    ..
                } => {
                    let mut values = match (whole, missing) {
                        (true, None) => dv.f64s(from..from + out.len())?,
                        (true, _) => (from..from + out.len())
                            .map(|r| dv.f64(r).or(*missing))
                            .collect::<Option<_>>()?,
                        (false, _) => some
                            .iter()
                            .map(|r| dv.f64(*r as usize).or(*missing))
                            .collect::<Option<Vec<_>>>()?,
                    };
                    for v in &mut values {
                        *v = known.of(*modifier, *v * factor);
                    }
                    values
                }
                _ => return None,
            };
            let score = |v: f64, qs: f64| -> Option<f32> {
                let factor = v * w;
                // (the general loop tells what is wrong with a value or a score)
                if v < 0.0 || factor.is_nan() {
                    return None;
                }
                let s = combine(fs.boost_mode, qs, factor.min(fs.max_boost as f64)) as f32;
                (s >= 0.0).then_some(s)
            };
            if whole {
                for ((s, v), r) in out.iter_mut().zip(vals).zip(from..) {
                    *s = score(v, of(r) as f64)?;
                }
            } else {
                for (r, v) in some.iter().map(|r| *r as usize).zip(vals) {
                    out[r - from] = score(v, of(r) as f64)?;
                }
            }
        }
        Some(())
    };
    let mode = crate::exec::Mode::current();
    scores
        .par_chunks_mut(PART)
        .enumerate()
        .try_for_each(|p| mode.run(|| part(p)))?;
    Some(scores)
}

/// The scores of `function_score` with one geo decay function and no filter, over single-valued points in
/// decoded columns: the same arithmetic as the general loop, without its per-row allocation, in parallel parts.
fn geo_decay_only(
    fs: &FunctionScore,
    bound: &[(Option<RoaringBitmap>, Option<f32>, Bound<'_>)],
    docs: &RoaringBitmap,
    base: Option<&[f32]>,
    rows: usize,
) -> Option<Vec<f32>> {
    use rayon::prelude::*;
    let [(
        None,
        weight,
        Bound::DecayGeo {
            pts,
            origin,
            offset,
            curve,
            single: true,
            ..
        },
    )] = bound
    else {
        return None;
    };
    if fs.min_score.is_some() {
        return None;
    }
    let (Dv::F { vals: la, valid: va }, Dv::F { vals: lo, valid: vo }) = (&*pts.lat, &*pts.lon) else {
        return None;
    };
    let w = weight.unwrap_or(1.0) as f64;
    let (from, offset, curve) = (crate::geo::SloppyFrom::new(origin.0, origin.1), *offset, *curve);
    let one = |row: usize| -> f32 {
        let qs = base.map_or(1.0, |s| s[row]);
        let has = va.as_ref().is_none_or(|v| v.get(row)) && vo.as_ref().is_none_or(|v| v.get(row));
        let v = if has {
            let (a, b) = crate::geo::quantize(la[row], lo[row]);
            curve.at((from.m(a, b) - offset).max(0.0))
        } else {
            1.0
        };
        let factor = (v * w).min(fs.max_boost as f64);
        combine(fs.boost_mode, qs as f64, factor) as f32
    };
    let mut scores = vec![0f32; rows];
    const PART: usize = 1 << 14;
    let (mode, whole) = (crate::exec::Mode::current(), docs.len() == rows as u64);
    // (a score may not be below zero; asked of each part while it is at hand, without a branch for each score)
    let sound = |out: &[f32]| out.iter().fold(true, |ok, s| ok & (*s >= 0.0));
    let all = scores.par_chunks_mut(PART).enumerate().map(|(p, out)| {
        mode.run(|| {
            crate::util::in_time();
            let from = p * PART;
            if whole {
                for (i, s) in out.iter_mut().enumerate() {
                    *s = one(from + i);
                }
                return sound(out);
            }
            for row in docs.range(from as u32..(from + out.len()) as u32) {
                out[row as usize - from] = one(row as usize);
            }
            sound(out)
        })
    });
    let all = all.reduce(|| true, |a, b| a & b);
    all.then_some(scores)
}

/// `script_score`: the score is what the script returns for the document (`_score` is the query's score).
pub fn eval_script_score(
    ctx: &ShardCtx<'_>,
    query: &Q,
    script: &Arc<RowScript>,
    min_score: Option<f32>,
    boost: f32,
    st: &SegState,
    need: bool,
) -> EsResult<Res> {
    let mut base = ctx.eval(query, st, true)?;
    base.docs = only_among(st, base.docs);
    if !need && min_score.is_none() {
        return Ok(Res {
            docs: base.docs,
            scores: None,
        });
    }
    let script = script.bind(ctx, st)?;
    let mut docs = base.docs;
    let mut scores = vec![0f32; st.seg.rows as usize];
    let mut dropped: Vec<u32> = Vec::new();
    let of = |row: u32| base.scores.as_ref().map_or(0.0, |s| s[row as usize]);
    let all: Vec<u32> = docs.iter().collect();
    // (some at a time: an error ends it, and their values are not kept)
    for rows in all.chunks(64 * PIECE) {
        for (rows, (values, failed)) in rows.chunks(PIECE).zip(script.numbers_apart(rows, of)) {
            crate::util::in_time();
            for (&row, v) in rows.iter().zip(values) {
                if v < 0.0 || v.is_nan() {
                    return Err(EsError::illegal(format!(
                        "script_score script returned an invalid score [{}] for doc [{row}]. Must be a non-negative score!",
                        crate::painless::float_text(v as f32)
                    )));
                }
                let score = v as f32 * boost;
                if min_score.is_some_and(|m| score < m) {
                    dropped.push(row);
                } else {
                    scores[row as usize] = score;
                }
            }
            if let Some(e) = failed {
                return Err(e);
            }
        }
    }
    for r in dropped {
        docs.remove(r);
    }
    Ok(Res {
        docs,
        scores: need.then_some(scores),
    })
}

thread_local! {
    /// The rows of a segment outside which nobody asks what a script says, for each call of [`among`] this thread is
    /// in. (Not a copy of the rows: they are megabytes, and most requests have no script.)
    static AMONG: std::cell::RefCell<Vec<Counted>> = const { std::cell::RefCell::new(Vec::new()) };
}

type Counted = (Arc<crate::index::Seg>, *const RoaringBitmap);

/// Runs `f`, of whose results only the rows `docs` of `st` count: a script need not run on the others, and must not: it
/// may read what only the documents have that the other conditions leave.
pub fn among<T>(st: &SegState, docs: &RoaringBitmap, f: impl FnOnce() -> T) -> T {
    struct Back;
    impl Drop for Back {
        fn drop(&mut self) {
            AMONG.with_borrow_mut(|a| a.pop());
        }
    }
    AMONG.with_borrow_mut(|a| a.push((st.seg.clone(), docs)));
    let _back = Back;
    f()
}

/// Runs `f`, a part of some work, knowing no rows of [`among`]: a thread that waits for its own parts may be given one of
/// another request, for the same segment and with other rows.
pub fn apart<T>(f: impl FnOnce() -> T) -> T {
    struct Back(Vec<Counted>);
    impl Drop for Back {
        fn drop(&mut self) {
            AMONG.with_borrow_mut(|a| *a = std::mem::take(&mut self.0));
        }
    }
    let _back = Back(AMONG.take());
    f()
}

/// Those of the rows `all` of a segment whose results count ([`among`]). Of a table of nested objects: those that belong
/// to a document that counts.
pub fn only_among(st: &SegState, mut all: RoaringBitmap) -> RoaringBitmap {
    AMONG.with_borrow(|a| {
        // (what counts within what counts)
        for (seg, docs) in a.iter().rev() {
            // SAFETY: the call of `among` that put the pointer here has not returned (its guard takes it away, also when
            // it unwinds), and it borrows the rows until then; the list belongs to this thread alone.
            let docs = unsafe { &**docs };
            if Arc::ptr_eq(seg, &st.seg) {
                all &= docs;
            } else if let Some(t) = seg.nested.iter().find(|t| Arc::ptr_eq(&t.seg, &st.seg)) {
                let of = |o: &u32| t.dir.root.get(*o as usize).is_some_and(|row| docs.contains(*row));
                all = RoaringBitmap::from_sorted_iter(all.iter().filter(of)).unwrap_or_default();
            }
        }
    });
    all
}

/// `script` query: documents for which the script returns `true`.
pub fn eval_script_filter(ctx: &ShardCtx<'_>, script: &Arc<RowScript>, st: &SegState) -> EsResult<RoaringBitmap> {
    let script = script.bind(ctx, st)?;
    let mut docs = RoaringBitmap::new();
    let mut all = RoaringBitmap::new();
    all.insert_range(0..st.seg.rows);
    let all = only_among(st, all);
    script.on(|b| {
        for (i, row) in all.iter().enumerate() {
            if i % 64 == 0 {
                crate::util::in_time();
            }
            if st.live(row) && script.truth(b, row)? {
                docs.insert(row);
            }
        }
        Ok(())
    })?;
    Ok(docs)
}

/// After how many rows a loop over them looks at the clock.
const LOOK: u32 = 4096;

/// `distance_feature`: documents that have the field, scored `boost * pivot / (pivot + distance)`.
pub fn eval_distance_feature(
    ctx: &ShardCtx<'_>,
    field: &str,
    origin: &J,
    pivot: &J,
    boost: f32,
    st: &SegState,
    need: bool,
) -> EsResult<Res> {
    let rows = st.seg.rows;
    let mut docs = RoaringBitmap::new();
    let mut scores = need.then(|| vec![0f32; rows as usize]);
    let Some(fd) = ctx.mapping.get(field) else {
        return Ok(Res { docs, scores });
    };
    let mut put = |row: u32, distance: f64, pivot: f64| {
        docs.insert(row);
        if let Some(s) = scores.as_mut() {
            s[row as usize] = (boost as f64 * pivot / (pivot + distance)) as f32;
        }
    };
    match &fd.ty {
        FType::Date { format } => {
            let mut opts = crate::datemath::DateOpts::new(Some(format), None).map_err(EsError::illegal)?;
            opts.texts = true;
            let o = crate::datemath::resolve(origin, true, &opts).map_err(|e| EsError::new(400, "parse_exception", e))?
                as f64;
            let p = Some(duration_ms(pivot, "pivot")?)
                .filter(|p| p.is_finite() && *p > 0.0)
                .ok_or_else(|| EsError::illegal("[pivot] must be greater than 0"))?;
            let dv = st.seg.dv(fd.col)?;
            let multi = st.seg.multi.get(&fd.col);
            for row in 0..rows {
                if row % LOOK == 0 {
                    crate::util::in_time();
                }
                if let (true, Some(v)) = (st.live(row), dv.f64(row as usize)) {
                    // (the nearest value of the document)
                    let mut near = (v - o).abs();
                    if let Some(m) = multi {
                        if let crate::index::MvVals::I(x) = m.vals() {
                            let more = x.slice(m.range(row)).map(|v| (v as f64 - o).abs());
                            near = more.fold(near, f64::min);
                        }
                    }
                    put(row, near, p);
                }
            }
        }
        FType::GeoPoint => {
            let o = crate::geo::read_point(origin).map_err(|why| {
                EsError::illegal(format!(
                    "failed to parse [origin] of [distance_feature] as a geo point: {why}"
                ))
            })?;
            if let Some(why) = crate::geo::invalid_point(o.0, o.1) {
                let why = format!("failed to create query: {why}");
                return Err(EsError::new(400, "query_shard_exception", why));
            }
            let p = Some(meters(pivot, "pivot")?)
                .filter(|p| p.is_finite() && *p > 0.0)
                .ok_or_else(|| EsError::illegal("[pivot] must be greater than 0"))?;
            let pts = crate::index::GeoPts::open(&st.seg, fd.col)?;
            for row in 0..rows {
                if row % LOOK == 0 {
                    crate::util::in_time();
                }
                if !st.live(row) {
                    continue;
                }
                // the nearest point of the document
                let mut d = f64::INFINITY;
                pts.each(row, |la, lo| {
                    let (la, lo) = crate::geo::quantize(la, lo);
                    d = d.min(crate::geo::sloppy_m(o.0, o.1, la, lo))
                });
                if d.is_finite() {
                    put(row, d, p);
                }
            }
        }
        t => {
            return Err(EsError::illegal(format!(
                "Illegal data type of [{}]!'distance_feature' query can only be run on a date, date_nanos or geo_point field type!",
                t.name()
            )))
        }
    }
    Ok(Res { docs, scores })
}

/// `boosting`: documents of `positive`; those that also match `negative` have their score multiplied.
pub fn eval_boosting(
    ctx: &ShardCtx<'_>,
    positive: &Q,
    negative: &Q,
    negative_boost: f32,
    boost: f32,
    st: &SegState,
    need: bool,
) -> EsResult<Res> {
    let mut res = ctx.eval(positive, st, need)?;
    if let Some(s) = res.scores.as_mut() {
        let neg = among(st, &res.docs, || ctx.eval(negative, st, false))?.docs;
        for row in &res.docs {
            let f = if neg.contains(row) { negative_boost } else { 1.0 };
            s[row as usize] *= f * boost;
        }
    }
    Ok(res)
}

/// The largest score an organic result of a `pinned` query may have; pinned documents score above it.
const MAX_ORGANIC_SCORE: f32 = f32::from_bits(0xfe << 23);

/// `pinned`: the listed documents first, in the given order, then the organic results.
pub fn eval_pinned(
    ctx: &ShardCtx<'_>,
    ids: &[(String, Option<String>)],
    organic: &Q,
    boost: f32,
    st: &SegState,
    need: bool,
) -> EsResult<Res> {
    let mut res = ctx.eval(organic, st, need)?;
    if let Some(s) = res.scores.as_mut() {
        for row in &res.docs {
            s[row as usize] = s[row as usize].min(MAX_ORGANIC_SCORE) * boost;
        }
    }
    // (right above the organic ones, the first of them highest)
    // (from the last: one that is there twice keeps its first place)
    for (i, (id, index)) in ids.iter().enumerate().rev() {
        let score = f32::from_bits(MAX_ORGANIC_SCORE.to_bits() + 1 + (ids.len() - i) as u32);
        let here = index.as_ref().is_none_or(|i| ctx.index.goes_by(i));
        if let Some(row) = here.then(|| st.seg.idt.row_of(id.as_str())).flatten() {
            if st.live(row) {
                res.docs.insert(row);
                if let Some(s) = res.scores.as_mut() {
                    s[row as usize] = s[row as usize].max(score * boost);
                }
            }
        }
    }
    Ok(res)
}

/// The documents of a list, with their scores.
pub fn eval_listed(ctx: &ShardCtx<'_>, l: &crate::query::Listed, st: &SegState, need: bool) -> EsResult<Res> {
    let mut docs = RoaringBitmap::new();
    let mut scores = need.then(|| vec![0f32; st.seg.rows as usize]);
    if l.index.as_ref().is_some_and(|i| *i != ctx.index.name) {
        return Ok(Res { docs, scores });
    }
    if let Some(field) = &l.field {
        // (the ids of one score at once)
        let mut by: std::collections::HashMap<u32, Vec<J>> = Default::default();
        for (id, s) in &l.ids {
            by.entry(s.to_bits()).or_default().push(id.as_str().into());
        }
        for (score, values) in by {
            crate::util::in_time();
            let q = Q::Terms {
                field: field.clone(),
                values: values.into(),
                boost: 1.0,
            };
            let found = ctx.eval(&q, st, false)?.docs;
            if let Some(s) = scores.as_mut() {
                found.iter().for_each(|row| s[row as usize] = f32::from_bits(score));
            }
            docs |= found;
        }
    } else {
        for (id, score) in &l.ids {
            if let Some(row) = st.seg.idt.row_of(id.as_str()).filter(|r| st.live(*r)) {
                st.seg
                    .usage
                    .read(crate::usage::ID, crate::usage::TERMS | crate::usage::POSTINGS);
                docs.insert(row);
                if let Some(s) = scores.as_mut() {
                    s[row as usize] = *score;
                }
            }
        }
    }
    Ok(Res { docs, scores })
}

/// How many of the terms a document must have for `terms_set` to match.
#[derive(Debug)]
pub enum Required {
    /// `minimum_should_match_field`: a numeric field of the document
    Field(String),
    /// `minimum_should_match_script`: `params.num_terms` is the number of terms
    Script(Arc<RowScript>),
    /// `minimum_should_match`: a number or a percentage of the terms
    Fixed(J),
}

/// `terms_set`: documents that have at least the required number of the terms.
pub fn eval_terms_set(
    ctx: &ShardCtx<'_>,
    field: &str,
    terms: &[J],
    required: &Required,
    boost: f32,
    st: &SegState,
    need: bool,
) -> EsResult<Res> {
    let rows = st.seg.rows as usize;
    let mut counts = vec![0u32; rows];
    let mut scores = need.then(|| vec![0f64; rows]);
    let mut any = RoaringBitmap::new();
    for t in terms {
        crate::util::in_time();
        let q = Q::Term {
            field: field.to_string(),
            value: t.clone(),
            boost,
        };
        let r = ctx.eval(&q, st, need)?;
        for row in &r.docs {
            counts[row as usize] += 1;
            if let (Some(s), Some(rs)) = (scores.as_mut(), r.scores.as_ref()) {
                s[row as usize] += f64::from(rs[row as usize]);
            }
        }
        any |= r.docs;
    }
    let n = terms.len() as i64;
    let need_of: Box<dyn Fn(u32) -> EsResult<i64>> = match required {
        Required::Fixed(v) => {
            let k = crate::query::parse_msm(v, n)?;
            Box::new(move |_| Ok(k))
        }
        Required::Field(name) => {
            let fd = ctx.mapping.get(name).filter(|f| f.ty.is_numeric()).ok_or_else(|| {
                EsError::new(
                    400,
                    "query_shard_exception",
                    format!("failed to find minimum_should_match field [{name}]"),
                )
            })?;
            let dv = st.seg.dv(fd.col)?;
            Box::new(move |row| Ok(dv.f64(row as usize).map_or(i64::MAX, |x| x as i64)))
        }
        Required::Script(s) => {
            let s = s.bind_with(ctx, st, &[("num_terms", n)])?;
            Box::new(move |row| Ok(s.on(|b| s.number(b, row, 0.0))? as i64))
        }
    };
    // (a script runs on every document: it may fail on one without a term)
    let asked = match required {
        Required::Script(_) => {
            let mut all = RoaringBitmap::new();
            all.insert_range(0..st.seg.rows);
            only_among(st, all).iter().filter(|r| st.live(*r)).collect()
        }
        _ => any.clone(),
    };
    let mut docs = RoaringBitmap::new();
    for (i, row) in asked.iter().enumerate() {
        if i % 64 == 63 {
            crate::util::in_time();
        }
        // at least one term always has to match, whatever the document asks for
        if counts[row as usize] as i64 >= need_of(row)?.max(1) {
            docs.insert(row);
        }
    }
    if let Some(s) = scores.as_mut() {
        for row in &any - &docs {
            s[row as usize] = 0.0;
        }
    }
    let scores = scores.map(|s| s.iter().map(|x| *x as f32).collect());
    Ok(Res { docs, scores })
}

#[cfg(test)]
mod tests {
    /// The rows that count reach what is run within, not a part that a waiting thread takes over from others.
    #[test]
    fn a_part_of_other_work_knows_no_rows() {
        let s = crate::oracle::server();
        crate::oracle::http(&s, "PUT", "/a/_doc/1?refresh=true", br#"{"n":1}"#);
        let rows = |v: &[u32]| v.iter().copied().collect::<RoaringBitmap>();
        let index = s.catalog.read().unwrap().indices.get("a").cloned().unwrap();
        let snap = index.shards[0].snapshot();
        let st = &snap.segs[0];
        among(st, &rows(&[1, 2, 3]), || {
            among(st, &rows(&[2, 3, 4]), || {
                assert_eq!(only_among(st, rows(&[0, 1, 2, 3, 4])), rows(&[2, 3]));
                let part = || only_among(st, rows(&[0, 1, 2]));
                assert_eq!(crate::exec::Mode::current().run(part), rows(&[0, 1, 2]));
            });
            assert_eq!(only_among(st, rows(&[0, 1, 2])), rows(&[1, 2]));
        });
        assert_eq!(only_among(st, rows(&[0, 1])), rows(&[0, 1]));
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn decay_curves_reach_decay_at_scale() {
        for shape in [Shape::Gauss, Shape::Exp, Shape::Linear] {
            let c = Curve::new(shape, 10.0, 0.5);
            assert!((c.at(0.0) - 1.0).abs() < 1e-12);
            assert!((c.at(10.0) - 0.5).abs() < 1e-12, "{shape:?}");
            assert!(c.at(5.0) > c.at(10.0) && c.at(10.0) > c.at(15.0));
        }
        assert_eq!(Curve::new(Shape::Linear, 10.0, 0.5).at(25.0), 0.0);
    }

    #[test]
    fn decay_scale_and_offset_validated() {
        assert!(Curve::checked(Shape::Gauss, 0.0, 0.5).is_err());
        assert!(Curve::checked(Shape::Linear, f64::NAN, 0.5).is_err());
        assert!(Curve::checked(Shape::Exp, 2.0, 0.5).is_ok());
        assert!(Curve::checked(Shape::Exp, 2.0, 1.5).is_err());
        assert!(offset_ok(-1.0).is_err());
        assert_eq!(DecayMode::Median.pick(&mut []), f64::INFINITY);
    }

    #[test]
    fn function_score_parsing() {
        let fs = FunctionScore::parse(
            &json!({"field_value_factor": {"field": "n", "modifier": "log1p"}, "boost_mode": "sum"}),
        )
        .unwrap();
        assert_eq!(
            (fs.functions.len(), fs.boost_mode, fs.score_mode),
            (1, Mode::Sum, Mode::First)
        );
        let fs = FunctionScore::parse(&json!({"functions": [{"weight": 2}, {"filter": {"term": {"k": "a"}}, "random_score": {"seed": 1}}], "score_mode": "first"})).unwrap();
        assert_eq!(fs.functions.len(), 2);
        assert!(FunctionScore::parse(&json!({"functions": [{}]})).is_err());
        assert!(FunctionScore::parse(&json!({"functions": [{"bogus": {}}]})).is_err());
        assert!(FunctionScore::parse(
            &json!({"weight": 1, "gauss": {"n": {"origin": 0, "scale": 1}}, "exp": {"n": {"origin": 0, "scale": 1}}})
        )
        .is_err());
        assert!(FunctionScore::parse(&json!({"boost_mode": "first"})).is_err());
        assert!(FunctionScore::parse(&json!({"nope": 1})).is_err());
    }
}
