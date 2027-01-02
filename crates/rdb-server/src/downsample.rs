//! `_downsample`: an index of the mode `time_series` with one document for each series and interval.
//!
//! The source must be blocked for writes, and is only read. Its documents come from a search over a point in time,
//! sorted by the dimensions and from the newest to the oldest, a page at a time; what is made of them goes into an index
//! nobody sees, which is then put in its place like a clone ([`crate::resize`]): the target is there when it is whole.
use crate::aggmetric;
use crate::aggs::Kahan;
use crate::api::{ok, Server};
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::{Index, NewDoc};
use crate::mapping::{json_word, FType, FieldDef, Mapping, Settings};
use crate::memgov::apart;
use crate::resize::{self, Asked, Kind, Source};
use crate::util;
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};
use std::time::Duration;

const TIME: &str = "@timestamp";
const DAY: i64 = 86_400_000;
const PARSER: &str = "downsample/action/config";
/// What a request waits for the new index, when it does not say.
const WAIT: Duration = Duration::from_secs(24 * 3600);

#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Method {
    Aggregate,
    LastValue,
}

impl Method {
    pub(crate) fn of(name: &str) -> EsResult<Method> {
        match name {
            "aggregate" => Ok(Method::Aggregate),
            "last_value" => Ok(Method::LastValue),
            _ => Err(EsError::illegal(format!(
                "Sampling method [{name}] is not one of the accepted methods [aggregate, last_value]."
            ))),
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Method::Aggregate => "aggregate",
            Method::LastValue => "last_value",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    Millis(i64),
    Week,
    Months(i64),
}

/// How an index is downsampled.
#[derive(Clone, Debug)]
pub(crate) struct Config {
    pub interval: String,
    step: Step,
    pub method: Method,
}

impl Config {
    pub(crate) fn new(interval: &str, method: Method) -> EsResult<Config> {
        Ok(Config {
            interval: interval.to_string(),
            step: step(interval)?,
            method,
        })
    }

    /// About how long the interval is, in milliseconds.
    pub(crate) fn about(&self) -> i64 {
        match self.step {
            Step::Millis(n) => n,
            Step::Week => 7 * DAY,
            Step::Months(n) => n * 30 * DAY,
        }
    }

    fn floor(&self, t: i64) -> i64 {
        match self.step {
            Step::Millis(n) => t.div_euclid(n) * n,
            // (1970-01-01 was a Thursday)
            Step::Week => {
                let days = t.div_euclid(DAY);
                (days - (days + 3).rem_euclid(7)) * DAY
            }
            Step::Months(n) => {
                let (y, m, _) = crate::datemath::civil_from_days(t.div_euclid(DAY));
                let at = (y * 12 + m - 1).div_euclid(n) * n;
                crate::datemath::days_from_civil(at.div_euclid(12), at.rem_euclid(12) + 1, 1) * DAY
            }
        }
    }
}

/// The units of the calendar by their names, else a time value.
fn step(text: &str) -> EsResult<Step> {
    Ok(match text {
        "second" | "1s" => Step::Millis(1000),
        "minute" | "1m" => Step::Millis(60_000),
        "hour" | "1h" => Step::Millis(3_600_000),
        "day" | "1d" => Step::Millis(DAY),
        "week" | "1w" => Step::Week,
        "month" | "1M" => Step::Months(1),
        "quarter" | "1q" => Step::Months(3),
        "year" | "1y" => Step::Months(12),
        _ => {
            let below = text
                .strip_prefix('-')
                .is_some_and(|t| crate::ixsettings::time("createRounding", t).is_ok());
            if below {
                return Err(EsError::illegal("Zero or negative time interval not supported"));
            }
            let t = crate::ixsettings::time("createRounding", text)?;
            let ms = t.and_then(|t| i64::try_from(t.as_millis()).ok());
            match ms.filter(|ms| *ms > 0) {
                Some(ms) => Step::Millis(ms),
                None => return Err(EsError::illegal("Zero or negative time interval not supported")),
            }
        }
    })
}

/// The interval of an index that is downsampled already must be a part of the new one.
pub(crate) fn check_intervals(source: &Config, target: &Config) -> EsResult<()> {
    let (was, now) = (source.about(), target.about());
    let must = match () {
        _ if was >= now => "greater than",
        _ if now % was != 0 => "a multiple of",
        _ => return Ok(()),
    };
    Err(EsError::illegal(format!(
        "Downsampling interval [{}] must be {must} the source index interval [{}].",
        target.interval, source.interval
    )))
}

fn read(req: &Request) -> EsResult<Config> {
    let b = crate::api::body_json(req)?;
    if b.is_null() {
        return Err(EsError::new(400, "parse_exception", "request body is required"));
    }
    let Some(o) = b.as_object() else {
        let of = crate::templates::token(&b);
        return Err(EsError::x_content(format!(
            "[1:1] [{PARSER}] Expected START_OBJECT but was: {of}"
        )));
    };
    let (mut interval, mut method) = (None, Method::Aggregate);
    for (k, v) in o {
        let text = || {
            let of = crate::templates::token(v);
            let why = format!("[{{pos}}] [{PARSER}] {k} doesn't support values of type: {of}");
            v.as_str().ok_or_else(|| EsError::x_content(why).at_value(k))
        };
        match k.as_str() {
            "fixed_interval" => interval = Some(text()?),
            "sampling_method" => {
                method = Method::of(text()?).map_err(|e| {
                    let why = format!("[{{pos}}] [{PARSER}] failed to parse field [{k}]");
                    let mut x = EsError::x_content(why).at_value(k);
                    x.extra.push(("caused_by".into(), J::Object(e.cause())));
                    x
                })?
            }
            _ => return Err(EsError::x_content(format!("[{{pos}}] [{PARSER}] unknown field [{k}]")).at_key(k)),
        }
    }
    let interval = interval.ok_or_else(|| EsError::illegal("Required [fixed_interval]"))?;
    Config::new(interval, method).map_err(|e| {
        let mut x = EsError::x_content(format!("Failed to build [{PARSER}] after last required field arrived"));
        x.extra.push(("caused_by".into(), J::Object(e.cause())));
        x
    })
}

pub(crate) fn route(srv: &Server, req: &Request, name: &str, target: &str) -> EsResult<Response> {
    const KNOWN: &str = "timeout master_timeout pretty human error_trace filter_path format";
    if let Some((bad, _)) = (req.query.iter()).find(|(k, _)| !KNOWN.split_whitespace().any(|x| x == k)) {
        return Err(EsError::illegal(format!(
            "request [{}] contains unrecognized parameter: [{bad}]",
            req.path
        )));
    }
    let wait = crate::params::timeout(req, WAIT, WAIT)?;
    let cfg = read(req)?;
    let Some(told) = begin(srv, name, target, cfg)? else {
        return ok(json!({"acknowledged": true}));
    };
    match told.recv_timeout(wait) {
        Ok(r) => r?,
        // (it goes on, and the index comes when it is whole)
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            return Err(EsError::new(
                429,
                "timeout_exception",
                format!(
                    "timed out when waiting for the downsampling of [{name}] after {}ms",
                    wait.as_millis()
                ),
            ))
        }
        Err(_) => {
            return Err(EsError::new(
                500,
                "exception",
                "the downsampling ended without an answer",
            ))
        }
    }
    ok(json!({"acknowledged": true}))
}

fn flat(s: &Settings, key: &str) -> Option<String> {
    s.raw.get(key).filter(|v| !v.is_null()).map(json_word)
}

/// How the index was downsampled, if it was.
pub(crate) fn config_of(s: &Settings) -> Option<Config> {
    let interval = flat(s, "index.downsample.interval")?;
    let method = flat(s, "index.downsample.sampling_method").and_then(|m| Method::of(&m).ok());
    Config::new(&interval, method.unwrap_or(Method::Aggregate)).ok()
}

pub(crate) fn is_done(s: &Settings) -> bool {
    flat(s, "index.downsample.status").as_deref() == Some("success")
}

pub(crate) fn is_time_series(s: &Settings) -> bool {
    flat(s, "index.mode").is_some_and(|m| m.eq_ignore_ascii_case("time_series"))
}

/// The name of the index this one was downsampled from first, or its own.
pub(crate) fn origin(s: &Settings, name: &str) -> String {
    flat(s, "index.downsample.origin.name").unwrap_or_else(|| name.to_string())
}

/// The name Elasticsearch gives the downsampled index of a lifecycle.
pub(crate) fn target_name(s: &Settings, name: &str, interval: &str) -> String {
    format!("downsample-{interval}-{}", origin(s, name))
}

type Told = std::sync::mpsc::Receiver<EsResult<()>>;

/// Checks the request and begins the work; `None`: the target is there, and is such an index.
pub(crate) fn begin(srv: &Server, name: &str, target: &str, cfg: Config) -> EsResult<Option<Told>> {
    let of = resize::source(srv, name)?;
    let plain = |why: String| Err(EsError::new(500, "exception", why));
    if !is_time_series(&of.settings) {
        return plain(format!(
            "Rollup requires setting [index.mode=time_series] for index [{name}]"
        ));
    }
    if resize::check_blocked(&of.settings, name).is_err() {
        return plain(format!(
            "Downsample requires setting [index.blocks.write = true] for index [{name}]"
        ));
    }
    if let Some(i) = srv.cat().indices.get(target) {
        let done = i.settings.read().is_ok_and(|s| is_done(&s));
        return match done {
            true => Ok(None),
            false => Err(EsError::exists(target, &i.uuid)),
        };
    }
    resize::check_names(srv, target, &[])?;
    if let Some(was) = config_of(&of.settings) {
        check_source(&was, &cfg)?;
    }
    // (an older node takes the metrics of several values for plain numbers)
    srv.masters_know(6, "downsampling")?;
    let fields = Fields::of(name, &of.settings, &of.mapping, cfg.method)?;
    let meta = {
        let asked = Asked::of_settings(target_settings(&of, name, &cfg));
        let mapping = target_mapping(&of.mapping, &fields, &cfg)?;
        resize::define(srv, Kind::Clone, &of.settings, mapping, &asked, of.settings.shards)?
    };
    let to = target.to_string();
    resize::reserved(srv, target, meta, &[], move |srv, meta| {
        make(srv, of, fields, cfg, meta, &to)
    })
    .map(Some)
}

fn check_source(was: &Config, now: &Config) -> EsResult<()> {
    let refuse = |why: String| {
        let why = format!("Validation Failed: 1: Source index is a downsampled index. {why};");
        Err(EsError::new(400, "action_request_validation_exception", why))
    };
    if let Err(e) = check_intervals(was, now) {
        return refuse(e.reason.clone());
    }
    if was.method != now.method {
        return refuse(format!(
            "Downsampling method [{}] is not compatible with the source index downsampling method [{}].",
            now.method.name(),
            was.method.name()
        ));
    }
    Ok(())
}

fn target_settings(of: &Source, name: &str, cfg: &Config) -> BTreeMap<String, J> {
    let s = &of.settings;
    let uuid = flat(s, "index.downsample.origin.uuid").unwrap_or_else(|| of.index.uuid.clone());
    let all = [
        ("number_of_replicas", J::from(s.replicas)),
        ("refresh_interval", "-1".into()),
        ("blocks.write", "true".into()),
        ("downsample.interval", cfg.interval.as_str().into()),
        ("downsample.sampling_method", cfg.method.name().into()),
        ("downsample.status", "success".into()),
        ("downsample.source.name", name.into()),
        ("downsample.source.uuid", of.index.uuid.as_str().into()),
        ("downsample.origin.name", origin(s, name).into()),
        ("downsample.origin.uuid", uuid.into()),
    ];
    let mut out: BTreeMap<String, J> = all.into_iter().map(|(k, v)| (format!("index.{k}"), v)).collect();
    if let Some(r) = flat(s, "index.refresh_interval") {
        out.insert("index.refresh_interval".into(), r.into());
    }
    // (the lifecycle that asked for it says what goes on with the index)
    for k in s.raw.as_object().into_iter().flatten().map(|x| x.0) {
        if k.starts_with("index.lifecycle.") {
            out.insert(k.clone(), J::Null);
        }
    }
    out
}

// ------------------------------------------------------------------ the fields

#[derive(Clone, Copy, PartialEq, Debug)]
enum What {
    Dimension,
    Gauge,
    Counter,
    /// one of several metrics in a field (its place in [`aggmetric::METRICS`]), and whether it is added up
    Part(usize, bool),
    Histogram,
    /// the last value of a bucket
    Last,
}

#[derive(Clone, Debug)]
struct Field {
    /// the field of the new documents
    path: String,
    /// where the values are read
    from: String,
    what: What,
    /// its numbers are whole ones
    whole: bool,
    /// read from the source of the document: there is no column with it
    object: bool,
    flat: bool,
}

struct Fields {
    all: Vec<Field>,
    dims: Vec<usize>,
    /// the dimension that says whether counters are differences already
    temporality: Option<usize>,
    /// how the time is written
    format: Option<String>,
    counts: bool,
}

fn metric(f: &FieldDef) -> Option<String> {
    f.extra
        .get("time_series_metric")
        .filter(|m| !m.is_null())
        .map(json_word)
}

fn is_dimension(f: &FieldDef) -> bool {
    f.extra.get("time_series_dimension").map(json_word).as_deref() == Some("true")
}

/// What kind of column a field that is neither a dimension nor a metric has: `None`, nothing that could be read.
fn label(f: &FieldDef) -> EsResult<Option<bool>> {
    if f.extra.get("doc_values").map(json_word).as_deref() == Some("false") {
        return Ok(None);
    }
    let refuse = || {
        Err(EsError::unsupported(format!(
            "downsampling of an index with the field [{}] of type [{}]",
            f.path,
            f.type_name()
        )))
    };
    match f.type_name() {
        "flattened" => return Ok(Some(true)),
        "completion" | "percolator" | "rank_feature" | "rank_features" | "match_only_text" => return Ok(None),
        t if t == crate::sparse::TYPE || t == crate::semantic::TYPE => return Ok(None),
        "join" => return refuse(),
        _ => {}
    }
    match &f.ty {
        FType::Text { .. } | FType::SearchAsYouType { .. } | FType::DenseVector(_) => Ok(None),
        FType::GeoShape | FType::Range(_) => refuse(),
        _ => Ok(Some(false)),
    }
}

impl Fields {
    fn of(index: &str, s: &Settings, m: &Mapping, method: Method) -> EsResult<Fields> {
        if let Some(path) = m.nested.keys().next() {
            return Err(EsError::unsupported(format!(
                "downsampling of an index with nested objects ([{path}])"
            )));
        }
        let shown = || {
            m.fields
                .values()
                .filter(|f| !f.hidden && f.alias_of.is_none() && f.shingle == 0)
        };
        let mut all: Vec<Field> = Vec::new();
        let whole = |f: &FieldDef| f.ty.is_integer() && !matches!(f.ty, FType::Boolean | FType::Date { .. });
        // (first the fields, then those within them, which may stand in for them)
        for f in shown().filter(|f| f.source_path == f.path && f.path != TIME) {
            let mut add = |from: String, what: What, object: bool| {
                all.push(Field {
                    path: f.path.clone(),
                    from,
                    what,
                    whole: whole(f),
                    object,
                    flat: f.type_name() == "flattened",
                })
            };
            if f.extra.get("time_series_dimensions").is_some_and(|d| !d.is_null()) {
                return Err(EsError::unsupported(format!(
                    "downsampling of an index with [time_series_dimensions] of a flattened field ([{}])",
                    f.path
                )));
            }
            let metric = metric(f);
            if aggmetric::is(f) {
                let sums = metric.is_some() && method == Method::Aggregate;
                for m in aggmetric::metrics(f) {
                    let at = aggmetric::METRICS.iter().position(|x| *x == m).unwrap_or(0);
                    add(f.path.clone(), What::Part(at, sums), true);
                }
                continue;
            }
            if f.type_name() == "histogram" {
                add(
                    f.path.clone(),
                    if method == Method::Aggregate {
                        What::Histogram
                    } else {
                        What::Last
                    },
                    true,
                );
                continue;
            }
            match metric.as_deref() {
                _ if is_dimension(f) => add(f.path.clone(), What::Dimension, false),
                Some("position") => {
                    return Err(EsError::illegal("Unsupported metric type [position] for downsampling"))
                }
                Some(_) if method == Method::LastValue => add(f.path.clone(), What::Last, false),
                Some("gauge") => add(f.path.clone(), What::Gauge, false),
                Some("counter") => add(f.path.clone(), What::Counter, false),
                Some(other) => {
                    return Err(EsError::unsupported(format!(
                        "downsampling of the metric type [{other}] of the field [{}]",
                        f.path
                    )))
                }
                None => {
                    if let Some(object) = label(f)? {
                        add(f.path.clone(), What::Last, object);
                    }
                }
            }
        }
        for f in shown().filter(|f| f.source_path != f.path) {
            if metric(f).is_some() {
                return Err(EsError::illegal(format!(
                    "Downsampling failed because index mapping contains time series metrics as a multi field [{}]",
                    f.path
                )));
            }
            let there = all.iter().position(|x| x.path == f.source_path);
            let first = match there {
                Some(at) if all[at].what != What::Last => continue,
                Some(at) if is_dimension(f) => {
                    all.remove(at);
                    true
                }
                Some(_) => false,
                None => is_dimension(f) || label(f)?.is_some(),
            };
            if first && f.source_path != TIME {
                all.push(Field {
                    path: f.source_path.clone(),
                    from: f.path.clone(),
                    what: if is_dimension(f) { What::Dimension } else { What::Last },
                    whole: whole(f),
                    object: label(f)? == Some(true),
                    flat: f.type_name() == "flattened",
                });
            }
        }
        all.sort_by(|a, b| (&a.path, &a.from).cmp(&(&b.path, &b.from)));
        let dims: Vec<usize> = (0..all.len()).filter(|i| all[*i].what == What::Dimension).collect();
        if dims.is_empty() {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: 1: Index [{index}] does not contain any dimension fields;"),
            ));
        }
        let temporality = flat(s, "index.time_series.temporality_field");
        let format = match m.fields.get(TIME).map(|f| &f.ty) {
            Some(FType::Date { format }) => Some(format.clone()).filter(|f| !f.is_empty()),
            _ => {
                return Err(EsError::illegal(format!(
                    "data stream timestamp field [{TIME}] does not exist"
                )))
            }
        };
        Ok(Fields {
            temporality: temporality.and_then(|t| dims.iter().copied().find(|d| all[*d].path == t)),
            dims,
            all,
            format,
            counts: m.get(crate::doccount::FIELD).is_some(),
        })
    }
}

/// The mapping of the source, with its gauges as metrics of several values.
fn target_mapping(m: &Mapping, fields: &Fields, cfg: &Config) -> EsResult<Mapping> {
    let mut out = m.to_json();
    let mut at = |path: &str, with: &mut dyn FnMut(&mut Map<String, J>)| {
        let mut here = &mut out;
        let mut parts = path.split('.').peekable();
        let mut name = String::new();
        // (a name may have dots in it: where objects have none within them)
        while let Some(p) = parts.next() {
            if !name.is_empty() {
                name.push('.');
            }
            name.push_str(p);
            let Some(props) = here.get("properties").and_then(J::as_object) else {
                return;
            };
            if props.contains_key(&name) {
                here = &mut here["properties"][&name];
                name.clear();
            } else if parts.peek().is_none() {
                return;
            }
        }
        if let Some(o) = here.as_object_mut() {
            with(o);
        }
    };
    at(TIME, &mut |o| {
        o.insert(
            "meta".into(),
            json!({"fixed_interval": cfg.interval, "time_zone": "UTC"}),
        );
    });
    for f in fields.all.iter().filter(|f| f.what == What::Gauge) {
        at(&f.path, &mut |o| {
            let keep = o.remove("meta");
            o.clear();
            o.insert("type".into(), aggmetric::TYPE.into());
            o.insert("metrics".into(), json!(aggmetric::METRICS));
            o.insert("time_series_metric".into(), "gauge".into());
            if let Some(meta) = keep {
                o.insert("meta".into(), meta);
            }
        });
    }
    let mut made = Mapping::from_json(&out)?;
    made.source = m.source.clone();
    Ok(made)
}

// ------------------------------------------------------------------ the buckets

/// What a bucket has of a field so far. (Its documents come from the newest to the oldest.)
#[derive(Clone, Debug)]
enum Cell {
    Empty,
    Gauge { min: f64, max: f64, sum: Kahan, count: u64 },
    Sum(Kahan),
    Count(i64),
    Num(f64),
    Last(J),
    Hist(BTreeMap<u64, u64>),
}

/// A counter of a series. Its value falls when it begins anew: the values around that are kept as documents of their
/// own, or the rate of the counter could not be told any more.
#[derive(Clone, Debug)]
struct Counter {
    /// the value read last, in whatever bucket
    previous: f64,
    /// that of the bucket before (a later one in time)
    bucket_before: f64,
    value: f64,
    last_time: i64,
    resets: Vec<(i64, f64)>,
}

impl Counter {
    fn new() -> Counter {
        Counter {
            previous: f64::NAN,
            bucket_before: f64::NAN,
            value: f64::NAN,
            last_time: -1,
            resets: Vec::new(),
        }
    }

    fn add(&mut self, v: f64, time: i64) {
        if v > self.previous {
            if self.last_time > 0 && self.resets.last().is_none_or(|r| r.0 != self.last_time) {
                let kept = self.resets.last().map_or(self.bucket_before, |r| r.1);
                if kept.is_nan() || v < kept {
                    self.resets.push((self.last_time, self.previous));
                }
            }
            self.resets.push((time, v));
        }
        self.value = v;
        self.previous = v;
        self.last_time = time;
    }

    /// The values to keep beside that of the bucket; begins the next one.
    fn end(&mut self) -> Vec<(i64, f64)> {
        let mut out = std::mem::take(&mut self.resets);
        if out.last().is_some_and(|r| r.1 == self.value) {
            out.pop();
        }
        self.bucket_before = self.value;
        self.value = f64::NAN;
        self.last_time = -1;
        out
    }
}

/// A series while its documents are read.
struct Series {
    dims: Vec<Option<J>>,
    delta: bool,
    counters: Vec<Option<Counter>>,
    /// the start of the bucket, its documents and what it has of each field
    bucket: Option<(i64, u64, Vec<Cell>)>,
    lowest: i64,
}

/// A number as the field prints it.
fn number(f: &Field, v: f64) -> J {
    match f.whole && v.fract() == 0.0 && v.abs() < 9.0e18 {
        true => J::from(v as i64),
        false => J::from(v),
    }
}

/// Puts `v` at `path` of a document, objects within objects.
fn put(doc: &mut Map<String, J>, path: &str, v: J) {
    match path.split_once('.') {
        Some((head, rest)) => {
            // (a field and one within it: the name with its dots is the same field)
            let inner = doc.entry(head.to_string()).or_insert_with(|| J::Object(Map::new()));
            match inner.as_object_mut() {
                Some(o) => put(o, rest, v),
                None => drop(doc.insert(path.to_string(), v)),
            }
        }
        None => drop(doc.insert(path.to_string(), v)),
    }
}

/// Lets the values of one document in.
fn take(f: &Field, cell: &mut Cell, counter: &mut Option<Counter>, delta: bool, vals: &[J], time: i64) {
    let nums = || vals.iter().filter_map(number_of);
    match f.what {
        What::Dimension => {}
        What::Gauge => {
            for v in nums() {
                if let Cell::Empty = cell {
                    *cell = Cell::Gauge {
                        min: f64::MAX,
                        max: -f64::MAX,
                        sum: Kahan::default(),
                        count: 0,
                    };
                }
                if let Cell::Gauge { min, max, sum, count } = cell {
                    *min = min.min(v);
                    *max = max.max(v);
                    sum.add(v);
                    *count += 1;
                }
            }
        }
        What::Counter => {
            let Some(v) = nums().next().filter(|_| time >= 0) else {
                return;
            };
            if delta {
                if let Cell::Empty = cell {
                    *cell = Cell::Sum(Kahan::default());
                }
                if let Cell::Sum(s) = cell {
                    s.add(v);
                }
                return;
            }
            let c = counter.get_or_insert_with(Counter::new);
            c.add(v, time);
            *cell = Cell::Num(c.value);
        }
        What::Part(at, true) => {
            for v in vals.iter().filter_map(|v| number_of(v.get(aggmetric::METRICS[at])?)) {
                let was = std::mem::replace(cell, Cell::Empty);
                *cell = match (aggmetric::METRICS[at], was) {
                    ("min", Cell::Num(x)) => Cell::Num(x.min(v)),
                    ("max", Cell::Num(x)) => Cell::Num(x.max(v)),
                    ("min" | "max", _) => Cell::Num(v),
                    ("value_count", Cell::Count(n)) => Cell::Count(n.saturating_add(v as i64)),
                    ("value_count", _) => Cell::Count(v as i64),
                    (_, was) => {
                        let mut s = match was {
                            Cell::Sum(s) => s,
                            _ => Kahan::default(),
                        };
                        s.add(v);
                        Cell::Sum(s)
                    }
                };
            }
        }
        What::Histogram => {
            for h in vals {
                let list = |k: &str| h.get(k).and_then(J::as_array).into_iter().flatten();
                if let Cell::Empty = cell {
                    *cell = Cell::Hist(Default::default());
                }
                let Cell::Hist(all) = cell else { return };
                for (v, c) in list("values").zip(list("counts")) {
                    let (Some(v), Some(c)) = (v.as_f64(), c.as_f64()) else {
                        continue;
                    };
                    // (in the order of the numbers)
                    let n = all.entry(util_order(v)).or_default();
                    *n = n.saturating_add(c as u64);
                }
            }
        }
        What::Part(at, false) => {
            let metric = vals.iter().find_map(|v| v.get(aggmetric::METRICS[at]));
            if let (Cell::Empty, Some(v)) = (&cell, metric) {
                *cell = Cell::Last(v.clone());
            }
        }
        What::Last => {
            if matches!(cell, Cell::Empty) && !vals.is_empty() {
                let mut v = match vals {
                    [one] => one.clone(),
                    more => J::Array(more.to_vec()),
                };
                if f.flat {
                    words(&mut v);
                }
                *cell = Cell::Last(v);
            }
        }
    }
}

/// The values of a `flattened` field are words.
fn words(v: &mut J) {
    match v {
        J::Object(o) => o.values_mut().for_each(words),
        J::Array(a) => a.iter_mut().for_each(words),
        J::Number(_) | J::Bool(_) => *v = json_word(v).into(),
        _ => {}
    }
}

fn number_of(v: &J) -> Option<f64> {
    v.as_f64().or_else(|| v.as_str()?.parse().ok())
}

/// The bits of a number so that they have its order.
fn util_order(v: f64) -> u64 {
    let b = (v + 0.0).to_bits();
    if b >> 63 == 1 {
        !b
    } else {
        b | 1 << 63
    }
}

fn from_order(b: u64) -> f64 {
    f64::from_bits(if b >> 63 == 1 { b & !(1 << 63) } else { !b })
}

impl Series {
    /// The documents of the bucket that ends.
    fn end(&mut self, fields: &Fields, out: &mut Vec<(i64, Map<String, J>)>) -> EsResult<()> {
        let Some((start, docs, cells)) = self.bucket.take() else {
            return Ok(());
        };
        let mut extra: BTreeMap<i64, Vec<(usize, f64)>> = Default::default();
        for (i, c) in self.counters.iter_mut().enumerate() {
            for (t, v) in c.as_mut().map(Counter::end).unwrap_or_default() {
                // (documents of the same time are possible here: the bucket is at that one)
                if t != start {
                    extra.entry(t).or_default().push((i, v));
                }
            }
        }
        let head = |t: i64| {
            let mut doc = Map::new();
            let text = crate::datemath::format_date(fields.format.as_deref(), t, &crate::tz::Zone::UTC);
            doc.insert(TIME.into(), text.into());
            for (d, v) in fields.dims.iter().zip(&self.dims) {
                if let Some(v) = v {
                    put(&mut doc, &fields.all[*d].path, v.clone());
                }
            }
            doc
        };
        let mut doc = head(start);
        // (the documents of their own count for themselves)
        let count = docs.saturating_sub(extra.len() as u64).max(1);
        doc.insert(crate::doccount::FIELD.into(), count.into());
        for (f, c) in fields.all.iter().zip(cells) {
            let v = match c {
                Cell::Empty => continue,
                Cell::Gauge { min, max, sum, count } => {
                    json!({"min": min, "max": max, "sum": sum.value, "value_count": count})
                }
                Cell::Sum(s) => number(f, s.value),
                Cell::Count(n) => n.into(),
                Cell::Num(v) => number(f, v),
                Cell::Last(v) => v,
                Cell::Hist(all) => {
                    let (values, counts): (Vec<f64>, Vec<u64>) =
                        all.into_iter().map(|(v, c)| (from_order(v), c)).unzip();
                    json!({"values": values, "counts": counts})
                }
            };
            match f.what {
                What::Part(at, _) => put_part(&mut doc, &f.path, aggmetric::METRICS[at], v),
                _ => put(&mut doc, &f.path, v),
            }
        }
        out.push((start, doc));
        for (t, vals) in extra {
            let mut doc = head(t);
            for (i, v) in vals {
                put(&mut doc, &fields.all[i].path, number(&fields.all[i], v));
            }
            out.push((t, doc));
        }
        Ok(())
    }
}

/// Puts a metric into the object that is the value of the field `path`.
fn put_part(doc: &mut Map<String, J>, path: &str, metric: &str, v: J) {
    match path.split_once('.') {
        Some((head, rest)) => {
            let inner = doc.entry(head.to_string()).or_insert_with(|| J::Object(Map::new()));
            if let Some(o) = inner.as_object_mut() {
                put_part(o, rest, metric, v);
            }
        }
        None => {
            let inner = doc.entry(path.to_string()).or_insert_with(|| J::Object(Map::new()));
            if let Some(o) = inner.as_object_mut() {
                o.insert(metric.to_string(), v);
            }
        }
    }
}

// ------------------------------------------------------------------ the work

/// An index nobody sees, whose files go with it.
struct Hidden<'a>(Arc<Index>, &'a Server);

impl Drop for Hidden<'_> {
    fn drop(&mut self) {
        self.0.give_up();
        let st = &self.1.storage;
        for f in st.list(&self.0.uuid).unwrap_or_default() {
            let _ = st.delete(&f);
        }
        st.remove_empty(&self.0.uuid);
    }
}

fn make(
    srv: &Server,
    of: Source,
    fields: Fields,
    cfg: Config,
    mut meta: crate::cluster::IndexMeta,
    target: &str,
) -> EsResult<()> {
    let id = util::uuid();
    let name = of.index.name.clone();
    // (what changes something does so apart: reading goes on to be refused where there is no memory)
    let path = format!("/{}/_refresh", util::url_encode(&name));
    apart(|| srv.dispatch("POST", &path, vec![], &J::Null))?;
    let held = apart(|| resize::hold(srv, &of, &id))?;
    let was: Vec<u64> = held.shards.iter().map(|s| s.0).collect();
    let hidden = {
        let mut settings = crate::cluster::settings_for(&meta)?;
        settings.uuid = resize::scratch();
        let index = Index::new(
            target,
            settings,
            meta.mapping.clone(),
            srv.storage.clone(),
            srv.cache.clone(),
        )?;
        Hidden(index.into_shared(), srv)
    };
    fill(srv, &name, &of.settings, &fields, &cfg, &hidden.0)?;
    apart(|| hidden.0.force_merge(1))?;
    meta.mapping = Mapping::clone(&hidden.0.mapping());
    let uuid = of.index.uuid.clone();
    resize::put_in_place(srv, &hidden.0, meta, target, move |srv| {
        resize::check_same(srv, &name, &uuid, &was, &held, &id)
    })
}

/// Reads all documents of the source, and writes what comes of them into `to`.
fn fill(srv: &Server, name: &str, s: &Settings, fields: &Fields, cfg: &Config, to: &Arc<Index>) -> EsResult<()> {
    let from = flat(s, "index.time_series.start_time");
    let lowest = from.and_then(|t| crate::datemath::parse_default(&t)).unwrap_or(0);
    let path = format!("/{}/_pit", util::url_encode(name));
    let keep = vec![("keep_alive".into(), "10m".into())];
    let pit = apart(|| srv.dispatch("POST", &path, keep, &J::Null))?["id"].clone();
    let r = crate::memgov::job(|| read_all(srv, &pit, s, fields, cfg, lowest, to));
    let _ = srv.dispatch("DELETE", "/_pit", vec![], &json!({"id": pit}));
    r
}

fn read_all(
    srv: &Server,
    pit: &J,
    s: &Settings,
    fields: &Fields,
    cfg: &Config,
    lowest: i64,
    to: &Arc<Index>,
) -> EsResult<()> {
    let limit = |k: &str, default: usize| flat(s, k).and_then(|v| v.parse().ok()).unwrap_or(default).max(1);
    let most = limit("index.max_docvalue_fields_search", 100);
    let window = limit("index.max_result_window", 10_000);
    let size = (200_000 / (fields.all.len() + 4)).clamp(100, 10_000).min(window);
    let mut sort: Vec<J> = fields
        .dims
        .iter()
        .map(|d| json!({fields.all[*d].from.as_str(): "asc"}))
        .collect();
    sort.push(json!({TIME: "desc"}));
    // (fields beyond the limit of a search are read by another one over the same documents)
    let mut columns: Vec<J> = vec![json!({"field": TIME, "format": "epoch_millis"})];
    columns.extend(
        fields
            .all
            .iter()
            .filter(|f| !f.object)
            .map(|f| json!({"field": f.from})),
    );
    let mut objects: Vec<&str> = fields
        .all
        .iter()
        .filter(|f| f.object)
        .map(|f| f.from.as_str())
        .collect();
    objects.dedup();
    let mut series: Vec<Series> = Vec::new();
    let (mut after, mut tuple) = (J::Null, J::Null);
    let (mut seen, mut total) = (0u64, None);
    let mut out = Vec::new();
    loop {
        crate::memgov::settle();
        crate::memgov::check_search("<downsample>")?;
        if crate::snapshot::closing(srv) {
            return Err(EsError::new(503, "exception", "the server is being shut down"));
        }
        let mut page: Vec<J> = Vec::new();
        for (n, some) in columns.chunks(most).enumerate() {
            let mut q = json!({
                "size": size, "pit": {"id": pit, "keep_alive": "10m"}, "sort": sort,
                "_source": match fields.counts && n == 0 {
                    true => json!([crate::doccount::FIELD]),
                    false => J::Bool(false),
                },
                "docvalue_fields": some, "track_total_hits": total.is_none() && n == 0
            });
            if !after.is_null() {
                q["search_after"] = after.clone();
            }
            if n == 0 && !objects.is_empty() {
                q["fields"] = json!(objects);
            }
            let query = vec![("allow_partial_search_results".into(), "false".into())];
            let mut r = srv.dispatch("POST", "/_search", query, &q)?;
            if r["timed_out"] == true || r["_shards"]["failed"] != 0 {
                return Err(EsError::new(
                    503,
                    "exception",
                    format!("not all documents could be read: {}", r["_shards"]),
                ));
            }
            if n == 0 && total.is_none() {
                total = r["hits"]["total"]["value"].as_u64();
            }
            let hits = match r["hits"]["hits"].take() {
                J::Array(h) => h,
                _ => Vec::new(),
            };
            if n == 0 {
                page = hits;
                continue;
            }
            if hits.len() != page.len() {
                return Err(EsError::new(500, "exception", "two searches found other documents"));
            }
            for (a, mut b) in page.iter_mut().zip(hits) {
                if a["_id"] != b["_id"] || a["sort"] != b["sort"] {
                    return Err(EsError::new(500, "exception", "two searches found other documents"));
                }
                if let (Some(a), Some(b)) = (a["fields"].as_object_mut(), b["fields"].as_object_mut()) {
                    a.append(b);
                } else if b["fields"].is_object() {
                    a["fields"] = b["fields"].take();
                }
            }
        }
        let n = page.len();
        for hit in &page {
            seen += 1;
            crate::util::paced(fields.all.len());
            let keys = hit["sort"]
                .as_array()
                .map_or(&[][..], |a| &a[..a.len().min(fields.dims.len())]);
            if tuple.as_array().is_none_or(|t| t.as_slice() != keys) {
                for s in &mut series {
                    s.end(fields, &mut out)?;
                }
                series.clear();
                tuple = J::Array(keys.to_vec());
            }
            one(fields, cfg, lowest, hit, &mut series, &mut out)?;
            if out.len() >= 1000 {
                write(to, std::mem::take(&mut out), fields)?;
            }
        }
        match page.last() {
            Some(last) => after = last["sort"].clone(),
            None => break,
        }
        if n < size {
            break;
        }
    }
    for s in &mut series {
        s.end(fields, &mut out)?;
    }
    write(to, out, fields)?;
    // (a document that was not read would be lost with the source)
    match total == Some(seen) {
        true => Ok(()),
        false => Err(EsError::new(
            500,
            "exception",
            format!("[{seen}] documents were read of [{}]", total.unwrap_or(0)),
        )),
    }
}

/// Takes one document of the source into the bucket of its series.
fn one(
    fields: &Fields,
    cfg: &Config,
    lowest: i64,
    hit: &J,
    series: &mut Vec<Series>,
    out: &mut Vec<(i64, Map<String, J>)>,
) -> EsResult<()> {
    let of = |name: &str| {
        hit["fields"]
            .get(name)
            .and_then(J::as_array)
            .map_or(&[][..], |a| a.as_slice())
    };
    let time = of(TIME)
        .first()
        .and_then(number_of)
        .ok_or_else(|| EsError::illegal(format!("a document without [{TIME}] cannot be downsampled")))?;
    let time = time.floor() as i64;
    let dims: Vec<Option<J>> = fields
        .dims
        .iter()
        .map(|d| match of(&fields.all[*d].from) {
            [] => None,
            [one] => Some(one.clone()),
            more => Some(J::Array(more.to_vec())),
        })
        .collect();
    let at = match series.iter().position(|s| s.dims == dims) {
        Some(at) => at,
        None => {
            crate::memgov::check_room(series.len() * 64, "<downsample>")?;
            let delta = fields
                .temporality
                .and_then(|t| fields.dims.iter().position(|d| *d == t));
            let delta = delta.and_then(|d| dims[d].as_ref()).and_then(J::as_str) == Some("delta");
            series.push(Series {
                dims,
                delta,
                counters: vec![None; fields.all.len()],
                bucket: None,
                lowest,
            });
            series.len() - 1
        }
    };
    let s = &mut series[at];
    let start = cfg.floor(time).max(s.lowest);
    // (a document from before the time of the index belongs to its first bucket)
    if s.bucket.as_ref().is_some_and(|b| b.0 != start) {
        s.end(fields, out)?;
    }
    let (_, docs, cells) = s
        .bucket
        .get_or_insert_with(|| (start, 0, vec![Cell::Empty; fields.all.len()]));
    *docs += crate::doccount::read(&hit["_source"][crate::doccount::FIELD]).map_or(1, |n| n as u64);
    for ((f, cell), counter) in fields.all.iter().zip(cells).zip(&mut s.counters) {
        let v = of(&f.from);
        if !v.is_empty() {
            take(f, cell, counter, s.delta, v, time);
        }
    }
    Ok(())
}

/// Base64 for the parts of a path.
fn id_text(raw: &[u8]) -> String {
    let text = crate::auth::base64_encode(raw);
    text.trim_end_matches('=').replace('+', "-").replace('/', "_")
}

/// Writes documents into the new index. Their ids are made of the series and the time: each is there once.
fn write(to: &Arc<Index>, docs: Vec<(i64, Map<String, J>)>, fields: &Fields) -> EsResult<()> {
    let mut list = Vec::with_capacity(docs.len());
    for (time, doc) in docs {
        let mut key = String::new();
        for d in &fields.dims {
            let path = &fields.all[*d].path;
            let v = path.split('.').try_fold(None::<&J>, |at, p| match at {
                None => doc.get(p).map(Some),
                Some(v) => v.get(p).map(Some),
            });
            key.push_str(&json!([path, v.flatten()]).to_string());
        }
        let (a, b) = util::murmur3_x64_128(key.as_bytes(), 0);
        let mut raw = Vec::with_capacity(24);
        raw.extend_from_slice(&a.to_be_bytes());
        raw.extend_from_slice(&b.to_be_bytes());
        raw.extend_from_slice(&time.to_be_bytes());
        let doc = J::Object(doc);
        let parsed = to.parse_doc(&doc)?;
        list.push(NewDoc {
            id: id_text(&raw),
            source: serde_json::to_vec(&doc)
                .map_err(|e| EsError::new(500, "exception", e.to_string()))?
                .into(),
            doc: parsed,
            create: true,
            if_seq: None,
            auto_id: false,
        });
    }
    apart(|| to.index_docs(list)).into_iter().try_for_each(|r| r.map(drop))
}

// ------------------------------------------------------------------ lifecycles

/// Until when documents may still come into a time series index, in milliseconds.
pub(crate) fn end_time(s: &Settings) -> Option<i64> {
    is_time_series(s).then_some(())?;
    crate::datemath::parse_default(&flat(s, "index.time_series.end_time")?)
}

/// What a lifecycle has downsampled `i` into, when it is there.
pub(crate) fn made_of(srv: &Server, i: &Index, target: &str) -> EsResult<Option<Arc<Index>>> {
    let Some(t) = srv.cat().indices.get(target).cloned() else {
        return Ok(None);
    };
    let s = |i: &Index| {
        i.settings
            .read()
            .map(|s| Settings::clone(&s))
            .map_err(|_| EsError::illegal("settings"))
    };
    let (of, own) = (s(i)?, s(&t)?);
    // (deleting the source for another index of this name would lose its documents)
    let uuid = flat(&own, "index.downsample.source.uuid");
    if !is_done(&own) || uuid.as_deref() != Some(&i.uuid) || origin(&own, target) != origin(&of, &i.name) {
        return Err(EsError::exists(target, &t.uuid));
    }
    Ok(Some(t))
}

/// Waits for the work of [`begin`].
pub(crate) fn finish(told: Option<Told>) -> EsResult<()> {
    match told {
        Some(told) => told.recv().unwrap_or_else(|_| {
            Err(EsError::new(
                500,
                "exception",
                "the downsampling ended without an answer",
            ))
        }),
        None => Ok(()),
    }
}

/// Under this key the rollovers of an index say which one takes its place (the others are names, which have no blank).
const REPLACED: &str = "replaced by";

/// Deletes the index that `i` took the place of, if the server ended before it was. (One that is there although a client
/// put `i` in its place stays.)
pub(crate) fn finish_swap(srv: &Server, i: &Index) -> EsResult<()> {
    use crate::datastream::{stream_of, ROLLOVERS};
    let s = i
        .settings
        .read()
        .map(|s| Settings::clone(&s))
        .map_err(|_| EsError::illegal("settings"))?;
    let (Some(name), Some(uuid)) = (
        flat(&s, "index.downsample.source.name"),
        flat(&s, "index.downsample.source.uuid"),
    ) else {
        return Ok(());
    };
    let Some(source) = srv.cat().indices.get(&name).filter(|x| x.uuid == uuid).cloned() else {
        return Ok(());
    };
    let replaced = srv
        .meta_doc(ROLLOVERS, &name)
        .is_some_and(|r| r[REPLACED] == i.uuid.as_str());
    match replaced && stream_of(srv, &name).is_none() {
        true => crate::index::more_changes(1, || srv.delete_this_index(&source)),
        false => Ok(()),
    }
}

/// `to` takes the place of `i` in the data stream `name`, and `i` goes.
pub(crate) fn swap_in_stream(srv: &Server, name: &str, i: &Index, to: &Index) -> EsResult<()> {
    use crate::datastream::{get, ROLLOVERS, SECTION};
    // (its age counts from the rollover of the source)
    if let Some(at) = srv.meta_doc(ROLLOVERS, &i.name) {
        let mut at = (*at).clone();
        if let Some(o) = at.as_object_mut() {
            o.shift_remove(REPLACED);
        }
        srv.meta_put(ROLLOVERS, &to.name, at)?;
    }
    // (what ends between the two steps is ended by `finish_swap`)
    srv.meta_change(ROLLOVERS, &i.name, |of| {
        let mut of = of.cloned().unwrap_or_else(|| json!({}));
        of[REPLACED] = to.uuid.as_str().into();
        Ok(of)
    })?;
    // (the source stays: nothing may say any more that it was replaced, or it would go once `to` is in a stream)
    let stays = |why: EsError| {
        srv.meta_change(ROLLOVERS, &i.name, |of| {
            let mut of = of.cloned().unwrap_or_else(|| json!({}));
            if let Some(o) = of.as_object_mut() {
                o.shift_remove(REPLACED);
            }
            Ok(of)
        })?;
        Err(why)
    };
    for _ in 0..50 {
        let Some(seen) = get(srv, name) else {
            return stays(EsError::index_not_found(name));
        };
        let mut new = J::clone(&seen);
        let list = new["indices"].as_array_mut().into_iter().flatten();
        let Some(at) = list.into_iter().find(|x| **x == i.name.as_str()) else {
            return stays(EsError::illegal(format!(
                "index [{}] not found in data stream [{name}]",
                i.name
            )));
        };
        *at = to.name.as_str().into();
        if srv.meta_replace(SECTION, name, Some(&seen), Some(new))? {
            return crate::index::more_changes(1, || srv.delete_this_index(i));
        }
    }
    stays(EsError::new(
        503,
        "exception",
        format!("the data stream [{name}] goes on changing"),
    ))
}

/// `to` gets the aliases of `i`, which goes.
pub(crate) fn swap_aliases(srv: &Server, i: &Index, to: &Index) -> EsResult<()> {
    let mut actions = vec![json!({"remove_index": {"index": i.name}})];
    for (alias, m) in &srv.cat().aliases {
        if let Some(m) = m.get(&i.name) {
            let mut add = serde_json::to_value(m).map_err(|e| EsError::illegal(e.to_string()))?;
            if let Some(o) = add.as_object_mut() {
                o.retain(|k, v| k != "is_write_index" && k != "is_write" && !v.is_null());
                o.insert("index".into(), to.name.as_str().into());
                o.insert("alias".into(), alias.as_str().into());
            }
            actions.push(json!({ "add": add }));
        }
    }
    srv.dispatch("POST", "/_aliases", vec![], &json!({ "actions": actions }))
        .map(drop)
}
