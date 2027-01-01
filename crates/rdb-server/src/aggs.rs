//! Aggregations with Elasticsearch semantics: state is collected on each shard (with the same limits
//! as ES: shard_size for terms, Kahan compensated summation in document order), then reduced
//! in shard order. Pipelines (bucket_script, bucket_sort) run after the reduce.
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::index::{Dv, SegState};
use crate::mapping::{FType, FieldDef};
use crate::query::{self, limits, ShardCtx, Q};
use rdb_common::float::{higher, lower};
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;

mod autodate;
mod block;
mod comp;
#[cfg(test)]
pub(crate) use block::cov as block_cov;

/// What block-mode collection did in this test process (see `block::cov`).
#[cfg(test)]
pub(crate) fn block_cov_report() -> String {
    block::cov::report()
}
mod ext;
mod geoagg;
mod geoblock;
mod params;
mod rsampler;
pub mod scripts;
pub(crate) use rsampler::random_seed;
mod sig;
mod suborder;
mod vwh;
mod wide;
mod xstats;
pub use xstats::Compiled;

/// Compensated sum like `CompensatedSum` in ES.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, Default)]
pub struct Kahan {
    pub value: f64,
    pub delta: f64,
}
impl Kahan {
    #[inline]
    pub fn add(&mut self, v: f64) {
        if !v.is_finite() {
            self.value += v;
        }
        if self.value.is_finite() {
            let corrected = v + self.delta;
            let updated = self.value + corrected;
            self.delta = corrected - (updated - self.value);
            self.value = updated;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum MetricKind {
    Sum,
    Min,
    Max,
    Avg,
    Stats,
    ValueCount,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum OrderKey {
    Count,
    Key,
    Path(String),
}

/// `include` / `exclude` of a terms aggregation: which terms may form buckets.
#[derive(Debug)]
pub struct TermFilter {
    include: Option<TermSet>,
    exclude: Option<TermSet>,
    /// `include: {partition, num_partitions}`: terms whose hash falls into one partition
    partition: Option<(u32, u32)>,
    /// the terms are keys of an `ip` field (the sets hold keys too)
    ip: bool,
    /// the terms are those of a field of numbers, dates or booleans (see `TermFilter::for_numbers`)
    keys: bool,
}

#[derive(Debug)]
enum TermSet {
    Exact(std::collections::HashSet<String>),
    /// keys of a field of numbers, dates or booleans
    Keys(rustc_hash::FxHashSet<TKey>),
    Pattern(crate::multiterm::TermMatcher),
}

impl TermSet {
    /// `key`: `include` or `exclude`.
    fn parse(key: &str, v: &J) -> EsResult<TermSet> {
        match v {
            J::String(p) => Ok(TermSet::Pattern(crate::multiterm::TermMatcher::regexp(p, false)?)),
            J::Array(a) => Ok(TermSet::Exact(
                a.iter()
                    .map(|x| match x {
                        J::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect(),
            )),
            other => Err(EsError::x_content(format!(
                "[{{pos}}] [terms] {key} doesn't support values of type: {}",
                crate::vectors::token_name(other)
            ))
            .at_value(key)),
        }
    }

    fn has(&self, term: &str) -> bool {
        match self {
            TermSet::Exact(s) => s.contains(term),
            // (asked by key: see `TermFilter::accepts`)
            TermSet::Keys(_) => false,
            TermSet::Pattern(p) => p.is_match(term),
        }
    }
}

impl TermFilter {
    fn parse(v: &J) -> EsResult<Option<Arc<TermFilter>>> {
        let (inc, exc) = (v.get("include"), v.get("exclude"));
        if inc.is_none() && exc.is_none() {
            return Ok(None);
        }
        let mut f = TermFilter {
            include: None,
            exclude: None,
            partition: None,
            ip: false,
            keys: false,
        };
        match inc {
            Some(J::Object(o)) => {
                let why = |e: EsError| params::failed("terms", "include", e);
                let known = ["partition", "num_partitions"];
                if let Some(k) = o.keys().find(|k| !known.contains(&k.as_str())) {
                    return Err(why(EsError::illegal(format!(
                        "Unknown parameter in Include/Exclude clause: {k}"
                    ))));
                }
                let n = |k: &str| {
                    let text = match o.get(k) {
                        Some(J::String(s)) => s.clone(),
                        Some(x @ J::Number(_)) => x.to_string(),
                        _ => {
                            return Err(why(EsError::illegal(format!(
                                "Missing [{k}] parameter for partition-based include"
                            ))))
                        }
                    };
                    text.parse::<u32>()
                        .map_err(|_| EsError::illegal(format!("[{k}] is out of range: {text}")))
                };
                let (part, of) = (n("partition")?, n("num_partitions")?);
                if of == 0 || part >= of {
                    return Err(EsError::illegal(format!(
                        "partition must be >=0 and < num_partitions, found partition [{part}] and num_partitions [{of}]"
                    )));
                }
                if exc.is_some() {
                    return Err(params::failed(
                        "terms",
                        "exclude",
                        EsError::illegal("Cannot specify any excludes when using a partition-based include"),
                    ));
                }
                f.partition = Some((part, of));
            }
            Some(other) => f.include = Some(TermSet::parse("include", other)?),
            None => {}
        }
        if let Some(e) = exc {
            f.exclude = Some(TermSet::parse("exclude", e)?);
        }
        Ok(Some(Arc::new(f)))
    }

    fn accepts(&self, key: &TKey) -> bool {
        if self.keys {
            return self.accepts_number(key);
        }
        let owned;
        let term: &str = match key {
            TKey::S(s) => s,
            TKey::I(i) => {
                owned = i.to_string();
                &owned
            }
            TKey::F(f) => {
                owned = f64::from_bits(*f).to_string();
                &owned
            }
        };
        if let Some((part, of)) = self.partition {
            // an address is hashed as its 16 bytes
            let hash = match self.ip.then(|| crate::ip::key_addr(term)).flatten() {
                Some(a) => crate::util::murmur3_x86_32(&a, 31),
                None => crate::util::murmur3_x86_32(term.as_bytes(), 31),
            };
            // the hash is a signed integer and the partition its floored remainder
            if (hash as i64).rem_euclid(of as i64) != part as i64 {
                return false;
            }
        }
        self.include.as_ref().is_none_or(|s| s.has(term)) && !self.exclude.as_ref().is_some_and(|s| s.has(term))
    }
}

impl TermFilter {
    /// A start every accepted term has, from an `include` pattern (`None`: no such start).
    pub(crate) fn required_prefix(&self) -> Option<&str> {
        match &self.include {
            Some(TermSet::Pattern(m)) if !self.ip && !m.literal_prefix().is_empty() => Some(m.literal_prefix()),
            _ => None,
        }
    }

    /// The filter of a terms aggregation over an `ip` field: listed addresses become keys; patterns do not
    /// apply to addresses.
    fn for_ip(&self, agg: &str) -> EsResult<TermFilter> {
        let keys = |set: &Option<TermSet>| -> EsResult<Option<TermSet>> {
            match set {
                None => Ok(None),
                Some(TermSet::Keys(k)) => Ok(Some(TermSet::Keys(k.clone()))),
                Some(TermSet::Pattern(_)) => Err(EsError::illegal(format!(
                    "Aggregation [{agg}] cannot support regular expression style include/exclude settings as they \
                     can only be applied to string fields. Use an array of values for include/exclude clauses"
                ))),
                Some(TermSet::Exact(values)) => {
                    let mut out = std::collections::HashSet::with_capacity(values.len());
                    for v in values {
                        crate::util::paced(1);
                        let a = crate::ip::parse(v).ok_or_else(|| EsError::illegal(crate::ip::not_literal(v)))?;
                        out.insert(crate::ip::key(&a));
                    }
                    Ok(Some(TermSet::Exact(out)))
                }
            }
        };
        Ok(TermFilter {
            include: keys(&self.include)?,
            exclude: keys(&self.exclude)?,
            partition: self.partition,
            ip: true,
            keys: false,
        })
    }
}

impl TermFilter {
    /// The filter of a terms aggregation over a `version` field: listed versions become keys; patterns
    /// are refused, as Elasticsearch refuses them.
    pub(crate) fn for_version(&self, agg: &str) -> EsResult<TermFilter> {
        let keys = |set: &Option<TermSet>| -> EsResult<Option<TermSet>> {
            match set {
                None => Ok(None),
                Some(TermSet::Keys(k)) => Ok(Some(TermSet::Keys(k.clone()))),
                Some(TermSet::Pattern(_)) => Err(EsError::illegal(format!(
                    "Aggregation [{agg}] cannot support regular expression style include/exclude settings as they \
                     can only be applied to string fields. Use an array of values for include/exclude clauses"
                ))),
                Some(TermSet::Exact(values)) => Ok(Some(TermSet::Exact(
                    values
                        .iter()
                        .inspect(|v| crate::util::paced(1 + v.len()))
                        .map(|v| crate::version::key(v))
                        .collect(),
                ))),
            }
        };
        Ok(TermFilter {
            include: keys(&self.include)?,
            exclude: keys(&self.exclude)?,
            partition: self.partition,
            ip: false,
            keys: false,
        })
    }

    fn accepts_number(&self, key: &TKey) -> bool {
        let has = |s: &TermSet| match (s, key) {
            (TermSet::Keys(k), _) => k.contains(key),
            _ => false,
        };
        if let Some((part, of)) = self.partition {
            // (`IncludeExclude.PartitionedLongFilter`: a double by its sortable bits)
            let bits = match key {
                TKey::I(i) => *i,
                TKey::F(b) => {
                    let b = *b as i64;
                    b ^ ((b >> 63) & i64::MAX)
                }
                TKey::S(_) => return false,
            };
            if (crate::hll::mix64(bits as u64) as i64).rem_euclid(of as i64) != part as i64 {
                return false;
            }
        }
        self.include.as_ref().is_none_or(has) && !self.exclude.as_ref().is_some_and(has)
    }

    /// The filter of the terms of a field of type `ty`: a list holds values of the field, read as the field reads
    /// them, and a pattern is for strings only.
    fn typed(self: &Arc<Self>, agg: &str, ty: Option<&FType>, format: Option<&str>) -> EsResult<Arc<TermFilter>> {
        let number = params::number_text;
        let read: Box<dyn Fn(&str) -> EsResult<TKey>> = match ty {
            Some(FType::Ip) => return Ok(Arc::new(self.for_ip(agg)?)),
            Some(FType::Version) => return Ok(Arc::new(self.for_version(agg)?)),
            Some(t) if t.is_float() => Box::new(move |v| Ok(TKey::F(number(v)?.to_bits()))),
            // (a fraction is cut off, as Elasticsearch does here)
            Some(t) if is_number_type(t) => Box::new(move |v| match v.trim().parse::<i64>() {
                Ok(i) => Ok(TKey::I(i)),
                Err(_) => Ok(TKey::I(number(v)? as i64)),
            }),
            Some(t @ FType::Date { .. }) => {
                let own = read_format(format, Some(t)).map(String::from);
                let opts = crate::datemath::DateOpts::new(own.as_deref(), None).map_err(EsError::illegal)?;
                Box::new(move |v| {
                    crate::datemath::resolve(&json!(v), false, &opts)
                        .map(TKey::I)
                        .map_err(|e| EsError::new(400, "parse_exception", e))
                })
            }
            Some(FType::Boolean) => Box::new(|v| Ok(TKey::I(boolean(&json!(v))? as i64))),
            _ => return Ok(self.clone()),
        };
        let keys = |set: &Option<TermSet>| -> EsResult<Option<TermSet>> {
            Ok(match set {
                None => None,
                Some(TermSet::Pattern(_)) => {
                    return Err(EsError::illegal(format!(
                        "Aggregation [{agg}] cannot support regular expression style include/exclude settings as they \
                         can only be applied to string fields. Use an array of numeric values for include/exclude \
                         clauses used to filter numeric fields"
                    )))
                }
                Some(TermSet::Exact(values)) => {
                    // (a date may have many formats to try)
                    let one = |v: &String| {
                        crate::util::paced(64);
                        read(v)
                    };
                    Some(TermSet::Keys(values.iter().map(one).collect::<EsResult<_>>()?))
                }
                Some(TermSet::Keys(k)) => Some(TermSet::Keys(k.clone())),
            })
        };
        Ok(Arc::new(TermFilter {
            include: keys(&self.include)?,
            exclude: keys(&self.exclude)?,
            partition: self.partition,
            ip: false,
            keys: true,
        }))
    }
}

/// A boolean of a request, for a boolean field.
fn boolean(v: &J) -> EsResult<bool> {
    match v {
        J::Number(n) => Ok(n.as_f64() != Some(0.0)),
        J::Bool(b) => Ok(*b),
        J::String(s) if s == "true" => Ok(true),
        J::String(s) if s == "false" => Ok(false),
        other => Err(EsError::illegal(format!(
            "Cannot parse boolean [{}], expected either [true] or [false]",
            other.as_str().map_or_else(|| other.to_string(), String::from)
        ))),
    }
}

/// The number the `missing` value of an aggregation stands for in a field of type `ty` (`None`: there is no such
/// field): of a date its instant, by the format of the aggregation or of the field.
fn missing_number(v: &J, ty: Option<&FType>, date: Option<(Option<&str>, Option<&crate::tz::Zone>)>) -> EsResult<J> {
    match (ty, v) {
        (Some(FType::Boolean), _) => Ok(json!(boolean(v)? as i64)),
        (Some(FType::Date { .. }) | None, J::Number(_)) => Ok(v.clone()),
        (Some(FType::Date { .. }), _) | (None, J::String(_)) if ty.is_some() || date.is_some() => {
            let (format, zone) = date.unwrap_or_default();
            let mut opts = crate::datemath::DateOpts::new(read_format(format, ty), None).map_err(EsError::illegal)?;
            if let Some(z) = zone {
                opts.zone = z.clone();
            }
            crate::datemath::resolve(v, false, &opts)
                .map(|ms| json!(ms))
                .map_err(|e| EsError::new(400, "parse_exception", e))
        }
        (_, J::Number(_)) => Ok(v.clone()),
        (_, J::String(s)) => match s.trim().parse::<i64>() {
            Ok(i) => Ok(json!(i)),
            Err(_) => Ok(crate::util_fmt::double_json(params::number_text(s)?)),
        },
        (_, other) => Err(params::not_a_number(&other.to_string())),
    }
}

/// The `missing` value of an aggregation that makes a key of it: a string for the fields of strings and for a field
/// there is not, else a number.
fn missing_term(v: &J, ty: Option<&FType>, format: Option<&str>) -> EsResult<J> {
    let text = |v: &J| v.as_str().map_or_else(|| v.to_string(), String::from);
    Ok(match ty {
        Some(FType::Ip) => J::String(crate::ip::key(&crate::ip::value_addr(v).map_err(EsError::illegal)?)),
        Some(FType::Version) => J::String(crate::version::key(&text(v))),
        Some(t) if is_number_type(t) || matches!(t, FType::Boolean | FType::Date { .. }) => {
            missing_number(v, ty, Some((format, None)))?
        }
        _ => J::String(text(v)),
    })
}

/// Whether the values of a field of type `ty` are numbers to an aggregation (also `None`: there is no such field).
fn has_numbers(ty: Option<&FType>) -> bool {
    ty.is_none_or(|t| is_number_type(t) || matches!(t, FType::Boolean | FType::Date { .. }))
}

/// The key of a bound `missing` value ([`missing_term`]) of a field of type `ty`. A fraction is a double also in a
/// field of integers, whose keys all become doubles then (see [`promote`]).
fn missing_term_key(m: &J, ty: Option<&FType>) -> TKey {
    let whole = |x: &f64| ty.is_some() && x.fract() == 0.0 && x.abs() < 9e18;
    match m {
        // (what is no number is written as a text, see `missing_number`)
        J::String(_) if ty.is_some_and(is_number_type) => {
            TKey::F(crate::util_fmt::json_double(m).unwrap_or(f64::NAN).to_bits())
        }
        J::String(s) => TKey::S(Arc::from(s.as_str())),
        J::Number(n) => match n.as_i64().or_else(|| n.as_f64().filter(whole).map(|x| x as i64)) {
            Some(i) if !ty.is_some_and(FType::is_float) => TKey::I(i),
            _ => TKey::F(n.as_f64().unwrap_or(0.0).to_bits()),
        },
        other => TKey::S(Arc::from(other.to_string())),
    }
}

/// The bounds of a `date_range` as the request gives them.
#[derive(Debug)]
pub struct RawRanges {
    bounds: Vec<(Option<J>, Option<J>)>,
    /// why a bound is not a date in the default format
    error: Option<String>,
}

/// One range of an `ip_range` aggregation: bounds as stored keys, `to` exclusive.
#[derive(Clone, Debug)]
pub struct IpRangeDef {
    pub key: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

#[derive(Clone, Debug)]
pub enum Kind {
    Terms {
        field: String,
        size: usize,
        shard_size: Option<usize>,
        min_doc_count: u64,
        order: Vec<(OrderKey, bool)>,
        missing: Option<J>,
        /// `include` / `exclude`
        filter: Option<Arc<TermFilter>>,
        /// `show_term_doc_count_error`
        show_error: bool,
    },
    Metric {
        kind: MetricKind,
        field: String,
        missing: Option<J>,
    },
    Cardinality {
        field: String,
        precision: u32,
        /// the values are keys of an `ip` field (set by `bind_ip`)
        ip: bool,
        /// the value documents without one count as: as given, a stored key of an `ip` field once bound
        missing: Option<J>,
    },
    ExtStats {
        field: String,
        /// width of `std_deviation_bounds` in standard deviations
        sigma: f64,
        missing: Option<J>,
    },
    /// `percentiles` (`points` are percents) and `percentile_ranks` (`points` are values, `ranks` set)
    Percentiles {
        field: String,
        points: Vec<f64>,
        ranks: bool,
        keyed: bool,
        compression: f64,
        missing: Option<J>,
        shape: PctShape,
    },
    Missing {
        field: String,
        /// the request gives a `missing` value: every document has a value then, and the bucket stays empty
        never: bool,
    },
    Filter(Q),
    Filters {
        /// (the `other_bucket` is the last one: what none of the others matches)
        named: Vec<(String, Q)>,
        /// the request names its filters
        keyed: bool,
        /// `keyed: false`: named buckets as a list, each with its `key`
        listed: bool,
        /// `adjacency_matrix` with this separator: the filters by name and then every pair of them (`a&b`, without
        /// a name or a query of its own: see [`named_docs`]), rendered as a list of the non-empty buckets by key
        adjacency: Option<String>,
    },
    /// `months` > 0 — calendar interval in months (month, quarter, year), otherwise a fixed `interval`
    Histogram {
        field: String,
        interval: f64,
        offset: f64,
        min_doc_count: u64,
        date: bool,
        months: u32,
        /// `time_zone` of a date histogram: buckets are cut on the wall clock of the zone. Bucket keys are
        /// kept as wall-clock time until the response is rendered (`None` — UTC, the two coincide).
        zone: Option<crate::tz::Zone>,
        /// the request gives a `time_zone` (UTC too), which a number field refuses
        zone_given: bool,
        /// `format` of `key_as_string`
        format: Option<String>,
        /// what a date histogram takes off its values before they are rounded, and gives back to the keys (`offset`)
        shift: f64,
        /// `extended_bounds`: the range empty buckets are generated for, beyond the data (instants for a
        /// date histogram); a side that is not given extends nothing
        bounds: (Option<f64>, Option<f64>),
        /// both kinds of bounds of a date histogram as given: read by the format of the field (`bind_ip`)
        raw_bounds: Option<Arc<[Option<J>; 4]>>,
        /// `hard_bounds` (min, max): what the ranges of a range field are cut to before they are spread over
        /// buckets (instants for a date histogram)
        hard_bounds: (Option<f64>, Option<f64>),
        /// the value documents without one count as, as given (a range field refuses it) and as a number (`bind_ip`)
        missing: Option<J>,
        fill: Option<f64>,
        keyed: bool,
        /// `order` of the buckets in the response, when it is not by key ascending
        order: Option<Vec<(OrderKey, bool)>>,
        /// the unit of a `calendar_interval` (`day`, `month`, ...)
        calendar: Option<&'static str>,
    },
    Range {
        field: String,
        ranges: Vec<(Option<String>, Option<f64>, Option<f64>)>,
        keyed: bool,
        /// `date_range`: bounds are instants; the format and zone they are printed with
        date: Option<(Option<String>, crate::tz::Zone)>,
        /// `date_range` without a format, and a `range` with bounds of text: the bounds as given, read by the type
        /// and the format of the field once they are known (`bind_ip`), with the reason they could not be read by
        /// the default format of dates
        raw: Option<Arc<RawRanges>>,
        /// as in `Histogram`
        missing: Option<J>,
        fill: Option<f64>,
    },
    /// `composite`: every combination of the source values, in key order, `size` per page
    Composite {
        sources: Vec<CompSource>,
        size: usize,
        /// the key of the last bucket of the previous page
        after: Option<Map<String, J>>,
    },
    TopHits {
        size: usize,
        from: usize,
        sort: Vec<crate::search::SortSpec>,
        source: crate::search::SourceFilter,
        /// `_source.exclude_vectors` (see `SearchReq`)
        exclude_vectors: Option<bool>,
        /// sort positions (as bits) whose keys are `ip` keys, printed as addresses (set by `bind_ip`)
        ip_sorts: u64,
        /// what a hit carries besides its source, when the request asks for anything
        more: Option<Arc<TopMore>>,
    },
    BucketScript {
        paths: Vec<(String, String)>,
        script: Arc<crate::rowscript::BucketScript>,
        gap: crate::pipeline::Gap,
    },
    BucketSort {
        gap: crate::pipeline::Gap,
        sort: Vec<(String, bool)>,
        from: usize,
        size: Option<usize>,
    },
    /// metrics accumulated in a few numbers over two columns: `weighted_avg`, `geo_bounds`, `geo_centroid`
    Nums {
        op: NumsOp,
        /// value and weight fields, or the one point field
        fields: Vec<String>,
        missing: Vec<Option<f64>>,
        /// `geo_bounds` `wrap_longitude`
        wrap: bool,
        /// `t_test`: the filters of the two populations
        filters: Vec<Option<Q>>,
    },
    /// `multi_terms`: buckets by the combination of the values of several fields
    MultiTerms {
        sources: Vec<CompSource>,
        size: usize,
        shard_size: Option<usize>,
        min_doc_count: u64,
        order: Vec<(OrderKey, bool)>,
        show_error: bool,
    },
    /// `ip_range`: one bucket per range of addresses, in the order of the response (by `from`, then `to`)
    IpRange {
        field: String,
        ranges: Vec<IpRangeDef>,
        keyed: bool,
        /// the address documents without a value count as: as given, a stored key once bound (`bind_ip`)
        missing: Option<J>,
    },
    /// `ip_prefix`: one bucket per network of `prefix_length` bits. A network is keyed by its masked bytes
    /// in hex: all 16 for IPv6, the last 4 otherwise.
    IpPrefix {
        field: String,
        prefix_length: i64,
        is_ipv6: bool,
        append_prefix_length: bool,
        keyed: bool,
        min_doc_count: u64,
        /// as in `IpRange`
        missing: Option<J>,
    },
    /// `time_series`: a bucket per time series (see `tseries`)
    TimeSeries {
        keyed: bool,
        size: usize,
    },
    /// the other pipeline aggregations (see `pipeline`)
    Pipe(Arc<crate::pipeline::Pipe>),
    /// `global`: every document of the index, whatever the query
    /// every document the search may see: all, or those of the filtered aliases it goes through
    Global(Option<Q>),
    /// `nested`: the nested objects of a path of the documents (or enclosing objects) of the bucket
    Nested {
        path: String,
    },
    /// `reverse_nested`: back from nested objects to their documents, or to the enclosing objects of `path`
    ReverseNested {
        path: Option<String>,
    },
    /// the aggregations of [`ext`], collected off the common path
    X(Arc<ext::XDef>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum NumsOp {
    /// [Σ value·weight, Σ weight, their compensations]
    WeightedAvg,
    /// [top, bottom, positive left, positive right, negative left, negative right]
    GeoBounds,
    /// Σ lat, Σ lon, count and more: see [`NumsOp::start`]
    GeoCentroid,
    /// `t_test`: type (0 paired, 1 homoscedastic, 2 heteroscedastic) and tails; paired [n, Σd, Σd²],
    /// otherwise [n, Σ, Σ²] of `a` then of `b`; then the compensations of the sums
    TTest(u8, u8),
}

/// The regularized incomplete beta function I_x(a, b) (continued fraction, as Apache Commons Math).
fn reg_beta(x: f64, a: f64, b: f64) -> f64 {
    if !(0.0..=1.0).contains(&x) || x.is_nan() {
        return f64::NAN;
    }
    if x == 0.0 || x == 1.0 {
        return x;
    }
    if x > (a + 1.0) / (2.0 + b + a) && 1.0 - x <= (b + 1.0) / (2.0 + b + a) {
        return 1.0 - reg_beta(1.0 - x, b, a);
    }
    // continued fraction (modified Lentz), the coefficients of Apache's `Beta.regularizedBeta`
    let an = |_n: f64| 1.0f64;
    let bn = |n: f64| {
        if n % 2.0 == 0.0 {
            let m = n / 2.0;
            m * (b - m) * x / ((a + 2.0 * m - 1.0) * (a + 2.0 * m))
        } else {
            let m = (n - 1.0) / 2.0;
            -((a + m) * (a + b + m) * x) / ((a + 2.0 * m) * (a + 2.0 * m + 1.0))
        }
    };
    let small = 1e-50;
    let mut hprev = an(0.0);
    if hprev.abs() < small {
        hprev = small;
    }
    let (mut dprev, mut cprev) = (0.0, hprev);
    let mut hn = hprev;
    for n in 1..10_000 {
        let (a_n, b_n) = (an(n as f64), bn(n as f64));
        let mut dn = a_n + b_n * dprev;
        if dn.abs() < small {
            dn = small;
        }
        let mut cn = a_n + b_n / cprev;
        if cn.abs() < small {
            cn = small;
        }
        dn = 1.0 / dn;
        let delta = cn * dn;
        hn = hprev * delta;
        if (delta - 1.0).abs() < 1e-14 {
            break;
        }
        dprev = dn;
        cprev = cn;
        hprev = hn;
    }
    (a * x.ln() + b * (1.0 - x).ln() - a.ln() - ln_beta(a, b)).exp() / hn
}

fn ln_gamma(x: f64) -> f64 {
    // Lanczos approximation (g = 607/128), as Apache's `Gamma.logGamma` for x >= 0.5
    const G: f64 = 607.0 / 128.0;
    const C: [f64; 15] = [
        0.999_999_999_999_997_1,
        57.156_235_665_862_92,
        -59.597_960_355_475_49,
        14.136_097_974_741_746,
        -0.491_913_816_097_620_2,
        0.339_946_499_848_118_9e-4,
        0.465_236_289_270_485_7e-4,
        -0.983_744_753_048_795_6e-4,
        0.158_088_703_224_912_5e-3,
        -0.210_264_441_724_104_9e-3,
        0.217_439_618_115_212_6e-3,
        -0.164_318_106_536_763_9e-3,
        0.844_182_239_838_527_4e-4,
        -0.261_908_384_015_814_1e-4,
        0.368_991_826_595_316_2e-5,
    ];
    let mut sum = 0.0;
    for i in (1..15).rev() {
        sum += C[i] / (x + i as f64);
    }
    sum += C[0];
    let tmp = x + G + 0.5;
    (x + 0.5) * tmp.ln() - tmp + 0.5 * (2.0 * std::f64::consts::PI).ln() + (sum / x).ln()
}

fn ln_beta(a: f64, b: f64) -> f64 {
    ln_gamma(a) + ln_gamma(b) - ln_gamma(a + b)
}

/// The p-value of a t statistic with `df` degrees of freedom.
fn t_p_value(t: f64, df: f64, tails: u8) -> f64 {
    let x = df / (df + t * t);
    // P(T <= -|t|) = I_x(df/2, 1/2) / 2
    0.5 * reg_beta(x, df / 2.0, 0.5) * f64::from(tails)
}

/// The value of a `t_test` from its sums.
fn t_test_value(kind: u8, tails: u8, acc: &[f64]) -> J {
    // (the steps in the order of `PairedTTestState` and `UnpairedTTestState`, for the same last digits)
    let var = |n: f64, s: f64, q: f64| {
        let v = (q - s * s / n) / (n - 1.0);
        if v < 0.0 {
            0.0
        } else {
            v
        }
    };
    let (t, df) = if kind == 0 {
        let (n, s, q) = (acc[0], acc[1], acc[2]);
        if n < 2.0 {
            return J::Null;
        }
        let m = s / n;
        let variance = (q - s * s / n) / n;
        if variance <= 0.0 {
            return if m == 0.0 { J::Null } else { json!(0.0) };
        }
        (m / (variance.sqrt() / (n - 1.0).sqrt()), n - 1.0)
    } else {
        let (n1, s1, q1, n2, s2, q2) = (acc[0], acc[1], acc[2], acc[3], acc[4], acc[5]);
        if n1 < 2.0 || n2 < 2.0 {
            return J::Null;
        }
        let (m1, m2, v1, v2) = (s1 / n1, s2 / n2, var(n1, s1, q1), var(n2, s2, q2));
        if kind == 1 {
            let pooled = ((n1 - 1.0) * v1 + (n2 - 1.0) * v2) / (n1 + n2 - 2.0);
            ((m1 - m2) / (pooled * (1.0 / n1 + 1.0 / n2)).sqrt(), n1 + n2 - 2.0)
        } else {
            let (a, b) = (v1 / n1, v2 / n2);
            let df = (a + b) * (a + b) / (a * a / (n1 - 1.0) + b * b / (n2 - 1.0));
            ((m1 - m2) / (a + b).sqrt(), df)
        }
    };
    let p = t_p_value(t.abs(), df, tails);
    if p.is_finite() {
        json!(p)
    } else {
        J::Null
    }
}

/// Elasticsearch's `CompensatedSum.add` over (sum, compensation).
#[inline]
fn compensated_add(s: &mut [f64], v: f64) {
    if !v.is_finite() || !s[0].is_finite() {
        s[0] += v;
        return;
    }
    let corrected = v - s[1];
    let t = s[0] + corrected;
    s[1] = (t - s[0]) - corrected;
    s[0] = t;
}

/// [`compensated_add`] to the sum at `sum` whose compensation is at `comp`.
#[inline]
fn compensated_at(acc: &mut [f64], sum: usize, comp: usize, v: f64) {
    let mut s = [acc[sum], acc[comp]];
    compensated_add(&mut s, v);
    acc[sum] = s[0];
    acc[comp] = s[1];
}

impl NumsOp {
    fn start(self) -> Vec<f64> {
        let (hi, lo) = (f64::INFINITY, f64::NEG_INFINITY);
        match self {
            // the sum of the weighted values, the sum of the weights, and the compensation of each
            NumsOp::WeightedAvg => vec![0.0; 4],
            // count, sum and sum of squares of both sides, then the compensations of these sums
            NumsOp::TTest(..) => vec![0.0; 10],
            NumsOp::GeoBounds => vec![lo, hi, hi, lo, hi, lo],
            // latitude sum and its compensation, longitude sum and its compensation, count
            // (and the dimension the sums are of, and the sum of the weights: a shape field weighs its lines
            // by length and its polygons by area, and only the highest dimension counts; `centroid_add` appends
            // the compensation of the weights, which also tells the states of a shape field from those of points)
            NumsOp::GeoCentroid => vec![0.0, 0.0, 0.0, 0.0, 0.0, -1.0, 0.0],
        }
    }

    /// One document: `a`, `b` are the value and the weight, or the latitude and the longitude.
    #[inline]
    fn add(self, acc: &mut [f64], a: f64, b: f64) {
        match self {
            NumsOp::WeightedAvg => {
                compensated_at(acc, 0, 2, a * b);
                compensated_at(acc, 1, 3, b);
            }
            NumsOp::TTest(0, _) => {
                let d = a - b;
                acc[0] += 1.0;
                compensated_at(acc, 1, 6, d);
                compensated_at(acc, 2, 7, d * d);
            }
            NumsOp::TTest(..) => {
                // (a missing side comes as NaN)
                if !a.is_nan() {
                    acc[0] += 1.0;
                    compensated_at(acc, 1, 6, a);
                    compensated_at(acc, 2, 7, a * a);
                }
                if !b.is_nan() {
                    acc[3] += 1.0;
                    compensated_at(acc, 4, 8, b);
                    compensated_at(acc, 5, 9, b * b);
                }
            }
            NumsOp::GeoBounds => {
                // as Elasticsearch: the coordinates of the doc values
                let (a, b) = crate::geo::quantize(a, b);
                acc[0] = acc[0].max(a);
                acc[1] = acc[1].min(a);
                if b >= 0.0 {
                    acc[2] = acc[2].min(b);
                    acc[3] = acc[3].max(b);
                } else {
                    acc[4] = acc[4].min(b);
                    acc[5] = acc[5].max(b);
                }
            }
            NumsOp::GeoCentroid => {
                // as Elasticsearch: the coordinates of the doc values, in compensated sums
                let (lat, lon) = crate::geo::quantize(a, b);
                compensated_add(&mut acc[0..2], lat);
                compensated_add(&mut acc[2..4], lon);
                acc[4] += 1.0;
                acc[5] = acc[5].max(0.0);
                acc[6] += 1.0;
            }
        }
    }

    /// Adds the state of another shard as Elasticsearch's reducers do: compensated sums of what the shards sent,
    /// which is without their compensations ([`NumsOp::sent`]), and for a centroid plain sums.
    fn merge(self, acc: &mut Vec<f64>, other: &[f64]) {
        match self {
            NumsOp::WeightedAvg => {
                compensated_at(acc, 0, 2, other[0]);
                compensated_at(acc, 1, 3, other[1]);
            }
            NumsOp::TTest(..) => {
                acc[0] += other[0];
                acc[3] += other[3];
                for (sum, comp) in [(1, 6), (2, 7), (4, 8), (5, 9)] {
                    compensated_at(acc, sum, comp, other[sum]);
                }
            }
            NumsOp::GeoCentroid if other.len() > 7 => {
                // shapes: only those of the highest dimension count, also in `count`
                if other[4] == 0.0 || other[6] <= 0.0 || other[5] < acc[5] {
                    return;
                }
                if other[5] > acc[5] {
                    *acc = other.to_vec();
                } else {
                    for i in [0, 2, 4, 6] {
                        acc[i] += other[i];
                    }
                }
            }
            NumsOp::GeoCentroid => {
                // points: a shard sent its centroid and its count
                if other[4] == 0.0 {
                    return;
                }
                let mut other = other.to_vec();
                for s in [&mut *acc, &mut other] {
                    if s[6] == 1.0 {
                        s[0] *= s[4];
                        s[2] *= s[4];
                        s[6] = s[4];
                    }
                }
                for i in [0, 2, 4, 6] {
                    acc[i] += other[i];
                }
                acc[5] = other[5];
            }
            NumsOp::GeoBounds => {
                for (i, (x, y)) in acc.iter_mut().zip(other).enumerate() {
                    // top and the right edges grow, bottom and the left edges shrink
                    *x = if matches!(i, 0 | 3 | 5) { x.max(*y) } else { x.min(*y) };
                }
            }
        }
    }

    /// Leaves of the state what Elasticsearch sends to the next reduce: sums without their compensations, and of
    /// the points of a `geo_centroid` the centroid itself (as sums of weight 1) with the count.
    fn sent(self, acc: &mut [f64]) {
        match self {
            NumsOp::WeightedAvg => acc[2..].fill(0.0),
            NumsOp::TTest(..) => acc[6..].fill(0.0),
            NumsOp::GeoCentroid => {
                acc[1] = 0.0;
                acc[3] = 0.0;
                if acc.len() > 7 {
                    acc[7] = 0.0;
                } else if acc[6] > 0.0 {
                    acc[0] /= acc[6];
                    acc[2] /= acc[6];
                    acc[6] = 1.0;
                }
            }
            NumsOp::GeoBounds => {}
        }
    }

    /// A reduce that had this state alone: Elasticsearch multiplies the centroid of points by the count and
    /// divides it again, which can change its last digit.
    fn alone(self, acc: &mut [f64]) {
        if self == NumsOp::GeoCentroid && acc.len() == 7 && acc[6] == 1.0 {
            acc[0] = acc[0] * acc[4] / acc[4];
            acc[2] = acc[2] * acc[4] / acc[4];
        }
    }
}

/// One shape of a `geo_centroid`: `lat`, `lon` are its weighted sums, `w` their weight, of dimension `dim`.
fn centroid_add(acc: &mut Vec<f64>, dim: u8, w: f64, lat: f64, lon: f64) {
    let dim = dim as f64;
    acc.resize(8, 0.0);
    if dim > acc[5] {
        acc[0..4].fill(0.0);
        acc[6..8].fill(0.0);
        acc[5] = dim;
    }
    if dim == acc[5] {
        compensated_add(&mut acc[0..2], lat);
        compensated_add(&mut acc[2..4], lon);
        compensated_add(&mut acc[6..8], w);
    }
    acc[4] += 1.0;
}

/// What a `top_hits` returns with a hit besides its source.
#[derive(Debug)]
pub struct TopMore {
    fields: Vec<crate::hitfields::FieldReq>,
    docvalue_fields: Vec<crate::hitfields::FieldReq>,
    version: bool,
    seq_no: bool,
    /// `stored_fields: _none_`: a hit has no `_id`
    no_id: bool,
    script_fields: Vec<(String, (Arc<crate::rowscript::RowScript>, bool))>,
}

/// What a digest-backed aggregation reports.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum PctShape {
    Percentiles,
    /// `median_absolute_deviation`
    Mad,
    Boxplot,
}

type ShapeCol = Arc<Vec<Option<Arc<Vec<Vec<Vec<(f64, f64)>>>>>>>;

/// The number of rows of a segment of `max_doc` rows Elasticsearch's sampling query matches.
#[cfg(test)]
pub(crate) fn sample_len(p: f64, seed: i32, hash: i32, max_doc: u32) -> u64 {
    rsampler::RsDef {
        p,
        seed,
        shard_seed: Some(hash),
    }
    .sample(hash, max_doc)
    .len()
}

/// Java's `String.compareTo`: by UTF-16 code units (differs from the order of `str` where a character beyond
/// U+FFFF meets one from U+E000 to U+FFFF).
fn utf16_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Whether an aggregation is computed from the output of others (nothing is collected for it).
/// Whether the aggregation has no buckets that others could be in. (A `string_stats` and a `scripted_metric` take them and
/// never run them, as in Elasticsearch.)
fn is_leaf(kind: &Kind) -> bool {
    match kind {
        Kind::Metric { .. }
        | Kind::Cardinality { .. }
        | Kind::Percentiles { .. }
        | Kind::ExtStats { .. }
        | Kind::Nums { .. }
        | Kind::TopHits { .. } => true,
        Kind::X(x) => match &**x {
            ext::XDef::TopMetrics { .. } => true,
            ext::XDef::Stats(s) => !matches!(s, xstats::SDef::Str { .. } | xstats::SDef::Scripted(_)),
            _ => false,
        },
        _ => false,
    }
}

fn is_pipeline(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::BucketScript { .. } | Kind::BucketSort { .. } | Kind::Pipe(_)
    )
}

/// Whether a pipeline needs the buckets of an enclosing aggregation.
/// Pipelines that walk the buckets of a histogram in order need one as their parent, some of them without gaps.
fn check_parent(kind: &Kind, subs: &[AggDef]) -> EsResult<()> {
    let gaps = match kind {
        Kind::Histogram { min_doc_count, .. } => Some(*min_doc_count > 0),
        Kind::X(x) if matches!(&**x, ext::XDef::AutoDate(_)) => Some(false),
        _ => None,
    };
    for s in subs {
        let Kind::Pipe(p) = &s.kind else { continue };
        let Some((what, whole)) = p.sequential_name() else {
            continue;
        };
        let why = match gaps {
            None => format!(
                "{what} aggregation [{}] must have a histogram, date_histogram or auto_date_histogram as parent;",
                s.name
            ),
            Some(true) if whole => format!(
                "parent histogram of {what} aggregation [{}] must have min_doc_count of 0;",
                s.name
            ),
            _ => continue,
        };
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            format!("Validation Failed: 1: {why}"),
        ));
    }
    Ok(())
}

/// The class Elasticsearch has for an aggregation of one bucket, in which no pipeline over buckets can stand.
fn single_bucket(kind: &Kind) -> Option<&'static str> {
    Some(match kind {
        Kind::Filter(_) => "InternalFilter",
        Kind::Missing { .. } => "InternalMissing",
        Kind::Global(_) => "InternalGlobal",
        Kind::Nested { .. } => "InternalNested",
        Kind::ReverseNested { .. } => "InternalReverseNested",
        Kind::X(x) => match &**x {
            ext::XDef::Sampler { .. } => "InternalSampler",
            ext::XDef::Random(_) => "InternalRandomSampler",
            _ => return None,
        },
        _ => return None,
    })
}

fn check_single(defs: &[AggDef]) -> EsResult<()> {
    for d in defs {
        if let Some(class) = single_bucket(&d.kind) {
            if let Some(s) = d.subs.iter().find(|s| is_parent_pipeline(&s.kind)) {
                return Err(EsError::reduce_failure(EsError::illegal(format!(
                    "Expected a multi bucket aggregation but got [{class}] for aggregation [{}]",
                    s.name
                ))));
            }
        }
        check_single(&d.subs)?;
    }
    Ok(())
}

fn is_parent_pipeline(kind: &Kind) -> bool {
    match kind {
        Kind::BucketScript { .. } | Kind::BucketSort { .. } => true,
        Kind::Pipe(p) => !p.is_sibling(),
        _ => false,
    }
}

/// One value source of a composite aggregation.
#[derive(Clone, Debug)]
pub struct CompSource {
    pub name: String,
    /// the unit of the `calendar_interval` of a date histogram
    pub calendar: Option<&'static str>,
    pub field: String,
    pub kind: CompKind,
    pub desc: bool,
    /// documents without the field form a bucket with a null key instead of being skipped
    pub missing_bucket: bool,
    /// the field is an `ip` field: keys are stored keys, printed as addresses (set by `bind_ip`)
    pub ip: bool,
    /// the field is a `version` field: keys are stored keys, printed as versions (set by `bind_ip`)
    pub version: bool,
    /// the keys are 0 and 1, and print as `false` and `true`
    pub boolean: bool,
    /// `missing` of a `multi_terms` term: the value documents without one count as
    pub missing: Option<J>,
    pub missing_order: MissingOrder,
    /// `format` and `time_zone` of a `multi_terms` term
    pub format: Option<(String, crate::tz::Zone)>,
    /// the key the date in `after` stands for, read once (see [`CompSource::after_int`])
    pub after_key: std::sync::OnceLock<i64>,
}

/// Where the documents without a value of a source come: before or after all others, whatever the direction, or as if
/// they had the smallest value.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum MissingOrder {
    #[default]
    Default,
    First,
    Last,
}

/// The `after` value of a source, as its keys are compared with it. `ty`: of the field; the keys of a histogram are
/// numbers whatever that is. (The value of a source with a date format is a date, which was read with the request.)
fn after_value(a: &mut J, kind: &CompKind, ty: Option<&FType>) -> EsResult<()> {
    let whole = match (kind, ty) {
        (CompKind::Date { format: Some(_), .. }, _) => return Ok(()),
        (CompKind::Tile(grid), _) => {
            let text = a.as_str().map_or_else(|| a.to_string(), String::from);
            *a = json!(grid.tile_number(&text)?);
            return Ok(());
        }
        (CompKind::Date { .. }, _) => true,
        (CompKind::Histogram { .. }, _) => false,
        (CompKind::Terms, Some(FType::Boolean)) => {
            // (a number is no boolean here)
            let text = a.as_str().map_or_else(|| J::String(a.to_string()), J::from);
            *a = json!(boolean(&text)? as i64);
            return Ok(());
        }
        (CompKind::Terms, Some(t)) if is_number_type(t) => !t.is_float(),
        (CompKind::Terms, Some(FType::Date { .. })) => true,
        (CompKind::Terms, Some(FType::Keyword { .. })) => {
            let java = match &*a {
                J::Bool(_) => "Boolean",
                J::Number(n) if n.is_f64() => "Double",
                J::Number(n) if n.as_i64().is_some_and(|n| i32::try_from(n).is_ok()) => "Integer",
                J::Number(_) => "Long",
                _ => return Ok(()),
            };
            return Err(EsError::illegal(format!("invalid value, expected string, got {java}")));
        }
        _ => return Ok(()),
    };
    if !a.is_number() {
        let text = a.as_str().map_or_else(|| a.to_string(), String::from);
        *a = match text.parse::<i64>() {
            Ok(n) => json!(n),
            Err(_) => crate::util_fmt::double_json(params::number_text(&text)?),
        };
    }
    // (a fraction is cut off)
    if whole && a.as_i64().is_none() {
        *a = json!(crate::util_fmt::json_double(a).unwrap_or(0.0) as i64);
    }
    Ok(())
}

/// `after` has a value its source cannot have.
fn after_error(agg: &str, at: usize, e: EsError) -> EsError {
    let why = format!("incompatible value in the position {at}: {}", e.reason);
    let mut inner = EsError::illegal(why.clone());
    inner.extra = vec![("caused_by".into(), J::Object(e.cause()))];
    let mut out = EsError::new(
        400,
        "parse_exception",
        format!("Cannot set after key in the composite aggregation [{agg}] - {why}"),
    );
    out.extra = vec![("caused_by".into(), J::Object(inner.cause()))];
    out
}

impl CompSource {
    /// The values of the field `field`, ascending.
    fn of_terms(field: &str) -> CompSource {
        CompSource {
            name: String::new(),
            calendar: None,
            field: field.to_string(),
            kind: CompKind::Terms,
            desc: false,
            missing_bucket: false,
            ip: false,
            version: false,
            boolean: false,
            missing: None,
            missing_order: MissingOrder::Default,
            format: None,
            after_key: Default::default(),
        }
    }

    /// Two keys of the source of which one or both may be none, in the direction of the source.
    fn directed(&self, a: bool, b: bool, values: impl FnOnce() -> std::cmp::Ordering) -> std::cmp::Ordering {
        use std::cmp::Ordering::*;
        let turn = |o: std::cmp::Ordering| if self.desc { o.reverse() } else { o };
        match (a, b, self.missing_order) {
            (true, true, _) => turn(values()),
            (false, false, _) => Equal,
            (false, true, MissingOrder::First) | (true, false, MissingOrder::Last) => Less,
            (true, false, MissingOrder::First) | (false, true, MissingOrder::Last) => Greater,
            (a, b, MissingOrder::Default) => turn(a.cmp(&b)),
        }
    }
}

#[derive(Clone, Debug)]
pub enum CompKind {
    Terms,
    Histogram {
        interval: f64,
    },
    /// keys are wall-clock time of `zone` until rendered, as in a date histogram
    Date {
        interval: f64,
        offset: f64,
        months: u32,
        zone: Option<crate::tz::Zone>,
        format: Option<String>,
        /// `offset` of the request: see `Kind::Histogram`
        shift: f64,
    },
    /// the map tiles points lie in: the keys are cells as [`geoagg::GridDef::cell`] numbers them
    Tile(Arc<geoagg::GridDef>),
}

impl CompSource {
    /// The key a value contributes.
    #[inline]
    fn key(&self, dv: &Dv, row: usize) -> Option<TKey> {
        match &self.kind {
            // (each reads the row of a part itself)
            CompKind::Terms | CompKind::Tile(_) => match dv.whole() {
                Dv::K { .. } => dv.str_arc(row).map(TKey::S),
                Dv::I { .. } => dv.i64(row).map(TKey::I),
                Dv::F { .. } => dv.f64(row).map(|f| TKey::F(f.to_bits())),
                Dv::Part { .. } | Dv::Missing => None,
            },
            _ => dv.f64(row).and_then(|v| self.key_of(v)),
        }
    }

    /// The key of the value `v` of a histogram source.
    #[inline]
    fn key_of(&self, v: f64) -> Option<TKey> {
        Some(match &self.kind {
            CompKind::Histogram { interval } => TKey::F(((v / interval).floor() * interval).to_bits()),
            CompKind::Date {
                interval,
                offset,
                months,
                zone,
                shift,
                ..
            } => {
                let by = Buckets {
                    interval: *interval,
                    offset: *offset,
                    months: *months,
                    zone: zone.as_ref(),
                };
                TKey::I(by.key(v - shift) as i64)
            }
            CompKind::Terms | CompKind::Tile(_) => return None,
        })
    }

    /// The buckets of a date source.
    fn dates(&self) -> Option<Buckets<'_>> {
        match &self.kind {
            CompKind::Date {
                interval,
                offset,
                months,
                zone,
                ..
            } => Some(Buckets {
                interval: *interval,
                offset: *offset,
                months: *months,
                zone: zone.as_ref(),
            }),
            _ => None,
        }
    }

    /// The key a further value of a multi-valued row contributes (`i` — its index in the values of `m`).
    fn key_extra(&self, dv: &Dv, m: &crate::index::MultiCol, i: usize) -> Option<TKey> {
        use crate::index::MvVals;
        let v = match (&self.kind, m.vals()) {
            (CompKind::Terms, MvVals::K(c)) => {
                return match dv.whole() {
                    Dv::K { dict, .. } => dict.get(c.get(i) as usize).map(|s| TKey::S(s.clone())),
                    _ => None,
                }
            }
            (CompKind::Terms | CompKind::Tile(_), MvVals::I(v)) => return Some(TKey::I(v.get(i))),
            (CompKind::Terms, MvVals::F(v)) => return Some(TKey::F(v.get(i).to_bits())),
            (_, MvVals::K(_)) => return None,
            (_, MvVals::I(v)) => v.get(i) as f64,
            (_, MvVals::F(v)) => v.get(i),
        };
        self.key_of(v)
    }

    /// The distinct keys of a row, ascending: of its value in the column and of its further values.
    fn row_keys(&self, dv: &Dv, multi: Option<&crate::index::MultiCol>, row: u32) -> Vec<TKey> {
        let mut keys: Vec<TKey> = self.key(dv, row as usize).into_iter().collect();
        if let Some(m) = multi {
            for i in m.range(row) {
                if let Some(k) = self.key_extra(dv, m, i) {
                    if keys.last() != Some(&k) {
                        keys.push(k);
                    }
                }
            }
        }
        keys
    }

    /// The key documents without a value count as in a `multi_terms`.
    fn missing_key(&self, dv: &Dv) -> Option<TKey> {
        let double = matches!(dv.whole(), Dv::F { .. }).then_some(FType::Double);
        Some(missing_term_key(self.missing.as_ref()?, double.as_ref()))
    }

    /// The key as it appears in the response (and comes back in `after`).
    fn render(&self, k: &Option<TKey>) -> J {
        match (k, &self.kind) {
            (None, _) => J::Null,
            (Some(TKey::S(s)), _) if self.ip => J::String(crate::ip::key_text(s)),
            (Some(TKey::S(s)), _) if self.version => J::String(crate::version::text(s)),
            (Some(TKey::S(s)), _) => J::String(s.to_string()),
            (
                Some(TKey::I(local)),
                CompKind::Date {
                    zone, format, shift, ..
                },
            ) => {
                let utc = crate::tz::Zone::UTC;
                let zone = zone.as_ref().unwrap_or(&utc);
                let instant = self.dates().map_or(*local, |d| d.instant(*local));
                let instant = instant.saturating_add(*shift as i64);
                match format {
                    Some(f) => J::String(crate::datemath::format_date(Some(f), instant, zone)),
                    None => json!(instant),
                }
            }
            (Some(TKey::I(cell)), CompKind::Tile(grid)) => J::String(grid.tile_name(*cell)),
            (Some(TKey::I(i)), _) if self.boolean => json!(*i != 0),
            (Some(TKey::I(i)), _) => json!(i),
            (Some(TKey::F(bits)), _) => num_json(f64::from_bits(*bits)),
        }
    }

    /// Where a key stands relative to the `after` value of this source.
    fn cmp_after(&self, k: &Option<TKey>, after: &J) -> std::cmp::Ordering {
        self.directed(k.is_some(), !after.is_null(), || self.cmp_values(k, after))
    }

    /// The integer key the `after` value of this source stands for.
    fn after_int(&self, a: &J) -> i64 {
        match &self.kind {
            // the response key is an instant (or its formatted form): back to wall-clock time
            CompKind::Date {
                zone, format, shift, ..
            } => *self.after_key.get_or_init(|| {
                let utc = crate::tz::Zone::UTC;
                let zone = zone.as_ref().unwrap_or(&utc);
                let opts = crate::datemath::DateOpts {
                    format: format.clone(),
                    zone: zone.clone(),
                    now: 0,
                    texts: format.is_some(),
                };
                crate::datemath::resolve(a, false, &opts)
                    .map(|ms| ms.saturating_sub(*shift as i64))
                    .map(|ms| self.dates().map_or(ms, |d| d.of_instant(ms)))
                    .unwrap_or(i64::MIN)
            }),
            _ => a
                .as_i64()
                .or_else(|| a.as_f64().map(|f| f.floor() as i64))
                .unwrap_or(i64::MIN),
        }
    }

    fn cmp_values(&self, k: &Option<TKey>, after: &J) -> std::cmp::Ordering {
        match (k, after) {
            (None, _) => std::cmp::Ordering::Equal,
            (Some(TKey::S(s)), a) => match a.as_str() {
                Some(a) => s.as_bytes().cmp(a.as_bytes()),
                None => s.as_bytes().cmp(a.to_string().as_bytes()),
            },
            (Some(TKey::I(local)), a) => local.cmp(&self.after_int(a)),
            (Some(TKey::F(bits)), a) => {
                f64::from_bits(*bits).total_cmp(&crate::util_fmt::json_double(a).unwrap_or(f64::NEG_INFINITY))
            }
        }
    }
}

/// Orders `multi_terms` buckets: by count, key or a sub-aggregation, ties by key ascending.
fn sort_multi(
    list: &mut [(Vec<Option<TKey>>, Bucket)],
    sources: &[CompSource],
    order: &[(OrderKey, bool)],
    subs: &[AggDef],
) {
    sort_by_cached(
        list,
        order,
        subs,
        |t| &t.1,
        |a, ka, b, kb| {
            let by_key = cmp_comp(sources, &a.0, &b.0);
            for (i, (k, desc)) in order.iter().enumerate() {
                let o = match k {
                    OrderKey::Count => a.1.count.cmp(&b.1.count),
                    OrderKey::Key => by_key,
                    OrderKey::Path(_) => {
                        let o = cmp_opt(ka[i], kb[i], *desc);
                        if o.is_ne() {
                            return o;
                        }
                        continue;
                    }
                };
                let o = if *desc { o.reverse() } else { o };
                if o.is_ne() {
                    return o;
                }
            }
            by_key
        },
    );
}

/// Order of composite keys: source by source, each in its own direction, a missing value where [`MissingOrder`] puts it.
fn cmp_comp(sources: &[CompSource], a: &[Option<TKey>], b: &[Option<TKey>]) -> std::cmp::Ordering {
    for (i, s) in sources.iter().enumerate() {
        let o = s.directed(a[i].is_some(), b[i].is_some(), || match (&a[i], &b[i]) {
            (Some(x), Some(y)) => cmp_key(x, y),
            _ => std::cmp::Ordering::Equal,
        });
        if o.is_ne() {
            return o;
        }
    }
    std::cmp::Ordering::Equal
}

/// Whether a composite key comes strictly after the `after` key of the request.
fn comp_is_after(sources: &[CompSource], k: &[Option<TKey>], after: &Map<String, J>) -> bool {
    for (i, s) in sources.iter().enumerate() {
        let o = s.cmp_after(&k[i], after.get(&s.name).unwrap_or(&J::Null));
        if o.is_ne() {
            return o.is_gt();
        }
    }
    false
}

/// Sorted buckets of a composite page: those after `after`, at most `size`.
fn comp_page(
    sources: &[CompSource],
    map: CompMap,
    after: Option<&Map<String, J>>,
    size: usize,
) -> Vec<(Vec<Option<TKey>>, Bucket)> {
    let mut list: Vec<(Vec<Option<TKey>>, Bucket)> = map
        .into_iter()
        .filter(|(k, _)| {
            crate::util::paced(sources.len());
            after.is_none_or(|a| comp_is_after(sources, k, a))
        })
        .collect();
    if list.len() > size {
        list.select_nth_unstable_by(size, |a, b| cmp_comp(sources, &a.0, &b.0));
        list.truncate(size);
    }
    list.sort_by(|a, b| cmp_comp(sources, &a.0, &b.0));
    list
}

/// The `key` of a range: a string, or a number that stands for one.
fn range_key(r: &J) -> Option<String> {
    match r.get("key")? {
        J::String(s) => Some(s.clone()),
        J::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// A `from`/`to` bound of a range of distances: a number, or a numeric string as Elasticsearch coerces it;
/// null or absent is unbounded, anything else a 400 (never silently unbounded).
fn range_bound(r: &J, key: &str) -> EsResult<Option<f64>> {
    range_given(r, key)?.map(|x| bound_of(&x, None, None)).transpose()
}

/// A bound of a `range` as given: a number or a text, which only the type of the field gives a meaning
/// ([`bound_of`]).
fn range_given(r: &J, key: &str) -> EsResult<Option<J>> {
    match r.get(key) {
        None | Some(J::Null) => Ok(None),
        Some(x @ (J::Number(_) | J::String(_))) => Ok(Some(x.clone())),
        Some(other) => {
            let token = match other {
                J::Bool(_) => "VALUE_BOOLEAN",
                J::Array(_) => "START_ARRAY",
                _ => "START_OBJECT",
            };
            let why = EsError::x_content(format!("[range] {key} doesn't support values of type: {token}"));
            let mut out = EsError::x_content("[range] failed to parse field [ranges]");
            out.extra = vec![("caused_by".into(), J::Object(why.cause()))];
            Err(out)
        }
    }
}

/// The number a bound of a `range` stands for in a field of type `ty`: of a text over dates the instant, rounded down,
/// by the format of the aggregation or of the field.
fn bound_of(x: &J, ty: Option<&FType>, format: Option<&str>) -> EsResult<f64> {
    let (n, s) = match x {
        J::String(s) => (None, s),
        x => (x.as_f64(), &String::new()),
    };
    match (n, ty) {
        (Some(n), _) => Ok(n),
        (_, Some(FType::Date { .. })) => {
            let opts = crate::datemath::DateOpts {
                format: read_format(format, ty).map(String::from),
                zone: crate::tz::Zone::UTC,
                now: crate::util::now_ms() as i64,
                texts: true,
            };
            let at = crate::datemath::resolve(x, false, &opts);
            at.map(|ms| ms as f64)
                .map_err(|e| EsError::new(400, "parse_exception", e))
        }
        (_, Some(FType::Boolean)) => Ok(f64::from(u8::from(boolean(x)?))),
        // (a field the aggregation does not take is refused by its type, not for the bounds)
        (_, Some(t)) if !is_number_type(t) => Ok(0.0),
        // (a text is read as the numbers of the answer are written)
        _ => match format {
            Some(f) => {
                let read = crate::decfmt::DecFmt::parse(f).map_err(EsError::illegal)?.read(s);
                read.ok_or_else(|| {
                    let mut e = EsError::new(
                        500,
                        "runtime_exception",
                        format!("Cannot parse the value [{s}] using the pattern [{f}]"),
                    );
                    let why = format!("Unparseable number: \"{s}\"");
                    e.extra = vec![("caused_by".into(), json!({"type": "parse_exception", "reason": why}))];
                    e
                })
            }
            None => params::number_text(&crate::datemath::shown(s)),
        },
    }
}

/// How long a unit of the calendar usually is, in milliseconds.
pub fn calendar_unit(u: &str) -> Option<f64> {
    const DAY: f64 = 86_400_000.0;
    Some(match u {
        "second" | "1s" => 1000.0,
        "minute" | "1m" => 60_000.0,
        "hour" | "1h" => 3_600_000.0,
        "day" | "1d" => DAY,
        "week" | "1w" => 7.0 * DAY,
        // (of the mean year, 365.2425 days)
        "month" | "1M" => 30.436875 * DAY,
        "quarter" | "1q" => 91.310625 * DAY,
        "year" | "1y" => 365.2425 * DAY,
        _ => return None,
    })
}

/// The unit of the `calendar_interval` of a date histogram that was found to be right.
fn calendar_of(v: &J) -> Option<&'static str> {
    Some(match v.get("calendar_interval")?.as_str()? {
        "1m" | "minute" => "minute",
        "1h" | "hour" => "hour",
        "1d" | "day" => "day",
        "1w" | "week" => "week",
        "1M" | "month" => "month",
        "1q" | "quarter" => "quarter",
        _ => "year",
    })
}

/// Fixed or calendar interval of a date histogram: (interval in ms, calendar months, offset of the week grid).
fn date_interval(v: &J) -> EsResult<(f64, u32, f64)> {
    let given = v.as_object().into_iter().flat_map(|o| o.keys());
    let mut given = given.filter(|k| matches!(k.as_str(), "fixed_interval" | "calendar_interval"));
    if let (Some(one), Some(two)) = (given.next(), given.next()) {
        return Err(EsError::illegal(format!(
            "Cannot use [{two}] with [{one}] configuration option."
        )));
    }
    if let Some(c) = v.get("calendar_interval").and_then(|x| x.as_str()) {
        return Ok(match c {
            "1m" | "minute" => (60_000.0, 0, 0.0),
            "1h" | "hour" => (3_600_000.0, 0, 0.0),
            "1d" | "day" => (86_400_000.0, 0, 0.0),
            // a calendar week starts on Monday (the epoch is a Thursday)
            "1w" | "week" => (604_800_000.0, 0, 4.0 * 86_400_000.0),
            "1M" | "month" => (1.0, 1, 0.0),
            "1q" | "quarter" => (1.0, 3, 0.0),
            "1y" | "year" => (1.0, 12, 0.0),
            other => {
                return Err(EsError::illegal(format!(
                    "The supplied interval [{other}] could not be parsed as a calendar interval."
                )))
            }
        });
    }
    let s = v
        .get("fixed_interval")
        .or(v.get("interval"))
        .and_then(|x| x.as_str())
        .ok_or_else(|| EsError::illegal("Invalid interval specified, must be non-null and non-empty"))?;
    Ok((parse_interval(s)?, 0, 0.0))
}

/// The `time_zone` of an aggregation: a name, an offset, or a number of hours.
fn time_zone(v: &J) -> EsResult<Option<crate::tz::Zone>> {
    let name = match v.get("time_zone") {
        None | Some(J::Null) => return Ok(None),
        Some(J::String(s)) => s.clone(),
        Some(J::Number(n)) if n.as_i64().is_some_and(|h| h.abs() <= 18) => {
            let h = n.as_i64().unwrap_or(0);
            format!("{}{:02}:00", if h < 0 { '-' } else { '+' }, h.abs())
        }
        Some(other) => other.to_string(),
    };
    crate::tz::Zone::parse(&name)
        .map(Some)
        .ok_or_else(|| EsError::illegal(format!("Unknown time-zone ID: {name}")))
}

/// The `offset` of a date histogram in milliseconds: a number of them, or a time value with an optional sign.
fn date_offset(v: &J) -> EsResult<f64> {
    let text = match v.get("offset") {
        None | Some(J::Null) => return Ok(0.0),
        Some(J::Number(n)) => return Ok(n.as_f64().unwrap_or(0.0).trunc()),
        Some(J::String(s)) => s.as_str(),
        Some(other) => return Err(EsError::illegal(format!("[offset] is not a time value: [{other}]"))),
    };
    let (sign, rest) = match (text.strip_prefix('-'), text.strip_prefix('+')) {
        (Some(rest), _) => (-1.0, rest),
        (_, Some(rest)) => (1.0, rest),
        _ => (1.0, text),
    };
    if rest == "0" {
        return Ok(0.0);
    }
    crate::util::parse_duration(rest)
        .map(|d| sign * d.as_millis() as f64)
        .ok_or_else(|| {
            EsError::illegal(format!(
                "failed to parse setting [DateHistogramAggregationBuilder.parseOffset] with value [{rest}] as a time \
                 value: unit is missing or unrecognized"
            ))
        })
}

fn fits_sources(kind: &str, name: &str, n: usize) -> EsResult<()> {
    if n > MOST_SOURCES {
        return Err(EsError::illegal(format!(
            "[{name}] has [{n}] sources: the most a [{kind}] may have on this server is [{MOST_SOURCES}]"
        )));
    }
    Ok(())
}

/// The sources a `composite` or a `multi_terms` may have: every document makes a key of all of them.
pub(crate) const MOST_SOURCES: usize = 1000;

fn parse_composite(name: &str, v: &J) -> EsResult<Kind> {
    let list = v
        .get("sources")
        .and_then(|s| s.as_array())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| EsError::illegal(format!("Composite [sources] cannot be null or empty in [{name}]")))?;
    fits_sources("composite", name, list.len())?;
    let mut names = std::collections::HashSet::new();
    let mut sources: Vec<CompSource> = Vec::with_capacity(list.len());
    for s in list {
        let (src_name, def) = s
            .as_object()
            .filter(|o| o.len() == 1)
            .and_then(|o| o.iter().next())
            .ok_or_else(|| {
                EsError::parsing(format!(
                    "[composite] source in [{name}] must be an object with one name"
                ))
            })?;
        let (ty, body) = def
            .as_object()
            .filter(|o| o.len() == 1)
            .and_then(|o| o.iter().next())
            .ok_or_else(|| EsError::parsing(format!("[composite] source [{src_name}] must have one type")))?;
        let kind = match ty.as_str() {
            "terms" => CompKind::Terms,
            "histogram" => {
                let interval = body
                    .get("interval")
                    .and_then(|x| x.as_f64())
                    .filter(|i| *i > 0.0)
                    .ok_or_else(|| EsError::illegal("[interval] must be greater than 0 for [histogram] source"))?;
                CompKind::Histogram { interval }
            }
            "date_histogram" => {
                let (interval, months, offset) = date_interval(body)?;
                if months == 0 && (interval.is_nan() || interval <= 0.0) {
                    return Err(EsError::illegal("Zero or negative time interval not supported"));
                }
                let zone = time_zone(body)?.filter(|z| !z.is_utc());
                CompKind::Date {
                    interval,
                    offset,
                    months,
                    zone,
                    format: body.get("format").and_then(|x| x.as_str()).map(String::from),
                    shift: date_offset(body)?,
                }
            }
            "geotile_grid" => {
                let mut grid = Map::new();
                for k in ["field", "precision", "bounds"] {
                    if let Some(v) = body.get(k) {
                        grid.insert(k.into(), v.clone());
                    }
                }
                CompKind::Tile(Arc::new(geoagg::GridDef::parse(
                    "geotile_grid",
                    name,
                    &J::Object(grid),
                )?))
            }
            other => return Err(EsError::unsupported(format!("composite source type [{other}]"))),
        };
        if !names.insert(src_name.as_str()) {
            return Err(EsError::illegal(format!(
                "Composite source names must be unique, found duplicates: [{src_name}]"
            )));
        }
        let missing_bucket = body.get("missing_bucket").and_then(|x| x.as_bool()).unwrap_or(false);
        let missing_order = match body.get("missing_order").and_then(|x| x.as_str()) {
            None => MissingOrder::Default,
            Some(text) => {
                let order = match text.to_ascii_lowercase().as_str() {
                    "first" => MissingOrder::First,
                    "last" => MissingOrder::Last,
                    "default" => MissingOrder::Default,
                    _ => {
                        return Err(EsError::illegal(format!(
                            "No enum constant org.elasticsearch.search.aggregations.bucket.composite.MissingOrder.{}",
                            text.to_uppercase()
                        )))
                    }
                };
                if !missing_bucket && order != MissingOrder::Default {
                    return Err(EsError::illegal(
                        "missingOrder can only be set if missingBucket is true",
                    ));
                }
                order
            }
        };
        sources.push(CompSource {
            name: src_name.clone(),
            calendar: calendar_of(body),
            field: field_of(body, ty)?,
            kind,
            desc: body
                .get("order")
                .and_then(|x| x.as_str())
                .is_some_and(|o| o.eq_ignore_ascii_case("desc")),
            missing_bucket,
            ip: false,
            version: false,
            boolean: false,
            missing: None,
            missing_order,
            format: None,
            after_key: Default::default(),
        });
    }
    let after = match v.get("after") {
        None | Some(J::Null) => None,
        Some(J::Object(a)) => {
            if a.len() != sources.len() || sources.iter().any(|s| !a.contains_key(&s.name)) {
                return Err(EsError::illegal(format!(
                    "[after] has {} value(s) but [sources] has {}",
                    a.len(),
                    sources.len()
                )));
            }
            Some(a.clone())
        }
        Some(_) => return Err(EsError::parsing("[composite] [after] must be an object")),
    };
    let size = v.get("size").and_then(|x| x.as_u64()).unwrap_or(10) as usize;
    if size == 0 {
        return Err(EsError::illegal("[size] must be greater than 0 for [composite]"));
    }
    // (`CompositeAggregator`; a shard keeps a few times as many before it cuts them)
    const MOST: usize = limits::MAX_SHARD_HISTOGRAM_BUCKETS / 4;
    if size > MOST && size <= limits::max_buckets() {
        let mut e = limits::too_many_buckets(MOST);
        e.reason = format!("Trying to create too many buckets. Must be less than or equal to: [{MOST}] but was [{size}]. This is the most a [composite] may have on this server, whatever [search.max_buckets] says.");
        return Err(e);
    }
    if size > limits::max_buckets() {
        let mut e = limits::too_many_buckets(limits::max_buckets());
        e.reason = format!("Trying to create too many buckets. Must be less than or equal to: [{}] but was [{size}]. This limit can be set by changing the [search.max_buckets] cluster level setting.", limits::max_buckets());
        return Err(e);
    }
    for s in &sources {
        let CompKind::Date {
            format: Some(format), ..
        } = &s.kind
        else {
            continue;
        };
        if let Some(a) = after.as_ref().and_then(|a| a.get(&s.name)).filter(|a| !a.is_null()) {
            let mut opts = crate::datemath::DateOpts::new(Some(format), None).map_err(EsError::illegal)?;
            opts.texts = true;
            crate::datemath::resolve(a, false, &opts).map_err(|e| EsError::new(400, "parse_exception", e))?;
        }
    }
    Ok(Kind::Composite { sources, size, after })
}

/// The `[field]` of an aggregation that takes no script.
fn plain_field(v: &J) -> EsResult<String> {
    v.get("field")
        .and_then(|f| f.as_str())
        .map(String::from)
        .ok_or_else(|| EsError::illegal("Required one of fields [field], but none were specified."))
}

fn parse_ip_range(v: &J) -> EsResult<Kind> {
    for k in v.as_object().into_iter().flat_map(|o| o.keys()) {
        match k.as_str() {
            "field" | "ranges" | "keyed" | "missing" => {}
            "script" => return Err(EsError::x_content("[{pos}] [ip_range] unknown field [script]").at_key("script")),
            _ => return Err(EsError::x_content(format!("[ip_range] unknown field [{k}]"))),
        }
    }
    let bad = |cause: String| {
        let mut e = EsError::x_content("[ip_range] failed to parse field [ranges]");
        e.extra = vec![(
            "caused_by".into(),
            json!({"type": "illegal_argument_exception", "reason": cause}),
        )];
        e
    };
    // a single range may be given without the array
    let list: Vec<&J> = match v.get("ranges") {
        Some(J::Array(a)) => a.iter().collect(),
        Some(o @ J::Object(_)) => vec![o],
        None => vec![],
        Some(_) => return Err(bad("[ranges] must be an array of ranges".into())),
    };
    let mut ranges = Vec::with_capacity(list.len());
    for r in list {
        let o = r.as_object().ok_or_else(|| {
            let token = crate::vectors::token_name(r);
            bad(format!("[ranges] must contain objects, but hit a {token}"))
        })?;
        if let Some(k) = o.keys().find(|k| !matches!(k.as_str(), "key" | "from" | "to" | "mask")) {
            return Err(bad(format!("Unexpected ip range parameter: [{k}]")));
        }
        let key = range_key(r);
        let text = |a: &Option<crate::ip::Addr>| a.as_ref().map_or("*".to_string(), crate::ip::format);
        let (key, from, to) = match o.get("mask").filter(|m| !m.is_null()) {
            // a mask stands for the block it names; the bounds of the whole address space are open
            Some(m) => {
                let mask = crate::ip::value_text(m);
                let (lo, hi) = crate::ip::cidr(&mask).map_err(bad)?;
                let from = Some(lo).filter(|a| *a != crate::ip::MIN);
                (key.unwrap_or(mask), from, crate::ip::next_up(&hi))
            }
            None => {
                let bound = |name: &str| match o.get(name) {
                    None | Some(J::Null) => Ok(None),
                    Some(x) => crate::ip::value_addr(x).map(Some).map_err(bad),
                };
                let (from, to) = (bound("from")?, bound("to")?);
                (
                    key.unwrap_or_else(|| format!("{}-{}", text(&from), text(&to))),
                    from,
                    to,
                )
            }
        };
        ranges.push(IpRangeDef {
            key,
            from: from.as_ref().map(crate::ip::key),
            to: to.as_ref().map(crate::ip::key),
        });
    }
    // response order: by lower bound (open first), then by upper bound (open last); ties keep request order
    ranges.sort_by(|a, b| {
        let from = match (&a.from, &b.from) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(x), Some(y)) => x.cmp(y),
        };
        from.then_with(|| match (&a.to, &b.to) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some(_), None) => std::cmp::Ordering::Less,
            (Some(x), Some(y)) => x.cmp(y),
        })
    });
    Ok(Kind::IpRange {
        field: plain_field(v)?,
        ranges,
        keyed: v.get("keyed").and_then(|x| x.as_bool()).unwrap_or(false),
        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
    })
}

fn parse_time_series(v: &J) -> EsResult<Kind> {
    let (mut keyed, mut size) = (true, crate::tseries::DEFAULT_SIZE);
    for (k, x) in v.as_object().into_iter().flatten() {
        let bad = || EsError::x_content(format!("[time_series] failed to parse field [{k}]"));
        match k.as_str() {
            "keyed" => keyed = x.as_bool().ok_or_else(bad)?,
            "size" => size = x.as_u64().ok_or_else(bad)? as usize,
            _ => return Err(EsError::x_content(format!("[time_series] unknown field [{k}]"))),
        }
    }
    Ok(Kind::TimeSeries { keyed, size })
}

fn parse_ip_prefix(v: &J) -> EsResult<Kind> {
    for k in v.as_object().into_iter().flat_map(|o| o.keys()) {
        match k.as_str() {
            "field" | "prefix_length" | "is_ipv6" | "append_prefix_length" | "keyed" | "min_doc_count" | "missing" => {}
            "script" => return Err(EsError::x_content("[{pos}] [ip_prefix] unknown field [script]").at_key("script")),
            _ => return Err(EsError::x_content(format!("[ip_prefix] unknown field [{k}]"))),
        }
    }
    let flag = |name: &str| v.get(name).and_then(|x| x.as_bool()).unwrap_or(false);
    let caused = |field: &str, reason: String| {
        let mut e = EsError::x_content(format!("[ip_prefix] failed to parse field [{field}]"));
        e.extra = vec![(
            "caused_by".into(),
            json!({"type": "illegal_argument_exception", "reason": reason}),
        )];
        e
    };
    let min_doc_count = match v.get("min_doc_count") {
        None => 1,
        Some(x) => x
            .as_u64()
            .filter(|n| (1..=i32::MAX as u64).contains(n))
            .ok_or_else(|| {
                caused(
                    "min_doc_count",
                    format!("[min_doc_count] must be in range [1, 2147483647] while value is [{x}]"),
                )
            })?,
    };
    // a negative length is refused where it is read; the upper bound depends on `is_ipv6` and is checked
    // where the aggregation is built on a shard (`bind_ip`), as Elasticsearch does
    let prefix_length = match v.get("prefix_length") {
        None => -1,
        Some(x) => x.as_i64().filter(|n| *n >= 0).ok_or_else(|| {
            caused(
                "prefix_length",
                format!("[prefix_length] must be in range [0, 32] while value is [{x}]"),
            )
        })?,
    };
    Ok(Kind::IpPrefix {
        field: plain_field(v)?,
        prefix_length,
        is_ipv6: flag("is_ipv6"),
        append_prefix_length: flag("append_prefix_length"),
        keyed: flag("keyed"),
        min_doc_count,
        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
    })
}

/// Brings the request values whose meaning depends on the type of a field to their stored form — addresses
/// of `ip` fields to keys, the bounds of a `date_range` to instants by the format of the field — and marks
/// the places where keys of `ip` fields are printed. `ty` gives the type of a field: by the mapping on a
/// shard, by the recorded field types at the reduce. Run once on every parsed set of definitions.
fn bind_ip(defs: &mut [AggDef], ty: &dyn Fn(&str) -> Option<FType>) -> EsResult<()> {
    let is_ip = |f: &str| matches!(ty(f), Some(FType::Ip));
    let key_of = |v: &J| -> EsResult<J> {
        crate::ip::value_addr(v)
            .map(|a| J::String(crate::ip::key(&a)))
            .map_err(EsError::illegal)
    };
    let is_version = |f: &str| matches!(ty(f), Some(FType::Version));
    for d in defs.iter_mut() {
        crate::util::paced(1);
        match &mut d.kind {
            Kind::Terms {
                field, missing, filter, ..
            } if !matches!(field.as_str(), "_index" | "_ignored") => {
                let t = ty(field);
                let format = d.format.as_deref();
                if let Some(m) = missing {
                    *m = missing_term(m, t.as_ref(), format)?;
                }
                if let Some(f) = filter {
                    *f = f.typed(&d.name, t.as_ref(), format)?;
                }
            }
            Kind::Metric {
                field, missing, kind, ..
            } => {
                let t = ty(field);
                if let Some(m) = missing {
                    // (what is counted is whether there is a value)
                    match (*kind == MetricKind::ValueCount, &t) {
                        // (it is no address also where no document asks for it)
                        (true, Some(FType::Ip)) => drop(key_of(m)?),
                        (true, Some(FType::Version)) => {}
                        (true, None | Some(FType::Keyword { .. })) => *m = json!(0),
                        // (a field of another type is refused for that, not for the value)
                        _ if !has_numbers(t.as_ref()) => {}
                        _ => *m = missing_number(m, t.as_ref(), t.as_ref().map(|_| (d.format.as_deref(), None)))?,
                    }
                }
            }
            Kind::Cardinality {
                field,
                missing: Some(m),
                ..
            } => match ty(field) {
                Some(FType::Ip) => drop(key_of(m)?),
                Some(FType::Version | FType::Range(_)) => {}
                t => *m = missing_term(m, t.as_ref(), None)?,
            },
            Kind::ExtStats { field, missing, .. } | Kind::Percentiles { field, missing, .. } => {
                let t = ty(field);
                if let Some(m) = missing.as_mut().filter(|_| has_numbers(t.as_ref())) {
                    *m = missing_number(m, t.as_ref(), t.as_ref().map(|_| (d.format.as_deref(), None)))?;
                }
            }
            Kind::MultiTerms { sources, .. } if sources.iter().any(|s| is_version(&s.field)) => {
                return Err(EsError::unsupported("[multi_terms] on [version] fields"));
            }
            Kind::Composite { sources, after, .. } => {
                for s in sources.iter() {
                    let java = match after.as_ref().and_then(|a| a.get(&s.name)) {
                        Some(J::Object(_)) => "HashMap",
                        Some(J::Array(_)) => "ArrayList",
                        Some(J::Null) if !s.missing_bucket => "null",
                        _ => continue,
                    };
                    return Err(EsError::illegal(format!(
                        "Invalid value for [after.{}], expected comparable, got [{java}]",
                        s.name
                    )));
                }
                for (at, s) in sources.iter_mut().enumerate() {
                    let t = ty(&s.field);
                    s.boolean = matches!((&s.kind, &t), (CompKind::Terms, Some(FType::Boolean)));
                    let a = after.as_mut().and_then(|a| a.get_mut(&s.name)).filter(|a| !a.is_null());
                    if let Some(a) = a {
                        after_value(a, &s.kind, t.as_ref()).map_err(|e| after_error(&d.name, at, e))?;
                    }
                }
                // versions are stored as keys (see `version`); `after` gives them as text
                for s in sources.iter_mut().filter(|s| is_version(&s.field)) {
                    s.version = true;
                    if let Some(a) = after.as_mut().and_then(|a| a.get_mut(&s.name)) {
                        if let Some(t) = a.as_str() {
                            *a = J::String(crate::version::key(t));
                        }
                    }
                }
                for (at, s) in sources.iter_mut().enumerate().filter(|(_, s)| is_ip(&s.field)) {
                    s.ip = true;
                    if let Some(a) = after.as_mut().and_then(|a| a.get_mut(&s.name)).filter(|a| !a.is_null()) {
                        *a = key_of(a).map_err(|e| after_error(&d.name, at, e))?;
                    }
                }
            }
            Kind::MultiTerms { sources, .. } => {
                for s in sources.iter_mut() {
                    let t = ty(&s.field);
                    s.ip = matches!(t, Some(FType::Ip));
                    if let Some(m) = &mut s.missing {
                        *m = missing_term(m, t.as_ref(), s.format.as_ref().map(|f| f.0.as_str()))?;
                    }
                    if let Some((f, _)) = &s.format {
                        match &t {
                            Some(t) if is_number_type(t) => {
                                crate::decfmt::DecFmt::parse(f).map_err(EsError::illegal)?;
                            }
                            Some(FType::Date { .. }) | None => {}
                            Some(t) => {
                                return Err(EsError::illegal(format!(
                                    "Field [{}] of type [{}] does not support custom formats",
                                    s.field,
                                    t.name()
                                )))
                            }
                        }
                    }
                }
            }
            Kind::Cardinality { field, ip, missing, .. } => {
                let t = ty(field);
                *ip = matches!(t, Some(FType::Ip));
                if let Some(m) = missing {
                    *m = missing_term(m, t.as_ref(), None)?;
                }
            }
            Kind::TopHits { sort, ip_sorts, .. } => {
                for (i, s) in sort.iter().enumerate().take(64) {
                    if matches!(&s.field, crate::search::SortField::Field(f) if is_ip(f)) {
                        *ip_sorts |= 1 << i;
                    }
                }
            }
            Kind::Range {
                field,
                ranges,
                date: Some((format, zone)),
                raw: Some(raw),
                missing,
                fill,
                ..
            } => {
                let fty = ty(field);
                if let Some(m) = missing {
                    let m = missing_number(m, fty.as_ref(), Some((format.as_deref(), Some(&*zone))))?;
                    *fill = crate::util_fmt::json_double(&m);
                }
                match read_format(None, fty.as_ref()).filter(|_| format.is_none()) {
                    Some(mapped) => {
                        let opts = crate::datemath::DateOpts {
                            format: Some(mapped.to_string()),
                            zone: zone.clone(),
                            now: crate::util::now_ms() as i64,
                            texts: true,
                        };
                        let read = |x: &Option<J>| -> EsResult<Option<f64>> {
                            match x {
                                None => Ok(None),
                                Some(x) => crate::datemath::resolve(x, false, &opts)
                                    .map(|ms| Some(ms as f64))
                                    .map_err(|e| EsError::new(400, "parse_exception", e)),
                            }
                        };
                        for (r, (from, to)) in ranges.iter_mut().zip(&raw.bounds) {
                            (r.1, r.2) = (read(from)?, read(to)?);
                        }
                        *format = Some(mapped.to_string());
                    }
                    None => {
                        if let Some(e) = &raw.error {
                            return Err(EsError::new(400, "parse_exception", e.clone()));
                        }
                    }
                }
            }
            Kind::Range {
                field,
                ranges,
                date: None,
                raw,
                missing,
                fill,
                ..
            } => {
                let t = ty(field).filter(|t| !matches!(t, FType::Range(_)));
                if let Some(raw) = raw {
                    let read = |x: &Option<J>| x.as_ref().map(|x| bound_of(x, t.as_ref(), d.format.as_deref()));
                    for (r, (from, to)) in ranges.iter_mut().zip(&raw.bounds) {
                        (r.1, r.2) = (read(from).transpose()?, read(to).transpose()?);
                    }
                }
                if let Some(m) = missing {
                    let date = matches!(t, Some(FType::Date { .. })).then_some((d.format.as_deref(), None));
                    *fill = crate::util_fmt::json_double(&missing_number(m, t.as_ref(), date)?);
                }
            }
            Kind::Histogram {
                field,
                date,
                zone,
                format,
                bounds,
                raw_bounds,
                hard_bounds,
                missing,
                fill,
                ..
            } => {
                let fty = ty(field);
                let as_date =
                    (*date || matches!(fty, Some(FType::Date { .. }))) && !fty.as_ref().is_some_and(is_number_type);
                if let Some(m) = missing {
                    let t = fty.as_ref().filter(|t| !matches!(t, FType::Range(_)));
                    let how = as_date.then_some((format.as_deref(), zone.as_ref()));
                    *fill = crate::util_fmt::json_double(&missing_number(m, t, how)?);
                }
                if let Some(raw) = raw_bounds {
                    let mut opts = crate::datemath::DateOpts::new(read_format(format.as_deref(), fty.as_ref()), None)
                        .map_err(EsError::illegal)?;
                    if let Some(z) = zone {
                        opts.zone = z.clone();
                    }
                    let read = |i: usize| -> EsResult<Option<f64>> {
                        raw[i]
                            .as_ref()
                            .map(|x| {
                                crate::datemath::resolve(x, false, &opts)
                                    .map(|ms| ms as f64)
                                    .map_err(|e| EsError::new(400, "parse_exception", e))
                            })
                            .transpose()
                    };
                    *bounds = (read(0)?, read(1)?);
                    *hard_bounds = (read(2)?, read(3)?);
                    if let (Some(a), Some(z)) = *hard_bounds {
                        if a > z {
                            return Err(EsError::illegal(format!(
                                "[hard_bounds.min][{a}] cannot be greater than [hard_bounds.max][{z}] for histogram \
                                 aggregation [{}]",
                                d.name
                            )));
                        }
                    }
                    check_bounds(&d.name, true, *bounds, *hard_bounds)?;
                }
            }
            Kind::IpRange { ranges, missing, .. } => {
                if ranges.is_empty() {
                    return Err(EsError::illegal(format!(
                        "No [ranges] specified for the [{}] aggregation",
                        d.name
                    )));
                }
                if let Some(m) = missing {
                    *m = key_of(m)?;
                }
            }
            Kind::IpPrefix {
                prefix_length,
                is_ipv6,
                missing,
                ..
            } => {
                let max = if *is_ipv6 { 128 } else { 32 };
                if !(0..=max).contains(prefix_length) {
                    return Err(EsError::illegal(format!(
                        "[prefix_length] must be in range [0, {max}] while value is [{prefix_length}]"
                    )));
                }
                if let Some(m) = missing {
                    *m = key_of(m)?;
                }
            }
            _ => {}
        }
        if let Kind::Histogram {
            field,
            date: true,
            zone_given,
            ..
        } = &d.kind
        {
            // a number field has no time zone, nor dates to print (`NumberFieldType.docValueFormat`)
            match ty(field) {
                Some(t) if is_number_type(&t) => {
                    if *zone_given {
                        return Err(EsError::illegal(format!(
                            "Field [{field}] of type [{}] does not support custom time zones",
                            t.name()
                        )));
                    }
                }
                _ => {
                    if let Some(f) = &d.format {
                        crate::datemath::check_format(f).map_err(EsError::illegal)?;
                    }
                }
            }
        }
        let checked = match &d.kind {
            Kind::Metric { field, .. } => Some(field.as_str()),
            Kind::Histogram { date: true, .. } => None,
            _ => number_field(d),
        };
        if let (Some(f), Some(field)) = (&d.format, checked) {
            match ty(field) {
                Some(t) if is_number_type(&t) => {
                    crate::decfmt::DecFmt::parse(f).map_err(EsError::illegal)?;
                }
                Some(FType::Date { .. }) | None => {}
                Some(t) => {
                    return Err(EsError::illegal(format!(
                        "Field [{field}] of type [{}] does not support custom formats",
                        t.name()
                    )));
                }
            }
        }
        bind_ip(&mut d.subs, ty)?;
    }
    Ok(())
}

/// The bounds of a histogram stand in order, the extended ones inside the hard ones.
fn check_bounds(
    name: &str,
    date: bool,
    bounds: (Option<f64>, Option<f64>),
    hard: (Option<f64>, Option<f64>),
) -> EsResult<()> {
    if let (Some(a), Some(z), true) = (bounds.0, bounds.1, date) {
        if a > z {
            return Err(EsError::illegal(format!(
                "[extended_bounds.min][{a}] cannot be greater than [extended_bounds.max][{z}] for histogram aggregation [{name}]"
            )));
        }
    }
    for pair in [bounds, hard] {
        if let ((Some(a), Some(z)), false) = (pair, date) {
            if a > z {
                let text = crate::util_fmt::java_double_string;
                return Err(EsError::illegal(format!(
                    "max bound [{}] must be greater than min bound [{}]",
                    text(z),
                    text(a)
                )));
            }
        }
    }
    let below = matches!((bounds.0, hard.0), (Some(lo), Some(min)) if lo < min);
    let above = matches!((bounds.1, hard.1), (Some(hi), Some(max)) if hi > max);
    if below || above {
        let text = |x: Option<f64>| x.map_or("null".to_string(), crate::util_fmt::java_double_string);
        return Err(EsError::illegal(format!(
            "Extended bounds have to be inside hard bounds, hard bounds: [{}--{}], extended bounds: [{}--{}]",
            text(hard.0),
            text(hard.1),
            text(bounds.0),
            text(bounds.1),
        )));
    }
    Ok(())
}

pub(crate) fn is_number_type(t: &FType) -> bool {
    matches!(
        t,
        FType::Long | FType::Integer | FType::Short | FType::Byte | FType::Double | FType::Float | FType::HalfFloat
    )
}

/// The field whose values an aggregation prints by its `format` (as `*_as_string`), for the kinds that do.
fn number_field(d: &AggDef) -> Option<&str> {
    match &d.kind {
        Kind::Metric { kind, field, .. } if *kind != MetricKind::ValueCount => Some(field),
        Kind::ExtStats { field, .. }
        | Kind::Percentiles { field, .. }
        | Kind::Terms { field, .. }
        | Kind::Histogram { field, .. }
        | Kind::Range { field, date: None, .. } => Some(field),
        Kind::Nums {
            op: NumsOp::WeightedAvg,
            fields,
            ..
        } => fields.first().map(|f| f.as_str()),
        Kind::X(x) => x.format_field(),
        _ => None,
    }
}

/// The `format` of an aggregation over a number field, as Java's `DecimalFormat` (see `decfmt`).
fn number_format(d: &AggDef, types: &dyn Fn(&str) -> Option<FType>) -> Option<crate::decfmt::DecFmt> {
    let f = d.format.as_deref()?;
    let field = number_field(d)?;
    types(field).filter(is_number_type)?;
    crate::decfmt::DecFmt::parse(f).ok()
}

/// The keys of a metric that print a number, each with a `*_as_string` twin under a `format`.
const NUMBER_KEYS: &[&str] = &[
    "value",
    "min",
    "max",
    "avg",
    "sum",
    "sum_of_squares",
    "variance",
    "variance_population",
    "variance_sampling",
    "std_deviation",
    "std_deviation_population",
    "std_deviation_sampling",
    "q1",
    "q2",
    "q3",
    "lower",
    "upper",
];

/// A number of a response as the format prints it: `Infinity` / `NaN` are written as strings.
fn format_number(f: &crate::decfmt::DecFmt, v: &J, integer: bool) -> Option<String> {
    match v {
        J::Number(n) if integer && n.is_i64() => n.as_i64().map(|i| f.i64(i)),
        J::Number(n) => n.as_f64().map(|x| f.f64(x)),
        J::String(s) => match s.as_str() {
            "Infinity" => Some(f.f64(f64::INFINITY)),
            "-Infinity" => Some(f.f64(f64::NEG_INFINITY)),
            "NaN" => Some(f.f64(f64::NAN)),
            _ => None,
        },
        _ => None,
    }
}

/// Adds the `*_as_string` members a `format` gives to a rendered aggregation: metric values, percentiles,
/// bucket keys. Sub-aggregations are left to themselves.
/// `key_text_first`: a histogram, whose buckets print `key_as_string` before `key`.
pub(crate) fn add_number_strings(j: &mut J, f: &crate::decfmt::DecFmt, key_text_first: bool) {
    let Some(o) = j.as_object_mut() else { return };
    if let Some(buckets) = o.get_mut("buckets") {
        let each: Vec<&mut J> = match buckets {
            J::Array(a) => a.iter_mut().collect(),
            J::Object(m) => m.values_mut().collect(),
            _ => vec![],
        };
        for b in each {
            let Some(b) = b.as_object_mut() else { continue };
            for k in ["min", "key", "max"] {
                let ks = format!("{k}_as_string");
                if b.contains_key(&ks) {
                    continue;
                }
                if let Some(t) = b.get(k).and_then(|v| format_number(f, v, k == "key")) {
                    crate::memgov::made(t.len() + 128, "<reduce_aggs>");
                    if k == "key" {
                        // where ES writes it: before the key in a histogram bucket, after it in a terms bucket
                        // (`InternalHistogram.Bucket`, `LongTerms.Bucket` / `DoubleTerms.Bucket`)
                        let at =
                            b.keys()
                                .position(|x| x == "key")
                                .map_or(b.len(), |i| if key_text_first { i } else { i + 1 });
                        b.shift_insert(at, ks, J::String(t));
                    } else {
                        b.insert(ks, J::String(t));
                    }
                }
            }
        }
        return;
    }
    if o.get("count").is_some_and(|c| c.as_u64() == Some(0)) {
        return;
    }
    if let Some(values) = o.get_mut("values") {
        match values {
            J::Object(m) => {
                let add: Vec<(String, String)> = m
                    .iter()
                    .filter(|(k, _)| !k.ends_with("_as_string"))
                    .filter_map(|(k, v)| Some((format!("{k}_as_string"), format_number(f, v, false)?)))
                    .inspect(|(k, t)| crate::memgov::made(k.len() + t.len() + 128, "<reduce_aggs>"))
                    .collect();
                for (k, t) in add {
                    m.insert(k, J::String(t));
                }
            }
            J::Array(a) => {
                for e in a.iter_mut().filter_map(|e| e.as_object_mut()) {
                    if let Some(t) = e.get("value").and_then(|v| format_number(f, v, false)) {
                        crate::memgov::made(t.len() + 128, "<reduce_aggs>");
                        e.insert("value_as_string".into(), J::String(t));
                    }
                }
            }
            _ => {}
        }
    }
    for k in NUMBER_KEYS {
        let ks = format!("{k}_as_string");
        if o.contains_key(&ks) {
            continue;
        }
        if let Some(t) = o.get(*k).and_then(|v| format_number(f, v, false)) {
            o.insert(ks, J::String(t));
        }
    }
    if let Some(J::Object(b)) = o.get("std_deviation_bounds") {
        let m: Map<String, J> = b
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), J::String(format_number(f, v, false)?))))
            .collect();
        if !m.is_empty() {
            o.insert("std_deviation_bounds_as_string".into(), J::Object(m));
        }
    }
}

/// The aggregations that take numbers refuse an `ip` field, as Elasticsearch does.
#[cold]
#[inline(never)]
fn ip_field_check(d: &AggDef, f: &FieldDef) -> EsResult<()> {
    let name = match &d.kind {
        Kind::Metric {
            kind: MetricKind::ValueCount,
            missing,
            ..
        } => {
            // the value documents without one count as must be an address
            if let Some(m) = missing {
                crate::ip::value_addr(m).map_err(EsError::illegal)?;
            }
            return Ok(());
        }
        _ => match of_numbers(d) {
            Some(name) => name,
            None => return Ok(()),
        },
    };
    Err(crate::ip::no_such_agg(&f.path, name))
}

/// The name of an aggregation that computes with the numbers of a field (`None`: it does not).
fn of_numbers(d: &AggDef) -> Option<&'static str> {
    Some(match &d.kind {
        Kind::Metric {
            kind: MetricKind::ValueCount,
            ..
        } => return None,
        Kind::Percentiles { shape, ranks, .. } => match shape {
            PctShape::Mad => "median_absolute_deviation",
            PctShape::Boxplot => "boxplot",
            _ if *ranks => "percentile_ranks",
            _ => "percentiles",
        },
        Kind::Metric { .. } | Kind::ExtStats { .. } | Kind::Histogram { .. } | Kind::Range { .. } => agg_name(d),
        _ => return None,
    })
}

/// Refuses a field of a type an aggregation over numbers does not take.
fn numbers_check(d: &AggDef, f: &FieldDef) -> EsResult<()> {
    let Some(name) = of_numbers(d) else { return Ok(()) };
    let refused = match f.ty {
        FType::Keyword { .. } => true,
        FType::Boolean => matches!(name, "median_absolute_deviation" | "boxplot" | "date_histogram"),
        FType::Date { .. } => matches!(name, "median_absolute_deviation" | "boxplot"),
        _ => false,
    };
    match refused {
        true => Err(EsError::illegal(format!(
            "Field [{}] of type [{}] is not supported for aggregation [{name}]",
            f.path,
            f.type_name()
        ))),
        false => Ok(()),
    }
}

/// Aggregations over `version` fields: those that count or group by the stored keys, which print them
/// back as versions; numeric ones are refused as Elasticsearch refuses them, the others as not implemented.
fn version_field_check(d: &AggDef, f: &FieldDef) -> EsResult<()> {
    let numeric = match &d.kind {
        Kind::Terms { .. } | Kind::Cardinality { .. } | Kind::Missing { .. } => return Ok(()),
        Kind::Metric {
            kind: MetricKind::ValueCount,
            missing: None,
            ..
        } => return Ok(()),
        Kind::Metric { kind, .. } => Some(match kind {
            MetricKind::Sum => "sum",
            MetricKind::Min => "min",
            MetricKind::Max => "max",
            MetricKind::Avg => "avg",
            MetricKind::Stats => "stats",
            MetricKind::ValueCount => "value_count",
        }),
        Kind::ExtStats { .. } => Some("extended_stats"),
        Kind::Histogram { .. } => Some("histogram"),
        Kind::Range { .. } => Some("range"),
        _ => None,
    };
    Err(match numeric {
        Some(name) => EsError::illegal(format!(
            "Field [{}] of type [version] is not supported for aggregation [{name}]",
            f.path
        )),
        None => EsError::unsupported(format!("aggregation [{}] on the [version] field [{}]", d.name, f.path)),
    })
}

/// The value of an `ip_range` / `ip_prefix` aggregation's field in a row, with the values a multi-valued row
/// has besides the first: stored keys, ascending.
fn ip_row_keys<'a>(p: &'a Prep, row: u32, missing: &'a Option<J>) -> (Option<&'a str>, Vec<&'a str>) {
    let dv = p.dv.as_deref();
    let Some(first) = dv.and_then(|dv| dv.str(row as usize)) else {
        return (missing.as_ref().and_then(|m| m.as_str()), Vec::new());
    };
    let mut rest = Vec::new();
    if let (Some(m), Some(Dv::K { dict, .. })) = (&p.multi, dv.map(Dv::whole)) {
        if let crate::index::MvVals::K(codes) = m.vals() {
            rest.extend(
                m.range(row)
                    .filter_map(|i| dict.get(codes.get(i) as usize).map(|s| &**s)),
            );
        }
    }
    (Some(first), rest)
}

/// The key of the network an address belongs to: its masked bytes in hex — all 16 for IPv6, otherwise the
/// last 4 (of any address, as Elasticsearch takes them).
fn ip_network(key: &str, prefix_length: u32, is_ipv6: bool) -> Option<String> {
    let a = u128::from_be_bytes(crate::ip::key_addr(key)?);
    Some(if is_ipv6 {
        let mask = u128::MAX.checked_shl(128 - prefix_length).unwrap_or(0);
        format!("{:032x}", a & mask)
    } else {
        let mask = u32::MAX.checked_shl(32 - prefix_length).unwrap_or(0);
        format!("{:08x}", a as u32 & mask)
    })
}

#[derive(Clone, Debug)]
pub struct AggDef {
    pub name: String,
    pub kind: Kind,
    pub subs: Vec<AggDef>,
    /// `format` of the aggregation: how the dates it reports are printed, where the kind has no format of
    /// its own
    pub format: Option<String>,
    /// `meta`: printed first in the result, in the order of the Java map Elasticsearch reads it into
    pub meta: Option<J>,
}

/// The `missing` number of a value source.
fn number_of(v: Option<&J>) -> EsResult<Option<f64>> {
    match v {
        None | Some(J::Null) => Ok(None),
        Some(m) => Ok(crate::util_fmt::json_double(&missing_number(
            m,
            Some(&FType::Double),
            None,
        )?)),
    }
}

fn field_of(v: &J, agg: &str) -> EsResult<String> {
    v.get("field")
        .and_then(|f| f.as_str())
        .map(String::from)
        .ok_or_else(|| match v.get("script") {
            Some(_) => EsError::unsupported(format!("scripts in [{agg}] aggregations")),
            None => EsError::request("Required one of fields [field, script], but none were specified."),
        })
}

fn parse_order(v: Option<&J>) -> EsResult<Vec<(OrderKey, bool)>> {
    let one = |m: &Map<String, J>| -> EsResult<Vec<(OrderKey, bool)>> {
        m.iter()
            .map(|(k, d)| {
                let desc = d.as_str().is_some_and(|s| s.eq_ignore_ascii_case("desc"));
                Ok((
                    match k.as_str() {
                        "_count" => OrderKey::Count,
                        "_key" | "_term" => OrderKey::Key,
                        p => OrderKey::Path(p.to_string()),
                    },
                    desc,
                ))
            })
            .collect()
    };
    let order = match v {
        None => vec![(OrderKey::Count, true)],
        Some(J::Object(m)) => one(m)?,
        Some(J::Array(a)) => {
            let mut out = Vec::new();
            for x in a {
                if let Some(m) = x.as_object() {
                    out.extend(one(m)?);
                }
            }
            out
        }
        _ => return Err(EsError::parsing("[order] malformed")),
    };
    if order.is_empty() {
        return Err(EsError::parsing("Must specify at least one field for [order]"));
    }
    Ok(each_criterion(order, |(k, _)| k.clone()))
}

/// A list of sort criteria without those that decide nothing: two rows a criterion was asked about are equal by it
/// when it comes again.
fn each_criterion<T, K: std::hash::Hash + Eq>(list: Vec<T>, by: impl Fn(&T) -> K) -> Vec<T> {
    let mut seen = std::collections::HashSet::new();
    list.into_iter().filter(|c| seen.insert(by(c))).collect()
}

/// The `order` of every bucket aggregation names sub-aggregations that can order buckets; checked where the
/// aggregations are built on a shard, as Elasticsearch does.
fn check_orders(defs: &[AggDef], index: &str) -> EsResult<()> {
    for d in defs {
        let order: &[(OrderKey, bool)] = match &d.kind {
            Kind::Terms { order, .. } | Kind::MultiTerms { order, .. } => order,
            Kind::Histogram { order: Some(o), .. } => o,
            _ => &[],
        };
        for (k, _) in order {
            if let OrderKey::Path(path) = k {
                check_order_path(&d.subs, path, index)?;
            }
        }
        check_orders(&d.subs, index)?;
    }
    Ok(())
}

/// Whether buckets can be ordered by `path`, a way through aggregations of one bucket to one of those or to a metric:
/// the refusals of Elasticsearch, those it makes on a shard and those it makes when it brings the shards together.
fn check_order_path(subs: &[AggDef], path: &str, index: &str) -> EsResult<()> {
    let bad = |why: String| {
        let mut e = EsError::illegal(format!("Invalid aggregation order path [{path}]. {why}"));
        e.extra = vec![(
            "caused_by".into(),
            json!({"type": "illegal_argument_exception", "reason": why}),
        )];
        Err(EsError::reduce_failure(e))
    };
    let mut subs = subs;
    let mut steps = path.split('>').peekable();
    while let Some(step) = steps.next() {
        let (name, key) = order_step(step, steps.peek().is_none());
        crate::util::paced(1 + subs.len());
        let Some(sub) = subs.iter().find(|s| s.name == name && !is_pipeline(&s.kind)) else {
            return bad(format!("Cannot find aggregation named [{name}]"));
        };
        if let Some(next) = steps.peek() {
            if single_bucket(&sub.kind).is_none() {
                let (next, _) = order_step(next, true);
                return bad(format!(
                    "Can't sort by a descendant of a [{}] aggregation [{next}]",
                    order_name(sub)
                ));
            }
            subs = &sub.subs;
            continue;
        }
        if single_bucket(&sub.kind).is_some() {
            return match key {
                None | Some("doc_count") => Ok(()),
                Some(k) => bad(format!(
                    "Unknown value key [{k}] for single-bucket aggregation [{name}]. Either use [doc_count] as key or \
                     drop the key all together."
                )),
            };
        }
        let missing = || bad("Missing value key in [null] which refers to a multi-value metric aggregation".into());
        let one_of = |known: &[&str], class: &str| match key {
            None => missing(),
            Some(k) if known.contains(&k) => Ok(()),
            Some(k) => bad(format!("No enum constant org.elasticsearch.{class}.{k}")),
        };
        return match &sub.kind {
            Kind::Metric {
                kind: MetricKind::Stats,
                ..
            } => one_of(
                &["count", "min", "max", "avg", "sum"],
                "search.aggregations.metrics.InternalStats.Metrics",
            ),
            Kind::ExtStats { .. } => one_of(
                &[
                    "count",
                    "min",
                    "max",
                    "avg",
                    "sum",
                    "sum_of_squares",
                    "variance",
                    "variance_population",
                    "variance_sampling",
                    "std_deviation",
                    "std_deviation_population",
                    "std_deviation_sampling",
                    "std_upper",
                    "std_lower",
                    "std_upper_population",
                    "std_lower_population",
                    "std_upper_sampling",
                    "std_lower_sampling",
                ],
                "search.aggregations.metrics.InternalExtendedStats.Metrics",
            ),
            Kind::Percentiles {
                shape: PctShape::Boxplot,
                ..
            } => match key {
                None => missing(),
                Some(k) if BOXPLOT.contains(&k.to_lowercase().as_str()) => Ok(()),
                Some(k) => bad(format!(
                    "No enum constant org.elasticsearch.xpack.analytics.boxplot.InternalBoxplot.Metrics.{}",
                    k.to_uppercase()
                )),
            },
            Kind::Percentiles {
                shape: PctShape::Percentiles,
                ..
            } => match key {
                None => missing(),
                Some(k) if k.parse::<f64>().is_ok() => Ok(()),
                Some(k) => {
                    let why = format!("For input string: \"{k}\"");
                    let mut e = EsError::illegal(format!("Invalid aggregation order path [{path}]. {why}"));
                    e.extra = vec![(
                        "caused_by".into(),
                        json!({"type": "number_format_exception", "reason": why}),
                    )];
                    Err(EsError::reduce_failure(e))
                }
            },
            Kind::X(x) if matches!(&**x, ext::XDef::TopMetrics { .. }) => match &**x {
                ext::XDef::TopMetrics { metrics, .. } if metrics.iter().any(|m| Some(m.as_str()) == key) => Ok(()),
                _ => bad(format!("unknown metric [{}]", key.unwrap_or("null"))),
            },
            kind if ordered_by_one(kind) => match key {
                None | Some("value") => Ok(()),
                Some(k) => bad(format!(
                    "Unknown value key [{k}] for single-value metric aggregation [{name}]. Either use [value] as key or \
                     drop the key all together"
                )),
            },
            kind if matches!(kind, Kind::TopHits { .. }) || agg_name(sub) == "scripted_metric" => {
                let e = EsError::new(
                    400,
                    "invalid_path",
                    format!(
                        "Invalid aggregation order path [{path}]. Buckets can only be sorted on a sub-aggregator path \
                         that is built out of zero or more single-bucket aggregations within the path and a final \
                         single-bucket or a metrics aggregation at the path end."
                    ),
                );
                Err(EsError::shard_failure(e, index))
            }
            _ => bad(format!("Can't sort a [{}] aggregation [{name}]", order_name(sub))),
        };
    }
    Ok(())
}

/// What a `boxplot` can be ordered by.
const BOXPLOT: [&str; 7] = ["min", "max", "q1", "q2", "q3", "lower", "upper"];

/// A step of a path to order by: the name of an aggregation and the key of its value (`name.key`, `name[key]`).
/// Only the `last` of them has a key.
fn order_step(step: &str, last: bool) -> (&str, Option<&str>) {
    // (a name may have points: the key is what stands last)
    let cut = match step.strip_suffix(']') {
        _ if !last => None,
        Some(s) => s.rsplit_once('['),
        None => step.rsplit_once('.'),
    };
    cut.map_or((step, None), |(name, key)| (name, Some(key)))
}

/// The metrics of one value.
fn ordered_by_one(kind: &Kind) -> bool {
    match kind {
        Kind::Metric { .. } | Kind::Cardinality { .. } => true,
        Kind::Percentiles { shape, .. } => matches!(shape, PctShape::Mad),
        Kind::Nums { op, .. } => matches!(op, NumsOp::WeightedAvg | NumsOp::TTest(..)),
        Kind::X(x) => x.type_name() == "rate",
        _ => false,
    }
}

/// The name of an aggregation in the refusals of an order. (Those of terms are named by their values.)
fn order_name(d: &AggDef) -> &'static str {
    match &d.kind {
        Kind::Terms { .. } => "sterms",
        _ => rsampler::sampling_type(d).0,
    }
}

/// `FiltersAggregationBuilder.parse`
/// A list of ranges or filters, each of which is a bucket: more than a response may have are refused here, before
/// every bucket above has a copy of them.
fn fits_buckets(n: usize) -> EsResult<()> {
    if n > limits::max_buckets() {
        return Err(limits::too_many_buckets(limits::max_buckets()));
    }
    Ok(())
}

fn parse_filters(name: &str, v: &J) -> EsResult<Kind> {
    let (mut named, mut keyed): (Vec<(String, Q)>, bool) = (Vec::new(), false);
    let (mut other, mut other_key, mut as_keys) = (None, None, None);
    for (key, x) in v.as_object().into_iter().flatten() {
        match (key.as_str(), x) {
            ("other_bucket", J::Bool(b)) => other = Some(*b),
            ("keyed", J::Bool(b)) => as_keys = Some(*b),
            ("other_bucket_key", J::String(s)) => other_key = Some(s.clone()),
            ("filters", J::Object(m)) => {
                keyed = true;
                for (n, q) in m {
                    named.push((n.clone(), query::parse(q)?));
                }
            }
            ("filters", J::Array(a)) => {
                for (i, q) in a.iter().enumerate() {
                    named.push((i.to_string(), query::parse(q)?));
                }
            }
            _ => {
                let token = crate::vectors::token_name(x);
                return Err(EsError::parsing(format!("Unknown key for a {token} in [{name}]: [{key}].")).at_value(key));
            }
        }
    }
    if named.is_empty() {
        return Err(EsError::request("[filters] cannot be empty."));
    }
    // "internally we want to have a fixed order of filters, regardless of the order of the filters in the request"
    if keyed {
        named.sort_by(|a, b| utf16_cmp(&a.0, &b.0));
    }
    // (a key alone asks for the bucket)
    if other.unwrap_or(other_key.is_some()) {
        let rest = Q::Bool {
            must: vec![],
            filter: vec![],
            should: vec![],
            must_not: named.iter().map(|(_, q)| q.clone()).collect(),
            msm: None,
            boost: 1.0,
        };
        named.push((other_key.unwrap_or_else(|| "_other_".into()), rest));
    }
    fits_buckets(named.len())?;
    Ok(Kind::Filters {
        named,
        keyed,
        listed: keyed && as_keys == Some(false),
        adjacency: None,
    })
}

/// The aggregation types Elasticsearch 9.5 registers (`SearchModule` and its plugins): the candidates of
/// "did you mean".
const AGG_TYPES: &[&str] = &[
    "adjacency_matrix",
    "auto_date_histogram",
    "avg",
    "avg_bucket",
    "boxplot",
    "bucket_correlation",
    "bucket_count_ks_test",
    "bucket_script",
    "bucket_selector",
    "bucket_sort",
    "cardinality",
    "cartesian_bounds",
    "cartesian_centroid",
    "categorize_text",
    "change_point",
    "children",
    "composite",
    "counted_terms",
    "cumulative_cardinality",
    "cumulative_sum",
    "date_histogram",
    "date_range",
    "derivative",
    "diversified_sampler",
    "extended_stats",
    "extended_stats_bucket",
    "filter",
    "filters",
    "frequent_item_sets",
    "frequent_items",
    "geo_bounds",
    "geo_centroid",
    "geo_distance",
    "geo_line",
    "geohash_grid",
    "geohex_grid",
    "geotile_grid",
    "global",
    "histogram",
    "inference",
    "ip_prefix",
    "ip_range",
    "matrix_stats",
    "max",
    "max_bucket",
    "median_absolute_deviation",
    "min",
    "min_bucket",
    "missing",
    "moving_fn",
    "moving_percentiles",
    "multi_terms",
    "nested",
    "normalize",
    "parent",
    "percentile_ranks",
    "percentiles",
    "percentiles_bucket",
    "random_sampler",
    "range",
    "rare_terms",
    "rate",
    "reverse_nested",
    "sampler",
    "scripted_metric",
    "serial_diff",
    "significant_terms",
    "significant_text",
    "stats",
    "stats_bucket",
    "string_stats",
    "sum",
    "sum_bucket",
    "t_test",
    "terms",
    "time_series",
    "top_hits",
    "top_metrics",
    "value_count",
    "variable_width_histogram",
    "weighted_avg",
];

/// Whether there is an aggregation of this type in Elasticsearch.
pub(crate) fn is_kind(name: &str) -> bool {
    AGG_TYPES.contains(&name)
}

/// The error of an aggregation type this server does not have.
fn unknown_type(agg: &str, name: &str) -> EsError {
    if AGG_TYPES.contains(&name) {
        return EsError::unsupported(format!("aggregation type [{name}]"));
    }
    let hint = query::did_you_mean(name, AGG_TYPES);
    let mut e = EsError::parsing(format!("Unknown aggregation type [{name}]{hint}"));
    e.extra.push((
        "caused_by".into(),
        json!({"type": "named_object_not_found_exception", "reason": format!("[{{pos}}] unknown field [{name}]")}),
    ));
    e.at_value(&format!("{agg}\0{name}"))
}

/// Takes the instant of every `now` in the bounds of ranges and histograms, once for all the shards and the reduce that
/// read the aggregations `spec`.
pub fn pin_now(spec: &mut J, now: i64) {
    let pin = |v: Option<&mut J>| {
        if let Some(v) = v {
            if let Some(s) = v.as_str().and_then(|s| crate::datemath::pin(s, now)) {
                *v = J::String(s);
            }
        }
    };
    for (_, body) in spec.as_object_mut().into_iter().flatten() {
        for (kind, v) in body.as_object_mut().into_iter().flatten() {
            match kind.as_str() {
                "aggs" | "aggregations" => pin_now(v, now),
                "range" | "date_range" => {
                    let ranges = v.get_mut("ranges").and_then(J::as_array_mut);
                    for r in ranges.into_iter().flatten().filter(|r| r.is_object()) {
                        pin(r.get_mut("from"));
                        pin(r.get_mut("to"));
                    }
                }
                "date_histogram" => {
                    for bounds in ["extended_bounds", "hard_bounds"] {
                        if let Some(b) = v.get_mut(bounds).filter(|b| b.is_object()) {
                            pin(b.get_mut("min"));
                            pin(b.get_mut("max"));
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

pub fn parse(spec: &J) -> EsResult<Vec<AggDef>> {
    let m = spec
        .as_object()
        .ok_or_else(|| EsError::parsing("aggregations must be an object"))?;
    let mut out = Vec::new();
    for (name, body) in m {
        let ranges = |v: &J| v.get("ranges").and_then(|r| r.as_array()).map_or(0, Vec::len);
        fits_buckets(
            body.as_object()
                .into_iter()
                .flatten()
                .map(|(_, v)| ranges(v))
                .max()
                .unwrap_or(0),
        )?;
        let b = body.as_object().ok_or_else(|| {
            let token = crate::vectors::token_name(body);
            EsError::parsing(format!(
                "Aggregation definition for [{name} starts with a [{token}], expected a [START_OBJECT]."
            ))
            .at_value(name)
        })?;
        for (k, v) in b {
            if !v.is_object() {
                let token = crate::vectors::token_name(v);
                return Err(EsError::parsing(format!(
                    "Expected [START_OBJECT] under [{k}], but got a [{token}] in [{name}]"
                ))
                .at_value(k));
            }
        }
        if name.is_empty() || name.contains(['[', ']', '>']) {
            return Err(EsError::parsing(format!(
                "Invalid aggregation name [{name}]. Aggregation names can contain any character except '[', ']', and '>'"
            ))
            .at_value(name));
        }
        let subs = match (b.get("aggs"), b.get("aggregations")) {
            (Some(_), Some(_)) => {
                return Err(
                    EsError::parsing(format!("Found two sub aggregation definitions under [{name}]")).at_value(name),
                )
            }
            (Some(s), None) | (None, Some(s)) => parse(s)?,
            (None, None) => vec![],
        };
        if let Some(g) = subs.iter().find(|s| matches!(s.kind, Kind::Global(_))) {
            return Err(EsError::new(
                400,
                "aggregation_initialization_exception",
                format!("Aggregator [{}] of type [global] cannot accept sub-aggregations of its parents: a global aggregation can only be at the top level", g.name),
            ));
        }
        let mut kind = None;
        let mut first = "";
        for (k, v) in b {
            if matches!(k.as_str(), "aggs" | "aggregations" | "meta") {
                continue;
            }
            let v = &*params::read(k, name, v)?;
            if kind.is_some() {
                return Err(EsError::parsing(format!(
                    "Found two aggregation type definitions in [{name}]: [{first}] and [{k}]"
                ))
                .at_value(k));
            }
            first = k;
            let num = |key: &str| v.get(key).and_then(|x| x.as_u64());
            let flag = |key: &str, default: bool| v.get(key).and_then(|x| x.as_bool()).unwrap_or(default);
            if let Some(p) = crate::pipeline::parse(k, v)? {
                kind = Some(Kind::Pipe(Arc::new(p)));
                continue;
            }
            kind = Some(match k.as_str() {
                "global" => {
                    let seen = v.get(SEEN_THROUGH).map(query::parse).transpose()?;
                    if v.as_object().is_some_and(|o| o.keys().any(|k| k != SEEN_THROUGH)) {
                        return Err(EsError::parsing(format!(
                            "Unexpected token in [{name}]: [global] takes no parameters"
                        )));
                    }
                    Kind::Global(seen)
                }
                "nested" => Kind::Nested {
                    path: v
                        .get("path")
                        .and_then(|p| p.as_str())
                        .ok_or_else(|| {
                            EsError::parsing(format!("Missing [path] field for nested aggregation [{name}]"))
                        })?
                        .to_string(),
                },
                "reverse_nested" => Kind::ReverseNested {
                    path: v.get("path").and_then(|p| p.as_str()).map(String::from),
                },
                "terms" => Kind::Terms {
                    field: field_of(v, k)?,
                    size: num("size").unwrap_or(10) as usize,
                    shard_size: num("shard_size").map(|x| x as usize),
                    min_doc_count: num("min_doc_count").unwrap_or(1),
                    order: parse_order(v.get("order"))?,
                    missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                    filter: TermFilter::parse(v)?,
                    show_error: flag("show_term_doc_count_error", false),
                },
                "sum" | "min" | "max" | "avg" | "stats" | "value_count" => Kind::Metric {
                    kind: match k.as_str() {
                        "sum" => MetricKind::Sum,
                        "min" => MetricKind::Min,
                        "max" => MetricKind::Max,
                        "avg" => MetricKind::Avg,
                        "stats" => MetricKind::Stats,
                        _ => MetricKind::ValueCount,
                    },
                    field: field_of(v, k)?,
                    missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                },
                "cardinality" => {
                    let threshold = match v.get("precision_threshold") {
                        None | Some(J::Null) => 3000,
                        Some(x) => x.as_u64().or_else(|| x.as_str().and_then(|s| s.trim().parse().ok())).ok_or_else(|| {
                            let mut e = EsError::x_content("[cardinality] failed to parse field [precision_threshold]");
                            e.extra = vec![(
                                "caused_by".into(),
                                json!({"type": "illegal_argument_exception", "reason": format!(
                                    "[precisionThreshold] must be greater than or equal to 0. Found [{x}] in [{name}]"
                                )}),
                            )];
                            e
                        })?,
                    };
                    if let Some(hint) = v.get("execution_hint").and_then(|x| x.as_str()) {
                        let known = [
                            "global_ordinals",
                            "segment_ordinals",
                            "direct",
                            "save_memory_heuristic",
                            "save_time_heuristic",
                        ];
                        if !known.contains(&hint) {
                            return Err(EsError::illegal(format!(
                                "Invalid execution mode for cardinality aggregation.  Got [{hint}]expected one of \
                                 [global_ordinal, segment_ordinal, direct]"
                            )));
                        }
                    }
                    Kind::Cardinality {
                        field: field_of(v, k)?,
                        precision: crate::hll::precision_from_threshold(threshold.min(40_000)),
                        ip: false,
                        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                    }
                }
                "extended_stats" => {
                    let sigma = v.get("sigma").and_then(|x| x.as_f64()).unwrap_or(2.0);
                    if sigma < 0.0 {
                        return Err(EsError::illegal(format!(
                            "[sigma] must be greater than or equal to 0. Found [{}] in [{name}]",
                            crate::util_fmt::java_double_string(sigma)
                        )));
                    }
                    Kind::ExtStats {
                        field: field_of(v, k)?,
                        sigma,
                        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                    }
                }
                "percentiles" | "percentile_ranks" => {
                    let ranks = k == "percentile_ranks";
                    if v.get("hdr").is_some() {
                        return Err(EsError::unsupported(format!("[{k}] with the hdr method")));
                    }
                    let list = |key: &str| -> EsResult<Option<Vec<f64>>> {
                        match v.get(key) {
                            None => Ok(None),
                            Some(J::Array(a)) => a
                                .iter()
                                .map(|x| {
                                    x.as_f64()
                                        .ok_or_else(|| EsError::parsing(format!("[{key}] must be numbers in [{name}]")))
                                })
                                .collect::<EsResult<Vec<f64>>>()
                                .map(Some),
                            Some(_) => Err(EsError::parsing(format!("[{key}] must be an array in [{name}]"))),
                        }
                    };
                    let mut points = if ranks {
                        list("values")?
                            .filter(|p| !p.is_empty())
                            .ok_or_else(|| EsError::illegal(format!("[values] must not be an empty array: [{name}]")))?
                    } else {
                        let p = list("percents")?.unwrap_or_else(|| vec![1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0]);
                        if p.is_empty() {
                            return Err(EsError::illegal(format!(
                                "[percents] must not be an empty array: [{name}]"
                            )));
                        }
                        if let Some(bad) = p.iter().find(|x| !(0.0..=100.0).contains(*x)) {
                            return Err(EsError::illegal(format!(
                                "percent must be in [0,100], got [{}]: [{name}]",
                                crate::util_fmt::java_double_string(*bad)
                            )));
                        }
                        p
                    };
                    points.sort_by(f64::total_cmp);
                    if points.len() > limits::max_buckets() {
                        return Err(EsError::illegal(format!(
                            "[{name}] asks for [{}] values: the most is [{}]",
                            points.len(),
                            limits::max_buckets()
                        )));
                    }
                    Kind::Percentiles {
                        field: field_of(v, k)?,
                        points,
                        ranks,
                        keyed: v.get("keyed").and_then(|x| x.as_bool()).unwrap_or(true),
                        compression: v
                            .get("tdigest")
                            .and_then(|t| t.get("compression"))
                            .and_then(|x| x.as_f64())
                            .unwrap_or(crate::aggmath::DEFAULT_COMPRESSION),
                        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                        shape: PctShape::Percentiles,
                    }
                }
                "missing" => Kind::Missing {
                    field: field_of(v, k)?,
                    never: v.get("missing").is_some_and(|m| !m.is_null()),
                },
                "median_absolute_deviation" | "boxplot" => Kind::Percentiles {
                    field: field_of(v, k)?,
                    points: vec![],
                    ranks: false,
                    keyed: false,
                    compression: v
                        .get("compression")
                        .and_then(|x| x.as_f64())
                        .unwrap_or(if k == "boxplot" { 100.0 } else { 1000.0 }),
                    missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                    shape: if k == "boxplot" {
                        PctShape::Boxplot
                    } else {
                        PctShape::Mad
                    },
                },
                "weighted_avg" => {
                    let part = |key: &str| -> EsResult<(String, Option<f64>)> {
                        let o = v
                            .get(key)
                            .ok_or_else(|| EsError::parsing(format!("[weighted_avg] requires [{key}] in [{name}]")))?;
                        Ok((
                            o.get("field")
                                .and_then(|f| f.as_str())
                                .ok_or_else(|| EsError::parsing(format!("[weighted_avg] [{key}] requires [field]")))?
                                .to_string(),
                            number_of(o.get("missing"))?,
                        ))
                    };
                    let (value, weight) = (part("value")?, part("weight")?);
                    Kind::Nums {
                        op: NumsOp::WeightedAvg,
                        fields: vec![value.0, weight.0],
                        missing: vec![value.1, weight.1],
                        wrap: false,
                        filters: vec![],
                    }
                }
                "geo_bounds" | "geo_centroid" => Kind::Nums {
                    op: if k == "geo_bounds" {
                        NumsOp::GeoBounds
                    } else {
                        NumsOp::GeoCentroid
                    },
                    fields: vec![field_of(v, k)?],
                    missing: vec![None, None],
                    wrap: v.get("wrap_longitude").and_then(|x| x.as_bool()).unwrap_or(true),
                    filters: vec![],
                },
                "t_test" => {
                    let kind = match v.get("type").map(|t| t.as_str()) {
                        None | Some(Some("heteroscedastic")) => 2,
                        Some(Some("homoscedastic")) => 1,
                        Some(Some("paired")) => 0,
                        Some(t) => {
                            return Err(EsError::illegal(format!(
                                "Unknown TTestType [{}]",
                                t.unwrap_or_default()
                            )))
                        }
                    };
                    let tails = match v.get("tails") {
                        None => 2,
                        Some(t) if t.as_i64() == Some(1) || t.as_i64() == Some(2) => t.as_i64().unwrap_or(2) as u8,
                        Some(t) => {
                            let mut e = EsError::new(
                                400,
                                "x_content_parse_exception",
                                "[t_test] failed to parse field [tails]",
                            );
                            e.extra.push((
                                "caused_by".into(),
                                json!({"type": "illegal_argument_exception",
                                    "reason": format!("[tails] must be 1 or 2. Found [{t}] in [{name}]")}),
                            ));
                            return Err(e);
                        }
                    };
                    let mut fields = Vec::new();
                    let mut missing = Vec::new();
                    let mut filters = Vec::new();
                    for key in ["a", "b"] {
                        let o = v
                            .get(key)
                            .ok_or_else(|| EsError::parsing(format!("[t_test] requires [{key}] in [{name}]")))?;
                        fields.push(
                            o.get("field")
                                .and_then(|f| f.as_str())
                                .ok_or_else(|| EsError::parsing(format!("[t_test] [{key}] requires [field]")))?
                                .to_string(),
                        );
                        missing.push(number_of(o.get("missing"))?);
                        filters.push(match o.get("filter") {
                            Some(f) if kind == 0 => {
                                let _ = f;
                                return Err(EsError::illegal("Paired t-test doesn't support filters"));
                            }
                            Some(f) => Some(query::parse(f)?),
                            None => None,
                        });
                    }
                    Kind::Nums {
                        op: NumsOp::TTest(kind, tails),
                        fields,
                        missing,
                        wrap: false,
                        filters,
                    }
                }
                "multi_terms" => {
                    let list = v
                        .get("terms")
                        .and_then(|x| x.as_array())
                        .filter(|a| a.len() >= 2)
                        .ok_or_else(|| {
                            EsError::illegal(format!(
                                "The [terms] parameter in the aggregation [{name}] must be present and have at least 2 fields or scripts."
                            ))
                        })?;
                    fits_sources(k, name, list.len())?;
                    let mut sources = Vec::with_capacity(list.len());
                    for (i, t) in list.iter().enumerate() {
                        sources.push(CompSource {
                            name: i.to_string(),
                            calendar: None,
                            field: field_of(t, k)?,
                            kind: CompKind::Terms,
                            desc: false,
                            missing_bucket: false,
                            ip: false,
                            version: false,
                            boolean: false,
                            missing: t.get("missing").filter(|m| !m.is_null()).cloned(),
                            missing_order: MissingOrder::Default,
                            format: t
                                .get("format")
                                .and_then(|f| f.as_str())
                                .map(|f| -> EsResult<_> {
                                    Ok((f.to_string(), time_zone(t)?.unwrap_or(crate::tz::Zone::UTC)))
                                })
                                .transpose()?,
                            after_key: Default::default(),
                        });
                    }
                    Kind::MultiTerms {
                        sources,
                        size: num("size").unwrap_or(10) as usize,
                        shard_size: num("shard_size").map(|x| x as usize),
                        min_doc_count: num("min_doc_count").unwrap_or(1),
                        order: parse_order(v.get("order"))?,
                        show_error: flag("show_term_doc_count_error", false),
                    }
                }
                "filter" => Kind::Filter(query::parse(v)?),
                "filters" => parse_filters(name, v)?,
                "adjacency_matrix" => {
                    // ES `AdjacencyMatrixAggregator`: the filters sorted by name, then the intersection of every
                    // pair `i < j` keyed `name_i + separator + name_j`
                    // (`AdjacencyMatrixAggregationBuilder.PARSER`, an `ObjectParser`: `separator` a string,
                    // `filters` named objects that refuse the array form; `checkConsistency` after it)
                    const AM: &str = "adjacency_matrix";
                    let wrong_type = |key: &str, x: &J| {
                        EsError::x_content(format!(
                            "[{{pos}}] [{AM}] {key} doesn't support values of type: {}",
                            crate::vectors::token_name(x)
                        ))
                        .at_value(key)
                    };
                    let mut sep = "&".to_string();
                    let mut m: Option<&Map<String, J>> = None;
                    for (key, x) in v.as_object().into_iter().flat_map(|o| o.iter()) {
                        match (key.as_str(), x) {
                            ("separator", J::String(x)) => sep = x.clone(),
                            ("separator", x) => return Err(wrong_type(key, x)),
                            ("filters", J::Object(o)) => m = Some(o),
                            ("filters", J::Array(_)) => {
                                let mut e =
                                    EsError::x_content(format!("[{{pos}}] [{AM}] failed to parse field [filters]"));
                                e.extra = vec![(
                                    "caused_by".into(),
                                    json!({"type": "illegal_argument_exception",
                                        "reason": "[filters] doesn't support arrays. Use a single object with multiple fields."}),
                                )];
                                return Err(e.at_value(key));
                            }
                            ("filters", x) => return Err(wrong_type(key, x)),
                            _ => {
                                return Err(
                                    EsError::x_content(format!("[{{pos}}] [{AM}] unknown field [{key}]")).at_key(key)
                                )
                            }
                        }
                    }
                    let Some(m) = m.filter(|m| !m.is_empty()) else {
                        // (thrown by the parser: the request fails, not its shards)
                        let mut e = EsError::new(
                            500,
                            "illegal_state_exception",
                            format!("[{name}] is missing : filters parameter"),
                        );
                        e.at_request = true;
                        return Err(e);
                    };
                    if m.len() > limits::MAX_CLAUSE_COUNT {
                        return Err(EsError::illegal(format!(
                            "Number of filters is too large, must be less than or equal to: [{}] but was [{}]. This limit can be set by changing the [indices.query.bool.max_clause_count] setting.",
                            limits::MAX_CLAUSE_COUNT,
                            m.len()
                        )));
                    }
                    // (every pair is a bucket until the shard is done, those without documents too)
                    const MOST: usize = limits::MAX_SHARD_HISTOGRAM_BUCKETS / 4;
                    if m.len() * m.len() / 2 > MOST {
                        let mut e = limits::too_many_buckets(MOST);
                        e.reason = format!(
                            "Trying to create too many buckets. [{}] filters of [{name}] make [{}] pairs, and this server keeps at most [{MOST}] of them, whatever [search.max_buckets] says.",
                            m.len(),
                            m.len() * (m.len() - 1) / 2
                        );
                        return Err(e);
                    }
                    let mut singles: Vec<(String, Q)> = m
                        .iter()
                        .map(|(n, q)| Ok((n.clone(), query::parse(q)?)))
                        .collect::<EsResult<_>>()?;
                    // (`Comparator.comparing(KeyedFilter::key)`: Java strings compare by UTF-16 units)
                    singles.sort_by(|a, b| utf16_cmp(&a.0, &b.0));
                    // (a pair gets its name when its bucket is rendered: all names may be far longer than the request)
                    let pairs = singles.len() * (singles.len() - 1) / 2;
                    let mut named = singles;
                    named.resize_with(named.len() + pairs, || (String::new(), Q::MatchNone));
                    Kind::Filters {
                        named,
                        keyed: true,
                        listed: false,
                        adjacency: Some(sep),
                    }
                }
                "histogram" | "date_histogram" => {
                    let date = k == "date_histogram";
                    let calendar = calendar_of(v).filter(|_| date);
                    let (interval, months, cal_offset) = match date {
                        true => date_interval(v)?,
                        false => {
                            let given = v.get("interval").and_then(|x| match x {
                                J::String(s) => params::number_text(s).ok(),
                                x => x.as_f64(),
                            });
                            (given.unwrap_or(0.0), 0, 0.0)
                        }
                    };
                    if interval.is_nan() || interval <= 0.0 {
                        return Err(EsError::illegal(match date {
                            true => "Zero or negative time interval not supported".to_string(),
                            false => format!("[interval] must be >0 for histogram aggregation [{name}]"),
                        }));
                    }
                    let zone = match date {
                        true => time_zone(v)?.filter(|z| !z.is_utc()),
                        false => None,
                    };
                    let format = v.get("format").and_then(|x| x.as_str()).map(String::from);
                    // (numbers here; the bounds of a date histogram depend on the format of its field: `bind_ip`)
                    let side = |of: &str, key: &str| v.get(of).and_then(|b| b.get(key)).filter(|x| !x.is_null());
                    let number = |of: &str, key: &str| side(of, key).and_then(|x| x.as_f64());
                    let (bounds, hard_bounds, raw_bounds) = if date {
                        let raw = [
                            side("extended_bounds", "min").cloned(),
                            side("extended_bounds", "max").cloned(),
                            side("hard_bounds", "min").cloned(),
                            side("hard_bounds", "max").cloned(),
                        ];
                        let given = raw.iter().any(|x| x.is_some());
                        ((None, None), (None, None), given.then(|| Arc::new(raw)))
                    } else {
                        let pair = |of: &str| (number(of, "min"), number(of, "max"));
                        let (bounds, hard) = (pair("extended_bounds"), pair("hard_bounds"));
                        check_bounds(name, false, bounds, hard)?;
                        (bounds, hard, None)
                    };
                    let order = match v.get("order") {
                        None => None,
                        some => {
                            Some(parse_order(some)?).filter(|o| !matches!(o.as_slice(), [(OrderKey::Key, false)] | []))
                        }
                    };
                    Kind::Histogram {
                        field: field_of(v, k)?,
                        hard_bounds,
                        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                        fill: None,
                        interval,
                        offset: match date {
                            true => cal_offset,
                            false => v.get("offset").and_then(|x| x.as_f64()).unwrap_or(0.0),
                        },
                        shift: if date { date_offset(v)? } else { 0.0 },
                        min_doc_count: num("min_doc_count").unwrap_or(0),
                        date,
                        months,
                        zone,
                        zone_given: date && v.get("time_zone").is_some_and(|z| !z.is_null()),
                        format,
                        bounds,
                        raw_bounds,
                        keyed: v.get("keyed").and_then(|x| x.as_bool()).unwrap_or(false),
                        order,
                        calendar,
                    }
                }
                "range" if ranges(v) == 0 => {
                    return Err(EsError::illegal(format!(
                        "No [ranges] specified for the [{name}] aggregation"
                    )))
                }
                "range" => {
                    let (mut ranges, mut bounds) = (Vec::new(), Vec::new());
                    for r in v.get("ranges").and_then(|r| r.as_array()).into_iter().flatten() {
                        let given = (range_given(r, "from")?, range_given(r, "to")?);
                        let number = |x: &Option<J>| x.as_ref().and_then(crate::util_fmt::json_double);
                        ranges.push((range_key(r), number(&given.0), number(&given.1)));
                        bounds.push(given);
                    }
                    let texts = bounds
                        .iter()
                        .any(|(a, z)| [a, z].iter().any(|x| matches!(x, Some(J::String(_)))));
                    Kind::Range {
                        field: field_of(v, k)?,
                        ranges,
                        keyed: flag("keyed", false),
                        date: None,
                        raw: texts.then(|| Arc::new(RawRanges { bounds, error: None })),
                        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                        fill: None,
                    }
                }
                "ip_range" => parse_ip_range(v)?,
                "ip_prefix" => parse_ip_prefix(v)?,
                "time_series" => parse_time_series(v)?,
                "date_range" => {
                    let format = v.get("format").and_then(|x| x.as_str());
                    let mut opts = crate::datemath::DateOpts::new(format, None).map_err(EsError::illegal)?;
                    opts.texts = true;
                    if let Some(z) = time_zone(v)? {
                        opts.zone = z;
                    }
                    // both ends of a date range round down (`now-1M/M` is the start of that month). A bound the
                    // format does not read fails the shard — unless the field has a format of its own, which
                    // only the shard knows
                    let mut error = None;
                    let mut bound = |r: &J, key: &str| -> Option<f64> {
                        let x = r.get(key).filter(|x| !x.is_null())?;
                        match crate::datemath::resolve(x, false, &opts) {
                            Ok(ms) => Some(ms as f64),
                            Err(e) => {
                                error.get_or_insert(e);
                                None
                            }
                        }
                    };
                    let mut ranges = Vec::new();
                    let mut bounds = Vec::new();
                    for r in v.get("ranges").and_then(|r| r.as_array()).into_iter().flatten() {
                        ranges.push((range_key(r), bound(r, "from"), bound(r, "to")));
                        let given = |key: &str| r.get(key).filter(|x| !x.is_null()).cloned();
                        bounds.push((given("from"), given("to")));
                    }
                    if ranges.is_empty() {
                        return Err(EsError::illegal(format!(
                            "No [ranges] specified for the [{name}] aggregation"
                        )));
                    }
                    Kind::Range {
                        field: field_of(v, k)?,
                        ranges,
                        keyed: v.get("keyed").and_then(|x| x.as_bool()).unwrap_or(false),
                        date: Some((format.map(String::from), opts.zone.clone())),
                        raw: Some(Arc::new(RawRanges { bounds, error })),
                        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                        fill: None,
                    }
                }
                "composite" => parse_composite(name, v)?,
                "top_hits" => {
                    let mut body = Map::new();
                    for (key, x) in v.as_object().into_iter().flatten() {
                        match key.as_str() {
                            "size" | "from" => {}
                            "sort"
                            | "_source"
                            | "docvalue_fields"
                            | "fields"
                            | "version"
                            | "seq_no_primary_term"
                            | "stored_fields"
                            | "script_fields" => {
                                body.insert(key.clone(), x.clone());
                            }
                            "explain" | "track_scores" if x == &J::Bool(false) => {}
                            "highlight" | "explain" | "track_scores" => {
                                return Err(EsError::unsupported(format!("[{key}] in a [top_hits] aggregation")))
                            }
                            _ => return Err(EsError::x_content(format!("[top_hits] unknown field [{key}]"))),
                        }
                    }
                    let req = crate::search::SearchReq::parse(&J::Object(body), &[])?;
                    let no_id = req.stored == crate::search::Stored::Nothing;
                    let more = (!req.fields.is_empty()
                        || !req.docvalue_fields.is_empty()
                        || !req.script_fields.is_empty()
                        || req.version
                        || req.seq_no
                        || no_id)
                        .then(|| {
                            Arc::new(TopMore {
                                fields: req.fields.clone(),
                                docvalue_fields: req.docvalue_fields.clone(),
                                version: req.version,
                                seq_no: req.seq_no,
                                no_id,
                                script_fields: req.script_fields.clone(),
                            })
                        });
                    let (size, from) = (num("size").unwrap_or(3), num("from").unwrap_or(0));
                    Kind::TopHits {
                        size: size as usize,
                        from: from as usize,
                        sort: req.sort,
                        source: req.source,
                        exclude_vectors: req.exclude_vectors,
                        ip_sorts: 0,
                        more,
                    }
                }
                "bucket_script" => {
                    let paths = crate::pipeline::paths_of(k, v)?;
                    let script = match v.get("script") {
                        Some(s) => Arc::new(
                            crate::rowscript::BucketScript::parse(s, &crate::painless::context::BUCKET_SCRIPT)
                                .map_err(|e| EsError::wrapped(e, "[bucket_script] failed to parse field [script]"))?,
                        ),
                        None => return Err(EsError::parsing("[bucket_script] requires script")),
                    };
                    Kind::BucketScript {
                        paths,
                        script,
                        gap: crate::pipeline::Gap::parse(v)?,
                    }
                }
                "bucket_sort" => {
                    let known = ["sort", "from", "size", "gap_policy"];
                    if let Some(k) = v
                        .as_object()
                        .and_then(|o| o.keys().find(|k| !known.contains(&k.as_str())))
                    {
                        return Err(EsError::x_content(format!("[bucket_sort] unknown field [{k}]")));
                    }
                    let malformed = || EsError::parsing("[bucket_sort] sort malformed");
                    let given = match v.get("sort") {
                        None | Some(J::Null) => &[][..],
                        Some(J::Array(a)) => a.as_slice(),
                        Some(one) => std::slice::from_ref(one),
                    };
                    let mut sort: Vec<(String, bool)> = Vec::new();
                    for x in given {
                        match x {
                            J::String(s) => sort.push((s.clone(), false)),
                            J::Object(m) => {
                                for (k, o) in m {
                                    let order = match o {
                                        J::Object(o) => o.get("order"),
                                        o => Some(o),
                                    };
                                    let desc = match order.map(|o| o.as_str().unwrap_or("")) {
                                        None => false,
                                        Some(o) if o.eq_ignore_ascii_case("asc") => false,
                                        Some(o) if o.eq_ignore_ascii_case("desc") => true,
                                        Some(_) => return Err(malformed()),
                                    };
                                    sort.push((k.clone(), desc));
                                }
                            }
                            _ => return Err(malformed()),
                        }
                    }
                    let sort = each_criterion(sort, |(path, _): &(String, bool)| path.clone());
                    // ES: `[from] must be a non-negative integer`, `[size] must be a positive integer`
                    let int = |name: &str| -> EsResult<Option<i64>> {
                        match v.get(name) {
                            None | Some(J::Null) => Ok(None),
                            Some(x) => x.as_i64().map(Some).ok_or_else(|| {
                                EsError::parsing(format!("[bucket_sort] failed to parse field [{name}]"))
                            }),
                        }
                    };
                    let from = int("from")?.unwrap_or(0);
                    if from < 0 {
                        return Err(EsError::illegal(format!(
                            "[from] must be a non-negative integer: [{from}]"
                        )));
                    }
                    let size = int("size")?;
                    if size.is_some_and(|s| s <= 0) {
                        return Err(EsError::illegal(format!(
                            "[size] must be a positive integer: [{}]",
                            size.unwrap_or(0)
                        )));
                    }
                    Kind::BucketSort {
                        gap: crate::pipeline::Gap::parse(v)?,
                        sort,
                        from: usize::try_from(from).unwrap_or(usize::MAX),
                        size: size.map(|s| usize::try_from(s).unwrap_or(usize::MAX)),
                    }
                }
                // aggregations Elasticsearch itself refuses without a paid licence: the same refusal
                "geo_line"
                | "categorize_text"
                | "frequent_item_sets"
                | "bucket_count_ks_test"
                | "bucket_correlation"
                | "change_point" => {
                    let feature = match k.as_str() {
                        "geo_line" => "geo-line-agg",
                        "categorize_text" => "categorize-text-agg",
                        "frequent_item_sets" => "frequent-items-agg",
                        "bucket_count_ks_test" => "bucket-count-ks-test-agg",
                        "bucket_correlation" => "bucket-correlation-agg",
                        _ => "change-point-agg",
                    };
                    let mut e = EsError::new(
                        403,
                        "security_exception",
                        format!("current license is non-compliant for [{feature}]"),
                    );
                    e.extra = vec![("license.expired.feature".into(), json!(feature))];
                    return Err(e);
                }
                other => match ext::parse(other, name, v)? {
                    Some(x) => Kind::X(Arc::new(x)),
                    None => return Err(unknown_type(name, other)),
                },
            });
        }
        let kind = kind
            .ok_or_else(|| EsError::parsing(format!("Missing definition for aggregation [{name}]")).at_end(&[name]))?;
        let format = b
            .iter()
            .filter(|(k, _)| !matches!(k.as_str(), "aggs" | "aggregations" | "meta"))
            .find_map(|(_, v)| v.get("format"))
            .and_then(|f| f.as_str())
            .map(String::from);
        if format.is_some() {
            let refused = match &kind {
                Kind::Cardinality { .. } => Some("cardinality"),
                Kind::MultiTerms { .. } => Some("multi_terms"),
                _ => None,
            };
            if let Some(t) = refused {
                return Err(EsError::x_content(format!("[{t}] unknown field [format]")));
            }
        }
        if let (Some(f), Kind::Histogram { date: true, .. } | Kind::Range { date: Some(_), .. }) = (&format, &kind) {
            // (a date histogram over a number field takes a `DecimalFormat` instead: checked by the field's type)
            let numeric = matches!(kind, Kind::Histogram { .. }) && crate::decfmt::DecFmt::parse(f).is_ok();
            if !numeric {
                crate::datemath::check_format(f).map_err(EsError::illegal)?;
            }
        }
        if b.contains_key("aggs") || b.contains_key("aggregations") {
            if is_pipeline(&kind) {
                return Err(EsError::illegal(format!(
                    "Aggregation [{name}] cannot define sub-aggregations"
                )));
            }
            if is_leaf(&kind) {
                return Err(EsError::request(format!(
                    "Aggregator [{name}] of type [{first}] cannot accept sub-aggregations"
                )));
            }
        }
        check_parent(&kind, &subs)?;
        out.push(AggDef {
            name: name.clone(),
            kind,
            subs,
            format,
            meta: b.get("meta").map(crate::jmap::unordered),
        });
        // the `rate`s below learn their date histogram (an enclosing one marks them again)
        xstats::mark_rates(
            std::slice::from_mut(out.last_mut().unwrap_or_else(|| unreachable!())),
            None,
        );
    }
    Ok(out)
}

/// Histogram bucket key → i64 with the same order as f64 (for BTreeMap and heap merging).
fn f2key(f: f64) -> i64 {
    let b = f.to_bits() as i64;
    if b < 0 {
        b ^ i64::MAX
    } else {
        b
    }
}
fn key2f(k: i64) -> f64 {
    f64::from_bits((if k < 0 { k ^ i64::MAX } else { k }) as u64)
}

#[cfg(test)]
mod key_tests {
    #[test]
    fn float_keys_keep_order() {
        let v = [-1e9, -2.5, -1.0, -0.0, 0.0, 0.5, 3.0, 1e12];
        for w in v.windows(2) {
            assert!(super::f2key(w[0]) <= super::f2key(w[1]), "{w:?}");
        }
        for x in v {
            assert_eq!(super::key2f(super::f2key(x)).to_bits(), x.to_bits());
        }
    }
}

/// The `fixed_interval` of a date histogram in milliseconds: a time value, which has no weeks.
fn parse_interval(s: &str) -> EsResult<f64> {
    if let Some(n) = s.trim().strip_prefix('-') {
        if crate::util::parse_duration(n).is_some() {
            return Err(EsError::illegal("Zero or negative time interval not supported"));
        }
    }
    crate::util::parse_duration(s)
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .map(|ms| ms as f64)
        .ok_or_else(|| {
            // (the unit is known, and what stands before it is no number)
            let low = s.trim().to_ascii_lowercase();
            let units = ["nanos", "micros", "ms", "s", "m", "h", "d"];
            let number = units.iter().find_map(|u| low.strip_suffix(u));
            if let Some(n) = number.filter(|_| !s.trim().ends_with('M')) {
                return EsError::illegal(format!("For input string: \"{}\"", n.trim()));
            }
            EsError::illegal(format!(
                "failed to parse setting [date_histogram.fixedInterval] with value [{s}] as a time value: unit is \
                 missing or unrecognized"
            ))
        })
}

// ------------------------------------------------------------------ per-shard state

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct Met {
    pub sum: Kahan,
    pub count: u64,
    pub min: f64,
    pub max: f64,
}
impl Default for Met {
    fn default() -> Self {
        Met {
            sum: Kahan::default(),
            count: 0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TKey {
    S(Arc<str>),
    I(i64),
    F(u64),
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct Bucket {
    pub count: u64,
    pub subs: Vec<St>,
}

/// Terms buckets: insertion order is stable (bucket indices can be cached by ordinals).
pub type BMap = indexmap::IndexMap<TKey, Bucket, TermHash>;
/// Composite buckets by key (one optional value per source).
pub type CompMap = HashMap<Vec<Option<TKey>>, Bucket, TermHash>;

/// The hash of the keys of buckets. The one of `rustc_hash` is quick, but anyone can find numbers that have the same place
/// in a table, and a table full of those is searched from its beginning for each: a last step with a secret of this process
/// spreads them.
#[derive(Clone, Copy)]
pub struct TermHash(u64, u64);

impl Default for TermHash {
    fn default() -> TermHash {
        static SECRET: std::sync::OnceLock<(u64, u64)> = std::sync::OnceLock::new();
        let (a, b) = *SECRET.get_or_init(|| {
            use std::hash::BuildHasher;
            let s = std::collections::hash_map::RandomState::new();
            (s.hash_one(1), s.hash_one(2) | 1)
        });
        TermHash(a, b)
    }
}

impl std::hash::BuildHasher for TermHash {
    type Hasher = TermHasher;
    #[inline]
    fn build_hasher(&self) -> TermHasher {
        TermHasher(rustc_hash::FxHasher::default(), *self)
    }
}

pub struct TermHasher(rustc_hash::FxHasher, TermHash);

impl std::hash::Hasher for TermHasher {
    #[inline]
    fn write(&mut self, b: &[u8]) {
        self.0.write(b)
    }
    #[inline]
    fn write_u8(&mut self, n: u8) {
        self.0.write_u8(n)
    }
    #[inline]
    fn write_u32(&mut self, n: u32) {
        self.0.write_u32(n)
    }
    #[inline]
    fn write_u64(&mut self, n: u64) {
        self.0.write_u64(n)
    }
    #[inline]
    fn write_i64(&mut self, n: i64) {
        self.0.write_i64(n)
    }
    #[inline]
    fn write_usize(&mut self, n: usize) {
        self.0.write_usize(n)
    }
    #[inline]
    fn write_isize(&mut self, n: isize) {
        self.0.write_isize(n)
    }
    #[inline]
    fn finish(&self) -> u64 {
        let m = u128::from(self.0.finish() ^ self.1 .0) * u128::from(self.1 .1);
        (m as u64) ^ (m >> 64) as u64
    }
}

/// A `composite` shard state that grew past [`comp_prune_at`] keeps only the buckets that can be on the page,
/// as Elasticsearch's queue of `size` keys does: those after `after`, the first `size`. `key` is the last of
/// them (`None`: fewer than `size` were left); a key past it, or not after `after`, can never be on the page
/// and is not collected.
#[derive(Clone, Debug, Default)]
pub struct CompCut {
    pub key: Option<Vec<Option<TKey>>>,
}

/// The number of buckets at which a `composite` shard state is cut to its page.
fn comp_prune_at(size: usize) -> usize {
    size.saturating_mul(4)
        .clamp(1 << 16, limits::MAX_SHARD_HISTOGRAM_BUCKETS)
}

/// Whether a key not yet in a cut `composite` state can be on the page.
fn comp_admits(
    sources: &[CompSource],
    cut: &Option<Box<CompCut>>,
    after: Option<&Map<String, J>>,
    key: &[Option<TKey>],
) -> bool {
    let Some(c) = cut else { return true };
    if c.key.as_deref().is_some_and(|m| cmp_comp(sources, key, m).is_gt()) {
        return false;
    }
    after.is_none_or(|a| comp_is_after(sources, key, a))
}

/// Cuts a `composite` state to the buckets that can be on its page (see [`CompCut`]).
fn comp_prune(
    sources: &[CompSource],
    map: &mut CompMap,
    cut: &mut Option<Box<CompCut>>,
    after: Option<&Map<String, J>>,
    size: usize,
) {
    let page = comp_page(sources, std::mem::take(map), after, size);
    let key = if page.len() == size {
        page.last().map(|(k, _)| k.clone())
    } else {
        None
    };
    *cut = Some(Box::new(CompCut { key }));
    *map = page.into_iter().collect();
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub enum St {
    Met(Met),
    Ext(crate::aggmath::ExtMet),
    Pct(crate::aggmath::Digest),
    /// the buckets of a `composite` (or `ip_prefix`), and where a shard cut them while collecting
    Comp(CompMap, #[serde(skip)] Option<Box<CompCut>>),
    /// `multi_terms`: the buckets; once a shard has cut them, the documents of the buckets it left out and
    /// its bound on the error of a count (`u64::MAX` — unknown)
    MTerms(CompMap, u64, u64),
    /// a few accumulators of a `Kind::Nums` metric
    Nums(Vec<f64>),
    Card(Card),
    Terms {
        buckets: BMap,
        other: u64,
        error: u64,
        shard_size: usize,
        truncated_len: usize,
        pending: Vec<Vec<(TKey, Bucket)>>,
        /// `show_term_doc_count_error`: the bounds of the shards that sent a bucket for the term, added up while the
        /// shards are brought together (they counted it, and add no error to it)
        #[serde(skip)]
        held: rustc_hash::FxHashMap<TKey, u64>,
    },
    One(Box<Bucket>),
    /// the bucket of a `reverse_nested`, and the last row collected into it (segment, row): the objects of
    /// one parent arrive together, and the parent counts once
    Rev(Box<Bucket>, #[serde(skip)] (usize, u32)),
    Many(Vec<Bucket>),
    Hist(BTreeMap<i64, Bucket>, Vec<Vec<(i64, Bucket)>>),
    /// The best hits so far — (sort keys, `_source`, score, index, `_id`, `_nested` of a nested object or
    /// null; from [`collect_top`] possibly an array of that and of an object with the further members of the
    /// hit, a null member standing for one to leave out) — and the number of documents collected.
    Top(
        #[serde(with = "top_wire")] Vec<(Vec<crate::search::SK>, J, f32, String, String, J)>,
        u64,
        #[serde(skip)] Vec<TopRef>,
    ),
    /// the state of a `Kind::X`
    X(Box<ext::XSt>),
    None,
    /// after the states of the sub-aggregations of a bucket: the reduces it went through ([`suborder`])
    Passes(suborder::Passes),
}

/// The state of a `cardinality`: the values whose hash is taken at the estimate (an `ip` field hashes the
/// address of a key, and whether the field is bound as `ip` is known only then) and a sketch of the hashes
/// taken while collecting (of values that hash the same either way). The estimate is a function of the set of
/// all value hashes, so both parts together give what hashing every value at the estimate gives.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct Card {
    pub keys: rustc_hash::FxHashSet<TKey>,
    pub hll: Option<Box<crate::hll::Sketch>>,
}

impl Card {
    /// The hash of a value, as the estimate takes it.
    pub fn add_hash(&mut self, precision: u32, h: u64) {
        self.hll
            .get_or_insert_with(|| Box::new(crate::hll::Sketch::new(precision)))
            .add(h);
    }

    /// A keyword value: hashed now, unless it has the form of a stored `ip` key (its hash then depends on
    /// the binding of the field).
    #[inline]
    pub fn add_arc(&mut self, precision: u32, s: &Arc<str>) {
        if crate::ip::key_addr(s).is_some() {
            self.keys.insert(TKey::S(s.clone()));
        } else {
            self.add_hash(precision, crate::hll::murmur3_128_h1(s.as_bytes()));
        }
    }

    /// [`Card::add_arc`] of a borrowed value.
    pub fn add_str(&mut self, precision: u32, s: &str) {
        match Card::hash_of(s) {
            Some(h) => self.add_hash(precision, h),
            None => {
                self.keys.insert(TKey::S(Arc::from(s)));
            }
        }
    }

    /// The hash [`Card::add_str`] takes of a value now, `None` for the form of a stored `ip` key.
    #[inline]
    fn hash_of(s: &str) -> Option<u64> {
        crate::ip::key_addr(s)
            .is_none()
            .then(|| crate::hll::murmur3_128_h1(s.as_bytes()))
    }

    /// A number by the bits of its key (`TKey::I` of a long, `TKey::F` of a double): hashed as the estimate
    /// hashes those keys.
    pub fn add_bits(&mut self, precision: u32, bits: u64) {
        self.add_hash(precision, crate::hll::mix64(bits));
    }

    pub fn merge(&mut self, o: Card) {
        self.keys.extend(o.keys);
        match (&mut self.hll, o.hll) {
            (Some(a), Some(b)) => a.merge(*b),
            (a @ None, b) => *a = b,
            (Some(_), None) => {}
        }
    }
}

fn new_state(d: &AggDef) -> St {
    // (buckets inside buckets multiply)
    crate::memgov::tick("<agg>");
    match &d.kind {
        Kind::Metric { .. } => St::Met(Met::default()),
        Kind::Cardinality { .. } => St::Card(Card::default()),
        Kind::ExtStats { .. } => St::Ext(crate::aggmath::ExtMet::default()),
        Kind::Percentiles { compression, .. } => St::Pct(crate::aggmath::Digest::new(*compression)),
        Kind::Terms { .. } => St::Terms {
            buckets: BMap::default(),
            other: 0,
            error: 0,
            shard_size: 0,
            truncated_len: 0,
            pending: Vec::new(),
            held: Default::default(),
        },
        Kind::Missing { .. } | Kind::Filter(_) | Kind::Nested { .. } => St::One(Box::new(Bucket {
            count: 0,
            subs: d.subs.iter().map(new_state).collect(),
        })),
        Kind::ReverseNested { .. } => St::Rev(
            Box::new(Bucket {
                count: 0,
                subs: d.subs.iter().map(new_state).collect(),
            }),
            (0, 0),
        ),
        Kind::Filters { named, .. } => St::Many(
            named
                .iter()
                .map(|_| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                })
                .collect(),
        ),
        Kind::Range { ranges, .. } => St::Many(
            ranges
                .iter()
                .map(|_| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                })
                .collect(),
        ),
        Kind::IpRange { ranges, .. } => St::Many(
            ranges
                .iter()
                .map(|_| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                })
                .collect(),
        ),
        Kind::Histogram { .. } => St::Hist(BTreeMap::new(), Vec::new()),
        Kind::TopHits { .. } => St::Top(Vec::new(), 0, Vec::new()),
        Kind::Composite { .. } | Kind::IpPrefix { .. } | Kind::TimeSeries { .. } => St::Comp(CompMap::default(), None),
        Kind::MultiTerms { .. } => St::MTerms(CompMap::default(), 0, 0),
        Kind::Nums { op, .. } => St::Nums(op.start()),
        Kind::BucketScript { .. } | Kind::BucketSort { .. } | Kind::Pipe(_) => St::None,
        Kind::Global(_) => St::One(Box::new(Bucket {
            count: 0,
            subs: d.subs.iter().map(new_state).collect(),
        })),
        Kind::X(x) => St::X(Box::new(ext::new_state(x, d))),
    }
}

/// The parameter of `global` that carries the filters of the aliases the search goes through
/// (`index::filter_search`).
pub(crate) const SEEN_THROUGH: &str = "\u{1}alias_filter";

/// Whether some documents of its buckets may be others than those the query found.
fn beyond(d: &AggDef) -> bool {
    let more = match &d.kind {
        Kind::Global(_) => true,
        Kind::X(x) => matches!(x.as_ref(), ext::XDef::SigTerms(_)),
        _ => false,
    };
    more || d.subs.iter().any(beyond)
}

/// Whether a script chooses the documents of a bucket.
fn filters_by_script(d: &AggDef) -> bool {
    let own = match &d.kind {
        Kind::Filter(q) => q.has_script(),
        Kind::Filters { named, .. } => named.iter().any(|(_, q)| q.has_script()),
        _ => false,
    };
    own || d.subs.iter().any(filters_by_script)
}

/// The rows `global` collects.
fn global_rows(d: &AggDef, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<RoaringBitmap> {
    match &d.kind {
        Kind::Global(Some(q)) => Ok(crate::exec::filter_docs(ctx, q, st)? & live_rows(st)),
        _ => Ok(live_rows(st)),
    }
}

/// The live rows of a segment.
fn live_rows(st: &SegState) -> RoaringBitmap {
    let mut all = RoaringBitmap::new();
    all.insert_range(0..st.seg.rows);
    if let Some(del) = &st.deletes {
        all -= &**del;
    }
    all
}

/// Node prepared for a segment: columns and precomputed filters.
/// In [`Prep::slots`]: the request rules the term out.
const REFUSED: u32 = u32::MAX - 1;

struct Prep<'a> {
    /// `nested` / `reverse_nested`: the level the sub-aggregations are collected at (`None` — the segment
    /// has no such objects)
    nest: Option<Box<crate::nested::AggLevel<'a>>>,
    dv: Option<Arc<Dv>>,
    field: Option<FieldDef>,
    docs: Vec<Arc<RoaringBitmap>>,
    /// root aggregation (one state per request): bucket slots can be cached by ordinals
    root: bool,
    /// segment dictionary code → bucket index in BMap (u32::MAX — not yet, [`REFUSED`] — it has none); only for
    /// root terms
    slots: Vec<u32>,
    /// whether the `include` / `exclude` of a terms takes a term of the segment dictionary, once it was asked
    takes: rustc_hash::FxHashMap<u32, bool>,
    /// room for the key of a row of a composite aggregation
    key: Vec<Option<TKey>>,
    /// root cardinality over keyword: segment dictionary codes seen (bit set)
    seen: Vec<u64>,
    /// _index metafield: one key for the whole shard
    const_key: Option<TKey>,
    /// further values of the field in this segment, if it is multi-valued there
    multi: Option<Arc<crate::index::MultiCol>>,
    /// columns of the sources of a composite aggregation
    comp: Vec<Arc<Dv>>,
    /// `geo_bounds` / `geo_centroid` over a `geo_shape` field: the shapes of the segment, per row
    shapes: Option<ShapeCol>,
    /// nothing to collect per row: a pipeline aggregation (computed after the reduce), or a bucket no
    /// document can fall into
    skip: bool,
    /// the rows of this node are collected by [`collect_special`]. Such a node always has `multi` set — an
    /// empty structure if need be — so that its rows leave the single-value path with the one check that
    /// path already makes.
    special: Special,
    /// further values of the sources of a composite or `multi_terms` aggregation, where a source is
    /// multi-valued in this segment (empty when none is)
    mcomp: Vec<Option<Arc<crate::index::MultiCol>>>,
    /// the sort keys of a `top_hits` collected by [`collect_top`], and the position of the segment's first
    /// row in the shard
    top: Option<Box<(crate::search::SegKeys, i64)>>,
    /// the columns of a range field. Such a field always has `multi` set — an empty structure when no row
    /// of the segment has several ranges — so its rows leave the single-value path with the one check
    /// that path already makes.
    range: Option<Arc<RangeAgg>>,
    /// the rows a script of the node failed on, and what the node is besides
    bad: Option<Box<(scripts::Failed, Special)>>,
    /// what a `Kind::X` reads in this segment
    x: Option<Box<ext::XPrep>>,
    subs: Vec<Prep<'a>>,
    /// the aggregation is collected in block mode in this segment (`block`): nothing to do here
    idle: bool,
}

impl Prep<'_> {
    /// The preparation of an aggregation collected elsewhere ([`block`]): it collects nothing.
    fn idle() -> Self {
        Prep {
            nest: None,
            bad: None,
            dv: None,
            field: None,
            docs: Vec::new(),
            root: false,
            slots: Vec::new(),
            takes: Default::default(),
            key: Vec::new(),
            seen: Vec::new(),
            const_key: None,
            multi: None,
            comp: Vec::new(),
            shapes: None,
            skip: true,
            special: Special::No,
            mcomp: Vec::new(),
            top: None,
            range: None,
            x: None,
            subs: Vec::new(),
            idle: true,
        }
    }
}

/// Why a prepared node is collected off the common path.
#[derive(Clone, Copy, PartialEq)]
enum Special {
    No,
    /// a composite aggregation with a source that is multi-valued in the segment
    CompMulti,
    /// a histogram with `hard_bounds` over a plain field
    HistBounds,
    /// a cardinality with a `missing` value
    CardMissing,
    /// a `top_hits`: see [`collect_top`]
    TopHits,
    /// a `Kind::X`: see [`ext::collect`]
    X,
    /// a script failed on some rows: see [`Prep::bad`]
    Bad,
    /// an aggregation over a `histogram` field: its (value, count) pairs, see [`collect_hist`]
    HistField,
    /// a metric over an `aggregate_metric_double`: the columns of its metrics, see [`collect_aggmetric`]
    AggMetric,
}

/// The (value, count) pairs of a row of a `histogram` field's hidden column.
fn hist_pairs(p: &Prep, row: u32) -> Vec<(f64, u64)> {
    let mut out = Vec::new();
    let Some(Dv::K { codes, dict, .. }) = p.dv.as_deref() else {
        return out;
    };
    let r = row as usize;
    let parse = |code: u32| {
        dict.get(code as usize).and_then(|s| {
            let (v, c) = s.split_once(' ')?;
            Some((v.parse::<f64>().ok()?, c.parse::<u64>().ok()?))
        })
    };
    if p.dv.as_ref().is_some_and(|dv| dv.has(r)) {
        out.extend(parse(codes[r]));
    }
    if let Some(m) = &p.multi {
        if let crate::index::MvVals::K(cs) = m.vals() {
            for i in m.range(row) {
                out.extend(parse(cs.get(i)));
            }
        }
    }
    out
}

/// One document of an aggregation over a `histogram` field: every value counts as many times as its count.
fn collect_hist(d: &AggDef, p: &Prep, s: &mut St, row: u32) -> EsResult<()> {
    let pairs = hist_pairs(p, row);
    match (&d.kind, s) {
        (Kind::Metric { kind, .. }, St::Met(m)) => {
            for (v, c) in pairs {
                m.count = m.count.saturating_add(c);
                if *kind != MetricKind::ValueCount {
                    m.sum.add(v * c as f64);
                    m.min = lower(m.min, v);
                    m.max = higher(m.max, v);
                }
            }
        }
        (Kind::Percentiles { .. }, St::Pct(dg)) => {
            for (v, c) in pairs {
                dg.add_weighted(v, c);
            }
        }
        (Kind::Range { ranges, .. }, St::Many(bs)) => {
            for (v, c) in pairs {
                for (j, (_, from, to)) in ranges.iter().enumerate() {
                    if from.is_none_or(|f| v >= f) && to.is_none_or(|t| v < t) {
                        bs[j].count = bs[j].count.saturating_add(c);
                    }
                }
            }
        }
        (Kind::Histogram { interval, offset, .. }, St::Hist(h, _)) => {
            for (v, c) in pairs {
                let key = f2key(((v - offset) / interval).floor() * interval + offset);
                if h.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS && !h.contains_key(&key) {
                    return Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS));
                }
                let b = h.entry(key).or_insert_with(|| Bucket { count: 0, subs: vec![] });
                b.count = b.count.saturating_add(c);
            }
        }
        _ => {}
    }
    Ok(())
}

/// The `_ignored` metafield of a segment as a keyword column: per row the smallest name of a field the
/// document ignored, the further names in the multi-value structure.
fn ignored_column(st: &SegState) -> (Arc<Dv>, Arc<crate::index::MultiCol>) {
    crate::util::paced(st.seg.ignored.len());
    let rows = st.seg.rows as usize;
    let names: std::collections::HashSet<&Arc<str>> = st.seg.ignored.values().flat_map(|l| l.iter()).collect();
    let mut dict: Vec<Arc<str>> = names.into_iter().cloned().collect();
    dict.sort();
    let code = |f: &str| dict.binary_search_by(|d| (**d).cmp(f)).unwrap_or(0) as u32;
    let mut codes = vec![0u32; rows];
    let mut has = vec![false; rows];
    let mut extra: Vec<(u32, Vec<u32>)> = Vec::new();
    for (row, fields) in st.seg.ignored.iter() {
        crate::util::paced(1 + fields.len());
        let mut cs: Vec<u32> = fields.iter().map(|f| code(f)).collect();
        cs.sort_unstable();
        cs.dedup();
        let Some((first, rest)) = cs.split_first() else {
            continue;
        };
        if let Some(r) = codes.get_mut(*row as usize) {
            *r = *first;
            has[*row as usize] = true;
        }
        if !rest.is_empty() {
            extra.push((*row, rest.to_vec()));
        }
    }
    extra.sort_by_key(|e| e.0);
    let (mut mrows, mut offs, mut vals) = (Vec::new(), Vec::new(), Vec::new());
    for (row, cs) in extra {
        mrows.push(row);
        offs.push(vals.len() as u32);
        vals.extend(cs);
    }
    offs.push(vals.len() as u32);
    let m = crate::index::MultiCol::from_parts(&mrows, &offs, &crate::index::MvData::K(vals));
    let dv = Dv::K {
        codes,
        valid: Some(rdb_codec::Bitmap::from_fn(rows, |i| has[i])),
        dict: Arc::new(dict),
    };
    (Arc::new(dv), Arc::new(m))
}

/// The `_id`s of the rows of a segment the search found: a keyword column whose dictionary is in the order of the rows.
fn id_column(st: &SegState) -> EsResult<(Arc<Dv>, Arc<crate::index::MultiCol>)> {
    let rows = crate::scorefn::only_among(st, live_rows(st));
    let (from, to) = (rows.min().unwrap_or(0), rows.max().map_or(0, |r| r + 1));
    let n = (to - from) as usize;
    crate::memgov::take(n * 4 + rows.len() as usize * std::mem::size_of::<Arc<str>>(), "<agg>");
    let mut codes = vec![0u32; n];
    let mut dict: Vec<Arc<str>> = Vec::with_capacity(rows.len() as usize);
    let mut ids = st.seg.idt.cursor();
    for row in &rows {
        crate::util::paced(4);
        // (no two documents that are there have the same one)
        let id: Arc<str> = Arc::from(&*String::from_utf8_lossy(ids.read(row)?.0));
        crate::memgov::made(id.len() + 16, "<agg>");
        codes[(row - from) as usize] = dict.len() as u32;
        dict.push(id);
    }
    let dv = Dv::K {
        codes,
        valid: None,
        dict: Arc::new(dict),
    };
    let dv = Dv::Part { from, dv: Box::new(dv) };
    Ok((Arc::new(dv), no_multi()))
}

/// The structure a single-valued column is given to send its rows through [`collect_multi`].
fn no_multi() -> Arc<crate::index::MultiCol> {
    Arc::new(crate::index::MultiCol::empty(crate::index::MvKind::I))
}

/// The field of an aggregation on a range field, in one segment.
struct RangeAgg {
    kind: crate::ranges::RangeKind,
    cols: crate::ranges::RangeCols,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ShardAggs {
    #[serde(skip)]
    defs: Vec<AggDef>,
    states: Vec<St>,
    single_shard: bool,
    types: HashMap<String, FType>,
    /// For every `terms` aggregation with `min_doc_count: 0`, by its path of names: the terms of the shard
    /// (documents or not), which all get a bucket.
    zero: HashMap<String, rustc_hash::FxHashSet<TKey>>,
    /// some `terms` aggregation of the request has `min_doc_count: 0`
    #[serde(skip)]
    wants_zero: bool,
    /// some aggregation of the request collects its sub-aggregations after the last segment (see
    /// [`ShardAggs::finish_collect`])
    #[serde(skip)]
    deferred: bool,
    /// what is below some root aggregations is collected after the last segment (`wide`); `None`: not decided yet
    #[serde(skip)]
    later: Option<Vec<wide::Later>>,
}

/// Whether some `terms` aggregation of the tree reports its empty buckets.
fn wants_zero(defs: &[AggDef]) -> bool {
    defs.iter()
        .any(|d| matches!(d.kind, Kind::Terms { min_doc_count: 0, .. }) || wants_zero(&d.subs))
}

/// The terms of a segment for the `terms` aggregations with `min_doc_count: 0`: every value of the field in
/// the segment and the `missing` value where it applies, as Elasticsearch takes them from its dictionary.
#[cold]
fn gather_zero(defs: &[AggDef], preps: &[Prep], path: &str, out: &mut HashMap<String, rustc_hash::FxHashSet<TKey>>) {
    use crate::index::MvVals;
    for (d, p) in defs.iter().zip(preps) {
        let here = if path.is_empty() {
            d.name.clone()
        } else {
            format!("{path}>{}", d.name)
        };
        if let Kind::Terms {
            min_doc_count: 0,
            missing,
            ..
        } = &d.kind
        {
            let set = out.entry(here.clone()).or_default();
            let mut gap = false;
            // (the column of a script has the rows it ran on: the others are of deleted documents)
            match p.dv.as_deref().map(Dv::whole) {
                Some(Dv::K { dict, .. }) => set.extend(dict.iter().map(|s| {
                    crate::util::paced(1);
                    TKey::S(s.clone())
                })),
                Some(dv @ Dv::I { vals, .. }) => {
                    for (r, v) in vals.iter().enumerate() {
                        crate::util::paced(1);
                        if dv.has(r) {
                            set.insert(TKey::I(*v));
                        } else {
                            gap = true;
                        }
                    }
                }
                Some(dv @ Dv::F { vals, .. }) => {
                    for (r, v) in vals.iter().enumerate() {
                        crate::util::paced(1);
                        if dv.has(r) {
                            set.insert(TKey::F(v.to_bits()));
                        } else {
                            gap = true;
                        }
                    }
                }
                Some(Dv::Missing) => gap = true,
                _ => {}
            }
            match p.multi.as_deref().map(|m| m.vals()) {
                Some(MvVals::I(v)) => set.extend(v.iter().map(TKey::I)),
                Some(MvVals::F(v)) => set.extend(v.iter().map(|x| TKey::F(x.to_bits()))),
                _ => {}
            }
            // the value of the documents without one: a term of a keyword field whatever the documents,
            // of a number field when some document lacks the field
            let ty = p.field.as_ref().map(|f| &f.ty);
            match (missing, ty) {
                (Some(J::String(s)), _) => {
                    set.insert(TKey::S(Arc::from(s.as_str())));
                }
                (Some(m @ J::Number(_)), ty) if gap => {
                    set.insert(missing_term_key(m, ty));
                }
                _ => {}
            }
        }
        gather_zero(&d.subs, &p.subs, &here, out);
    }
}

/// How many filters an adjacency matrix with `buckets` has: n and their pairs are n + n(n - 1) / 2.
fn filters_of(buckets: usize) -> usize {
    (0..).find(|n| n * (n + 1) / 2 >= buckets).unwrap_or(0)
}

/// The documents of the buckets of [`Kind::Filters`]. The pairs of an adjacency matrix are what two of its filters have
/// in common: a query for each pair would copy every filter as often as there are filters.
fn named_docs(
    ctx: &ShardCtx<'_>,
    st: &crate::index::SegState,
    named: &[(String, Q)],
    pairs: bool,
) -> EsResult<Vec<Arc<RoaringBitmap>>> {
    let n = if pairs { filters_of(named.len()) } else { named.len() };
    let mut docs: Vec<Arc<RoaringBitmap>> = named[..n]
        .iter()
        .map(|(_, q)| filter_once(ctx, q, st))
        .collect::<EsResult<_>>()?;
    if pairs {
        docs.reserve_exact(named.len() - n);
        for i in 0..n {
            crate::memgov::check_search("adjacency_matrix")?;
            for j in i + 1..n {
                let both = kept_docs(ctx, &named[docs.len()].1, st, || {
                    crate::util::in_time();
                    let both = &*docs[i] & &*docs[j];
                    ctx.mem
                        .reserve(crate::qmem::bitmap_bytes(&both), "<adjacency_matrix>")?;
                    Ok(both)
                })?;
                docs.push(both);
            }
        }
    }
    Ok(docs)
}

/// The documents of the filter of an aggregation, which may be asked for again for the next bucket.
fn filter_once(ctx: &ShardCtx<'_>, q: &Q, st: &SegState) -> EsResult<Arc<RoaringBitmap>> {
    kept_docs(ctx, q, st, || crate::exec::filter_docs(ctx, q, st))
}

/// The documents `find` gives for the filter `q`, kept for the next bucket where aggregations are collected bucket by
/// bucket.
fn kept_docs(
    ctx: &ShardCtx<'_>,
    q: &Q,
    st: &SegState,
    find: impl FnOnce() -> EsResult<RoaringBitmap>,
) -> EsResult<Arc<RoaringBitmap>> {
    let key = (std::ptr::from_ref(q) as usize, st.seg.id);
    let kept = match ctx.agg_kept.filters.lock().as_deref() {
        Ok(Some(m)) => m.get(&key).cloned(),
        _ => None,
    };
    if let Some(b) = kept {
        return Ok(b);
    }
    let docs = Arc::new(find()?);
    if let Ok(Some(m)) = ctx.agg_kept.filters.lock().as_deref_mut() {
        m.insert(key, docs.clone());
    }
    Ok(docs)
}

/// The values of a field in a segment. Those of a script are made now, of the rows the query found or of `all`; the rows
/// it fails on go to `bad`.
fn values_of(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    f: &FieldDef,
    all: bool,
    bad: &mut scripts::Failed,
) -> EsResult<ext::Column> {
    if !scripts::is_computed(f) {
        return Ok((st.seg.dv(f.col)?, st.seg.multi.get(&f.col).cloned()));
    }
    if let Some(rf) = ctx.runtime_field(&f.path).filter(|_| f.col == RUNTIME) {
        return rf.column(st, ctx).map(|(dv, multi)| (dv, Some(multi)));
    }
    let left = scripts::left(ctx, st, f).filter(|_| !all);
    // (each script has a field of its own, by whose number it is known)
    let (dv, multi, failed) = kept_column(ctx, st, (f.col as usize, SCRIPTED), || {
        let ((dv, multi), failed) = left.map_or_else(|| scripts::column(ctx, st, f, all, bad.reached()), Ok)?;
        Ok((dv, multi, failed))
    })?;
    if let Some(rows) = failed {
        bad.add(rows, f);
    }
    Ok((dv, multi))
}

/// Which column of an aggregation [`kept_column`] is asked for.
const SCRIPTED: u8 = 0;
const BUILT: u8 = 1;
const FILLED: u8 = 2;

/// The column `build` makes of a segment for an aggregation, kept for the next bucket where aggregations are collected
/// bucket by bucket (see [`kept_docs`]). `of`: the address of the definition, and which of its columns it is.
fn kept_column(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    of: (usize, u8),
    build: impl FnOnce() -> EsResult<crate::query::AggColumn>,
) -> EsResult<crate::query::AggColumn> {
    if !ctx.agg_kept.filters.lock().is_ok_and(|f| f.is_some()) {
        return build();
    }
    let key = (of.0, st.seg.id, of.1);
    let kept = ctx.agg_kept.columns.lock().ok().and_then(|m| m.get(&key).cloned());
    if let Some(c) = kept {
        return Ok(c);
    }
    let made = build()?;
    if let Ok(mut m) = ctx.agg_kept.columns.lock() {
        m.insert(key, made.clone());
    }
    Ok(made)
}

/// The points of a `geo_point` as one number each: its columns are the latitudes and the longitudes, and two points
/// may have one of them in common.
#[cold]
#[inline(never)]
fn point_column(st: &SegState, f: &FieldDef) -> EsResult<(Arc<Dv>, Arc<crate::index::MultiCol>)> {
    let points = crate::index::GeoPts::open(&st.seg, f.col)?;
    let n = st.seg.rows as usize;
    crate::memgov::take(n * 8, "<agg>");
    let (mut vals, mut further) = (vec![0i64; n], Vec::new());
    for row in 0..n as u32 {
        crate::util::paced(1);
        let mut first = true;
        points.each(row, |lat, lon| {
            let at = crate::geo::doc_value(lat, lon);
            match std::mem::take(&mut first) {
                true => vals[row as usize] = at,
                false => further.push((row, at)),
            }
        });
    }
    crate::memgov::take(further.len() * 16, "<agg>");
    let valid = Some(rdb_codec::Bitmap::from_fn(n, |r| points.lat.has(r)));
    let multi = crate::index::MultiCol::build(&further, crate::index::MvData::I);
    Ok((Arc::new(Dv::I { vals, valid }), Arc::new(multi)))
}

/// The tiles the points of the field of a source lie in.
#[cold]
#[inline(never)]
fn tile_column(ctx: &ShardCtx<'_>, st: &SegState, s: &CompSource, grid: &geoagg::GridDef) -> EsResult<ext::Column> {
    if let Some(rf) = ctx.runtime_field(&s.field) {
        return Err(EsError::unsupported(format!(
            "[geotile_grid] as a source of [composite] on the runtime field [{}] of type [{}]",
            s.field, rf.typ
        )));
    }
    let Some(f) = ctx.mapping.get(&s.field) else {
        return Ok((Arc::new(Dv::Missing), None));
    };
    if !matches!(f.ty, FType::GeoPoint) {
        return Err(crate::ranges::no_such_agg(f, "geotile_grid"));
    }
    let points = crate::index::GeoPts::open(&st.seg, f.col)?;
    let n = st.seg.rows as usize;
    crate::memgov::take(n * 8, "<agg>");
    let mut rows = crate::geo::TileRows::new(1 << grid.precision);
    let (mut vals, mut further) = (vec![i64::MIN; n], Vec::new());
    let mut cells: Vec<i64> = Vec::new();
    for row in 0..n as u32 {
        crate::util::paced(1);
        cells.clear();
        points.each(row, |lat, lon| cells.extend(grid.cell_in(lat, lon, Some(&mut rows))));
        // (a document is in each of its tiles once)
        cells.sort_unstable();
        cells.dedup();
        if let Some((first, more)) = cells.split_first() {
            vals[row as usize] = *first;
            further.extend(more.iter().map(|c| (row, *c)));
        }
    }
    let valid = Some(rdb_codec::Bitmap::from_fn(n, |r| vals[r] != i64::MIN));
    if further.is_empty() {
        return Ok((Arc::new(Dv::I { vals, valid }), None));
    }
    crate::memgov::take(further.len() * 16, "<agg>");
    let multi = crate::index::MultiCol::build(&further, crate::index::MvData::I);
    Ok((Arc::new(Dv::I { vals, valid }), Some(Arc::new(multi))))
}

/// Between which instants (the first of it, the first after it) the bucket of a `date_histogram` lies that `ms` is in.
pub(crate) fn date_bucket(def: &J, ms: i64) -> EsResult<(i64, i64)> {
    let spec = json!({"sources": [{"d": {"date_histogram": def}}]});
    let Kind::Composite { sources, .. } = parse_composite("d", &spec)? else {
        return Err(EsError::illegal("no date_histogram"));
    };
    let s = &sources[0];
    let floor = |ms: i64| match (s.key_of(ms as f64), &s.kind) {
        (Some(TKey::I(key)), CompKind::Date { shift, .. }) => {
            s.dates().map_or(key, |d| d.instant(key)).saturating_add(*shift as i64)
        }
        _ => ms,
    };
    let first = floor(ms);
    // (the bucket ends somewhere below `far`; when the clocks change its length is not that of others)
    let (mut near, mut far, mut step) = (ms, ms, 1i64);
    while floor(far) == first && step < 1 << 45 {
        near = far;
        far = ms.saturating_add(step);
        step *= 2;
    }
    while far - near > 1 {
        let mid = near + (far - near) / 2;
        match floor(mid) == first {
            true => near = mid,
            false => far = mid,
        }
    }
    Ok((first, far))
}

/// The column of an aggregation as if documents without a value had the value `fill`, with `shift` taken off all
/// values.
fn filled_column(
    dv: Option<&Dv>,
    multi: Option<&crate::index::MultiCol>,
    rows: u32,
    fill: Option<f64>,
    shift: f64,
) -> (Arc<Dv>, Option<Arc<crate::index::MultiCol>>) {
    use crate::index::MvVals;
    // (of the rows a part has, a part)
    let (dv, from, n) = match dv {
        Some(Dv::Part { from, dv }) => (Some(&**dv), Some(*from), dv.rows()),
        dv => (dv, None, rows as usize),
    };
    crate::memgov::take(n * 8, "<agg>");
    let value = |r: usize| dv.and_then(|dv| dv.f64(r)).or(fill);
    let valid = fill
        .is_none()
        .then(|| rdb_codec::Bitmap::from_fn(n, |r| value(r).is_some()));
    let vals = (0..n).map(|r| value(r).unwrap_or(0.0) - shift).collect();
    let multi = multi.map(|m| {
        let mut further: Vec<(u32, f64)> = Vec::new();
        for (row, at) in m.iter() {
            crate::memgov::made(at.len() * 16, "<agg>");
            match m.vals() {
                MvVals::I(v) => further.extend(v.slice(at).map(|x| (row, x as f64 - shift))),
                MvVals::F(v) => further.extend(v.slice(at).map(|x| (row, x - shift))),
                MvVals::K(_) => {}
            }
        }
        Arc::new(crate::index::MultiCol::build(&further, crate::index::MvData::F))
    });
    let dv = Dv::F { vals, valid };
    let dv = match from {
        Some(from) => Dv::Part { from, dv: Box::new(dv) },
        None => dv,
    };
    (Arc::new(dv), multi)
}

/// Refuses the fields without doc values, whether there are documents or not.
fn check_values(defs: &[AggDef], ctx: &ShardCtx<'_>) -> EsResult<()> {
    for d in defs {
        crate::util::paced(1);
        let read: Vec<&str> = match &d.kind {
            Kind::Terms { field, .. }
            | Kind::Metric { field, .. }
            | Kind::Cardinality { field, .. }
            | Kind::ExtStats { field, .. }
            | Kind::Percentiles { field, .. }
            | Kind::Missing { field, .. }
            | Kind::Histogram { field, .. }
            | Kind::Range { field, .. }
            | Kind::IpRange { field, .. }
            | Kind::IpPrefix { field, .. } => vec![field],
            Kind::Nums { fields, .. } => fields.iter().map(String::as_str).collect(),
            Kind::MultiTerms { sources, .. } | Kind::Composite { sources, .. } => {
                sources.iter().map(|s| s.field.as_str()).collect()
            }
            Kind::X(x) => x.fields(),
            _ => vec![],
        };
        for f in read.into_iter().filter(|f| ctx.runtime_field(f).is_none()) {
            if let Some(f) = ctx.mapping.get(f).filter(|f| !f.ty.is_text()) {
                if f.declared.as_deref() == Some("completion") {
                    return Err(EsError::illegal(format!(
                        "Fielddata is not supported on field [{}] of type [completion]",
                        f.path
                    )));
                }
                crate::fielddata::check_doc_values(ctx.mapping, f)?;
                if crate::aggmetric::is(f) {
                    check_aggmetric(d, f)?;
                }
            }
        }
        // (points and shapes have no order, and are the key of nothing)
        if let Kind::MultiTerms { sources, .. } | Kind::Composite { sources, .. } = &d.kind {
            for s in sources.iter().filter(|s| ctx.runtime_field(&s.field).is_none()) {
                let Some(f) = ctx.mapping.get(&s.field) else { continue };
                let point = matches!((&s.kind, &f.ty), (CompKind::Tile(_), FType::GeoPoint));
                if matches!(f.ty, FType::GeoPoint | FType::GeoShape) && !point {
                    return Err(crate::ranges::no_such_agg(f, source_name(d, s)));
                }
            }
        }
        check_values(&d.subs, ctx)?;
    }
    Ok(())
}

/// What can be asked of an `aggregate_metric_double`.
fn check_aggmetric(d: &AggDef, f: &FieldDef) -> EsResult<()> {
    use MetricKind::{Avg, Max, Min, Sum, ValueCount};
    match &d.kind {
        Kind::Metric {
            kind: Min | Max | Sum | Avg | ValueCount,
            missing,
            ..
        } => match missing {
            None => Ok(()),
            Some(_) => Err(EsError::illegal(
                "Can't apply missing values on a class org.elasticsearch.xpack.aggregatemetric.aggregations.support.AggregateMetricsValuesSource$AggregateMetricDouble$Fielddata",
            )),
        },
        Kind::Nums {
            op: NumsOp::WeightedAvg,
            ..
        } => Err(EsError::illegal(format!(
            "Expected numeric type on field [{}], but got [{}]",
            f.path,
            crate::aggmetric::TYPE
        ))),
        _ => Err(EsError::new(
            400,
            "unsupported_aggregation_on_downsampled_index",
            format!(
                "Field [{}] of type [{}] is not supported for aggregation [{}]",
                f.path,
                crate::aggmetric::TYPE,
                match &d.kind {
                    Kind::X(x) => x.type_name(),
                    Kind::Percentiles { shape: PctShape::Mad, .. } => "median_absolute_deviation",
                    Kind::Percentiles { shape: PctShape::Boxplot, .. } => "boxplot",
                    Kind::Percentiles { ranks: true, .. } => "percentile_ranks",
                    Kind::Composite { sources, .. } => sources
                        .iter()
                        .find(|s| s.field == f.path)
                        .map_or("composite", |s| source_name(d, s)),
                    _ => agg_name(d),
                }
            ),
        )),
    }
}

fn prep<'a>(d: &AggDef, ctx: &ShardCtx<'a>, st: &SegState) -> EsResult<Prep<'a>> {
    if let Kind::Nested { .. } | Kind::ReverseNested { .. } = &d.kind {
        return prep_nested(d, ctx, st);
    }
    let field_name = match &d.kind {
        Kind::Terms { field, .. }
        | Kind::Metric { field, .. }
        | Kind::Cardinality { field, .. }
        | Kind::ExtStats { field, .. }
        | Kind::Percentiles { field, .. }
        | Kind::Missing { field, .. }
        | Kind::Histogram { field, .. }
        | Kind::Range { field, .. }
        | Kind::IpRange { field, .. }
        | Kind::IpPrefix { field, .. } => Some(field.as_str()),
        _ => None,
    };
    if field_name == Some("_id") {
        return Err(crate::search::id_fielddata());
    }
    let rt = field_name.and_then(|f| ctx.runtime_field(f)).cloned();
    if let Some(name) = field_name.filter(|f| rt.is_none() && ctx.mapping.is_binary(f)) {
        let has = ctx.mapping.binary_doc_values(name);
        return Err(match has {
            true => EsError::unsupported(format!("aggregation [{}] on the [binary] field [{name}]", d.name)),
            false => EsError::illegal(format!(
                "Can't load fielddata on [{name}] because fielddata is unsupported on fields of type [binary]. Use doc values instead."
            )),
        });
    }
    let field = field_name
        .filter(|_| rt.is_none())
        .and_then(|f| ctx.mapping.get(f))
        .cloned();
    // the terms of a text field with `fielddata`, taken as the values of a keyword field
    let (field, terms) = match field {
        Some(f) if crate::fielddata::enabled(&f) => {
            if !matches!(
                d.kind,
                Kind::Terms { .. }
                    | Kind::Cardinality { .. }
                    | Kind::Missing { .. }
                    | Kind::Metric {
                        kind: MetricKind::ValueCount,
                        ..
                    }
            ) {
                return Err(ext::unsupported_field(&f, agg_name(d)));
            }
            (None, Some(crate::fielddata::column(ctx, st, &f)?))
        }
        f => (f, None),
    };
    if let Some(f) = &field {
        if f.ty.is_text() {
            return Err(ext::fielddata_error(f, ctx));
        }
        if let (true, Kind::Metric { kind, .. }) = (crate::aggmetric::is(f), &d.kind) {
            return aggmetric_prep(f.clone(), *kind, ctx, st);
        }
        if f.declared.as_deref() == Some("histogram") {
            let ok = d.subs.is_empty()
                && match &d.kind {
                    Kind::Metric {
                        kind, missing: None, ..
                    } => matches!(
                        kind,
                        MetricKind::Sum | MetricKind::Avg | MetricKind::Min | MetricKind::Max | MetricKind::ValueCount
                    ),
                    Kind::Percentiles {
                        ranks: false,
                        missing: None,
                        shape,
                        ..
                    } => !matches!(shape, PctShape::Mad),
                    Kind::Range {
                        date: None,
                        missing: None,
                        ..
                    } => true,
                    Kind::Histogram {
                        date: false,
                        months: 0,
                        hard_bounds: (None, None),
                        missing: None,
                        ..
                    } => true,
                    _ => false,
                };
            let hidden = ctx.mapping.get(&format!("{}#hist", f.path)).cloned();
            match (ok, hidden) {
                (true, Some(h)) => return hist_prep(h, st),
                (false, _) if d.subs.is_empty() => {
                    return Err(EsError::illegal(format!(
                        "Field [{}] of type [histogram] is not supported for aggregation [{}]",
                        f.path,
                        agg_name(d)
                    )))
                }
                _ => return Err(EsError::unsupported("this aggregation over a [histogram] field")),
            }
        }
        if let Some(t @ ("rank_feature" | "rank_features" | crate::sparse::TYPE | crate::semantic::TYPE)) =
            f.declared.as_deref()
        {
            return Err(crate::search::rank_feature_no_values(t));
        }
        // (points are counted, and have no order)
        let counts = matches!(
            d.kind,
            Kind::Cardinality { .. }
                | Kind::Missing { .. }
                | Kind::Metric {
                    kind: MetricKind::ValueCount,
                    ..
                }
        );
        if (matches!(f.ty, FType::GeoShape) || matches!(f.ty, FType::GeoPoint) && !counts) && agg_name(d) != "this" {
            return Err(EsError::illegal(format!(
                "Field [{}] of type [{}] is not supported for aggregation [{}]",
                f.path,
                f.type_name(),
                of_numbers(d).unwrap_or(agg_name(d))
            )));
        }
        if matches!(f.ty, FType::Ip) {
            ip_field_check(d, f)?;
        } else if matches!(f.ty, FType::Version) {
            version_field_check(d, f)?;
        } else if let FType::Range(kind) = &f.ty {
            range_field_check(d, f, kind)?;
        } else if matches!(f.ty, FType::DenseVector(_)) {
            return Err(vector_field_error(d, f));
        } else if matches!(f.ty, FType::Keyword { .. } | FType::Boolean | FType::Date { .. }) && of_numbers(d).is_some()
        {
            numbers_check(d, f)?;
        } else if let Kind::IpRange { .. } | Kind::IpPrefix { .. } = &d.kind {
            return Err(EsError::illegal(format!(
                "Field [{}] of type [{}] is not supported for aggregation [{}]",
                f.path,
                f.type_name(),
                if matches!(d.kind, Kind::IpRange { .. }) {
                    "ip_range"
                } else {
                    "ip_prefix"
                }
            )));
        }
    }
    let mut bad = scripts::Failed::of_node();
    // (a column of this node, built once for all buckets it is collected for)
    let once = |which: u8, build: &mut dyn FnMut() -> EsResult<ext::Column>| -> EsResult<ext::Column> {
        let made = kept_column(ctx, st, (std::ptr::from_ref(d) as usize, which), || {
            build().map(|(dv, multi)| (dv, multi, None))
        })?;
        Ok((made.0, made.1))
    };
    let shared = |which: u8, build: &dyn Fn() -> EsResult<(Arc<Dv>, Arc<crate::index::MultiCol>)>| {
        let (dv, multi) = once(which, &mut || build().map(|(dv, multi)| (dv, Some(multi))))?;
        EsResult::Ok((dv, multi.unwrap_or_else(no_multi)))
    };
    let all = matches!(d.kind, Kind::Terms { min_doc_count: 0, .. });
    let (dv, own_multi) = match &field {
        Some(f) => {
            let (dv, multi) = values_of(ctx, st, f, all, &mut bad)?;
            (Some(dv), multi)
        }
        None => (None, None),
    };
    // (an empty bucket for each term of the shard: the script runs on all documents, whatever the query)
    if all && bad.any() {
        return Err(bad.first(ctx, st));
    }
    let docs = match &d.kind {
        Kind::Filter(q) => vec![filter_once(ctx, q, st)?],
        Kind::Nums { filters, .. } if !filters.is_empty() => filters
            .iter()
            .map(|q| match q {
                Some(q) => filter_once(ctx, q, st),
                None => Ok(Arc::new(RoaringBitmap::new())),
            })
            .collect::<EsResult<_>>()?,
        Kind::Filters { named, adjacency, .. } => named_docs(ctx, st, named, adjacency.is_some())?,
        Kind::TopHits { sort, .. } => {
            for s in sort {
                if let crate::search::SortField::Field(name) = &s.field {
                    if matches!(ctx.mapping.get(name).map(|f| &f.ty), Some(FType::Range(_))) {
                        return Err(crate::ranges::no_sort(name));
                    }
                }
            }
            vec![]
        }
        _ => vec![],
    };
    // `_ignored`: a keyword column of the names of the fields each document had ignored, built for the segment
    let ignored = match (field_name == Some("_ignored"), &d.kind) {
        (false, _) => None,
        (
            true,
            Kind::Terms { .. }
            | Kind::Cardinality { .. }
            | Kind::Metric {
                kind: MetricKind::ValueCount,
                ..
            },
        ) => Some(shared(BUILT, &|| Ok(ignored_column(st)))?),
        (true, _) => return Err(EsError::unsupported("this aggregation on the [_ignored] field")),
    };
    // the `_id`s a `children` aggregation collects (see `joinagg`)
    let ignored = match (field_name == Some(crate::joinagg::ID_FIELD), &d.kind) {
        (true, Kind::Terms { .. }) => Some(shared(BUILT, &|| id_column(st))?),
        _ => ignored,
    };
    let ignored = match rt {
        Some(rf) => Some(rf.column(st, ctx)?),
        None => terms.or(ignored),
    };
    let ignored = match (&field, &d.kind) {
        (Some(f), Kind::Cardinality { .. }) if matches!(f.ty, FType::GeoPoint) => {
            Some(shared(BUILT, &|| point_column(st, f))?)
        }
        _ => ignored,
    };
    let const_key = (field_name == Some("_index")).then(|| TKey::S(Arc::from(ctx.index.name.as_str())));
    let mut comp = Vec::new();
    let mut mcomp = Vec::new();
    let mut shapes = None;
    if let Kind::Nums {
        op, fields, filters, ..
    } = &d.kind
    {
        match op {
            NumsOp::WeightedAvg | NumsOp::TTest(..) => {
                for name in fields {
                    if let Some(rf) = ctx.runtime_field(name).filter(|rf| rf.typ != "keyword") {
                        let (dv, multi) = rf.column(st, ctx)?;
                        comp.push(dv);
                        mcomp.push(Some(multi).filter(|m| m.multi_rows() > 0));
                        continue;
                    }
                    comp.push(match ctx.mapping.get(name) {
                        _ if ctx.runtime_field(name).is_some() => {
                            return Err(EsError::illegal(format!(
                                "Field [{name}] of type [keyword] is not supported for aggregation [{}]",
                                if *op == NumsOp::WeightedAvg {
                                    "weighted_avg"
                                } else {
                                    "t_test"
                                }
                            )))
                        }
                        Some(f) if f.ty.is_numeric() => {
                            let i = comp.len();
                            let before = bad.rows().clone();
                            let (dv, multi) = values_of(ctx, st, f, false, &mut bad)?;
                            // (what the filter of the side leaves out does not fail it)
                            if matches!(filters.get(i), Some(Some(_))) {
                                bad.only_new(&before, &docs[i]);
                            }
                            mcomp.push(multi);
                            dv
                        }
                        Some(f) => {
                            return Err(EsError::illegal(format!(
                                "Field [{name}] of type [{}] is not supported for aggregation [{}]",
                                f.ty.name(),
                                if *op == NumsOp::WeightedAvg {
                                    "weighted_avg"
                                } else {
                                    "t_test"
                                }
                            )))
                        }
                        None => {
                            mcomp.push(None);
                            Arc::new(Dv::Missing)
                        }
                    });
                }
                if mcomp.iter().all(|m| m.is_none()) {
                    mcomp.clear();
                }
            }
            NumsOp::GeoBounds | NumsOp::GeoCentroid => match ctx.mapping.get(&fields[0]) {
                Some(f) if matches!(f.ty, FType::GeoPoint) => {
                    comp.push(st.seg.dv(f.col)?);
                    comp.push(st.seg.dv(f.col + 1)?);
                    // the further points of documents with several
                    if let (Some(a), Some(b)) = (st.seg.multi.get(&f.col), st.seg.multi.get(&(f.col + 1))) {
                        mcomp.push(Some(a.clone()));
                        mcomp.push(Some(b.clone()));
                    }
                }
                Some(f) if matches!(f.ty, FType::GeoShape) => {
                    shapes = Some(st.seg.shapes.get(&f.path).cloned().unwrap_or_default());
                    comp.push(Arc::new(Dv::Missing));
                    comp.push(Arc::new(Dv::Missing));
                }
                Some(f) => {
                    return Err(EsError::illegal(format!(
                        "Field [{}] of type [{}] is not supported for aggregation [{}]",
                        fields[0],
                        f.ty.name(),
                        if *op == NumsOp::GeoBounds {
                            "geo_bounds"
                        } else {
                            "geo_centroid"
                        }
                    )))
                }
                None => {
                    comp.push(Arc::new(Dv::Missing));
                    comp.push(Arc::new(Dv::Missing));
                }
            },
        }
    }
    if let Kind::TimeSeries { .. } = &d.kind {
        comp.push(once(BUILT, &mut || Ok((crate::tseries::column(ctx, st)?, None)))?.0);
    }
    if let Kind::Composite { sources, .. } | Kind::MultiTerms { sources, .. } = &d.kind {
        for s in sources {
            if s.field == "_index" && matches!(s.kind, CompKind::Terms) {
                let rows = st.seg.rows as usize;
                crate::memgov::take(rows * 4, "<agg>");
                comp.push(Arc::new(Dv::K {
                    codes: vec![0; rows],
                    valid: None,
                    dict: Arc::new(vec![Arc::from(ctx.index.name.as_str())]),
                }));
                mcomp.push(None);
                continue;
            }
            if let CompKind::Tile(grid) = &s.kind {
                let of = (std::ptr::from_ref(s) as usize, BUILT);
                let (dv, multi, _) = kept_column(ctx, st, of, || {
                    let (dv, multi) = tile_column(ctx, st, s, grid)?;
                    Ok((dv, multi, None))
                })?;
                comp.push(dv);
                mcomp.push(multi);
                continue;
            }
            if let Some(rf) = ctx.runtime_field(&s.field) {
                if rf.typ == "keyword" && !matches!(s.kind, CompKind::Terms) {
                    return Err(EsError::illegal(format!(
                        "invalid source, expected numeric, got [keyword] for the runtime field [{}]",
                        s.field
                    )));
                }
                let (dv, multi) = rf.column(st, ctx)?;
                comp.push(dv);
                mcomp.push(Some(multi));
                continue;
            }
            if let Some(f) = ctx.mapping.get(&s.field).filter(|f| crate::fielddata::enabled(f)) {
                if !matches!(s.kind, CompKind::Terms) {
                    return Err(ext::unsupported_field(f, agg_name(d)));
                }
                let (dv, multi) = crate::fielddata::column(ctx, st, f)?;
                comp.push(dv);
                mcomp.push(Some(multi));
                continue;
            }
            comp.push(match ctx.mapping.get(&s.field) {
                Some(f) if f.ty.is_text() => return Err(ext::fielddata_error(f, ctx)),
                Some(f) if matches!(f.ty, FType::DenseVector(_)) => {
                    return Err(crate::vectors::no_agg(&f.path, "composite", &d.name));
                }
                Some(f) if matches!(f.ty, FType::Range(_)) => {
                    return Err(crate::ranges::no_such_agg(f, source_name(d, s)));
                }
                Some(f) if matches!(f.ty, FType::Ip) && !matches!(s.kind, CompKind::Terms) => {
                    let agg = if matches!(s.kind, CompKind::Histogram { .. }) {
                        "histogram"
                    } else {
                        "date_histogram"
                    };
                    return Err(crate::ip::no_such_agg(&f.path, agg));
                }
                Some(f) => {
                    let (dv, multi) = values_of(ctx, st, f, false, &mut bad)?;
                    mcomp.push(multi);
                    dv
                }
                None => {
                    mcomp.push(None);
                    Arc::new(Dv::Missing)
                }
            });
        }
        if mcomp.iter().all(|m| m.is_none()) {
            mcomp.clear();
        }
    }
    let range = match &field {
        Some(f) => range_agg(f, st)?,
        None => None,
    };
    let special = match &d.kind {
        Kind::Composite { .. } if !mcomp.is_empty() => Special::CompMulti,
        Kind::Histogram { hard_bounds, .. } if range.is_none() && *hard_bounds != (None, None) => Special::HistBounds,
        Kind::Cardinality { missing: Some(_), .. } if range.is_none() => Special::CardMissing,
        Kind::TopHits { .. } => Special::TopHits,
        Kind::X(_) => Special::X,
        _ => Special::No,
    };
    let multi = match (&range, &field) {
        (Some(_), f) => Some(
            st.seg
                .multi
                .get(&f.as_ref().map_or(0, |f| f.col))
                .cloned()
                .unwrap_or_else(no_multi),
        ),
        (None, _) => own_multi,
    };
    let (dv, multi) = match ignored {
        Some((dv, m)) => (Some(dv), Some(m)),
        None => (dv, multi),
    };
    let (dv, multi) = match &d.kind {
        Kind::Histogram { fill, shift, .. } if range.is_none() && (fill.is_some() || *shift != 0.0) => {
            let (dv, multi) = once(FILLED, &mut || {
                Ok(filled_column(
                    dv.as_deref(),
                    multi.as_deref(),
                    st.seg.rows,
                    *fill,
                    *shift,
                ))
            })?;
            (Some(dv), multi)
        }
        Kind::Range { fill: Some(x), .. } if range.is_none() => {
            let (dv, multi) = once(FILLED, &mut || {
                Ok(filled_column(
                    dv.as_deref(),
                    multi.as_deref(),
                    st.seg.rows,
                    Some(*x),
                    0.0,
                ))
            })?;
            (Some(dv), multi)
        }
        _ => (dv, multi),
    };
    let x = match &d.kind {
        Kind::X(x) => Some(Box::new(ext::prep(d, x, ctx, st, &mut bad)?)),
        _ => None,
    };
    // (a row the script failed on is looked at on the uncommon path)
    let (special, bad) = match bad.any() {
        true => (Special::Bad, Some(Box::new((bad, special)))),
        false => (special, None),
    };
    let multi = match special {
        Special::No => multi,
        _ => multi.or_else(|| Some(no_multi())),
    };
    let top = match (&d.kind, special) {
        (Kind::TopHits { sort, .. }, _) if !sort.is_empty() => {
            let before = ctx.snap.segs.iter().take_while(|s| !Arc::ptr_eq(&s.seg, &st.seg));
            let base: i64 = before.map(|s| s.seg.rows as i64).sum();
            Some(Box::new((crate::search::SegKeys::new(sort, ctx, st)?, base)))
        }
        _ => None,
    };
    Ok(Prep {
        bad,
        shapes,
        nest: None,
        x,
        comp,
        mcomp,
        top,
        special,
        skip: is_pipeline(&d.kind) || matches!(d.kind, Kind::Missing { never: true, .. }),
        range,
        multi,
        dv,
        field,
        docs,
        root: false,
        slots: Vec::new(),
        takes: Default::default(),
        key: Vec::new(),
        seen: Vec::new(),
        const_key,
        subs: d.subs.iter().map(|s| prep(s, ctx, st)).collect::<EsResult<_>>()?,
        idle: false,
    })
}

/// An aggregation over a `histogram` field: the column of its (value, count) pairs.
#[cold]
#[inline(never)]
fn hist_prep<'a>(hidden: FieldDef, st: &SegState) -> EsResult<Prep<'a>> {
    let dv = st.seg.dv(hidden.col)?;
    let multi = st.seg.multi.get(&hidden.col).cloned().or_else(|| Some(no_multi()));
    Ok(Prep {
        shapes: None,
        nest: None,
        bad: None,
        x: None,
        comp: Vec::new(),
        mcomp: Vec::new(),
        top: None,
        special: Special::HistField,
        skip: false,
        range: None,
        multi,
        dv: Some(dv),
        field: Some(hidden),
        docs: Vec::new(),
        root: false,
        slots: Vec::new(),
        takes: Default::default(),
        key: Vec::new(),
        seen: Vec::new(),
        const_key: None,
        subs: Vec::new(),
        idle: false,
    })
}

/// A metric over an `aggregate_metric_double`: the columns of the metrics it needs. One the field does not have has
/// no values.
#[cold]
#[inline(never)]
fn aggmetric_prep<'a>(f: FieldDef, kind: MetricKind, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Prep<'a>> {
    let needs: &[&str] = match kind {
        MetricKind::Min => &["min"],
        MetricKind::Max => &["max"],
        MetricKind::Sum => &["sum"],
        MetricKind::Avg => &["sum", "value_count"],
        _ => &["value_count"],
    };
    let parts: Vec<&FieldDef> = (needs.iter())
        .filter_map(|m| ctx.mapping.get(&crate::aggmetric::part(&f.path, m)))
        .collect();
    let mut comp = Vec::new();
    if parts.len() == needs.len() {
        for p in parts {
            comp.push(st.seg.dv(p.col)?);
        }
    }
    Ok(Prep {
        skip: comp.is_empty(),
        idle: false,
        comp,
        special: Special::AggMetric,
        multi: Some(no_multi()),
        field: Some(f),
        ..Prep::idle()
    })
}

fn collect_aggmetric(d: &AggDef, p: &Prep, s: &mut St, row: u32) {
    let (Kind::Metric { kind, .. }, St::Met(m)) = (&d.kind, s) else {
        return;
    };
    let at = |i: usize| p.comp.get(i).and_then(|dv| dv.f64(row as usize));
    let Some(v) = at(0) else { return };
    match kind {
        MetricKind::ValueCount => m.count += v as u64,
        MetricKind::Avg => {
            m.sum.add(v);
            m.count += at(1).unwrap_or(0.0) as u64;
        }
        _ => {
            m.count += 1;
            m.sum.add(v);
            m.min = lower(m.min, v);
            m.max = higher(m.max, v);
        }
    }
}

/// `nested` and `reverse_nested`: the sub-aggregations are prepared at the level they are collected at.
#[cold]
#[inline(never)]
fn prep_nested<'a>(d: &AggDef, ctx: &ShardCtx<'a>, st: &SegState) -> EsResult<Prep<'a>> {
    let nest = match &d.kind {
        Kind::Nested { path } => crate::nested::agg_down(ctx, st, path)?,
        Kind::ReverseNested { path } => Some(crate::nested::agg_up(ctx, st, path.as_deref(), &d.name)?),
        _ => None,
    };
    let subs = match &nest {
        Some(level) => d
            .subs
            .iter()
            .map(|s| prep(s, &level.ctx, &level.st))
            .collect::<EsResult<_>>()?,
        None => Vec::new(),
    };
    Ok(Prep {
        shapes: None,
        nest: nest.map(Box::new),
        bad: None,
        x: None,
        comp: Vec::new(),
        mcomp: Vec::new(),
        top: None,
        special: Special::No,
        skip: false,
        range: None,
        multi: None,
        dv: None,
        field: None,
        docs: Vec::new(),
        root: false,
        slots: Vec::new(),
        takes: Default::default(),
        key: Vec::new(),
        seen: Vec::new(),
        const_key: None,
        subs,
        idle: false,
    })
}

fn key_of(p: &mut Prep, row: usize) -> Option<TKey> {
    if let Some(k) = &p.const_key {
        return Some(k.clone());
    }
    let (dv, row) = p.dv.as_ref()?.place(row)?;
    match dv {
        Dv::K { .. } => dv.str_arc(row).map(TKey::S),
        Dv::I { .. } => dv.i64(row).map(TKey::I),
        Dv::F { .. } => dv.f64(row).map(|f| TKey::F(f.to_bits())),
        Dv::Part { .. } | Dv::Missing => None,
    }
}

/// Numeric column as slices (without matching on the variant for every row).
enum NumCol<'a> {
    F(&'a [f64], Option<&'a rdb_codec::Bitmap>),
    I(&'a [i64], Option<&'a rdb_codec::Bitmap>),
    /// some of the rows ([`Dv::Part`])
    P(&'a Dv),
    None,
}

impl NumCol<'_> {
    fn of(dv: Option<&Dv>) -> NumCol<'_> {
        match dv {
            Some(Dv::F { vals, valid }) => NumCol::F(vals, valid.as_ref()),
            Some(Dv::I { vals, valid }) => NumCol::I(vals, valid.as_ref()),
            Some(dv @ Dv::Part { .. }) if matches!(dv.whole(), Dv::F { .. } | Dv::I { .. }) => NumCol::P(dv),
            _ => NumCol::None,
        }
    }
    #[inline(always)]
    fn get(&self, r: usize) -> Option<f64> {
        match self {
            NumCol::F(v, b) => (r < v.len() && b.is_none_or(|b| b.get(r))).then(|| v[r]),
            NumCol::I(v, b) => (r < v.len() && b.is_none_or(|b| b.get(r))).then(|| v[r] as f64),
            NumCol::P(dv) => dv.f64(r),
            NumCol::None => None,
        }
    }
}

#[inline(always)]
fn met_add(m: &mut Met, kind: MetricKind, v: Option<f64>) {
    // same as the Metric branch in collect_one (without the missing parameter)
    if let Some(v) = v {
        m.count += 1;
        if kind != MetricKind::ValueCount {
            m.sum.add(v);
            m.min = lower(m.min, v);
            m.max = higher(m.max, v);
        }
    }
}

/// `met_add` of the values `vals[i]` for `i` in `rows`, in that order (every row has a value): the same
/// arithmetic with the compensated sum kept in locals.
#[inline]
pub(crate) fn met_add_run(m: &mut Met, kind: MetricKind, vals: &[f64], rows: &[u32]) {
    m.count += rows.len() as u64;
    if kind == MetricKind::ValueCount {
        return;
    }
    let (mut value, mut delta) = (m.sum.value, m.sum.delta);
    let (mut lo, mut hi) = (m.min, m.max);
    for &i in rows {
        let v = vals[i as usize];
        // `Kahan::add`
        if !v.is_finite() {
            value += v;
        }
        if value.is_finite() {
            let corrected = v + delta;
            let updated = value + corrected;
            delta = corrected - (updated - value);
            value = updated;
        }
        lo = lower(lo, v);
        hi = higher(hi, v);
    }
    m.sum.value = value;
    m.sum.delta = delta;
    m.min = lo;
    m.max = hi;
}

/// `extended_stats` over the integers `vals` (rows of `rows` with a value in `valid`): the same state as
/// `ExtMet::add` row by row with each value as a double. While every partial sum and sum of squares stays
/// within ±2^53 (and every square is exact), each compensated addition of the row-by-row path is exact and
/// its compensation stays 0; the exact totals added once are then the same numbers. Otherwise row by row.
fn ext_add_ints(
    m: &mut crate::aggmath::ExtMet,
    vals: &[i64],
    valid: Option<&rdb_codec::Bitmap>,
    rows: impl Iterator<Item = u32> + Clone,
) {
    /// Below this magnitude every integer is a double, and sums of such integers are exact.
    const EXACT: f64 = 9_007_199_254_740_992.0;
    /// The largest magnitude whose square is at most 2^53.
    const SQ_EXACT: i64 = 94_906_265;
    let rows = rows.filter(|&r| (r as usize) < vals.len() && valid.is_none_or(|b| b.get(r as usize)));
    let (mut cnt, mut sum, mut abs, mut sq) = (0u64, 0i128, 0i128, 0i128);
    let (mut lo, mut hi) = (i64::MAX, i64::MIN);
    let mut squares_exact = true;
    for r in rows.clone() {
        let v = vals[r as usize];
        cnt += 1;
        sum += v as i128;
        abs += v.unsigned_abs() as i128;
        squares_exact &= v.unsigned_abs() <= SQ_EXACT as u64;
        sq += (v as i128) * (v as i128);
        lo = lo.min(v);
        hi = hi.max(v);
    }
    if cnt == 0 {
        return;
    }
    let exact = squares_exact
        && m.sum.delta == 0.0
        && m.sum_sq.delta == 0.0
        && m.sum.value.fract() == 0.0
        && m.sum_sq.value.fract() == 0.0
        && m.sum.value.abs() + abs as f64 <= EXACT
        && m.sum_sq.value >= 0.0
        && m.sum_sq.value + sq as f64 <= EXACT;
    if !exact {
        for r in rows {
            m.add(vals[r as usize] as f64);
        }
        return;
    }
    m.count += cnt;
    m.sum.add(sum as f64);
    m.sum_sq.add(sq as f64);
    m.min = lower(m.min, lo as f64);
    m.max = higher(m.max, hi as f64);
}

/// Dense loop for a root aggregation if its shape is supported; otherwise false (general row-by-row path).
fn fast_collect(d: &AggDef, p: &mut Prep, s: &mut St, docs: &RoaringBitmap, rows: u32) -> bool {
    // the dense loops read one value per row; a multi-valued column goes through the general path
    if p.multi.is_some() {
        return false;
    }
    // the query covers the whole segment: iterate over a row range, without a bitmap iterator
    // (two statically compiled versions of the loop, no virtual call per row)
    if docs.len() == rows as u64 {
        fast_inner(d, p, s, 0..rows, Some(rows))
    } else {
        fast_inner(d, p, s, docs.iter(), None)
    }
}

type RangeDef = (Option<String>, Option<f64>, Option<f64>);

/// The ranges a document falls into that has a number that is none (only a script gives such): as Elasticsearch looks
/// for them, by halving. Infinity is not below the end of a range without one; `NaN` is neither before nor after any, so
/// it is in the range the search comes to first, unless ranges overlap: there each is asked once more.
#[cold]
#[inline(never)]
fn odd_ranges(ranges: &[RangeDef], values: &[f64]) -> Vec<usize> {
    let from = |j: usize| ranges[j].1.unwrap_or(f64::NEG_INFINITY);
    let to = |j: usize| ranges[j].2.unwrap_or(f64::INFINITY);
    let mut order: Vec<usize> = (0..ranges.len()).collect();
    order.sort_by(|a, b| from(*a).total_cmp(&from(*b)).then(to(*a).total_cmp(&to(*b))));
    let overlap = order.windows(2).any(|w| from(w[1]) < to(w[0]));
    let mut out = Vec::new();
    let mut values = values.to_vec();
    values.sort_by(f64::total_cmp);
    let mut low = 0;
    for v in values {
        if overlap {
            out.extend(order.iter().filter(|j| v >= from(**j) && v < to(**j)));
            continue;
        }
        let mut high = order.len();
        while low < high {
            // (the middle of the first and the last)
            let mid = (low + high - 1) / 2;
            if v < from(order[mid]) {
                high = mid;
            } else if v >= to(order[mid]) {
                low = mid + 1;
            } else {
                out.push(order[mid]);
                low = mid + 1;
                break;
            }
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// The values of `rows` of a column into a digest, in row order. A column without gaps is read straight, without
/// the variant and validity checks of `NumCol::get` per row (the same values in the same order). Kept out of
/// `fast_inner` so that its other dense loops compile as they do without it.
#[inline(never)]
fn pct_rows<I: Iterator<Item = u32>>(dg: &mut crate::aggmath::Digest, col: &NumCol<'_>, rows: I) {
    match *col {
        NumCol::I(vals, None) => dg.add_all(rows.filter_map(|row| vals.get(row as usize).map(|&v| v as f64))),
        NumCol::F(vals, None) => dg.add_all(rows.filter_map(|row| vals.get(row as usize).copied())),
        _ => dg.add_all(rows.filter_map(|row| col.get(row as usize))),
    }
}

/// `full`: the rows are all rows of the segment, `0..full`.
fn fast_inner<I: Iterator<Item = u32> + Clone>(d: &AggDef, p: &mut Prep, s: &mut St, it: I, full: Option<u32>) -> bool {
    let all_rows = it.clone();
    let mut it = Some(it);
    let mut rows_of = || it.take().into_iter().flatten();
    // (a row costs next to nothing here but for the sub-aggregations of a terms)
    let mut pace = crate::util::Pace::default();
    match (&d.kind, s) {
        (
            Kind::Metric {
                kind, missing: None, ..
            },
            St::Met(m),
        ) if d.subs.is_empty() => {
            let col = NumCol::of(p.dv.as_deref());
            if matches!(col, NumCol::None) {
                return false;
            }
            for row in rows_of() {
                met_add(m, *kind, col.get(row as usize));
            }
            true
        }
        (Kind::ExtStats { missing: None, .. }, St::Ext(m)) if d.subs.is_empty() => match NumCol::of(p.dv.as_deref()) {
            NumCol::None => false,
            NumCol::I(vals, valid) => {
                ext_add_ints(m, vals, valid, all_rows);
                true
            }
            col @ (NumCol::F(..) | NumCol::P(_)) => {
                for row in rows_of() {
                    if let Some(v) = col.get(row as usize) {
                        m.add(v);
                    }
                }
                true
            }
        },
        (Kind::Percentiles { missing: None, .. }, St::Pct(dg)) if d.subs.is_empty() => {
            let col = NumCol::of(p.dv.as_deref());
            if matches!(col, NumCol::None) {
                return false;
            }
            // every row of the segment over longs without gaps: one run (the same values in the same order)
            if let (NumCol::I(vals, None), Some(n)) = (&col, full) {
                dg.add_ints(&vals[..(n as usize).min(vals.len())]);
                return true;
            }
            pct_rows(dg, &col, all_rows);
            true
        }
        (Kind::Cardinality { .. }, St::Card(_)) => {
            let Some(Dv::K { codes, valid, dict }) = p.dv.as_deref() else {
                return false;
            };
            if p.seen.is_empty() {
                p.seen = vec![0u64; dict.len().div_ceil(64)];
            }
            for row in rows_of() {
                let r = row as usize;
                if r < codes.len() && valid.as_ref().is_none_or(|b| b.get(r)) {
                    let c = codes[r] as usize;
                    p.seen[c >> 6] |= 1u64 << (c & 63);
                }
            }
            true
        }
        (
            Kind::Terms {
                missing: None, filter, ..
            },
            St::Terms { buckets, .. },
        ) if p.const_key.is_none() => {
            let Some(Dv::K { codes, valid, dict }) = p.dv.as_deref() else {
                return false;
            };
            // sub-aggregations: only simple metrics and percentiles over numeric columns without missing
            // (`None` for a kind: percentiles, which add the value as `collect_one` does)
            let mut subs: Vec<(Option<MetricKind>, NumCol<'_>)> = Vec::with_capacity(d.subs.len());
            for (sd, sp) in d.subs.iter().zip(p.subs.iter()) {
                let kind = match &sd.kind {
                    Kind::Metric {
                        kind, missing: None, ..
                    } if sd.subs.is_empty() => Some(*kind),
                    Kind::Percentiles { missing: None, .. } if sd.subs.is_empty() => None,
                    _ => return false,
                };
                let col = NumCol::of(sp.dv.as_deref());
                // a multi-valued metric column has values the dense loop does not see
                if matches!(col, NumCol::None) || sp.multi.is_some() {
                    return false;
                }
                subs.push((kind, col));
            }
            let mut slots = vec![u32::MAX; dict.len()];
            for row in rows_of() {
                let r = row as usize;
                if r >= codes.len() || !valid.as_ref().is_none_or(|b| b.get(r)) {
                    continue;
                }
                let c = codes[r] as usize;
                let idx = match slots[c] {
                    REFUSED => continue,
                    u32::MAX => {
                        let key = TKey::S(dict[c].clone());
                        if filter.as_ref().is_some_and(|f| !f.accepts(&key)) {
                            slots[c] = REFUSED;
                            continue;
                        }
                        let e = buckets.entry(key);
                        let i = e.index();
                        e.or_insert_with(|| Bucket {
                            count: 0,
                            subs: d.subs.iter().map(new_state).collect(),
                        });
                        slots[c] = i as u32;
                        i
                    }
                    i => i as usize,
                };
                let Some((_, b)) = buckets.get_index_mut(idx) else {
                    continue;
                };
                b.count += crate::doccount::here();
                pace.step(subs.len());
                for (j, (kind, col)) in subs.iter().enumerate() {
                    match (&mut b.subs[j], kind) {
                        (St::Met(m), Some(kind)) => met_add(m, *kind, col.get(r)),
                        (St::Pct(dg), None) => {
                            if let Some(v) = col.get(r) {
                                dg.add(v);
                            }
                        }
                        _ => {}
                    }
                }
            }
            true
        }
        _ => false,
    }
}

/// The aggregations that are not on the common path. Kept out of [`collect_primary`], which every row of
/// every generic aggregation goes through: its size decides how well the compiler lays the hot arms out.
#[cold]
#[inline(never)]
fn collect_rare(
    d: &AggDef,
    p: &mut Prep,
    s: &mut St,
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
) -> EsResult<()> {
    let r = row as usize;
    match (&d.kind, s) {
        (Kind::Global(_), St::One(b)) => {
            b.count += crate::doccount::here();
            for (i, sd) in d.subs.iter().enumerate() {
                collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
            }
        }
        (Kind::Nested { .. }, St::One(b)) => {
            let Prep { nest, subs, .. } = p;
            let Some(level) = nest else { return Ok(()) };
            // (only whole documents stand for several)
            let _one = crate::doccount::Scope::new();
            for c in crate::nested::children(&level.join, row) {
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut subs[i], &mut b.subs[i], c as u32, score, &level.ctx, &level.st)?;
                }
            }
        }
        (Kind::ReverseNested { .. }, St::Rev(b, last)) => {
            let Prep { nest, subs, .. } = p;
            let Some(level) = nest else { return Ok(()) };
            let up = level.join[r];
            let seg = Arc::as_ptr(&level.st.seg) as usize;
            if last.0 == seg && up < last.1 {
                return Ok(());
            }
            *last = (seg, up + 1);
            let _above = match level.ctx.scope.is_none() {
                true => crate::doccount::above(&level.ctx, &level.st, up)?,
                false => None,
            };
            b.count += crate::doccount::here();
            for (i, sd) in d.subs.iter().enumerate() {
                collect_one(sd, &mut subs[i], &mut b.subs[i], up, score, &level.ctx, &level.st)?;
            }
        }
        (
            Kind::Nums {
                op: op @ (NumsOp::WeightedAvg | NumsOp::TTest(..)),
                missing,
                filters,
                ..
            },
            St::Nums(acc),
        ) if !p.mcomp.is_empty() => {
            let side = |i: usize| -> Vec<f64> {
                if filters.get(i).is_some_and(|f| f.is_some()) && !p.docs[i].contains(row) {
                    return Vec::new();
                }
                let mut out: Vec<f64> = p.comp[i].f64(r).or(missing[i]).into_iter().collect();
                match p.mcomp[i].as_deref().map(|m| (m.range(row), m.vals())) {
                    Some((at, crate::index::MvVals::F(v))) => out.extend(v.slice(at)),
                    Some((at, crate::index::MvVals::I(v))) => out.extend(v.slice(at).map(|x| x as f64)),
                    _ => {}
                }
                out
            };
            let (a, b) = (side(0), side(1));
            let single = |what: &str, which: &str| {
                Err(EsError::new(
                    400,
                    "illegal_argument_exception",
                    format!(
                        "Encountered more than one {what} for a single document. Use a script to combine multiple {which} into a single value."
                    ),
                ))
            };
            match op {
                NumsOp::WeightedAvg if !a.is_empty() && b.len() > 1 => return single("weight", "weights-per-doc"),
                NumsOp::WeightedAvg => {
                    for (x, w) in a.iter().zip(b.iter().cycle()) {
                        op.add(acc, *x, *w);
                    }
                }
                NumsOp::TTest(0, _) if a.is_empty() || b.is_empty() => {}
                NumsOp::TTest(0, _) if a.len() > 1 || b.len() > 1 => return single("value", "values per doc"),
                NumsOp::TTest(0, _) => op.add(acc, a[0], b[0]),
                _ => {
                    a.iter().for_each(|x| op.add(acc, *x, f64::NAN));
                    b.iter().for_each(|x| op.add(acc, f64::NAN, *x));
                }
            }
        }
        (
            Kind::Nums {
                op: op @ NumsOp::TTest(k, _),
                missing,
                filters,
                ..
            },
            St::Nums(acc),
        ) if *k != 0 => {
            let side = |i: usize| -> f64 {
                if filters.get(i).is_some_and(|f| f.is_some()) && !p.docs[i].contains(row) {
                    return f64::NAN;
                }
                p.comp[i].f64(r).or(missing[i]).unwrap_or(f64::NAN)
            };
            op.add(acc, side(0), side(1));
        }
        (Kind::Nums { op, .. }, St::Nums(acc)) if p.shapes.is_some() => {
            if let Some(Some(shape)) = p.shapes.as_ref().and_then(|sh| sh.get(row as usize)) {
                if *op == NumsOp::GeoBounds {
                    for &(lon, lat) in shape.iter().flatten().flatten() {
                        op.add(acc, lat, lon);
                    }
                } else if let Some((dim, w, lat, lon)) = crate::geo::shape_centroid(shape) {
                    centroid_add(acc, dim, w, lat, lon);
                }
            }
        }
        (Kind::Nums { op, missing, .. }, St::Nums(acc)) => {
            let a = p.comp[0].f64(r).or(missing[0]);
            let b = p.comp[1].f64(r).or(missing[1]);
            if let (Some(a), Some(b)) = (a, b) {
                op.add(acc, a, b);
            }
            if let [Some(ma), Some(mb)] = p.mcomp.as_slice() {
                if let (crate::index::MvVals::F(la), crate::index::MvVals::F(lo)) = (ma.vals(), mb.vals()) {
                    for i in ma.range(row) {
                        op.add(acc, la.get(i), lo.get(i));
                    }
                }
            }
        }
        (Kind::MultiTerms { sources, .. }, St::MTerms(map, ..)) => {
            // (a multi_terms orders by count: it cannot be cut while collecting, and refuses too many buckets)
            collect_combos(d, sources, (usize::MAX, None), p, (map, &mut None), row, score, ctx, st)?;
        }
        (Kind::IpRange { ranges, missing, .. }, St::Many(bs)) => {
            // a document is counted once in every range one of its addresses falls into
            let mut hit: Vec<usize> = Vec::new();
            {
                let (first, rest) = ip_row_keys(p, row, missing);
                let Some(first) = first else { return Ok(()) };
                for (j, rg) in ranges.iter().enumerate() {
                    let within =
                        |k: &str| rg.from.as_deref().is_none_or(|f| k >= f) && rg.to.as_deref().is_none_or(|t| k < t);
                    if within(first) || rest.iter().any(|k| within(k)) {
                        hit.push(j);
                    }
                }
            }
            for j in hit {
                bs[j].count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut bs[j].subs[i], row, score, ctx, st)?;
                }
            }
        }
        (
            Kind::IpPrefix {
                prefix_length,
                is_ipv6,
                missing,
                ..
            },
            St::Comp(map, _),
        ) => {
            // the networks of the document's addresses, in the order of the addresses; a network repeated by
            // the next address counts once
            let mut nets: Vec<String> = Vec::new();
            {
                let (first, rest) = ip_row_keys(p, row, missing);
                for k in first.into_iter().chain(rest) {
                    if let Some(n) = ip_network(k, *prefix_length as u32, *is_ipv6) {
                        if nets.last() != Some(&n) {
                            nets.push(n);
                        }
                    }
                }
            }
            for n in nets {
                let key = vec![Some(TKey::S(Arc::from(n)))];
                if map.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS && !map.contains_key(&key) {
                    return Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS));
                }
                let b = map.entry(key).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// So many combinations of the values of its sources a document may have for a `composite`: some seconds of work.
const MAX_COMBINATIONS: usize = 100_000_000;

/// A row of a composite or `multi_terms` aggregation in a segment where a source may hold several values:
/// the document is counted once in the bucket of every combination of the distinct keys of its sources.
#[allow(clippy::too_many_arguments)]
fn collect_combos(
    d: &AggDef,
    sources: &[CompSource],
    // (`usize::MAX`: not a page, never cut)
    (size, after): (usize, Option<&Map<String, J>>),
    p: &mut Prep,
    (map, cut): (&mut CompMap, &mut Option<Box<CompCut>>),
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
) -> EsResult<()> {
    // (most rows are past the page by their first key alone; that is told before anything is made for them)
    if let Some(last) = cut.as_ref().and_then(|c| c.key.as_ref()).filter(|_| size != usize::MAX) {
        let one = p.mcomp.first().is_none_or(|m| m.is_none());
        if let (true, Some(k @ Some(_))) = (one, p.comp.first().map(|dv| sources[0].key(dv, row as usize))) {
            if cmp_comp(&sources[..1], &[k], &last[..1]).is_gt() {
                return Ok(());
            }
        }
    }
    crate::memgov::made(sources.len() * 80, "<agg>");
    let mut keys: Vec<Vec<Option<TKey>>> = Vec::with_capacity(sources.len());
    for (i, (s, dv)) in sources.iter().zip(&p.comp).enumerate() {
        let multi = p.mcomp.get(i).and_then(|m| m.as_deref());
        let mut of_source: Vec<Option<TKey>> = s.row_keys(dv, multi, row).into_iter().map(Some).collect();
        if of_source.is_empty() {
            match s.missing_key(dv) {
                Some(k) => of_source.push(Some(k)),
                None if s.missing_bucket => of_source.push(None),
                // a document without one of the values is in no bucket
                None => return Ok(()),
            }
        }
        keys.push(of_source);
    }
    let all = keys.iter().fold(1usize, |n, k| n.saturating_mul(k.len()));
    if all > MAX_COMBINATIONS {
        return Err(EsError::illegal(format!(
            "a document has more than [{MAX_COMBINATIONS}] combinations of the values of the sources of [{}]",
            d.name
        )));
    }
    // every combination, the last source varying fastest
    let mut at = vec![0usize; keys.len()];
    let mut key: Vec<Option<TKey>> = keys.iter().map(|k| k[0].clone()).collect();
    let mut turn = 0u32;
    loop {
        turn += 1;
        if turn.is_multiple_of(4096) {
            crate::util::in_time();
            crate::memgov::tick("<agg>");
        }
        if let Some(b) = comp_bucket(d, sources, (size, after), (map, cut), &key)? {
            b.count += crate::doccount::here();
            for (i, sd) in d.subs.iter().enumerate() {
                collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
            }
        }
        if !advance(&mut at, &keys, &mut key) {
            return Ok(());
        }
    }
}

/// The bucket of a key of a composite or `multi_terms` aggregation, made if the key can be in the answer (`None`: it
/// cannot). A key is copied for a new bucket only.
fn comp_bucket<'m>(
    d: &AggDef,
    sources: &[CompSource],
    // (`usize::MAX`: not a page, never cut)
    (size, after): (usize, Option<&Map<String, J>>),
    (map, cut): (&'m mut CompMap, &mut Option<Box<CompCut>>),
    key: &[Option<TKey>],
) -> EsResult<Option<&'m mut Bucket>> {
    if !map.contains_key(key) {
        if size == usize::MAX {
            if map.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS {
                return Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS));
            }
        } else {
            if !comp_admits(sources, cut, after, key) {
                return Ok(None);
            }
            if map.len() >= comp_prune_at(size) {
                comp_prune(sources, map, cut, after, size);
                if !comp_admits(sources, cut, after, key) {
                    return Ok(None);
                }
            }
        }
        crate::memgov::made(std::mem::size_of_val(key) + 128, "<agg>");
        let subs = d.subs.iter().map(new_state).collect();
        map.insert(key.to_vec(), Bucket { count: 0, subs });
    }
    Ok(map.get_mut(key))
}

/// The next combination of `collect_combos`, the last source varying fastest; `false` after the last one.
fn advance(at: &mut [usize], keys: &[Vec<Option<TKey>>], key: &mut [Option<TKey>]) -> bool {
    let mut pos = keys.len();
    loop {
        if pos == 0 {
            return false;
        }
        pos -= 1;
        at[pos] += 1;
        let more = at[pos] < keys[pos].len();
        if !more {
            at[pos] = 0;
        }
        if keys[pos].len() > 1 {
            key[pos].clone_from(&keys[pos][at[pos]]);
        }
        if more {
            return true;
        }
    }
}

/// The rows of a node marked [`Special`]: what the common path does not do for them.
#[cold]
#[inline(never)]
fn collect_special(
    d: &AggDef,
    p: &mut Prep,
    s: &mut St,
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
) -> EsResult<()> {
    let r = row as usize;
    match (&d.kind, s) {
        (Kind::Composite { sources, size, after }, St::Comp(map, cut)) => {
            collect_combos(d, sources, (*size, after.as_ref()), p, (map, cut), row, score, ctx, st)?
        }
        (Kind::Cardinality { missing, .. }, St::Card(Card { keys: set, .. })) => {
            let Some(first) = key_of(p, r) else {
                // the value of a document without one: of the type the column holds
                let Some(m) = missing else { return Ok(()) };
                let key = missing_term_key(m, p.field.as_ref().map(|f| &f.ty));
                set.insert(key);
                return Ok(());
            };
            set.insert(first);
            if let Some(m) = p.multi.clone() {
                use crate::index::MvVals;
                for i in m.range(row) {
                    let k = match (m.vals(), p.dv.as_deref().map(Dv::whole)) {
                        (MvVals::I(v), _) => Some(TKey::I(v.get(i))),
                        (MvVals::F(v), _) => Some(TKey::F(v.get(i).to_bits())),
                        (MvVals::K(c), Some(Dv::K { dict, .. })) => {
                            dict.get(c.get(i) as usize).map(|s| TKey::S(s.clone()))
                        }
                        _ => None,
                    };
                    set.extend(k);
                }
            }
        }
        (
            Kind::Histogram {
                interval,
                offset,
                months,
                zone,
                hard_bounds,
                date,
                shift,
                ..
            },
            St::Hist(h, _),
        ) => {
            let Some(first) = p.dv.as_ref().and_then(|dv| dv.f64(r)) else {
                return Ok(());
            };
            let mut values = vec![first];
            if let Some(m) = p.multi.as_deref() {
                use crate::index::MvVals;
                match m.vals() {
                    MvVals::I(v) => values.extend(v.slice(m.range(row)).map(|x| x as f64)),
                    MvVals::F(v) => values.extend(v.slice(m.range(row))),
                    MvVals::K(_) => {}
                }
            }
            let by = Buckets {
                interval: *interval,
                offset: *offset,
                months: *months,
                zone: zone.as_ref(),
            };
            let key_of = |v: f64| by.key(v);
            // a date histogram keeps the buckets from the one `min` falls into up to, not including, the one
            // `max` falls into; a number is held against the bounds, both inclusive, by the multiple of the
            // interval its bucket stands for (which leaves the offset out) — as Elasticsearch does
            let (min, max) = match date {
                true => (hard_bounds.0.map(key_of), hard_bounds.1.map(key_of)),
                false => *hard_bounds,
            };
            let inside =
                |x: f64| min.is_none_or(|min| x >= min) && max.is_none_or(|max| if *date { x < max } else { x <= max });
            let mut prev = None;
            for v in values {
                let key = key_of(v);
                // (the bounds are rounded without the offset of the request, the buckets stand where it puts them)
                let probe = if *date {
                    key + shift
                } else {
                    ((v - offset) / interval).floor() * interval
                };
                if !inside(probe) || prev == Some(key) {
                    continue;
                }
                prev = Some(key);
                let key = f2key(key);
                if h.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS && !h.contains_key(&key) {
                    return Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS));
                }
                let b = h.entry(key).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (Kind::TopHits { .. }, s) => collect_top(d, p, s, row, score, st)?,
        (Kind::X(x), St::X(s)) => ext::collect(d, x, p, s, row, score, ctx, st)?,
        _ => {}
    }
    Ok(())
}

/// A hit of a `top_hits` while its shard is collected: what is needed to find its place among the others. The rest is
/// read once it is known which hits stay ([`read_top`]).
#[derive(Clone, Debug)]
pub struct TopRef {
    keys: Vec<crate::search::SK>,
    score: f32,
    /// the segment of the document by its id, which its tables of nested objects share
    seg: u64,
    row: u32,
}

/// A row of a `top_hits`.
fn collect_top(d: &AggDef, p: &Prep, s: &mut St, row: u32, score: f32, st: &SegState) -> EsResult<()> {
    let (Kind::TopHits { size, from, sort, .. }, St::Top(_, seen, list)) = (&d.kind, s) else {
        return Ok(());
    };
    let before = *seen;
    *seen += 1;
    let cap = from + size;
    if cap == 0 {
        let count = match sort.is_empty() {
            true => "TotalHitCountCollectorManager",
            false => "TotalHitCountCollector",
        };
        return Err(EsError::illegal(format!(
            "numHits must be > 0; please use {count} if you just need the total hit count"
        )));
    }
    let keys = match &p.top {
        Some(top) => top.0.of(row, score, top.1 + row as i64)?,
        None => Vec::new(),
    };
    let order = |a: &TopRef, b: &TopRef| top_order(sort, (&a.keys, a.score), (&b.keys, b.score));
    let seg = st.seg.id;
    let hit = TopRef { keys, score, seg, row };
    // (once the list was cut its first rows are the best so far, in order: a row that does not come before the last of
    // them is in no answer)
    if before > list.len() as u64 && order(&hit, &list[cap - 1]).is_ge() {
        return Ok(());
    }
    crate::memgov::made(
        std::mem::size_of::<TopRef>() + hit.keys.len() * std::mem::size_of::<crate::search::SK>(),
        "<agg>",
    );
    list.push(hit);
    if list.len() > cap * 4 + 64 {
        list.sort_by(order);
        list.truncate(cap);
    }
    Ok(())
}

/// The columns the `script_fields` of the `top_hits` of a shard read, by the address of the definition and the segment.
type TopBinds = HashMap<(usize, u64), Vec<crate::rowscript::SegScript>>;

/// After the last document of a shard: the hits of the `top_hits` that stay are read. `hops`: the enclosing `nested` /
/// `reverse_nested` aggregations.
fn read_top<'d>(
    defs: &'d [AggDef],
    states: &mut [St],
    ctx: &ShardCtx<'_>,
    hops: &mut Vec<&'d AggDef>,
    binds: &mut TopBinds,
) -> EsResult<()> {
    for (d, s) in defs.iter().zip(states) {
        if let (Kind::TopHits { size, from, sort, .. }, St::Top(list, _, found)) = (&d.kind, &mut *s) {
            crate::memgov::check_search("<agg>")?;
            let mut found = std::mem::take(found);
            found.sort_by(|a, b| top_order(sort, (&a.keys, a.score), (&b.keys, b.score)));
            found.truncate(from + size);
            for hit in found {
                crate::util::in_time();
                let Some(root) = ctx.snap.segs.iter().find(|s| s.seg.id == hit.seg) else {
                    continue;
                };
                let row = ext::with_level(ctx, root, hops, &mut |ctx, st| top_row(d, &hit, ctx, st, binds))?;
                list.extend(row);
            }
            continue;
        }
        if !has_top(&d.subs) {
            continue;
        }
        cut_for_top(d, s);
        let hop = matches!(d.kind, Kind::Nested { .. } | Kind::ReverseNested { .. });
        if hop {
            hops.push(d);
        }
        each_subs(s, &mut |subs| read_top(&d.subs, subs, ctx, hops, binds))?;
        if hop {
            hops.pop();
        }
    }
    Ok(())
}

/// Leaves out the buckets that [`ShardAggs::finish_shard`] leaves out, where that is known before the hits below them are
/// read: a document for each of a million buckets, of which ten are sent, is most of the work.
fn cut_for_top(d: &AggDef, s: &mut St) {
    let order_known = |order: &[(OrderKey, bool)]| {
        // (these have their values already)
        let ready = |d: &AggDef| {
            d.subs.is_empty()
                && matches!(
                    d.kind,
                    Kind::Metric { .. } | Kind::Cardinality { .. } | Kind::TopHits { .. }
                )
        };
        !has_path(order) || d.subs.iter().all(ready)
    };
    match (&d.kind, s) {
        (
            Kind::Terms {
                size,
                shard_size,
                order,
                min_doc_count,
                filter,
                ..
            },
            St::Terms { buckets, other, .. },
        ) if *min_doc_count > 0 && order_known(order) => {
            if let Some(f) = filter {
                buckets.retain(|k, _| f.accepts(k));
            }
            let keep = shard_keep(order, *size, *shard_size);
            if buckets.len() > keep {
                let mut list: Vec<(TKey, Bucket)> = buckets.drain(..).collect();
                let count = |l: &[(TKey, Bucket)]| l.iter().map(|(_, b)| b.count).sum::<u64>();
                let total = count(&list);
                top_buckets(&mut list, keep, order, &d.subs);
                *other += total - count(&list);
                *buckets = list.into_iter().collect();
            }
        }
        (
            Kind::MultiTerms {
                sources,
                size,
                shard_size,
                order,
                ..
            },
            St::MTerms(map, other, _),
        ) if order_known(order) => {
            let keep = shard_keep(order, *size, *shard_size);
            if map.len() > keep {
                let mut list: Vec<(Vec<Option<TKey>>, Bucket)> = std::mem::take(map).into_iter().collect();
                sort_multi(&mut list, sources, order, &d.subs);
                *other += list[keep..].iter().map(|(_, b)| b.count).sum::<u64>();
                list.truncate(keep);
                *map = list.into_iter().collect();
            }
        }
        (Kind::Composite { sources, size, after }, St::Comp(map, _)) => {
            *map = comp_page(sources, std::mem::take(map), after.as_ref(), *size)
                .into_iter()
                .collect();
        }
        _ => {}
    }
}

fn has_top(defs: &[AggDef]) -> bool {
    defs.iter()
        .any(|d| matches!(d.kind, Kind::TopHits { .. }) || has_top(&d.subs))
}

/// Calls `f` with the states of the sub-aggregations of every bucket of a state.
fn each_subs(s: &mut St, f: &mut dyn FnMut(&mut [St]) -> EsResult<()>) -> EsResult<()> {
    match s {
        St::Terms { buckets, .. } => buckets.values_mut().try_for_each(|b| f(&mut b.subs)),
        St::One(b) | St::Rev(b, _) => f(&mut b.subs),
        St::Many(bs) => bs.iter_mut().try_for_each(|b| f(&mut b.subs)),
        St::Hist(h, _) => h.values_mut().try_for_each(|b| f(&mut b.subs)),
        St::Comp(map, _) | St::MTerms(map, ..) => map.values_mut().try_for_each(|b| f(&mut b.subs)),
        St::X(x) => ext::each_subs(x, f),
        _ => Ok(()),
    }
}

/// A hit with what the answer shows of it. `ctx` and `st` are those of the level it was collected at.
fn top_row(d: &AggDef, hit: &TopRef, ctx: &ShardCtx<'_>, st: &SegState, binds: &mut TopBinds) -> EsResult<TopRow> {
    let Kind::TopHits {
        source,
        exclude_vectors,
        more,
        sort,
        ..
    } = &d.kind
    else {
        return Err(EsError::new(500, "exception", "not a top_hits"));
    };
    let (row, score) = (hit.row, hit.score);
    let whole = st.seg.source(row)?;
    let raw = st.seg.seen_of(&whole)?;
    let kept = &ctx.mapping.source;
    kept.check_filter(source, &ctx.index.name)?;
    let source = if kept.is_there() {
        source
    } else {
        &crate::search::SourceFilter::None
    };
    crate::memgov::take(raw.len(), "<agg>");
    let nested_level = st.seg.child.is_some();
    let (id, nested, src) = if nested_level {
        crate::nested::top_hit(ctx, st, row, &raw, source, *exclude_vectors)?
    } else {
        let vectors = if ctx.index.has_vectors.load(std::sync::atomic::Ordering::Relaxed) {
            crate::vectors::hit_source(ctx.index, &raw, source, *exclude_vectors)?
        } else {
            None
        };
        let src = match vectors {
            Some(src) => src,
            None => top_source(&raw, source)?,
        };
        (st.seg.idt.id(row).to_string(), J::Null, src)
    };
    let mut extra = top_meta(st, row);
    if let Some(m) = more {
        if nested_level && (!m.fields.is_empty() || !m.docvalue_fields.is_empty() || m.version || m.seq_no) {
            return Err(EsError::unsupported(
                "[fields], [docvalue_fields] and [version] in a [top_hits] of nested objects",
            ));
        }
        if m.no_id {
            extra.insert("_id".into(), J::Null);
        }
        if m.version || m.seq_no {
            let (version, seq) = st.seg.idt.ver(row);
            if m.version {
                extra.insert("_version".into(), json!(version));
            }
            if m.seq_no {
                extra.insert("_seq_no".into(), json!(seq));
                extra.insert("_primary_term".into(), json!(crate::index::PRIMARY_TERM));
            }
        }
        let mut out = crate::hitfields::HitFields::default();
        if !m.fields.is_empty() || !m.docvalue_fields.is_empty() {
            let doc: J = crate::jsonin::from_slice(&raw).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
            let reader = crate::present::Reader {
                mapping: ctx.mapping,
                analyzers: &ctx.index.analyzers,
                index: &ctx.index.name,
                whole: None,
            };
            let behind = match (
                kept.is_whole(),
                m.docvalue_fields.is_empty() && ctx.mapping.scripted.is_empty(),
            ) {
                (false, false) => Some(crate::util::read_back(&whole, "the source of a document")?),
                _ => None,
            };
            out.read(&reader, &doc, behind.as_ref(), &m.docvalue_fields, &m.fields, None)?;
            if let Some(names) = st.seg.ignored.get(&row) {
                out.read_ignored(ctx.mapping, &doc, names, &m.fields);
            }
        }
        let key = (std::ptr::from_ref(d) as usize, st.seg.id);
        if !m.script_fields.is_empty() && !binds.contains_key(&key) {
            let of = m.script_fields.iter().map(|(_, (sc, _))| sc.bind(ctx, st));
            binds.insert(key, of.collect::<EsResult<_>>()?);
        }
        for ((name, (sc, quiet)), bind) in m.script_fields.iter().zip(binds.get(&key).into_iter().flatten()) {
            out.scripted(name, sc, *quiet, |s| s.shown(bind, ctx, row, score))?;
        }
        let (fields, ignored) = out.finish();
        if !fields.is_empty() {
            extra.insert("fields".into(), J::Object(fields));
        }
        if !ignored.is_empty() {
            extra.insert("ignored_field_values".into(), J::Object(ignored));
        }
    }
    // (the mapping that says how the sort values are printed is known here)
    if let Some(values) = crate::sortform::top_values(&hit.keys, sort, ctx.mapping) {
        extra.insert("sort".into(), values);
    }
    let last = top_last(nested, extra);
    Ok((hit.keys.clone(), src, score, ctx.index.name.clone(), id, last))
}

/// The metadata fields of a hit besides its `_id`: they are the document's, a nested object has none.
fn top_meta(st: &SegState, row: u32) -> Map<String, J> {
    let mut out = Map::new();
    if st.seg.child.is_none() {
        if let Some(r) = st.seg.routing.get(&row) {
            out.insert("_routing".into(), J::String(r.to_string()));
        }
        if let Some(names) = st.seg.ignored.get(&row) {
            out.insert("_ignored".into(), json!(names));
        }
    }
    out
}

/// The last part of a [`TopRow`]: the identity of a nested object, or `null`; with the further members of the
/// hit, when it has some (a `null` one takes the member away), both in an array.
fn top_last(nested: J, extra: Map<String, J>) -> J {
    if extra.is_empty() {
        nested
    } else {
        J::Array(vec![nested, J::Object(extra)])
    }
}

type TopRow = (Vec<crate::search::SK>, J, f32, String, String, J);

/// The `_source` of a hit: the stored text as it is, or what its filter leaves.
fn top_source(raw: &[u8], source: &crate::search::SourceFilter) -> EsResult<J> {
    if matches!(source, crate::search::SourceFilter::All) {
        return Ok(std::str::from_utf8(raw).map_or(J::Null, |t| crate::util::raw_json(t.trim())));
    }
    let src: J = crate::util::read_back(raw, "the source of a document")?;
    Ok(crate::search::filter_source(&src, source).unwrap_or(J::Null))
}

/// Leaves the hits that can be in the answer, in their order.
fn cut_top(d: &AggDef, list: &mut Vec<TopRow>) {
    if let Kind::TopHits { size, from, sort, .. } = &d.kind {
        list.sort_by(|a, b| top_cmp(sort, a, b));
        list.truncate(from.saturating_add(*size));
    }
}

/// Order of the hits of a `top_hits`: by the sort, or by score when there is none. Hits that compare equal
/// stay as collected — in shard, then document order, as Elasticsearch breaks ties.
fn top_cmp(sort: &[crate::search::SortSpec], a: &TopRow, b: &TopRow) -> std::cmp::Ordering {
    top_order(sort, (&a.0, a.2), (&b.0, b.2))
}

/// [`top_cmp`] of the sort keys and scores of two hits.
fn top_order(
    sort: &[crate::search::SortSpec],
    a: (&[crate::search::SK], f32),
    b: (&[crate::search::SK], f32),
) -> std::cmp::Ordering {
    if sort.is_empty() {
        b.1.total_cmp(&a.1)
    } else {
        crate::search::cmp_keys(sort, a.0, b.0)
    }
}

/// One row against one aggregation. For a single-valued column — every column of a segment without arrays —
/// this is exactly [`collect_primary`]: the check is one pointer test, inlined into the caller.
#[inline(always)]
fn collect_one(
    d: &AggDef,
    p: &mut Prep,
    s: &mut St,
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
) -> EsResult<()> {
    if p.skip {
        return Ok(());
    }
    if p.multi.is_none() {
        return collect_primary(d, p, s, row, score, ctx, st);
    }
    collect_multi(d, p, s, row, score, ctx, st)
}

/// A row of a multi-valued column: its first value, then the further ones.
#[inline(never)]
fn collect_multi(
    d: &AggDef,
    p: &mut Prep,
    s: &mut St,
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
) -> EsResult<()> {
    if p.special == Special::HistField {
        return collect_hist(d, p, s, row);
    }
    if p.special == Special::AggMetric {
        collect_aggmetric(d, p, s, row);
        return Ok(());
    }
    let special = match &p.bad {
        Some(b) if b.0.has(row) => return Err(b.0.error(ctx, st, row)),
        Some(b) => b.1,
        None => p.special,
    };
    if special != Special::No {
        return collect_special(d, p, s, row, score, ctx, st);
    }
    if let Some(range) = p.range.clone() {
        return collect_range(d, p, s, row, score, ctx, st, &range);
    }
    collect_primary(d, p, s, row, score, ctx, st)?;
    if let Some(m) = p.multi.clone() {
        let range = m.range(row);
        if !range.is_empty() {
            collect_extra(d, p, s, row, score, ctx, st, &m, range)?;
        }
    }
    Ok(())
}

/// The columns of a field of an aggregation, when it is a range field.
fn range_agg(f: &FieldDef, st: &SegState) -> EsResult<Option<Arc<RangeAgg>>> {
    let FType::Range(kind) = &f.ty else { return Ok(None) };
    Ok(Some(Arc::new(RangeAgg {
        kind: kind.clone(),
        cols: crate::ranges::RangeCols::open(st, f)?,
    })))
}

/// No aggregation takes a vector field; the error names the aggregation the way Elasticsearch does.
#[cold]
#[inline(never)]
fn vector_field_error(d: &AggDef, f: &FieldDef) -> EsError {
    crate::vectors::no_agg(&f.path, agg_name(d), &d.name)
}

/// The type of an aggregation as its errors name it.
/// The aggregation a source of a `composite` or `multi_terms` stands for.
fn source_name(d: &AggDef, s: &CompSource) -> &'static str {
    match (&d.kind, &s.kind) {
        (Kind::MultiTerms { .. }, _) => "multi_terms",
        (_, CompKind::Terms) => "terms",
        (_, CompKind::Histogram { .. }) => "histogram",
        (_, CompKind::Tile(_)) => "geotile_grid",
        _ => "date_histogram",
    }
}

fn agg_name(d: &AggDef) -> &'static str {
    match &d.kind {
        Kind::Metric { kind, .. } => match kind {
            MetricKind::Sum => "sum",
            MetricKind::Min => "min",
            MetricKind::Max => "max",
            MetricKind::Avg => "avg",
            MetricKind::Stats => "stats",
            MetricKind::ValueCount => "value_count",
        },
        Kind::Terms { .. } => "terms",
        Kind::Cardinality { .. } => "cardinality",
        Kind::Missing { .. } => "missing",
        Kind::Histogram { date: true, .. } => "date_histogram",
        Kind::Histogram { .. } => "histogram",
        Kind::ExtStats { .. } => "extended_stats",
        Kind::Percentiles { .. } => "percentiles",
        Kind::Range { date: Some(_), .. } => "date_range",
        Kind::Range { .. } => "range",
        Kind::IpRange { .. } => "ip_range",
        Kind::IpPrefix { .. } => "ip_prefix",
        Kind::Composite { .. } => "composite",
        _ => "this",
    }
}

/// What aggregations do with a range field, as in Elasticsearch: `value_count`, `cardinality` and `missing`
/// see the ranges of a document as one value, a histogram takes numeric ranges and a date histogram date
/// ranges; everything else refuses the field.
#[cold]
#[inline(never)]
fn range_field_check(d: &AggDef, f: &FieldDef, kind: &crate::ranges::RangeKind) -> EsResult<()> {
    use crate::ranges::RangeKind;
    const NO_MISSING: &str =
        "Can't apply missing values on a class org.elasticsearch.search.aggregations.support.ValuesSource$Range";
    let name = match &d.kind {
        Kind::Metric {
            kind: MetricKind::ValueCount,
            missing,
            ..
        } => {
            crate::ranges::check_doc_values(f)?;
            return match missing {
                Some(_) => Err(EsError::illegal(NO_MISSING)),
                None => Ok(()),
            };
        }
        Kind::Cardinality { missing: Some(_), .. } | Kind::Histogram { missing: Some(_), .. } => {
            crate::ranges::check_doc_values(f)?;
            return Err(EsError::illegal(NO_MISSING));
        }
        Kind::Cardinality { .. } | Kind::Missing { .. } => return crate::ranges::check_doc_values(f),
        Kind::Histogram { date, .. } => {
            crate::ranges::check_doc_values(f)?;
            return match (date, kind) {
                (true, RangeKind::Date { .. }) => Ok(()),
                (true, _) => Err(EsError::illegal(format!(
                    "Expected date range type but found range type [{}]",
                    kind.name()
                ))),
                (false, RangeKind::Ip) => Err(EsError::illegal(format!(
                    "Expected numeric range type but found non-numeric range [{}]",
                    kind.name()
                ))),
                (false, _) => Ok(()),
            };
        }
        Kind::Metric { kind, .. } => match kind {
            MetricKind::Sum => "sum",
            MetricKind::Min => "min",
            MetricKind::Max => "max",
            MetricKind::Avg => "avg",
            MetricKind::Stats | MetricKind::ValueCount => "stats",
        },
        Kind::Terms { .. } => "terms",
        Kind::ExtStats { .. } => "extended_stats",
        Kind::Percentiles { shape, ranks, .. } => match shape {
            PctShape::Mad => "median_absolute_deviation",
            PctShape::Boxplot => "boxplot",
            _ if *ranks => "percentile_ranks",
            _ => "percentiles",
        },
        Kind::Range { date: Some(_), .. } => "date_range",
        Kind::Range { .. } => "range",
        Kind::IpRange { .. } => "ip_range",
        Kind::IpPrefix { .. } => "ip_prefix",
        _ => return Ok(()),
    };
    Err(crate::ranges::no_such_agg(f, name))
}

/// A row of a range field. The ranges of a document are one value for `value_count` and `cardinality`; a
/// histogram counts the document once in every bucket one of its ranges covers.
#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn collect_range(
    d: &AggDef,
    p: &mut Prep,
    s: &mut St,
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    range: &RangeAgg,
) -> EsResult<()> {
    match (&d.kind, &mut *s) {
        (Kind::Metric { .. }, St::Met(m)) => {
            if range.cols.has(row) {
                m.count += 1;
            }
        }
        (Kind::Cardinality { precision, .. }, St::Card(c)) => {
            if let Some(key) = range.cols.row_key(row) {
                c.add_arc(*precision, &key);
            }
        }
        (
            Kind::Histogram {
                interval,
                offset,
                months,
                zone,
                hard_bounds,
                shift,
                ..
            },
            St::Hist(h, _),
        ) => {
            let mut spans = Vec::new();
            range.cols.row_numbers(&range.kind, row, &mut spans);
            let max = limits::MAX_SHARD_HISTOGRAM_BUCKETS;
            // a zone cuts buckets on its wall clock
            let local = |v: f64| match zone {
                Some(z) => z.to_local(v as i64) as f64,
                None => v,
            };
            let by = Buckets {
                interval: *interval,
                offset: *offset,
                months: *months,
                zone: zone.as_ref(),
            };
            let all = BucketBudget::new(max);
            // the bucket keys of the document, each once
            let mut keys: Vec<i64> = Vec::new();
            for (from, to) in spans {
                crate::util::paced(1);
                let from = hard_bounds.0.map_or(from, |min| from.max(min));
                let to = hard_bounds.1.map_or(to, |max| to.min(max));
                if from > to {
                    continue;
                }
                let (from, to) = (from - shift, to - shift);
                // (the smallest calendar bucket is a month of 28 days)
                let width = if *months > 0 {
                    *months as f64 * 28.0 * 86_400_000.0
                } else {
                    *interval
                };
                if !((to - from) / width < max as f64) {
                    // an open range, or one too wide for the interval: Elasticsearch runs out of memory here
                    return Err(limits::too_many_buckets(max));
                }
                if *months > 0 {
                    let mut key = crate::util_fmt::month_floor(local(from) as i64, *months);
                    let last = crate::util_fmt::month_floor(local(to) as i64, *months);
                    while key <= last {
                        keys.push(f2key(key as f64));
                        let next = crate::util_fmt::add_months(key, *months);
                        if next <= key {
                            break;
                        }
                        key = next;
                    }
                } else if by.by_instant().is_some() {
                    keys.extend(by.between(by.key(from), by.key(to), &all)?.into_iter().map(f2key));
                } else {
                    // (counted, not stepped: above 2^53 adding one to the index changes nothing)
                    let first = ((local(from) - offset) / interval).floor();
                    let last = ((local(to) - offset) / interval).floor();
                    let n = (last - first).clamp(0.0, max as f64) as usize;
                    keys.extend((0..=n).map(|i| f2key((first + i as f64) * interval + offset)));
                }
                if keys.len() > 2 * max {
                    keys.sort_unstable();
                    keys.dedup();
                    if keys.len() > max {
                        return Err(limits::too_many_buckets(max));
                    }
                }
            }
            crate::util::paced(keys.len());
            keys.sort_unstable();
            keys.dedup();
            for key in keys {
                crate::util::paced(1 + d.subs.len());
                if h.len() >= max && !h.contains_key(&key) {
                    return Err(limits::too_many_buckets(max));
                }
                let b = h.entry(key).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        // `missing`, which only asks whether the row has a value
        _ => collect_primary(d, p, s, row, score, ctx, st)?,
    }
    Ok(())
}

/// The further values of a multi-valued row, after its first value went through [`collect_primary`].
/// Semantics follow Elasticsearch doc values: metrics see every value; a bucket aggregation counts the
/// document once in every bucket one of its values falls into; sub-aggregations see the whole document.
#[allow(clippy::too_many_arguments)]
fn collect_extra(
    d: &AggDef,
    p: &mut Prep,
    s: &mut St,
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    m: &crate::index::MultiCol,
    range: std::ops::Range<usize>,
) -> EsResult<()> {
    use crate::index::MvVals;
    crate::util::paced(range.len());
    let r = row as usize;
    let num = |i: usize| match m.vals() {
        MvVals::I(v) => Some(v.get(i) as f64),
        MvVals::F(v) => Some(v.get(i)),
        MvVals::K(_) => None,
    };
    let key = |i: usize, dv: Option<&Dv>| match (m.vals(), dv.map(Dv::whole)) {
        (MvVals::I(v), _) => Some(TKey::I(v.get(i))),
        (MvVals::F(v), _) => Some(TKey::F(v.get(i).to_bits())),
        (MvVals::K(c), Some(Dv::K { dict, .. })) => dict.get(c.get(i) as usize).map(|s| TKey::S(s.clone())),
        _ => None,
    };
    match (&d.kind, s) {
        (Kind::Metric { kind, .. }, St::Met(met)) => {
            for i in range {
                match num(i) {
                    Some(v) => met_add(met, *kind, Some(v)),
                    None if *kind == MetricKind::ValueCount => met.count += 1,
                    None => {}
                }
            }
        }
        (Kind::ExtStats { .. }, St::Ext(m)) => range.filter_map(num).for_each(|v| m.add(v)),
        (Kind::Percentiles { .. }, St::Pct(dg)) => dg.add_all(range.filter_map(num)),
        (Kind::Cardinality { .. }, St::Card(Card { keys: set, .. })) => {
            let dv = p.dv.as_deref().map(Dv::whole);
            if let (true, MvVals::K(codes), Some(Dv::K { dict, .. })) = (p.root, m.vals(), dv) {
                if p.seen.is_empty() {
                    p.seen = vec![0u64; dict.len().div_ceil(64)];
                }
                for c in codes.slice(range) {
                    p.seen[c as usize >> 6] |= 1u64 << (c & 63);
                }
            } else {
                for i in range {
                    if let Some(k) = key(i, p.dv.as_deref()) {
                        set.insert(k);
                    }
                }
            }
        }
        (Kind::Terms { filter, .. }, St::Terms { buckets, .. }) => {
            // values are ascending: comparing with the previous one skips repeats (numbers may repeat)
            let mut prev = key_of(p, r);
            for i in range {
                let k = key(i, p.dv.as_deref());
                if k.is_none() || k == prev {
                    continue;
                }
                prev = k.clone();
                let Some(k) = k else { continue };
                if let Some(f) = filter {
                    let takes = match m.vals() {
                        MvVals::K(c) => *p.takes.entry(c.get(i)).or_insert_with(|| f.accepts(&k)),
                        _ => f.accepts(&k),
                    };
                    if !takes {
                        continue;
                    }
                }
                let b = buckets.entry(k).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += crate::doccount::here();
                for (j, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[j], &mut b.subs[j], row, score, ctx, st)?;
                }
            }
        }
        (Kind::Range { ranges, .. }, St::Many(bs)) => {
            let within =
                |v: f64, from: &Option<f64>, to: &Option<f64>| from.is_none_or(|f| v >= f) && to.is_none_or(|t| v < t);
            let first = p.dv.as_ref().and_then(|dv| dv.f64(r));
            crate::util::paced(ranges.len().saturating_mul(range.len()));
            let odd = |v: f64| !v.is_finite();
            let odd = match first.is_some_and(odd) || range.clone().filter_map(num).any(odd) {
                true => {
                    let all: Vec<f64> = first.into_iter().chain(range.clone().filter_map(num)).collect();
                    let had = odd_ranges(ranges, first.as_slice());
                    let mut new = odd_ranges(ranges, &all);
                    new.retain(|j| had.binary_search(j).is_err());
                    Some(new)
                }
                false => None,
            };
            for (j, (_, from, to)) in ranges.iter().enumerate() {
                let new = match &odd {
                    Some(new) => new.contains(&j),
                    // the first value already counted the document in the ranges it falls into
                    None => {
                        !first.is_some_and(|v| within(v, from, to))
                            && range.clone().filter_map(num).any(|v| within(v, from, to))
                    }
                };
                if new {
                    bs[j].count += crate::doccount::here();
                    for (i, sd) in d.subs.iter().enumerate() {
                        collect_one(sd, &mut p.subs[i], &mut bs[j].subs[i], row, score, ctx, st)?;
                    }
                }
            }
        }
        (
            Kind::Histogram {
                interval,
                offset,
                months,
                zone,
                ..
            },
            St::Hist(h, _),
        ) => {
            let by = Buckets {
                interval: *interval,
                offset: *offset,
                months: *months,
                zone: zone.as_ref(),
            };
            let bucket_of = |v: f64| f2key(by.key(v));
            let mut prev = p.dv.as_ref().and_then(|dv| dv.f64(r)).map(bucket_of);
            for v in range.filter_map(num) {
                let k = bucket_of(v);
                if prev == Some(k) {
                    continue;
                }
                prev = Some(k);
                if h.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS && !h.contains_key(&k) {
                    return Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS));
                }
                let b = h.entry(k).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// One row against one aggregation, reading the row's value in the column.
fn collect_primary(
    d: &AggDef,
    p: &mut Prep,
    s: &mut St,
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
) -> EsResult<()> {
    let r = row as usize;
    match (&d.kind, s) {
        (Kind::Metric { kind, missing, .. }, St::Met(m)) => {
            let v =
                p.dv.as_ref()
                    .and_then(|dv| dv.f64(r))
                    .or_else(|| missing.as_ref().and_then(crate::util_fmt::json_double));
            if let Some(v) = v {
                m.count += 1;
                if *kind != MetricKind::ValueCount {
                    m.sum.add(v);
                    m.min = lower(m.min, v);
                    m.max = higher(m.max, v);
                }
            } else if *kind == MetricKind::ValueCount
                && (p.dv.as_ref().is_some_and(|dv| dv.has(r))
                    // (`_index`: every document has it)
                    || p.const_key.is_some()
                    // a document without an address counts as the `missing` one
                    || (missing.is_some() && matches!(p.field.as_ref().map(|f| &f.ty), Some(FType::Ip))))
            {
                m.count += 1;
            }
        }
        (Kind::Composite { sources, size, after }, St::Comp(map, cut)) => {
            let mut key = std::mem::take(&mut p.key);
            key.clear();
            for (s, dv) in sources.iter().zip(&p.comp) {
                match s.key(dv, r) {
                    Some(k) => key.push(Some(k)),
                    None if s.missing_bucket => key.push(None),
                    // a document without one of the values is in no bucket
                    None => {
                        p.key = key;
                        return Ok(());
                    }
                }
            }
            let b = comp_bucket(d, sources, (*size, after.as_ref()), (map, cut), &key)?;
            p.key = key;
            if let Some(b) = b {
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (Kind::TimeSeries { .. }, St::Comp(map, _)) => {
            let Some(series) = p.comp.first().and_then(|dv| dv.str_arc(r)) else {
                return Ok(());
            };
            let key = vec![Some(TKey::S(series))];
            if map.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS && !map.contains_key(&key) {
                return Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS));
            }
            let b = map.entry(key).or_insert_with(|| Bucket {
                count: 0,
                subs: d.subs.iter().map(new_state).collect(),
            });
            b.count += crate::doccount::here();
            for (i, sd) in d.subs.iter().enumerate() {
                collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
            }
        }
        (Kind::ExtStats { missing, .. }, St::Ext(m)) => {
            let v =
                p.dv.as_ref()
                    .and_then(|dv| dv.f64(r))
                    .or_else(|| missing.as_ref().and_then(crate::util_fmt::json_double));
            if let Some(v) = v {
                m.add(v);
            }
        }
        (Kind::Percentiles { missing, .. }, St::Pct(dg)) => {
            let v =
                p.dv.as_ref()
                    .and_then(|dv| dv.f64(r))
                    .or_else(|| missing.as_ref().and_then(crate::util_fmt::json_double));
            if let Some(v) = v {
                dg.add(v);
            }
        }
        (Kind::Cardinality { .. }, St::Card(Card { keys: set, .. })) => {
            // keyword: the key is a shared pointer to the segment dictionary; clone only for a new value
            if let Some(dv) = p.dv.as_deref() {
                if let (Dv::K { dict, .. }, Some(c)) = (dv.whole(), dv.code(r)) {
                    if p.root {
                        // root: only mark the code; strings — once per segment (flush_seen)
                        if p.seen.is_empty() {
                            p.seen = vec![0u64; dict.len().div_ceil(64)];
                        }
                        p.seen[c as usize >> 6] |= 1u64 << (c & 63);
                        return Ok(());
                    }
                    if let Some(k) = dict.get(c as usize) {
                        let probe = TKey::S(k.clone());
                        if !set.contains(&probe) {
                            set.insert(probe);
                        }
                        return Ok(());
                    }
                }
            }
            if let Some(k) = key_of(p, r) {
                set.insert(k);
            }
        }
        (Kind::Terms { missing, filter, .. }, St::Terms { buckets, .. }) => {
            // fast path: keyword by segment dictionary ordinal. For a root aggregation — an array of slots
            // "code → bucket index" (no string hashing on every row), otherwise — lookup by key.
            if p.const_key.is_none() {
                let Prep {
                    dv,
                    root,
                    slots,
                    subs,
                    takes,
                    ..
                } = &mut *p;
                if let Some(dv) = dv.as_deref() {
                    if let (Dv::K { dict, .. }, Some(c)) = (dv.whole(), dv.code(r)) {
                        let c = c as usize;
                        let idx = if *root {
                            if slots.is_empty() {
                                *slots = vec![u32::MAX; dict.len()];
                            }
                            match slots[c] {
                                REFUSED => return Ok(()),
                                u32::MAX => {
                                    let key = TKey::S(dict[c].clone());
                                    if filter.as_ref().is_some_and(|f| !f.accepts(&key)) {
                                        slots[c] = REFUSED;
                                        return Ok(());
                                    }
                                    let e = buckets.entry(key);
                                    let i = e.index();
                                    e.or_insert_with(|| Bucket {
                                        count: 0,
                                        subs: d.subs.iter().map(new_state).collect(),
                                    });
                                    slots[c] = i as u32;
                                    i
                                }
                                i => i as usize,
                            }
                        } else {
                            let key = TKey::S(dict[c].clone());
                            if let Some(f) = filter {
                                if !*takes.entry(c as u32).or_insert_with(|| f.accepts(&key)) {
                                    return Ok(());
                                }
                            }
                            let e = buckets.entry(key);
                            let i = e.index();
                            e.or_insert_with(|| Bucket {
                                count: 0,
                                subs: d.subs.iter().map(new_state).collect(),
                            });
                            i
                        };
                        if let Some((_, b)) = buckets.get_index_mut(idx) {
                            b.count += crate::doccount::here();
                            for (i, sd) in d.subs.iter().enumerate() {
                                collect_one(sd, &mut subs[i], &mut b.subs[i], row, score, ctx, st)?;
                            }
                        }
                        return Ok(());
                    }
                }
            }
            let k = key_of(p, r).or_else(|| {
                missing
                    .as_ref()
                    .map(|m| missing_term_key(m, p.field.as_ref().map(|f| &f.ty)))
            });
            // (terms the request rules out form no bucket: what is below them is not collected)
            if let Some(k) = k.filter(|k| filter.as_ref().is_none_or(|f| f.accepts(k))) {
                let b = buckets.entry(k).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (Kind::Missing { .. }, St::One(b)) => {
            if p.const_key.is_none() && !p.dv.as_ref().is_some_and(|dv| dv.has(r)) {
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (Kind::Filter(_), St::One(b)) => {
            if p.docs[0].contains(row) {
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (Kind::Filters { .. }, St::Many(bs)) => {
            crate::util::paced(bs.len());
            for (j, b) in bs.iter_mut().enumerate() {
                if p.docs[j].contains(row) {
                    b.count += crate::doccount::here();
                    for (i, sd) in d.subs.iter().enumerate() {
                        collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                    }
                }
            }
        }
        (Kind::Range { ranges, .. }, St::Many(bs)) => {
            if let Some(v) = p.dv.as_ref().and_then(|dv| dv.f64(r)) {
                crate::util::paced(ranges.len());
                let odd = (!v.is_finite()).then(|| odd_ranges(ranges, &[v]));
                for (j, (_, from, to)) in ranges.iter().enumerate() {
                    let within = match &odd {
                        Some(l) => l.binary_search(&j).is_ok(),
                        None => from.is_none_or(|f| v >= f) && to.is_none_or(|t| v < t),
                    };
                    if within {
                        bs[j].count += crate::doccount::here();
                        for (i, sd) in d.subs.iter().enumerate() {
                            collect_one(sd, &mut p.subs[i], &mut bs[j].subs[i], row, score, ctx, st)?;
                        }
                    }
                }
            }
        }
        (
            Kind::Histogram {
                interval,
                offset,
                months,
                zone,
                ..
            },
            St::Hist(h, _),
        ) => {
            if let Some(v) = p.dv.as_ref().and_then(|dv| dv.f64(r)) {
                let by = Buckets {
                    interval: *interval,
                    offset: *offset,
                    months: *months,
                    zone: zone.as_ref(),
                };
                let key = f2key(by.key(v));
                // memory guard for one histogram on a shard (ES relies on the request circuit breaker here);
                // the lookup only runs once the map is already at the cap
                if h.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS && !h.contains_key(&key) {
                    return Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS));
                }
                let b = h.entry(key).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        // everything else is uncommon and lives in `collect_rare`
        (_, s) => return collect_rare(d, p, s, row, score, ctx, st),
    }
    Ok(())
}

/// The column number of a runtime field of the request: it has one that is made ([`values_of`]).
const RUNTIME: u32 = u32::MAX;

/// A field of a search, a runtime field included, which goes before a mapped one.
fn known<'a>(ctx: &'a ShardCtx<'_>, name: &str) -> Option<std::borrow::Cow<'a, FieldDef>> {
    use std::borrow::Cow;
    match ctx.runtime_field(name) {
        None => ctx.mapping.get(name).map(Cow::Borrowed),
        Some(_) => field_type(ctx, name).map(|t| Cow::Owned(FieldDef::computed(name.to_string(), t, RUNTIME))),
    }
}

/// The type of a field of a search, a runtime field included.
fn field_type(ctx: &ShardCtx<'_>, name: &str) -> Option<FType> {
    match ctx.runtime_field(name).map(|f| f.typ.as_str()) {
        Some("long") => Some(FType::Long),
        Some("double") => Some(FType::Double),
        Some("boolean") => Some(FType::Boolean),
        Some("date") => Some(FType::Date {
            format: "strict_date_optional_time||epoch_millis".into(),
        }),
        Some(_) => Some(FType::Keyword { ignore_above: None }),
        None => ctx.mapping.get(name).map(|f| f.ty.clone()),
    }
}

/// The sorts of `top_hits` and `top_metrics`, built by every shard ([`crate::search::check_sorts`]), and how large the
/// filters are.
fn check_top_sorts(defs: &[AggDef], ctx: &ShardCtx<'_>) -> EsResult<()> {
    for d in defs {
        match &d.kind {
            Kind::TopHits { sort, size, from, .. } => {
                let (most, window) = (
                    crate::nested::inner_window(&ctx.index.settings),
                    size.saturating_add(*from),
                );
                if window as u64 > most {
                    return Err(EsError::illegal(format!(
                        "Top hits result window is too large, the top hits aggregator [{}]'s from + size must be less than or equal to: [{most}] but was [{window}]. This limit can be set by changing the [index.max_inner_result_window] index level setting.",
                        d.name
                    )));
                }
                crate::search::check_sorts(ctx, sort)?;
            }
            Kind::Filter(q) | Kind::Global(Some(q)) => ctx.check_sizes(q)?,
            Kind::Filters { named, .. } => named.iter().try_for_each(|(_, q)| ctx.check_sizes(q))?,
            Kind::X(x) => {
                if let ext::XDef::TopMetrics { sort, .. } = &**x {
                    crate::search::check_sorts(ctx, sort)?;
                }
            }
            _ => {}
        }
        check_top_sorts(&d.subs, ctx)?;
    }
    Ok(())
}

impl ShardAggs {
    pub fn new(spec: &J, ctx: &ShardCtx<'_>) -> EsResult<ShardAggs> {
        let mut defs = parse(spec)?;
        ext::mark_many(&mut defs, false);
        check_orders(&defs, &ctx.index.name)?;
        bind_ip(&mut defs, &|f| field_type(ctx, f)).map_err(|e| {
            // a value that is not an address fails the shard, as in Elasticsearch
            if matches!(
                e.typ.as_str(),
                "parse_exception" | "number_format_exception" | "illegal_argument_exception"
            ) {
                EsError::shard_failure(e, &ctx.index.name)
            } else {
                e
            }
        })?;
        check_values(&defs, ctx).map_err(|e| EsError::shard_failure(e, &ctx.index.name))?;
        check_top_sorts(&defs, ctx)?;
        ext::check_shard(&defs, ctx, false).map_err(|e| EsError::shard_failure(e, &ctx.index.name))?;
        let states = defs.iter().map(new_state).collect();
        let mut a = ShardAggs {
            wants_zero: wants_zero(&defs),
            deferred: ext::begin_shard(&defs),
            later: None,
            defs,
            states,
            single_shard: false,
            types: HashMap::new(),
            zero: HashMap::new(),
        };
        a.record_types(ctx);
        Ok(a)
    }

    /// Some root aggregation could take its counts from a value index when the query of a segment is a key
    /// range (the `kr` of [`ShardAggs::collect`]), or read the column instead of a row set
    /// ([`ShardAggs::collect_key_range`]).
    pub fn wants_key_range(&self) -> bool {
        self.defs.iter().any(|d| {
            d.subs.is_empty()
                && match &d.kind {
                    Kind::Histogram { .. } => true,
                    Kind::X(x) => matches!(&**x, ext::XDef::AutoDate(_)),
                    _ => false,
                }
        })
    }

    /// Every root aggregation is a `geo_centroid`, which some clauses answer without a row set
    /// ([`ShardAggs::collect_geo_total`]).
    pub fn wants_geo_total(&self) -> bool {
        !self.defs.is_empty()
            && self.defs.iter().all(|d| {
                d.subs.is_empty()
                    && matches!(
                        d.kind,
                        Kind::Nums {
                            op: NumsOp::GeoCentroid,
                            ..
                        }
                    )
            })
    }

    /// Collects the live matches of `c` in a segment from the totals the clause can tell (`exec::Clause::geo_total`)
    /// and gives their number. `None`: nothing was collected, the caller collects the rows.
    pub fn collect_geo_total(
        &mut self,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        c: &dyn crate::exec::Clause,
    ) -> EsResult<Option<u64>> {
        if self.wants_zero || !ctx.new_exec || crate::doccount::is_used(ctx.mapping) {
            return Ok(None);
        }
        crate::memgov::check_search("<agg>")?;
        geoblock::run_total(&self.defs, &mut self.states, ctx, st, c)
    }

    /// Collects a segment whose query is exactly the rows with a key of a column in the range `kr`
    /// (`exec::Clause::as_key_range`), `n` of them live, from the value index or the column without a row
    /// set, when every root aggregation can (histograms and `auto_date_histogram` without sub-aggregations:
    /// `block::count_key_range`). `false`: nothing was collected, the caller collects the rows.
    pub fn collect_key_range(
        &mut self,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        kr: crate::exec::KeyRange,
        n: u64,
    ) -> EsResult<bool> {
        if self.wants_zero || !ctx.new_exec || crate::doccount::is_used(ctx.mapping) {
            return Ok(false);
        }
        if self.deferred {
            ext::enter_segment(ctx, st);
        }
        if !self.defs.iter().all(block::may_count) {
            return Ok(false);
        }
        let mut counted = Vec::with_capacity(self.defs.len());
        for d in &self.defs {
            let Some(p) = block::plan_root(d, ctx, st, n)? else {
                return Ok(false);
            };
            match block::count_key_range(p, st, kr, n)? {
                Some(c) => counted.push(c),
                None => return Ok(false),
            }
        }
        for ((c, d), s) in counted.into_iter().zip(&self.defs).zip(self.states.iter_mut()) {
            block::write_counted(c, d, s, st)?;
        }
        Ok(true)
    }

    /// [`ShardAggs::collect`]; `false`: the time of the search was over in it, and only some of the rows are in.
    pub fn collect_in_time(
        &mut self,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        docs: &RoaringBitmap,
        scores: Option<&[f32]>,
        kr: Option<crate::exec::KeyRange>,
    ) -> EsResult<bool> {
        let mut collect = || match self.defs.iter().any(beyond) {
            true => self.collect(ctx, st, docs, scores, kr),
            false => crate::scorefn::among(st, docs, || self.collect(ctx, st, docs, scores, kr)),
        };
        match crate::util::cut_short(&mut collect) {
            Some(r) => r.map(|()| true),
            None => Ok(false),
        }
    }

    /// Collects the rows `docs` of a segment. `kr`: the query of this segment is exactly the rows with a key
    /// of a column in a range (`exec::Clause::as_key_range`), when the caller knows it.
    pub fn collect(
        &mut self,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        docs: &RoaringBitmap,
        scores: Option<&[f32]>,
        kr: Option<crate::exec::KeyRange>,
    ) -> EsResult<()> {
        // (one that goes beyond what was found does not take the others with it: their scripts see only what was found)
        let mixed = self.defs.iter().any(beyond) && self.defs.iter().any(filters_by_script);
        if ctx.mapping.computed.is_none() && !mixed {
            let wide = ctx.new_exec && !self.deferred && !self.wants_zero && scores.is_none();
            let wide = wide && !crate::doccount::is_used(ctx.mapping);
            if self.later.is_none() {
                self.later = Some(match wide {
                    true => wide::choose(&self.defs, ctx, st, docs)?,
                    false => Vec::new(),
                });
            }
            let mut later = std::mem::take(&mut self.later);
            wide::take(later.as_deref_mut().unwrap_or_default(), &mut self.defs, ctx, st, docs);
            self.later = later;
            let out = self.collect_all(ctx, st, docs, scores, kr);
            self.put_back();
            return out;
        }
        // the column of a script is as large as that of a field and there may be a hundred of them: the root aggregations
        // are collected one after another, each with its columns
        scripts::with_scores(ctx, scores, || {
            let (defs, states) = (std::mem::take(&mut self.defs), std::mem::take(&mut self.states));
            let mut out = Ok(());
            let mut ended = None;
            let mut done = Vec::with_capacity(states.len());
            let mut kept = Vec::with_capacity(defs.len());
            for (d, s) in defs.into_iter().zip(states) {
                if out.is_ok() && ended.is_none() {
                    // (it takes all documents by itself, and each of them alike)
                    let ones = matches!(d.kind, Kind::Global(_)).then(|| vec![1.0; st.seg.rows as usize]);
                    let _alike = ones.as_ref().map(|s| scripts::scores_are(ctx, s));
                    let scores = ones.as_deref().or(scores);
                    let rows = scripts::window(&d, st.seg.rows);
                    let own;
                    let within = match &d.kind {
                        _ if !mixed || !filters_by_script(&d) => None,
                        // (its documents are others than those found, and all it has)
                        Kind::Global(_) if !d.subs.iter().any(beyond) => {
                            // (an error, or the end of the time, must not take the states of the others with it)
                            let rows = std::panic::AssertUnwindSafe(|| global_rows(&d, ctx, st));
                            own = match std::panic::catch_unwind(rows) {
                                Ok(Ok(rows)) => rows,
                                r => {
                                    match r {
                                        Ok(e) => out = e.map(drop),
                                        Err(e) => ended = Some(e),
                                    }
                                    kept.push(d);
                                    done.push(s);
                                    continue;
                                }
                            };
                            Some(&own)
                        }
                        _ => (!beyond(&d)).then_some(docs),
                    };
                    (self.defs, self.states) = (vec![d], vec![s]);
                    // (when the time is over, what there is goes out: every state under its own definition)
                    let mut all = || match rows {
                        Some(n) => self.collect_windows(ctx, st, docs, scores, n),
                        None => self.collect_all(ctx, st, docs, scores, kr),
                    };
                    let one = std::panic::AssertUnwindSafe(|| match within {
                        Some(rows) => crate::scorefn::among(st, rows, all),
                        None => all(),
                    });
                    match std::panic::catch_unwind(one) {
                        Ok(r) => out = r,
                        Err(e) => ended = Some(e),
                    }
                    kept.append(&mut self.defs);
                    done.append(&mut self.states);
                } else {
                    kept.push(d);
                    done.push(s);
                }
            }
            (self.defs, self.states) = (kept, done);
            if let Some(e) = ended {
                std::panic::resume_unwind(e);
            }
            out
        })
    }

    /// The rows of a segment `n` at a time, as if each window of them were a segment: the columns of scripts have the
    /// rows of a window alone.
    fn collect_windows(
        &mut self,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        docs: &RoaringBitmap,
        scores: Option<&[f32]>,
        n: u32,
    ) -> EsResult<()> {
        let mut from = 0;
        while from < st.seg.rows {
            let to = from.saturating_add(n).min(st.seg.rows);
            let mut some = RoaringBitmap::new();
            some.insert_range(from..to);
            some &= docs;
            if !some.is_empty() {
                crate::scorefn::among(st, &some, || self.collect_all(ctx, st, &some, scores, None))?;
            }
            from = to;
        }
        Ok(())
    }

    fn put_back(&mut self) {
        wide::put_back(self.later.as_deref_mut().unwrap_or_default(), &mut self.defs);
    }

    /// All root aggregations together.
    fn collect_all(
        &mut self,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        docs: &RoaringBitmap,
        scores: Option<&[f32]>,
        kr: Option<crate::exec::KeyRange>,
    ) -> EsResult<()> {
        crate::memgov::check_search("<agg>")?;
        if self.deferred {
            ext::enter_segment(ctx, st);
        }
        // block mode (`block`) for the root aggregations it covers in this segment, on the clause executor
        // (the oracle's legacy mode keeps every aggregation on the row-by-row collectors below). Plans are made
        // first and the legacy preparations of the others next, so that an error reaches the response as the
        // row-by-row path gives it; terms with `min_doc_count: 0` read the dictionaries of every segment
        // through the preparations and keep the whole request there.
        // (documents that count for several are counted row by row)
        let counts = crate::doccount::of(ctx, st)?;
        let _one = crate::doccount::Scope::new();
        let blocks = ctx.new_exec && !self.wants_zero && counts.is_none();
        let mut plans: Vec<Option<block::Planned>> = Vec::with_capacity(self.defs.len());
        for d in &self.defs {
            plans.push(match blocks {
                true => {
                    let sel = match d.kind {
                        Kind::Global(_) => u64::MAX,
                        _ => docs.len(),
                    };
                    block::plan_root(d, ctx, st, sel)?
                }
                false => None,
            });
        }
        // (root aggregations over a `geo_point` field the block plans leave: `geoblock`)
        let mut geo: Vec<Option<geoblock::Planned>> = Vec::with_capacity(self.defs.len());
        for (d, b) in self.defs.iter().zip(&plans) {
            geo.push(match b.is_none() && blocks {
                true => geoblock::plan(d, ctx, st)?,
                false => None,
            });
        }
        let mut paged = vec![false; self.defs.len()];
        let _leaving = scripts::leaving();
        let _reached = (ctx.mapping.computed.is_some() && self.defs.len() == 1).then(|| scripts::reached(docs));
        if blocks && !self.deferred {
            for ((d, s), p) in self.defs.iter().zip(self.states.iter_mut()).zip(&mut paged) {
                *p = comp::run(d, s, ctx, st, docs, scores)?;
            }
        }
        let mut preps: Vec<Prep> = self
            .defs
            .iter()
            .zip(plans.iter().zip(&geo).zip(&paged))
            .map(|(d, ((b, g), paged))| {
                if b.is_some() || g.is_some() || *paged {
                    Ok(Prep::idle())
                } else {
                    prep(d, ctx, st)
                }
            })
            .collect::<EsResult<_>>()?;
        for p in preps.iter_mut() {
            p.root = true;
        }
        if self.wants_zero {
            gather_zero(&self.defs, &preps, "", &mut self.zero);
        }
        // (`global`: every live row of the segment, not only those the query matched)
        let mut live: Option<RoaringBitmap> = None;
        let picked = block::Rows::new(docs);
        // root aggregations do not depend on each other: those of a large selection run on the current pool,
        // each over the rows in order
        let n = plans.iter().flatten().count();
        let threads = rayon::current_num_threads();
        if n > 1 && threads > 1 && block::spare_threads(ctx) && docs.len().saturating_mul(n as u64) >= block::PAR_VALUES
        {
            use rayon::prelude::*;
            let mode = crate::exec::Mode::current();
            let mut work = Vec::with_capacity(n);
            for ((b, d), s) in plans.iter_mut().zip(&self.defs).zip(self.states.iter_mut()) {
                if !matches!(d.kind, Kind::Global(_)) {
                    work.extend(b.take().map(|b| (b, d, s)));
                }
            }
            let each = work.len().div_ceil(threads);
            let done: Vec<EsResult<()>> = work
                .into_par_iter()
                .with_min_len(each)
                .map(|(b, d, s)| {
                    let _one = crate::doccount::Scope::new();
                    mode.run(|| block::run_root(b, d, s, ctx, st, &picked, kr))
                })
                .collect();
            done.into_iter().collect::<EsResult<()>>()?;
        }
        for (i, b) in plans.into_iter().enumerate() {
            if let Some(b) = b {
                if matches!(self.defs[i].kind, Kind::Global(_)) {
                    let all = match &mut live {
                        Some(l) => l,
                        l => l.insert(global_rows(&self.defs[i], ctx, st)?),
                    };
                    block::run_root(
                        b,
                        &self.defs[i],
                        &mut self.states[i],
                        ctx,
                        st,
                        &block::Rows::new(all),
                        None,
                    )?;
                    continue;
                }
                block::run_root(b, &self.defs[i], &mut self.states[i], ctx, st, &picked, kr)?;
            }
        }
        for (i, g) in geo.into_iter().enumerate() {
            if let Some(g) = g {
                geoblock::run(g, &self.defs[i], &mut self.states[i], docs)?;
            }
        }
        // (the codes root cardinalities saw are no part of their states yet: those of the rows that were read count also
        // when the time is over)
        let read = std::panic::AssertUnwindSafe(|| self.collect_rows(ctx, st, docs, scores, &mut preps, live, &counts));
        let read = std::panic::catch_unwind(read);
        // codes seen by root cardinalities → values
        // (hashed now: the estimate needs only the hashes, ES too hashes the values of a segment's ordinals)
        for ((d, p), s) in self.defs.iter().zip(preps.iter()).zip(self.states.iter_mut()) {
            if let (Kind::Cardinality { precision, .. }, St::Card(card), Some(Dv::K { dict, .. })) =
                (&d.kind, s, p.dv.as_deref().map(Dv::whole))
            {
                for (w, bits) in p.seen.iter().enumerate() {
                    let mut b = *bits;
                    while b != 0 {
                        let c = w * 64 + b.trailing_zeros() as usize;
                        b &= b - 1;
                        card.add_arc(*precision, &dict[c]);
                    }
                }
            }
        }
        read.unwrap_or_else(|e| std::panic::resume_unwind(e))
    }

    /// The part of [`ShardAggs::collect_all`] that goes row by row.
    #[allow(clippy::too_many_arguments)]
    fn collect_rows(
        &mut self,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        docs: &RoaringBitmap,
        scores: Option<&[f32]>,
        preps: &mut [Prep],
        mut live: Option<RoaringBitmap>,
        counts: &Option<Arc<Dv>>,
    ) -> EsResult<()> {
        let here = crate::doccount::Scope::new();
        // columnar collectors for frequent root shapes (terms over keyword with metrics, metrics, cardinality):
        // one dense loop over rows per aggregation, without matching on variants for every row
        let mut generic: Vec<usize> = Vec::new();
        for (i, d) in self.defs.iter().enumerate() {
            if preps[i].idle {
                continue;
            }
            if matches!(d.kind, Kind::Global(_)) {
                // every live row of the segment, not only those the query matched
                let all = match &mut live {
                    Some(l) => l,
                    l => l.insert(global_rows(&self.defs[i], ctx, st)?),
                };
                for (k, row) in all.iter().enumerate() {
                    if k % 4096 == 0 {
                        crate::memgov::check_search("<agg>")?;
                    }
                    crate::util::paced(1);
                    here.at(counts, row);
                    collect_one(d, &mut preps[i], &mut self.states[i], row, 1.0, ctx, st)?;
                }
                continue;
            }
            if counts.is_some() || !fast_collect(d, &mut preps[i], &mut self.states[i], docs, st.seg.rows) {
                generic.push(i);
            }
        }
        if let Some(i) = generic
            .iter()
            .position(|i| xstats::only_script(&self.defs[*i]))
            .filter(|_| generic.len() == 1)
        {
            let i = generic.remove(i);
            xstats::collect_rows(&self.defs[i], &mut preps[i], &mut self.states[i], docs, scores)?;
        }
        if !generic.is_empty() {
            let scripts = generic.iter().any(|i| xstats::has_script(&self.defs[*i]));
            let mut rows = || {
                for (k, row) in docs.iter().enumerate() {
                    // (buckets take memory as rows come: looked at now and then)
                    if k % 4096 == 0 {
                        crate::memgov::check_search("<agg>")?;
                    }
                    let score = scores.map_or(0.0, |s| s[row as usize]);
                    crate::util::paced(generic.len());
                    here.at(counts, row);
                    for &i in &generic {
                        collect_one(&self.defs[i], &mut preps[i], &mut self.states[i], row, score, ctx, st)?;
                    }
                }
                Ok(())
            };
            match scripts {
                true => crate::api::guarded_reading(rows)?,
                false => rows()?,
            }
        }
        Ok(())
    }

    /// After the last segment of the shard: the aggregations that choose their documents or buckets from
    /// the whole shard collect their sub-aggregations now. `false`: the time of the search was over in it.
    pub fn finish_collect(&mut self, ctx: &ShardCtx<'_>) -> EsResult<bool> {
        self.put_back();
        let later = self.later.take().unwrap_or_default();
        let mut whole = true;
        if !later.is_empty() {
            wide::choose_buckets(&later, &self.defs, &mut self.states);
            match crate::util::cut_short(|| wide::collect(&later, &self.defs, &mut self.states, ctx)) {
                Some(r) => r?,
                None => whole = false,
            }
        }
        if self.deferred {
            let defs = &self.defs;
            let states = &mut self.states;
            let replay = |states: &mut [St]| ext::replay_all(defs, states, ctx, &mut ext::Walk::default());
            match crate::util::cut_short(|| replay(states)) {
                Some(r) => r?,
                None => {
                    // (what was remembered for them is of no use half done: they are those of a shard without documents, and
                    // the others keep what they have)
                    whole = false;
                    ext::begin_shard(defs);
                    for (d, s) in defs.iter().zip(states.iter_mut()) {
                        if ext::begin_shard(std::slice::from_ref(d)) {
                            *s = new_state(d);
                        }
                    }
                    crate::util::without_end(|| replay(states))?;
                }
            }
        }
        // (the scripts at the end of a shard run after the time of the search, as in Elasticsearch, but not for ever)
        crate::util::with_time(std::time::Duration::from_secs(1), || {
            for (d, s) in self.defs.iter().zip(self.states.iter_mut()) {
                if let (Kind::X(x), St::X(s)) = (&d.kind, s) {
                    if let (ext::XDef::Stats(def), ext::XSt::Stats(s)) = (&**x, &mut **s) {
                        xstats::combine_here(def, s)?;
                    }
                }
            }
            xstats::settle(&self.defs)
        })?;
        if has_top(&self.defs) {
            let read = || read_top(&self.defs, &mut self.states, ctx, &mut Vec::new(), &mut TopBinds::new());
            match crate::util::cut_short(read) {
                Some(r) => r?,
                None => whole = false,
            }
        }
        Ok(whole)
    }

    /// Trimming terms to shard_size on the shard (as in ES before sending to the coordinator).
    pub fn finish_shard(&mut self, num_shards: usize) {
        let _compiled = xstats::Compiled::new();
        self.single_shard = num_shards == 1;
        type Zero = HashMap<String, rustc_hash::FxHashSet<TKey>>;
        /// The error bound a shard reports for the buckets it kept (`len` of them out of the `ssz` it may
        /// send): none in key order or when it sent every bucket it has, the smallest count it kept when
        /// the largest counts come first, unknown (`u64::MAX`) in any other order. A single shard has no
        /// error to add up, but stays unknown where it is.
        fn shard_error(order: &[(OrderKey, bool)], len: usize, ssz: usize, single: bool, min: u64) -> u64 {
            // (`multi_terms` passes 0: it reports no bound, only whether one is known)
            let key_order = matches!(order.first(), Some((OrderKey::Key, _)));
            let count_desc = matches!(order.first(), Some((OrderKey::Count, true)));
            if len == 0 || len < ssz || key_order {
                0
            } else if count_desc {
                if single {
                    0
                } else {
                    min
                }
            } else {
                u64::MAX
            }
        }
        fn walk(defs: &[AggDef], states: &mut [St], single: bool, zero: &Zero, path: &str) {
            for (d, s) in defs.iter().zip(states.iter_mut()) {
                crate::util::paced(1);
                let here = match (zero.is_empty(), path.is_empty()) {
                    (true, _) => String::new(),
                    (false, true) => d.name.clone(),
                    (false, false) => format!("{path}>{}", d.name),
                };
                let walk = |defs: &[AggDef], states: &mut [St], single: bool| walk(defs, states, single, zero, &here);
                match (&d.kind, s) {
                    (
                        Kind::Terms {
                            size,
                            shard_size,
                            order,
                            min_doc_count,
                            filter,
                            ..
                        },
                        St::Terms {
                            buckets,
                            other,
                            error,
                            shard_size: ss,
                            truncated_len,
                            ..
                        },
                    ) => {
                        // `min_doc_count: 0`: every term of the shard has a bucket
                        if let (0, Some(terms)) = (*min_doc_count, zero.get(&here)) {
                            for k in terms {
                                crate::util::paced(1);
                                if !buckets.contains_key(k) {
                                    crate::memgov::tick("<agg>");
                                    buckets.insert(
                                        k.clone(),
                                        Bucket {
                                            count: 0,
                                            subs: d.subs.iter().map(new_state).collect(),
                                        },
                                    );
                                }
                            }
                        }
                        // terms the request rules out form no bucket and are not counted as "other"
                        if let Some(f) = filter {
                            buckets.retain(|k, _| f.accepts(k));
                        }
                        // (the subs of a bucket may take long, a script of each: those of the buckets that stay, unless the
                        // order needs them all)
                        let by_sub = order.iter().any(|(k, _)| matches!(k, OrderKey::Path(_)));
                        if by_sub {
                            for b in buckets.values_mut() {
                                walk(&d.subs, &mut b.subs, single);
                            }
                        }
                        let ssz = shard_keep(order, *size, *shard_size);
                        *ss = ssz;
                        let mut list: Vec<(TKey, Bucket)> = buckets.drain(..).collect();
                        list.retain(|(_, b)| b.count >= (*min_doc_count).min(1));
                        let total: u64 = list.iter().map(|(_, b)| b.count).sum();
                        top_buckets(&mut list, ssz, order, &d.subs);
                        *truncated_len = list.len();
                        let kept: u64 = list.iter().map(|(_, b)| b.count).sum();
                        // (`wide` may have left some out before)
                        *other += total - kept;
                        let min = list.iter().map(|(_, b)| b.count).min().unwrap_or(0);
                        *error = shard_error(order, list.len(), ssz, single, min);
                        if !by_sub {
                            for (_, b) in list.iter_mut() {
                                walk(&d.subs, &mut b.subs, single);
                            }
                        }
                        *buckets = list.into_iter().collect();
                    }
                    (
                        Kind::MultiTerms {
                            sources,
                            size,
                            shard_size,
                            order,
                            ..
                        },
                        St::MTerms(map, other, error),
                    ) => {
                        let keep = shard_keep(order, *size, *shard_size);
                        let mut list: Vec<(Vec<Option<TKey>>, Bucket)> = std::mem::take(map).into_iter().collect();
                        let total: u64 = list.iter().map(|(_, b)| b.count).sum();
                        sort_multi(&mut list, sources, order, &d.subs);
                        list.truncate(keep);
                        for (_, b) in list.iter_mut() {
                            walk(&d.subs, &mut b.subs, single);
                        }
                        // (`cut_for_top` may have left some out before)
                        *other += total - list.iter().map(|(_, b)| b.count).sum::<u64>();
                        *error = shard_error(order, list.len(), keep, single, 0);
                        *map = list.into_iter().collect();
                    }
                    (Kind::Composite { sources, size, after }, St::Comp(map, _)) => {
                        // a shard sends only what can be on the page: its first `size` buckets after `after`
                        let mut page = comp_page(sources, std::mem::take(map), after.as_ref(), *size);
                        for (_, b) in page.iter_mut() {
                            walk(&d.subs, &mut b.subs, single);
                        }
                        *map = page.into_iter().collect();
                    }
                    (Kind::TimeSeries { size, .. }, St::Comp(map, _)) => {
                        // a shard sends its first series in the order of `_tsid`
                        if map.len() > *size {
                            let id = |k: &[Option<TKey>]| match k {
                                [Some(TKey::S(s))] => crate::tseries::id_part(s).to_string(),
                                _ => String::new(),
                            };
                            let mut list: Vec<_> = std::mem::take(map).into_iter().collect();
                            list.sort_by_cached_key(|(k, _)| id(k));
                            list.truncate(*size);
                            *map = list.into_iter().collect();
                        }
                        for b in map.values_mut() {
                            walk(&d.subs, &mut b.subs, single);
                        }
                    }
                    (Kind::IpPrefix { .. }, St::Comp(map, _)) => {
                        for b in map.values_mut() {
                            walk(&d.subs, &mut b.subs, single);
                        }
                    }
                    (Kind::X(x), St::X(s)) => {
                        ext::finish_shard(d, x, s, single, &mut |states: &mut [St]| walk(&d.subs, states, single))
                    }
                    (_, St::One(b)) | (_, St::Rev(b, _)) => walk(&d.subs, &mut b.subs, single),
                    (_, St::Many(bs)) => {
                        for b in bs {
                            walk(&d.subs, &mut b.subs, single);
                        }
                    }
                    (_, St::Hist(h, _)) => {
                        for b in h.values_mut() {
                            walk(&d.subs, &mut b.subs, single);
                        }
                    }
                    (Kind::TopHits { .. }, St::Top(list, ..)) => cut_top(d, list),
                    // only the sum value goes to the coordinator, without compensation
                    (_, St::Met(m)) => m.sum.delta = 0.0,
                    (_, St::Ext(m)) => {
                        m.sum.delta = 0.0;
                        m.sum_sq.delta = 0.0;
                    }
                    (Kind::Nums { op, .. }, St::Nums(acc)) => op.sent(acc),
                    _ => {}
                }
            }
        }
        let single = self.single_shard;
        let zero = std::mem::take(&mut self.zero);
        walk(&self.defs, &mut self.states, single, &zero, "");
    }
}

/// Value of a single sub-aggregation metric (for sorting and paths).
fn metric_value(d: &AggDef, s: &St, sub: Option<&str>) -> Option<f64> {
    match (&d.kind, s) {
        (Kind::Metric { kind, .. }, St::Met(m)) => {
            let k = match sub {
                Some("count") => MetricKind::ValueCount,
                Some("sum") => MetricKind::Sum,
                Some("min") => MetricKind::Min,
                Some("max") => MetricKind::Max,
                Some("avg") => MetricKind::Avg,
                _ => *kind,
            };
            match k {
                MetricKind::Sum => Some(m.sum.value),
                MetricKind::ValueCount => Some(m.count as f64),
                // (of no values it is infinite in Elasticsearch, not NaN as the others)
                MetricKind::Min => Some(if m.count > 0 { m.min } else { f64::INFINITY }),
                MetricKind::Max => Some(if m.count > 0 { m.max } else { f64::NEG_INFINITY }),
                MetricKind::Avg | MetricKind::Stats => (m.count > 0).then(|| m.sum.value / m.count as f64),
            }
        }
        (Kind::Cardinality { precision, ip, .. }, St::Card(c)) => Some(card_estimate(c, *precision, *ip) as f64),
        (Kind::ExtStats { sigma, .. }, St::Ext(m)) => {
            let std = m.variance().map(f64::sqrt);
            match sub.unwrap_or("avg") {
                "count" => Some(m.count as f64),
                "sum" => Some(m.sum.value),
                "min" => Some(if m.count > 0 { m.min } else { f64::INFINITY }),
                "max" => Some(if m.count > 0 { m.max } else { f64::NEG_INFINITY }),
                "avg" => m.avg(),
                "sum_of_squares" => Some(m.sum_sq.value),
                "variance" | "variance_population" => m.variance(),
                "variance_sampling" => m.variance_sampling(),
                "std_deviation" | "std_deviation_population" => std,
                "std_deviation_sampling" => m.variance_sampling().map(f64::sqrt),
                "std_upper" | "std_upper_population" => Some(m.avg()? + sigma * std?),
                "std_lower" | "std_lower_population" => Some(m.avg()? - sigma * std?),
                "std_upper_sampling" => Some(m.avg()? + sigma * m.variance_sampling()?.sqrt()),
                "std_lower_sampling" => Some(m.avg()? - sigma * m.variance_sampling()?.sqrt()),
                _ => None,
            }
        }
        (Kind::X(x), St::X(s)) => ext::metric_value(x, s, sub),
        (Kind::Nums { op, .. }, St::Nums(acc)) => match op {
            NumsOp::WeightedAvg => (acc[1] != 0.0).then(|| acc[0] / acc[1]),
            NumsOp::TTest(k, tails) => t_test_value(*k, *tails, acc).as_f64(),
            _ => None,
        },
        (
            Kind::Percentiles {
                shape: PctShape::Mad, ..
            },
            St::Pct(dg),
        ) => dg.clone().mad(),
        (
            Kind::Percentiles {
                shape: PctShape::Boxplot,
                ..
            },
            St::Pct(dg),
        ) => {
            let mut dg = dg.clone();
            let property = sub?.to_lowercase();
            let (Some(q1), Some(q3)) = (dg.quantile(0.25), dg.quantile(0.75)) else {
                // (the extremes of an empty set)
                return match property.as_str() {
                    "min" => Some(f64::INFINITY),
                    "max" | "upper" => Some(f64::NEG_INFINITY),
                    _ => None,
                };
            };
            let fence = 1.5 * (q3 - q1);
            match property.as_str() {
                "min" => Some(dg.bounds().0),
                "max" => Some(dg.bounds().1),
                "q1" => Some(q1),
                "q2" => dg.quantile(0.5),
                "q3" => Some(q3),
                "lower" => Some(dg.whiskers(q1 - fence, q3 + fence).0),
                "upper" => Some(dg.whiskers(q1 - fence, q3 + fence).1),
                _ => None,
            }
        }
        (Kind::Percentiles { points, ranks, .. }, St::Pct(dg)) => {
            // `agg.50`, `agg[50]`; without a point — the first one requested
            let point = match sub {
                Some(s) => s.trim_matches(['[', ']']).parse::<f64>().ok()?,
                None => *points.first()?,
            };
            let mut dg = dg.clone();
            if *ranks {
                dg.cdf(point).map(|c| c * 100.0)
            } else {
                dg.quantile(point / 100.0)
            }
        }
        _ => None,
    }
}

fn bucket_path_value(subs: &[AggDef], b: &Bucket, path: &str) -> Option<f64> {
    if path == "_count" {
        return Some(b.count as f64);
    }
    let (step, rest) = match path.split_once('>') {
        Some((step, rest)) => (step, Some(rest)),
        None => (path, None),
    };
    // `metric.property`, `percentiles[99.9]`
    let (name, sub) = order_step(step, rest.is_none());
    let i = subs.iter().position(|s| s.name == name)?;
    match (only_bucket(&b.subs[i]), rest) {
        (Some(one), Some(rest)) => bucket_path_value(&subs[i].subs, one, rest),
        (Some(one), None) if single_bucket(&subs[i].kind).is_some() => Some(one.count as f64),
        (_, Some(_)) => None,
        _ => metric_value(&subs[i], &b.subs[i], sub),
    }
}

/// The bucket of an aggregation that has one.
fn only_bucket(s: &St) -> Option<&Bucket> {
    match s {
        St::One(b) | St::Rev(b, _) => Some(b),
        St::X(x) => match &**x {
            ext::XSt::Sampler { bucket, .. } | ext::XSt::Random(bucket) => Some(bucket),
            _ => None,
        },
        _ => None,
    }
}

fn cmp_key(a: &TKey, b: &TKey) -> std::cmp::Ordering {
    match (a, b) {
        (TKey::S(x), TKey::S(y)) => x.as_bytes().cmp(y.as_bytes()),
        (TKey::I(x), TKey::I(y)) => x.cmp(y),
        (TKey::F(x), TKey::F(y)) => f64::from_bits(*x).total_cmp(&f64::from_bits(*y)),
        (TKey::I(x), TKey::F(y)) => cmp_mixed(*x, f64::from_bits(*y)),
        (TKey::F(x), TKey::I(y)) => cmp_mixed(*y, f64::from_bits(*x)).reverse(),
        (x, y) => x.cmp(y),
    }
}

/// An integer and a double by value, exactly (rounding the integer would not give an order), in the order
/// `f64::total_cmp` has.
fn cmp_mixed(i: i64, x: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    const TOP: f64 = 9_223_372_036_854_775_808.0;
    if x.is_nan() {
        return if x.is_sign_negative() { Greater } else { Less };
    }
    if x >= TOP {
        return Less;
    }
    if x < -TOP {
        return Greater;
    }
    let low = x.floor();
    i.cmp(&(low as i64)).then(if x > low {
        Less
    } else if x == 0.0 && x.is_sign_negative() {
        Greater
    } else {
        Equal
    })
}

/// Keys of integers among keys of doubles become doubles (`LongTerms` among `DoubleTerms` in the reduce of
/// Elasticsearch): the field is of another type in another index, or a fraction stands for the missing values.
fn promote(d: &AggDef, s: &mut St) {
    // (a fraction or what is no number for the missing values, also when none was missing)
    let broken = |m: &Option<J>| match m {
        Some(J::String(_)) => true,
        Some(m) => m.as_f64().is_some_and(|x| x.fract() != 0.0),
        None => false,
    };
    widen(d, s, &|i| match &d.kind {
        Kind::Terms { missing, .. } => broken(missing),
        Kind::MultiTerms { sources, .. } => sources.get(i).is_some_and(|s| broken(&s.missing)),
        _ => false,
    });
}

/// The keys of the terms over fields that are of doubles in another index (`wide`) become doubles, before the states of
/// the shards come together: what each of them sent of a term has one key then.
fn as_doubles(defs: &[AggDef], states: &mut [St], wide: &dyn Fn(&str) -> bool) -> EsResult<()> {
    for (d, s) in defs.iter().zip(states) {
        crate::util::paced(1);
        match &d.kind {
            Kind::Terms { field, .. } if wide(field) => widen(d, s, &|_| true),
            Kind::MultiTerms { sources, .. } => widen(d, s, &|i| sources.get(i).is_some_and(|s| wide(&s.field))),
            _ => {}
        }
        if !d.subs.is_empty() {
            each_subs(s, &mut |subs| as_doubles(&d.subs, subs, wide))?;
        }
    }
    Ok(())
}

/// The keys of integers in `s` become doubles, those of the source `i` of several where there are doubles among them or
/// `must` says so.
fn widen(d: &AggDef, s: &mut St, must: &dyn Fn(usize) -> bool) {
    let double = |k: &mut TKey| {
        if let TKey::I(i) = k {
            *k = TKey::F((*i as f64).to_bits());
        }
    };
    match s {
        St::Terms {
            buckets, held, pending, ..
        } => {
            let any = |f: fn(&TKey) -> bool| buckets.keys().any(f) || pending.iter().flatten().any(|(k, _)| f(k));
            if !((must(0) || any(|k| matches!(k, TKey::F(_)))) && any(|k| matches!(k, TKey::I(_)))) {
                return;
            }
            for (mut k, b) in std::mem::take(buckets) {
                double(&mut k);
                match buckets.get_mut(&k) {
                    Some(mine) => merge_bucket(&d.subs, mine, b, true),
                    None => {
                        buckets.insert(k, b);
                    }
                }
            }
            pending.iter_mut().flatten().for_each(|(k, _)| double(k));
            for (mut k, e) in std::mem::take(held) {
                double(&mut k);
                *held.entry(k).or_default() += e;
            }
        }
        St::Comp(map, _) | St::MTerms(map, ..) => {
            let n = map.keys().next().map_or(0, |k| k.len());
            let mixed: Vec<usize> = (0..n)
                .filter(|&i| {
                    let any =
                        |f: fn(&TKey) -> bool| map.keys().any(|k| k.get(i).is_some_and(|k| k.as_ref().is_some_and(f)));
                    (must(i) || any(|k| matches!(k, TKey::F(_)))) && any(|k| matches!(k, TKey::I(_)))
                })
                .collect();
            if mixed.is_empty() {
                return;
            }
            for (mut k, b) in std::mem::take(map) {
                for &i in &mixed {
                    if let Some(k) = &mut k[i] {
                        double(k);
                    }
                }
                match map.get_mut(&k) {
                    Some(mine) => merge_bucket(&d.subs, mine, b, true),
                    None => {
                        map.insert(k, b);
                    }
                }
            }
        }
        _ => {}
    }
}

/// The final cut of a terms-like aggregation over buckets already in their order, as the reduce of
/// Elasticsearch makes it; returns the documents of the buckets cut off. In key order the first `size`
/// buckets that reach `min_doc_count` are kept and every bucket after them counts as cut off; in any other
/// order the buckets below `min_doc_count` are dropped uncounted and those beyond `size` count.
fn cut_buckets<K>(list: &mut Vec<(K, Bucket)>, size: usize, min_doc_count: u64, key_order: bool) -> u64 {
    let mut other = 0;
    if key_order {
        let mut kept = 0;
        list.retain(|(_, b)| {
            if kept >= size {
                other += b.count;
                false
            } else if b.count >= min_doc_count {
                kept += 1;
                true
            } else {
                false
            }
        });
    } else {
        list.retain(|(_, b)| b.count >= min_doc_count);
        if list.len() > size {
            other = list[size..].iter().map(|(_, b)| b.count).sum();
            list.truncate(size);
        }
    }
    other
}

fn sort_buckets(list: &mut [(TKey, Bucket)], order: &[(OrderKey, bool)], subs: &[AggDef]) {
    sort_by_cached(
        list,
        order,
        subs,
        |t| &t.1,
        |a, ka, b, kb| bucket_cmp(a, ka, b, kb, order),
    );
}

/// Whether an order needs the value of a sub-aggregation (costly to compute: see [`sort_by_cached`]).
fn has_path(order: &[(OrderKey, bool)]) -> bool {
    order.iter().any(|(k, _)| matches!(k, OrderKey::Path(_)))
}

/// Per order criterion the sub-aggregation value of a bucket (`None` for a non-path criterion or no value).
fn path_keys(subs: &[AggDef], b: &Bucket, order: &[(OrderKey, bool)]) -> Vec<Option<f64>> {
    crate::util::paced(order.len());
    order
        .iter()
        .map(|(k, _)| match k {
            OrderKey::Path(p) => bucket_path_value(subs, b, p).filter(|v| !v.is_nan()),
            _ => None,
        })
        .collect()
}

/// Two buckets by their precomputed sub-aggregation values, in the direction given: no value is more than any (it is NaN
/// for Elasticsearch, and since 9 that stands first in a descending order).
fn cmp_opt(x: Option<f64>, y: Option<f64>, desc: bool) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (x, y) {
        (None, None) => Equal,
        (None, Some(_)) if desc => Less,
        (Some(_), None) if desc => Greater,
        (None, Some(_)) => Greater,
        (Some(_), None) => Less,
        (Some(x), Some(y)) if desc => y.total_cmp(&x),
        (Some(x), Some(y)) => x.total_cmp(&y),
    }
}

/// A stable sort whose comparator gets each element's [`path_keys`], computed once per element: a
/// percentiles or cardinality value is expensive and would otherwise be recomputed on every comparison.
fn sort_by_cached<T>(
    list: &mut [T],
    order: &[(OrderKey, bool)],
    subs: &[AggDef],
    bucket: impl Fn(&T) -> &Bucket,
    cmp: impl Fn(&T, &[Option<f64>], &T, &[Option<f64>]) -> std::cmp::Ordering,
) {
    let each = order.len() * std::mem::size_of::<Option<f64>>() + 32;
    crate::memgov::take(list.len().saturating_mul(each), "<reduce_aggs>");
    // (no list of values for each of them when there are no values: one for all)
    let keys: Vec<Vec<Option<f64>>> = if has_path(order) {
        list.iter().map(|t| path_keys(subs, bucket(t), order)).collect()
    } else {
        Vec::new()
    };
    let none = vec![None; order.len()];
    let of = |i: usize| keys.get(i).unwrap_or(&none).as_slice();
    let mut perm: Vec<usize> = (0..list.len()).collect();
    perm.sort_by(|&i, &j| cmp(&list[i], of(i), &list[j], of(j)));
    // place element perm[k] at k, cycle by cycle
    for start in 0..perm.len() {
        if perm[start] == start {
            continue;
        }
        let mut j = start;
        loop {
            let k = perm[j];
            perm[j] = j;
            if k == start {
                break;
            }
            list.swap(j, k);
            j = k;
        }
    }
}

/// How many buckets a shard sends: `shard_size`, by default `size` in key order (every shard cuts at
/// the same place) and `size * 1.5 + 10` otherwise.
fn shard_keep(order: &[(OrderKey, bool)], size: usize, shard_size: Option<usize>) -> usize {
    let key_order = matches!(order.first(), Some((OrderKey::Key, _)));
    shard_size
        .unwrap_or(if key_order {
            size
        } else {
            (size as f64 * 1.5 + 10.0) as usize
        })
        .max(size)
}

/// Best `n` buckets in `order` (linear selection + sorting only the selected ones).
fn top_buckets(list: &mut Vec<(TKey, Bucket)>, n: usize, order: &[(OrderKey, bool)], subs: &[AggDef]) {
    if n > 0 && list.len() > n && has_path(order) {
        sort_buckets(list, order, subs);
        list.truncate(n);
        return;
    }
    if n > 0 && list.len() > n {
        let none = vec![None; order.len()];
        list.select_nth_unstable_by(n - 1, |a, b| bucket_cmp(a, &none, b, &none, order));
        list.truncate(n);
    } else if n == 0 {
        list.clear();
    }
    sort_buckets(list, order, subs);
}

fn bucket_cmp(
    a: &(TKey, Bucket),
    ka: &[Option<f64>],
    b: &(TKey, Bucket),
    kb: &[Option<f64>],
    order: &[(OrderKey, bool)],
) -> std::cmp::Ordering {
    {
        for (i, (k, desc)) in order.iter().enumerate() {
            let o = match k {
                OrderKey::Count => a.1.count.cmp(&b.1.count),
                OrderKey::Key => cmp_key(&a.0, &b.0),
                OrderKey::Path(_) => {
                    let o = cmp_opt(ka[i], kb[i], *desc);
                    if o != std::cmp::Ordering::Equal {
                        return o;
                    }
                    continue;
                }
            };
            let o = if *desc { o.reverse() } else { o };
            if o != std::cmp::Ordering::Equal {
                return o;
            }
        }
        // ES always appends _key asc as the last criterion
        cmp_key(&a.0, &b.0)
    }
}

// ------------------------------------------------------------------ shard reduce

/// `plain`: a metric inside a multi-bucket aggregation. Per the ES 9.5.7 reference (checked against per-shard sums
/// via preference=_shards:N) such metrics are reduced by compensated sum in reverse shard order,
/// while top-level and single-bucket metrics go in forward order. Shard sums accumulate in `parts` and are reduced in `finalize`.
fn merge_state(d: &AggDef, into: &mut St, from: St, plain: bool) {
    match (into, from) {
        (St::Met(a), St::Met(b)) => {
            a.count += b.count;
            let _ = plain;
            a.sum.add(b.sum.value);
            a.min = lower(a.min, b.min);
            a.max = higher(a.max, b.max);
        }
        (St::Card(a), St::Card(b)) => a.merge(b),
        (St::Comp(a, cut_a), St::Comp(b, cut_b)) => {
            // states cut while collecting (segments of one shard): a key past either cut is incomplete
            let b = match (&d.kind, cut_a.is_some() || cut_b.is_some()) {
                (Kind::Composite { sources, .. }, true) => {
                    let last = |c: &Option<Box<CompCut>>| c.as_ref().and_then(|c| c.key.clone());
                    let key = match (last(cut_a), last(&cut_b)) {
                        (Some(x), Some(y)) => Some(if cmp_comp(sources, &x, &y).is_le() { x } else { y }),
                        (x, y) => x.or(y),
                    };
                    let keep = |k: &[Option<TKey>]| key.as_deref().is_none_or(|m| cmp_comp(sources, k, m).is_le());
                    a.retain(|k, _| keep(k));
                    let b: CompMap = b.into_iter().filter(|(k, _)| keep(k)).collect();
                    *cut_a = Some(Box::new(CompCut { key }));
                    b
                }
                _ => b,
            };
            for (k, bucket) in b {
                match a.get_mut(&k) {
                    Some(mine) => merge_bucket(&d.subs, mine, bucket, true),
                    None => {
                        a.insert(k, bucket);
                    }
                }
            }
        }
        (St::MTerms(a, other, error), St::MTerms(b, o2, e2)) => {
            *other += o2;
            *error = if *error == u64::MAX || e2 == u64::MAX {
                u64::MAX
            } else {
                *error + e2
            };
            for (k, bucket) in b {
                match a.get_mut(&k) {
                    Some(mine) => merge_bucket(&d.subs, mine, bucket, true),
                    None => {
                        a.insert(k, bucket);
                    }
                }
            }
        }
        (St::Ext(a), St::Ext(b)) => a.merge(&b),
        (St::Pct(a), St::Pct(b)) => a.merge(b),
        (St::Nums(a), St::Nums(b)) => {
            if let Kind::Nums { op, .. } = &d.kind {
                op.merge(a, &b);
            }
        }
        (
            St::Terms {
                other,
                error,
                pending,
                buckets,
                held,
                ..
            },
            St::Terms {
                buckets: b2,
                other: o2,
                error: e2,
                ..
            },
        ) => {
            *other += o2;
            if matches!(d.kind, Kind::Terms { show_error: true, .. }) {
                let known = |e: u64| if e == u64::MAX { 0 } else { e };
                // (a state that was not merged so far is that of one shard)
                if held.is_empty() {
                    held.extend(buckets.keys().map(|k| (k.clone(), known(*error))));
                }
                for k in b2.keys() {
                    *held.entry(k.clone()).or_default() += known(e2);
                }
            }
            *error = if *error == u64::MAX || e2 == u64::MAX {
                u64::MAX
            } else {
                *error + e2
            };
            // shard buckets accumulate; merging happens in finalize, via a queue by key (like reduceMergeSort in ES)
            let mut list: Vec<(TKey, Bucket)> = b2.into_iter().collect();
            list.sort_by(|a, b| cmp_key(&a.0, &b.0));
            pending.push(list);
        }
        (St::One(a), St::One(b)) | (St::Rev(a, _), St::Rev(b, _)) => merge_bucket(&d.subs, a, *b, plain),
        (St::Many(a), St::Many(b)) => {
            let adjacency = matches!(&d.kind, Kind::Filters { adjacency: Some(_), .. });
            for (x, y) in a.iter_mut().zip(b) {
                // (a shard sends only the buckets of an adjacency matrix that have documents)
                let both = !adjacency || (x.count > 0 && y.count > 0);
                merge_states(&d.subs, x, y, true);
                if both {
                    suborder::merged(&d.subs, x);
                }
            }
        }
        (St::Hist(_, pending), St::Hist(b, _)) => pending.push(b.into_iter().collect()),
        (St::Top(a, seen, _), St::Top(b, more, _)) => {
            a.extend(b);
            *seen += more;
            cut_top(d, a);
        }
        (St::X(a), St::X(b)) => ext::merge(d, a, *b),
        _ => {}
    }
}

thread_local! {
    /// While a reduce renders aggregations for a `cumulative_cardinality`: the sets of the cardinalities it
    /// rendered, which their output points to by number under [`KEPT_CARD`].
    static KEPT_CARDS: std::cell::RefCell<Option<Vec<Kept>>> = const { std::cell::RefCell::new(None) };
}

/// The state of a rendered aggregation that a pipeline reads.
#[derive(Clone)]
enum Kept {
    Card(Card, u32, bool),
    /// a digest with the percents of its aggregation and the compression
    Pct(crate::aggmath::Digest, Vec<f64>),
}

/// The key of a cardinality's output that holds the number of its kept set (removed before the response).
const KEPT_CARD: &str = "\u{0}card";

/// Keeps the set of a rendered cardinality when a `cumulative_cardinality` will read it.
fn keep_card(j: &mut J, card: Card, precision: u32, ip: bool) {
    KEPT_CARDS.with(|k| {
        if let Some(v) = k.borrow_mut().as_mut() {
            j[KEPT_CARD] = json!(v.len());
            v.push(Kept::Card(card, precision, ip));
        }
    });
}

thread_local! {
    /// The class names of the metrics below the buckets that pipelines go over now, by their paths (for the errors of
    /// pipelines).
    static KEPT_TYPES: std::cell::RefCell<HashMap<String, &'static str>> = std::cell::RefCell::new(HashMap::new());
}

/// Sets [`KEPT_TYPES`] to the metrics in and below `subs`, when a pipeline among them reads kept states.
fn name_classes(subs: &[AggDef]) {
    fn walk(defs: &[AggDef], above: &str, out: &mut HashMap<String, &'static str>) {
        for d in defs {
            let path = match above.is_empty() {
                true => d.name.clone(),
                false => format!("{above}>{}", d.name),
            };
            walk(&d.subs, &path, out);
            let class = match &d.kind {
                Kind::Metric { kind, .. } => match kind {
                    MetricKind::Sum => "Sum",
                    MetricKind::Min => "Min",
                    MetricKind::Max => "Max",
                    MetricKind::Avg => "InternalAvg",
                    MetricKind::ValueCount => "InternalValueCount",
                    MetricKind::Stats => "InternalStats",
                },
                Kind::Cardinality { .. } => "InternalCardinality",
                _ => continue,
            };
            out.insert(path, class);
        }
    }
    if subs.iter().any(reads_kept) {
        let mut out = HashMap::new();
        walk(subs, "", &mut out);
        KEPT_TYPES.set(out);
    }
}

/// Whether `d` is a pipeline that reads the states of others.
fn reads_kept(d: &AggDef) -> bool {
    use crate::pipeline::Op;
    matches!(&d.kind, Kind::Pipe(p) if matches!(p.op, Op::CumulativeCardinality | Op::MovingPercentiles { .. }))
}

/// Keeps the digest of rendered percentiles when a `moving_percentiles` will read it.
fn keep_pct(j: &mut J, dg: &crate::aggmath::Digest, points: &[f64]) {
    KEPT_CARDS.with(|k| {
        if let Some(v) = k.borrow_mut().as_mut() {
            j[KEPT_CARD] = json!(v.len());
            v.push(Kept::Pct(dg.clone(), points.to_vec()));
        }
    });
}

/// The kept state of the aggregation at `path` below a bucket; `what` names the kind it must be.
fn kept_at(b: &Map<String, J>, path: &str, what: &str) -> EsResult<Option<Kept>> {
    let mut at: Option<&J> = None;
    for (i, part) in path.split('>').enumerate() {
        at = if i == 0 {
            b.get(part)
        } else {
            at.and_then(|x| x.get(part))
        };
    }
    let n = at.and_then(|at| at.get(KEPT_CARD)).and_then(|x| x.as_u64());
    let kept = n.and_then(|n| KEPT_CARDS.with(|k| k.borrow().as_ref().and_then(|v| v.get(n as usize).cloned())));
    let ok = matches!(
        (&kept, what),
        (Some(Kept::Card(..)), "cardinality") | (Some(Kept::Pct(..)), "percentiles")
    );
    if !ok {
        // (Elasticsearch names the class of the value it found)
        let last = path.rsplit('>').next().unwrap_or(path);
        let class = match (last, at) {
            ("_count", _) => "Long".to_string(),
            (_, Some(J::Object(m))) if m.contains_key("values") => "InternalTDigestPercentiles".into(),
            _ => KEPT_TYPES
                .with(|t| t.borrow().get(path).copied())
                .unwrap_or("InternalNumericMetricsAggregation")
                .into(),
        };
        let (typ, reason) = match what {
            "cardinality" => (
                "invalid_path",
                format!("buckets_path must reference a cardinality aggregation, got: [{class}] at aggregation [{last}]"),
            ),
            _ => (
                "illegal_argument_exception",
                format!(
                    "buckets_path must reference a percentiles percentiles aggregation, got: [{class}] at aggregation [{last}]"
                ),
            ),
        };
        return Err(EsError::reduce_failure(EsError::new(400, typ, reason)));
    }
    Ok(kept)
}

/// The kept set of the cardinality at `path` below a bucket.
pub(crate) fn kept_card(b: &Map<String, J>, path: &str) -> EsResult<(Card, u32, bool)> {
    match kept_at(b, path, "cardinality")? {
        Some(Kept::Card(c, p, ip)) => Ok((c, p, ip)),
        _ => Err(EsError::reduce_failure(EsError::new(
            400,
            "aggregation_execution_exception",
            format!("buckets_path must reference a cardinality aggregation, got: [{path}]"),
        ))),
    }
}

/// The digests of buckets and what 2, 4, 8 … neighbours give together: the digest of a window is that of a few of them.
struct Windows(Vec<Vec<Option<crate::aggmath::Digest>>>);

impl Windows {
    fn new(digests: Vec<Option<crate::aggmath::Digest>>, window: usize) -> Windows {
        let mut levels = vec![digests];
        while let Some(last) = levels.last() {
            // (a part longer than the window is in none)
            if last.len() < 2 || 1usize << levels.len() > window {
                break;
            }
            let next = last
                .chunks(2)
                .map(|two| {
                    crate::util::in_time();
                    crate::memgov::tick("<reduce_aggs>");
                    Self::join(two.iter().flatten())
                })
                .collect();
            levels.push(next);
        }
        Windows(levels)
    }

    fn join<'a>(parts: impl Iterator<Item = &'a crate::aggmath::Digest>) -> Option<crate::aggmath::Digest> {
        let mut all: Option<crate::aggmath::Digest> = None;
        for d in parts {
            match &mut all {
                Some(a) => a.merge(d.clone()),
                None => all = Some(d.clone()),
            }
        }
        all
    }

    /// The digest of the buckets `from..to`.
    fn of(&self, from: usize, to: usize) -> Option<crate::aggmath::Digest> {
        let mut parts = Vec::new();
        let mut at = from;
        while at < to {
            // the largest part that starts here and ends in the window
            let level = (at.trailing_zeros().min((to - at).ilog2()) as usize).min(self.0.len() - 1);
            parts.extend(self.0[level][at >> level].as_ref());
            at += 1 << level;
        }
        Self::join(parts.into_iter())
    }
}

/// `moving_percentiles`: for every bucket the percentiles of the digests of the buckets in its window, keyed or
/// as a list.
pub(crate) fn moving_percentiles(
    buckets: &mut [Map<String, J>],
    name: &str,
    path: &str,
    window: usize,
    shift: i64,
    keyed: bool,
) -> EsResult<()> {
    let mut digests = Vec::with_capacity(buckets.len());
    let mut points: Vec<f64> = Vec::new();
    for b in buckets.iter() {
        match kept_at(b, path, "percentiles")? {
            Some(Kept::Pct(dg, p)) => {
                points = p;
                digests.push(Some(dg));
            }
            _ => digests.push(None),
        }
    }
    let n = buckets.len() as i64;
    let clamp = |i: i64| i.clamp(0, n) as usize;
    let windows = Windows::new(digests, window);
    for (i, b) in buckets.iter_mut().enumerate() {
        let from = clamp((i as i64).saturating_sub(window as i64).saturating_add(shift));
        let to = clamp((i as i64).saturating_add(shift)).max(from);
        let merged = windows.of(from, to);
        crate::util::in_time();
        crate::memgov::tick("<reduce_aggs>");
        // (a bucket whose window has no digest gets no value)
        let Some(mut state) = merged else { continue };
        let mut map = Map::new();
        let mut list = Vec::new();
        state.settle();
        for p in &points {
            let v = state.quantile_of(*p / 100.0);
            let value = v.filter(|x| x.is_finite()).map_or(J::Null, num_json);
            if keyed {
                map.insert(crate::util_fmt::java_double_string(*p), value);
            } else {
                list.push(json!({"key": num_json(*p), "value": value}));
            }
        }
        b.insert(
            name.to_string(),
            json!({"values": if keyed { J::Object(map) } else { J::Array(list) }}),
        );
    }
    Ok(())
}

/// The union of the sets of cardinalities, bucket after bucket.
pub(crate) struct CardUnion {
    all: crate::hll::Sketch,
    ip: bool,
}

impl CardUnion {
    pub(crate) fn new(first: &(Card, u32, bool)) -> CardUnion {
        CardUnion {
            all: crate::hll::Sketch::new(first.1),
            ip: first.2,
        }
    }

    pub(crate) fn add(&mut self, (c, ..): (Card, u32, bool)) {
        for k in &c.keys {
            crate::util::paced(1);
            self.all.add(card_hash(k, self.ip));
        }
        if let Some(h) = c.hll {
            self.all.merge(*h);
        }
    }

    pub(crate) fn estimate(&self) -> u64 {
        // (it looks at all of its registers, for each bucket)
        crate::util::paced(1000);
        self.all.estimate()
    }
}

/// The hash of a value, of which `cardinality` counts how many there are.
fn card_hash(k: &TKey, ip: bool) -> u64 {
    match k {
        // an address is hashed as its 16 bytes
        TKey::S(s) if ip => match crate::ip::key_addr(s) {
            Some(a) => crate::hll::murmur3_128_h1(&a),
            None => crate::hll::murmur3_128_h1(s.as_bytes()),
        },
        TKey::S(s) => crate::hll::murmur3_128_h1(s.as_bytes()),
        TKey::I(i) => crate::hll::mix64(*i as u64),
        TKey::F(bits) => crate::hll::mix64(*bits),
    }
}

/// Whether an aggregation of `defs` (at any depth) is a `cumulative_cardinality`.
fn wants_kept_cards(defs: &[AggDef]) -> bool {
    defs.iter().any(|d| reads_kept(d) || wants_kept_cards(&d.subs))
}

/// Removes the numbers of kept sets from an output.
fn drop_kept_cards(j: &mut J) {
    match j {
        J::Object(m) => {
            m.remove(KEPT_CARD);
            m.values_mut().for_each(drop_kept_cards);
        }
        J::Array(a) => a.iter_mut().for_each(drop_kept_cards),
        _ => {}
    }
}

/// Cardinality value as ES estimates it (HyperLogLog++), from the values and hashes collected.
fn card_estimate(card: &Card, precision: u32, ip: bool) -> u64 {
    card_estimate_parts(std::slice::from_ref(card), precision, ip)
}

/// The value of [`card_estimate`] for the union of `parts`, without building the union: the estimate is a
/// function of the set of value hashes, and a value in several parts only repeats its hash (the encoded
/// hashes are counted distinct, a register keeps the maximum). Large inputs are hashed in parallel.
fn card_estimate_parts(parts: &[Card], precision: u32, ip: bool) -> u64 {
    let hash = |k: &TKey| card_hash(k, ip);
    let n: usize = parts.iter().map(|p| p.keys.len()).sum();
    let hashes: Vec<u64> = if n >= 1 << 16 {
        use rayon::prelude::*;
        let mode = crate::exec::Mode::current();
        let lists: Vec<Vec<u64>> = crate::pools::reading(|| {
            parts
                .par_iter()
                .flat_map_iter(|p| {
                    let keys: Vec<&TKey> = p.keys.iter().collect();
                    keys.chunks(1 << 15).map(|c| c.to_vec()).collect::<Vec<_>>()
                })
                .map(|c| mode.run(|| c.into_iter().map(hash).collect()))
                .collect()
        });
        lists.concat()
    } else {
        parts.iter().flat_map(|p| p.keys.iter().map(hash)).collect()
    };
    let mut sketch = crate::hll::Sketch::new(precision);
    for p in parts {
        if let Some(h) = &p.hll {
            sketch.merge((**h).clone());
        }
    }
    for h in hashes {
        sketch.add(h);
    }
    sketch.estimate()
}

/// Merging shard buckets via a Lucene PriorityQueue (binary heap, strict lessThan), as in
/// `AbstractInternalTerms.reduceMergeSort` / `InternalHistogram.reduceBuckets` in ES: buckets with equal keys
/// are reduced in heap extraction order — the order of compensated summation of sub-metrics depends on it.
fn heap_merge<K: Clone>(
    lists: Vec<Vec<(K, Bucket)>>,
    less: impl Fn(&K, &K) -> bool,
    eq: impl Fn(&K, &K) -> bool,
) -> Vec<(K, Vec<Bucket>)> {
    let mut lists: Vec<std::collections::VecDeque<(K, Bucket)>> =
        lists.into_iter().filter(|l| !l.is_empty()).map(Into::into).collect();
    // heap of list indices, 1-based
    let mut heap: Vec<usize> = vec![usize::MAX];
    let lt =
        |lists: &Vec<std::collections::VecDeque<(K, Bucket)>>, a: usize, b: usize| less(&lists[a][0].0, &lists[b][0].0);
    for i in 0..lists.len() {
        heap.push(i);
        // upHeap
        let mut pos = heap.len() - 1;
        let node = heap[pos];
        let mut j = pos >> 1;
        while j > 0 && lt(&lists, node, heap[j]) {
            heap[pos] = heap[j];
            pos = j;
            j >>= 1;
        }
        heap[pos] = node;
    }
    fn down(heap: &mut [usize], size: usize, lt: &dyn Fn(usize, usize) -> bool) {
        let mut i = 1;
        let node = heap[i];
        let mut j = i << 1;
        let mut k = j + 1;
        if k <= size && lt(heap[k], heap[j]) {
            j = k;
        }
        while j <= size && lt(heap[j], node) {
            heap[i] = heap[j];
            i = j;
            j = i << 1;
            k = j + 1;
            if k <= size && lt(heap[k], heap[j]) {
                j = k;
            }
        }
        heap[i] = node;
    }
    let mut out: Vec<(K, Vec<Bucket>)> = Vec::new();
    let mut size = heap.len() - 1;
    while size > 0 {
        let t = heap[1];
        let (k, b) = match lists[t].pop_front() {
            Some(x) => x,
            None => break,
        };
        match out.last_mut() {
            Some((lk, group)) if eq(lk, &k) => group.push(b),
            _ => out.push((k, vec![b])),
        }
        if lists[t].is_empty() {
            // pop: last element to the top
            heap[1] = heap[size];
            size -= 1;
            heap.truncate(size + 1);
        }
        if size > 0 {
            let l = &lists;
            down(&mut heap, size, &|a, b| lt(l, a, b));
        }
    }
    out
}

fn finalize(d: &AggDef, s: &mut St) {
    crate::util::in_time();
    // (first: what is below the buckets that become one is reduced with them)
    promote(d, s);
    finalize_parts(d, s);
}

fn finalize_parts(d: &AggDef, s: &mut St) {
    match s {
        St::Terms { buckets, pending, .. } if !pending.is_empty() => {
            let mut lists = Vec::new();
            if !buckets.is_empty() {
                let mut own: Vec<(TKey, Bucket)> = buckets.drain(..).collect();
                own.sort_by(|a, b| cmp_key(&a.0, &b.0));
                lists.push(own);
            }
            lists.append(pending);
            for (k, group) in heap_merge(lists, |a, b| cmp_key(a, b).is_lt(), |a, b| cmp_key(a, b).is_eq()) {
                let mut it = group.into_iter();
                if let Some(mut first) = it.next() {
                    for b in it {
                        merge_bucket(&d.subs, &mut first, b, true);
                    }
                    buckets.insert(k, first);
                }
            }
            for b in buckets.values_mut() {
                finalize_subs(&d.subs, &mut b.subs);
            }
        }
        St::Hist(h, pending) if !pending.is_empty() => {
            let mut lists = Vec::new();
            if !h.is_empty() {
                lists.push(std::mem::take(h).into_iter().collect());
            }
            lists.append(pending);
            for (k, group) in heap_merge(lists, |a, b| a < b, |a, b| a == b) {
                let mut it = group.into_iter();
                if let Some(mut first) = it.next() {
                    for b in it {
                        merge_bucket(&d.subs, &mut first, b, true);
                    }
                    h.insert(k, first);
                }
            }
            for b in h.values_mut() {
                finalize_subs(&d.subs, &mut b.subs);
            }
        }
        St::Terms { buckets, .. } => buckets.values_mut().for_each(|b| finalize_subs(&d.subs, &mut b.subs)),
        St::Hist(h, _) => h.values_mut().for_each(|b| finalize_subs(&d.subs, &mut b.subs)),
        St::One(b) | St::Rev(b, _) => finalize_subs(&d.subs, &mut b.subs),
        St::Many(bs) => bs.iter_mut().for_each(|b| finalize_subs(&d.subs, &mut b.subs)),
        St::Comp(map, _) | St::MTerms(map, ..) => map.values_mut().for_each(|b| finalize_subs(&d.subs, &mut b.subs)),
        St::X(x) => ext::finalize(d, x),
        _ => {}
    }
}

fn finalize_subs(defs: &[AggDef], states: &mut [St]) {
    for (d, s) in defs.iter().zip(states.iter_mut()) {
        finalize(d, s);
    }
}

fn merge_bucket(subs: &[AggDef], into: &mut Bucket, from: Bucket, plain: bool) {
    merge_states(subs, into, from, plain);
    suborder::merged(subs, into);
}

fn merge_states(subs: &[AggDef], into: &mut Bucket, from: Bucket, plain: bool) {
    into.count += from.count;
    for ((d, a), b) in subs.iter().zip(into.subs.iter_mut()).zip(from.subs) {
        merge_state(d, a, b, plain);
    }
}

fn num_json(v: f64) -> J {
    if v.is_finite() {
        json!(v)
    } else if v.is_nan() {
        J::Null
    } else {
        J::String(if v > 0.0 { "Infinity".into() } else { "-Infinity".into() })
    }
}

/// The format the dates of a field are printed by: the one of the aggregation, else the one of the field's
/// mapping unless that is the default.
fn date_format<'a>(own: Option<&'a str>, ty: Option<&'a FType>) -> Option<&'a str> {
    own.or(match ty {
        Some(FType::Date { format }) | Some(FType::Range(crate::ranges::RangeKind::Date { format })) => {
            Some(format.as_str()).filter(|m| !m.starts_with("strict_date_optional_time"))
        }
        _ => None,
    })
}

/// The format the dates that a request gives for a field are read by: all of the mapping's.
fn read_format<'a>(own: Option<&'a str>, ty: Option<&'a FType>) -> Option<&'a str> {
    own.or(match ty {
        Some(FType::Date { format }) | Some(FType::Range(crate::ranges::RangeKind::Date { format })) => {
            Some(format.as_str())
        }
        _ => None,
    })
}

/// An instant as an aggregation prints it.
fn date_text(format: Option<&str>, instant: i64) -> String {
    match format {
        None => crate::util_fmt::date_string(instant),
        Some(f) => crate::datemath::format_date(Some(f), instant, &crate::tz::Zone::UTC),
    }
}

fn is_date(d: &AggDef, f: Option<&FieldDef>) -> bool {
    let _ = d;
    matches!(f.map(|f| &f.ty), Some(FType::Date { .. }))
}

/// Output of one node after the reduce. `fields` — field types for formatting keys.
/// `search.max_buckets`: the number of buckets a single response may contain, counted over the whole
/// aggregation tree during the final reduce (as `MultiBucketConsumer` in ES).
struct BucketBudget {
    used: std::cell::Cell<usize>,
    max: usize,
}

impl BucketBudget {
    fn new(max: usize) -> Self {
        BucketBudget {
            used: std::cell::Cell::new(0),
            max,
        }
    }
    fn too_many(&self) -> EsError {
        limits::too_many_buckets(self.max)
    }
    /// Account for `n` emitted buckets.
    fn add(&self, n: usize) -> EsResult<()> {
        let used = self.used.get().saturating_add(n);
        if used > self.max {
            return Err(self.too_many());
        }
        self.used.set(used);
        Ok(())
    }
    /// Would `n` more buckets fit? (checked before materialising them; nothing is charged)
    fn fits(&self, n: f64) -> EsResult<()> {
        if n > (self.max - self.used.get()) as f64 {
            return Err(self.too_many());
        }
        Ok(())
    }
}

/// What the final rendering needs besides the states.
struct RenderCx<'a> {
    types: &'a HashMap<String, FType>,
    budget: BucketBudget,
    /// the key (wall-clock time) of the date histogram bucket being rendered, for `rate`
    span: std::cell::Cell<Option<f64>>,
    /// the reduces the bucket being rendered went through, for the fixed buckets below it (see [`suborder`])
    passes: std::cell::Cell<suborder::Passes>,
    /// orders of sub-aggregations worked out so far
    orders: std::cell::RefCell<rustc_hash::FxHashMap<(usize, suborder::Passes), std::rc::Rc<[usize]>>>,
}

impl<'a> RenderCx<'a> {
    /// `shards`: how many shard results the reduce brought together.
    fn new(types: &'a HashMap<String, FType>, max_buckets: usize, shards: usize) -> Self {
        RenderCx {
            types,
            budget: BucketBudget::new(max_buckets),
            span: Default::default(),
            passes: std::cell::Cell::new(suborder::Passes::of(if shards > 1 {
                suborder::Pass::Many
            } else {
                suborder::Pass::One
            })),
            orders: Default::default(),
        }
    }
}

/// Keys of a histogram with `min_doc_count = 0`: every bucket from `first` to `last` inclusive.
/// The count is derived arithmetically and validated against the budget before anything is allocated,
/// and the i-th key is computed from `first` (not accumulated), so the sequence always advances.
/// How the instants of a date histogram go into buckets. The key of a bucket is its beginning on the clock of the zone;
/// that of one shorter than a day is an instant where the zone changes its clock, which shows an hour twice.
#[derive(Clone, Copy)]
pub(crate) struct Buckets<'a> {
    pub interval: f64,
    pub offset: f64,
    pub months: u32,
    pub zone: Option<&'a crate::tz::Zone>,
}

impl Buckets<'_> {
    /// The zone, if the keys are instants.
    #[inline]
    fn by_instant(&self) -> Option<&crate::tz::Zone> {
        self.zone
            .filter(|z| self.months == 0 && self.interval % 86_400_000.0 != 0.0 && z.changes())
    }

    /// The bucket on the clock that a time on it lies in.
    #[inline]
    pub(crate) fn of_local(&self, v: f64) -> f64 {
        if self.months > 0 {
            crate::util_fmt::month_floor(v as i64, self.months) as f64
        } else {
            ((v - self.offset) / self.interval).floor() * self.interval + self.offset
        }
    }

    /// The key of a value.
    #[inline]
    pub(crate) fn key(&self, v: f64) -> f64 {
        let Some(z) = self.zone else { return self.of_local(v) };
        match self.by_instant() {
            Some(z) => z.begin_of(v as i64, |local| self.of_local(local as f64) as i64) as f64,
            None => self.of_local(z.to_local(v as i64) as f64),
        }
    }

    /// The instant a key stands for.
    fn instant(&self, key: i64) -> i64 {
        match self.zone {
            Some(z) if self.by_instant().is_none() => z.start_of(key),
            _ => key,
        }
    }

    /// The key that stands for the instant `utc`.
    fn of_instant(&self, utc: i64) -> i64 {
        match self.zone {
            Some(z) if self.by_instant().is_none() => z.to_local(utc),
            _ => utc,
        }
    }

    /// The keys from `first` to `last`, none left out.
    fn between(&self, first: f64, last: f64, budget: &BucketBudget) -> EsResult<Vec<f64>> {
        if self.by_instant().is_none() {
            return gap_keys(first, last, self.interval, self.months, budget);
        }
        budget.fits((last - first) / self.interval)?;
        let (mut keys, mut k) = (Vec::new(), first);
        while k <= last {
            crate::util::paced(1);
            keys.push(k);
            // (a bucket may be longer than the others by what the clock is set back)
            let mut at = k + self.interval;
            while self.key(at) <= k && at < last + self.interval {
                at += self.interval;
            }
            match self.key(at) {
                next if next > k => k = next,
                _ => break,
            }
        }
        budget.fits(keys.len() as f64)?;
        Ok(keys)
    }
}

fn gap_keys(first: f64, last: f64, interval: f64, months: u32, budget: &BucketBudget) -> EsResult<Vec<f64>> {
    if months > 0 {
        // lower bound of the count (months are at most 31 days): rejects absurd spans before the walk
        let span = (last - first) / (31.0 * 86_400_000.0 * months as f64);
        budget.fits(span)?;
        let mut keys = Vec::new();
        let mut k = first as i64;
        let last = last as i64;
        while k <= last {
            keys.push(k as f64);
            let next = crate::util_fmt::add_months(k, months);
            if next <= k {
                break;
            }
            k = next;
        }
        budget.fits(keys.len() as f64)?;
        return Ok(keys);
    }
    let n = ((last - first) / interval).round();
    if !n.is_finite() {
        return Err(budget.too_many());
    }
    budget.fits(n + 1.0)?;
    let n = n as usize;
    let mut keys: Vec<f64> = (0..=n).map(|i| first + i as f64 * interval).collect();
    // where the interval is below the float resolution of the keys, neighbouring grid points coincide
    keys.dedup();
    Ok(keys)
}

fn render(d: &AggDef, s: St, cx: &RenderCx<'_>) -> EsResult<J> {
    render_with(d, s, cx, None)
}

/// [`render`]; `card`: the value of a cardinality estimated already (its state is then empty).
fn render_with(d: &AggDef, s: St, cx: &RenderCx<'_>, card: Option<u64>) -> EsResult<J> {
    let mut j = match (&d.kind, card) {
        (Kind::Cardinality { .. }, Some(v)) => json!({ "value": v }),
        _ => render_kind(d, s, cx)?,
    };
    if !matches!(d.kind, Kind::Range { .. }) {
        if let Some(f) = number_format(d, &|f: &str| cx.types.get(f).cloned()) {
            add_number_strings(&mut j, &f, matches!(d.kind, Kind::Histogram { .. }));
        }
    }
    Ok(with_meta(d, j))
}

/// The result of `d` with its `meta`, which every aggregation prints first (`InternalAggregation.toXContent`).
fn with_meta(d: &AggDef, j: J) -> J {
    match (&d.meta, j) {
        (Some(m), J::Object(o)) => {
            let mut out = Map::new();
            crate::memgov::take(crate::util::json_heap(m), "<agg>");
            out.insert("meta".into(), m.clone());
            out.extend(o);
            J::Object(out)
        }
        (_, j) => j,
    }
}

fn render_kind(d: &AggDef, s: St, cx: &RenderCx<'_>) -> EsResult<J> {
    crate::memgov::check_search("<reduce_aggs>")?;
    crate::util::in_time();
    let types = cx.types;
    let ty = |f: &str| types.get(f).cloned();
    Ok(match (&d.kind, s) {
        (Kind::Metric { kind, field, .. }, St::Met(m)) => {
            let fty = ty(field);
            // (what the values of a field are written as, beside the number: dates, and true and false)
            let flags = matches!(fty, Some(FType::Boolean));
            let date = flags || matches!(fty, Some(FType::Date { .. }));
            let format = date_format(d.format.as_deref(), fty.as_ref());
            // a value past the range of a long (the sum of many dates) is printed as null, as ES does
            let fmt_date = |v: f64| {
                if flags {
                    match kind {
                        MetricKind::Stats => J::Bool(v != 0.0),
                        _ => J::String((v != 0.0).to_string()),
                    }
                } else if v.is_finite() && v.abs() < 9.223_372_036_854_775e18 {
                    J::String(date_text(format, v as i64))
                } else {
                    J::Null
                }
            };
            let some = m.count > 0;
            // (only a script gives such values: one is enough)
            if some && m.sum.value.is_nan() && *kind != MetricKind::ValueCount {
                return Ok(match kind {
                    MetricKind::Stats => {
                        json!({"count": m.count, "min": "NaN", "max": "NaN", "avg": "NaN", "sum": "NaN"})
                    }
                    _ => json!({"value": "NaN"}),
                });
            }
            match kind {
                MetricKind::Sum if date => {
                    json!({"value": num_json(m.sum.value), "value_as_string": fmt_date(m.sum.value)})
                }
                MetricKind::Avg if date && some => {
                    let avg = m.sum.value / m.count as f64;
                    json!({"value": avg, "value_as_string": fmt_date(avg)})
                }
                MetricKind::Stats if date && some => {
                    let avg = m.sum.value / m.count as f64;
                    json!({
                        "count": m.count, "min": num_json(m.min), "max": num_json(m.max), "avg": num_json(avg),
                        "sum": num_json(m.sum.value), "min_as_string": fmt_date(m.min),
                        "max_as_string": fmt_date(m.max), "avg_as_string": fmt_date(avg),
                        "sum_as_string": fmt_date(m.sum.value)
                    })
                }
                MetricKind::Sum => json!({"value": num_json(m.sum.value)}),
                MetricKind::ValueCount => json!({"value": m.count}),
                MetricKind::Min | MetricKind::Max => {
                    let v = if *kind == MetricKind::Min { m.min } else { m.max };
                    if !some || v.is_infinite() {
                        json!({"value": null})
                    } else if date {
                        json!({"value": v, "value_as_string": fmt_date(v)})
                    } else {
                        json!({"value": num_json(v)})
                    }
                }
                MetricKind::Avg => {
                    json!({"value": if some { num_json(m.sum.value / m.count as f64) } else { J::Null }})
                }
                MetricKind::Stats => {
                    if some {
                        json!({"count": m.count, "min": num_json(m.min), "max": num_json(m.max), "avg": num_json(m.sum.value / m.count as f64), "sum": num_json(m.sum.value)})
                    } else {
                        json!({"count": 0, "min": null, "max": null, "avg": null, "sum": 0.0})
                    }
                }
            }
        }
        (Kind::Cardinality { precision, ip, .. }, St::Card(c)) => {
            let mut j = json!({"value": card_estimate(&c, *precision, *ip)});
            keep_card(&mut j, c, *precision, *ip);
            j
        }
        (Kind::Composite { sources, size, after }, St::Comp(map, _)) => {
            let page = comp_page(sources, map, after.as_ref(), *size);
            cx.budget.add(page.len())?;
            let key_json = |k: &[Option<TKey>]| -> J {
                J::Object(
                    sources
                        .iter()
                        .zip(k)
                        .map(|(s, v)| (s.name.clone(), s.render(v)))
                        .collect(),
                )
            };
            let after_key = page.last().map(|(k, _)| key_json(k));
            let mut out = Vec::with_capacity(page.len());
            for (k, b) in page {
                let mut o = Map::new();
                o.insert("key".into(), key_json(&k));
                o.insert("doc_count".into(), json!(b.count));
                let mut dates = sources
                    .iter()
                    .zip(&k)
                    .filter(|(s, _)| matches!(s.kind, CompKind::Date { .. }));
                let span = match (dates.next(), dates.next()) {
                    (Some((s, Some(key))), None) => {
                        let key = match key {
                            TKey::I(at) => *at,
                            TKey::F(at) => f64::from_bits(*at) as i64,
                            TKey::S(_) => 0,
                        };
                        match &s.kind {
                            CompKind::Date {
                                months, zone, shift, ..
                            } => {
                                let at = s.dates().map_or(key, |d| d.instant(key)).saturating_add(*shift as i64);
                                months_last(at, *months, zone.as_ref())
                            }
                            _ => None,
                        }
                    }
                    _ => cx.span.get(),
                };
                let outer = cx.span.replace(span);
                render_subs(d, b.subs, cx, &mut o)?;
                cx.span.set(outer);
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            let mut res = Map::new();
            // the cursor for the next page; absent when there is nothing more
            if let Some(a) = after_key {
                res.insert("after_key".into(), a);
            }
            res.insert("buckets".into(), json!(out));
            J::Object(res)
        }
        (Kind::ExtStats { sigma, .. }, St::Ext(m)) => {
            let nan = m.count > 0 && m.sum.value.is_nan();
            // (also the squares alone may be too large for a double)
            let far = m.count > 0 && (m.sum.value.is_infinite() || m.sum_sq.value.is_infinite());
            let opt = |v: Option<f64>| match v {
                _ if nan => J::String("NaN".into()),
                Some(x) if far && x.is_nan() => J::String("NaN".into()),
                v => v.filter(|x| far || x.is_finite()).map_or(J::Null, num_json),
            };
            let (avg, var, var_s) = (m.avg(), m.variance(), m.variance_sampling());
            let (var, var_s) = match far {
                true => (Some(f64::NAN), Some(f64::NAN)),
                false => (var, var_s),
            };
            let (std, std_s) = (var.map(f64::sqrt), var_s.map(f64::sqrt));
            let bound = |std: Option<f64>, sign: f64| opt(avg.zip(std).map(|(a, s)| a + sign * sigma * s));
            // the sampling variance of a single value divides by zero: Elasticsearch prints the NaN
            let one = |v: J| if m.count == 1 { J::String("NaN".into()) } else { v };
            json!({
                "count": m.count,
                "min": opt((m.count > 0).then_some(m.min)),
                "max": opt((m.count > 0).then_some(m.max)),
                "avg": opt(avg),
                "sum": if nan { opt(None) } else { num_json(m.sum.value) },
                "sum_of_squares": opt((m.count > 0).then_some(m.sum_sq.value)),
                "variance": opt(var),
                "variance_population": opt(var),
                "variance_sampling": one(opt(var_s)),
                "std_deviation": opt(std),
                "std_deviation_population": opt(std),
                "std_deviation_sampling": one(opt(std_s)),
                "std_deviation_bounds": {
                    "upper": bound(std, 1.0),
                    "lower": bound(std, -1.0),
                    "upper_population": bound(std, 1.0),
                    "lower_population": bound(std, -1.0),
                    "upper_sampling": one(bound(std_s, 1.0)),
                    "lower_sampling": one(bound(std_s, -1.0)),
                },
            })
        }
        (
            Kind::Percentiles {
                shape: PctShape::Mad, ..
            },
            St::Pct(mut dg),
        ) => json!({"value": dg.mad().map_or(J::Null, num_json)}),
        (
            Kind::Percentiles {
                shape: PctShape::Boxplot,
                ..
            },
            St::Pct(mut dg),
        ) => {
            let (min, max) = dg.bounds();
            match (dg.quantile(0.25), dg.quantile(0.5), dg.quantile(0.75)) {
                (Some(q1), Some(q2), Some(q3)) => {
                    let iqr = q3 - q1;
                    let (lower, upper) = dg.whiskers(q1 - 1.5 * iqr, q3 + 1.5 * iqr);
                    let lower = if lower.is_nan() { json!("NaN") } else { num_json(lower) };
                    json!({
                        "min": num_json(min), "max": num_json(max), "q1": num_json(q1), "q2": num_json(q2),
                        "q3": num_json(q3), "lower": lower, "upper": num_json(upper)
                    })
                }
                // no values: the extremes of an empty set and undefined quartiles, as Elasticsearch prints them
                _ => json!({
                    "min": "Infinity", "max": "-Infinity", "q1": "NaN", "q2": "NaN", "q3": "NaN",
                    "lower": "NaN", "upper": "-Infinity"
                }),
            }
        }
        (Kind::Nums { op, wrap, .. }, St::Nums(acc)) => match op {
            NumsOp::WeightedAvg => json!({"value": if acc[1] == 0.0 { J::Null } else { num_json(acc[0] / acc[1]) }}),
            NumsOp::TTest(k, tails) => json!({"value": t_test_value(*k, *tails, &acc)}),
            NumsOp::GeoCentroid => {
                if acc[4] == 0.0 {
                    json!({"count": 0})
                } else {
                    json!({"location": {"lat": acc[0] / acc[6], "lon": acc[2] / acc[6]}, "count": acc[4] as u64})
                }
            }
            NumsOp::GeoBounds => {
                if acc[0] == f64::NEG_INFINITY {
                    json!({})
                } else {
                    // the box may cross the date line when that makes it narrower
                    let (left, right) = crate::geo::narrowest((acc[2], acc[3]), (acc[4], acc[5]), *wrap);
                    json!({"bounds": {"top_left": {"lat": acc[0], "lon": left}, "bottom_right": {"lat": acc[1], "lon": right}}})
                }
            }
        },
        (
            Kind::MultiTerms {
                sources,
                size,
                min_doc_count,
                order,
                show_error,
                ..
            },
            St::MTerms(map, other, error),
        ) => {
            let mut list: Vec<(Vec<Option<TKey>>, Bucket)> = map.into_iter().collect();
            sort_multi(&mut list, sources, order, &d.subs);
            let key_order = matches!(order.first(), Some((OrderKey::Key, _)));
            let other = other + cut_buckets(&mut list, *size, *min_doc_count, key_order);
            cx.budget.add(list.len())?;
            let mut out = Vec::with_capacity(list.len());
            for (k, b) in list {
                // booleans and dates are keyed by their value and printed by their type
                let mut keys = Vec::with_capacity(k.len());
                let mut text = Vec::with_capacity(k.len());
                for (s, v) in sources.iter().zip(&k) {
                    match (v, ty(&s.field)) {
                        (Some(TKey::I(i)), Some(FType::Boolean)) => {
                            keys.push(J::Bool(*i != 0));
                            text.push((*i != 0).to_string());
                        }
                        // (a date is printed by the format of its field, in the key too)
                        (Some(TKey::I(i)), Some(ty @ FType::Date { .. })) => {
                            let t = match &s.format {
                                Some((f, zone)) => crate::datemath::format_date(Some(f), *i, zone),
                                None => date_text(date_format(None, Some(&ty)), *i),
                            };
                            keys.push(J::String(t.clone()));
                            text.push(t);
                        }
                        _ => {
                            let j = s.render(v);
                            let format = s.format.as_ref().filter(|_| j.is_number());
                            let printed = format
                                .and_then(|(f, _)| crate::decfmt::DecFmt::parse(f).ok())
                                .and_then(|f| format_number(&f, &j, true));
                            let j = printed.map_or(j, J::String);
                            text.push(match &j {
                                J::String(x) => x.clone(),
                                other => other.to_string(),
                            });
                            keys.push(j);
                        }
                    }
                }
                let mut o = Map::new();
                o.insert("key".into(), J::Array(keys));
                o.insert("key_as_string".into(), J::String(text.join("|")));
                o.insert("doc_count".into(), json!(b.count));
                if *show_error {
                    let of = if error == u64::MAX { -1 } else { 0 };
                    o.insert("doc_count_error_upper_bound".into(), json!(of));
                }
                render_subs(d, b.subs, cx, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            crate::util::object([
                (
                    "doc_count_error_upper_bound",
                    json!(if error == u64::MAX { -1i64 } else { error as i64 }),
                ),
                ("sum_other_doc_count", json!(other)),
                ("buckets", out.into()),
            ])
        }
        (
            Kind::Percentiles {
                field,
                points,
                ranks,
                keyed,
                ..
            },
            St::Pct(mut dg),
        ) => {
            // (only for a `moving_percentiles`: a copy of the digest)
            let kept = (!*ranks && KEPT_CARDS.with(|k| k.borrow().is_some())).then(|| dg.clone());
            // (also the percents of ranks are written as if they were values of the field)
            let fty = ty(field);
            let flags = matches!(fty, Some(FType::Boolean));
            let date = flags || matches!(fty, Some(FType::Date { .. }));
            let format = date_format(d.format.as_deref(), fty.as_ref());
            let mut map = Map::new();
            let mut list = Vec::new();
            dg.settle();
            for p in points {
                let v = if *ranks {
                    dg.cdf_of(*p).map(|c| c * 100.0)
                } else {
                    dg.quantile_of(*p / 100.0)
                };
                let value = v.filter(|x| x.is_finite()).map_or(J::Null, num_json);
                let text = v.filter(|_| date).map(|x| match flags {
                    true => (x != 0.0).to_string(),
                    false => date_text(format, x as i64),
                });
                if *keyed {
                    // keys are printed the way Java prints a double: 50.0, 99.9, 1.0E-4
                    let key = crate::util_fmt::java_double_string(*p);
                    if let Some(t) = text {
                        map.insert(format!("{key}_as_string"), J::String(t));
                    }
                    map.insert(key, value);
                } else {
                    let mut o = Map::new();
                    o.insert("key".into(), num_json(*p));
                    o.insert("value".into(), value);
                    if let Some(t) = text {
                        o.insert("value_as_string".into(), J::String(t));
                    }
                    list.push(J::Object(o));
                }
            }
            let mut j = json!({"values": if *keyed { J::Object(map) } else { J::Array(list) }});
            if let Some(dg) = kept {
                keep_pct(&mut j, &dg, points);
            }
            j
        }
        (
            Kind::Terms {
                field,
                size,
                order,
                min_doc_count,
                show_error,
                ..
            },
            St::Terms {
                buckets,
                other,
                error,
                held,
                ..
            },
        ) => {
            let mut list: Vec<(TKey, Bucket)> = buckets.into_iter().collect();
            let key_order = matches!(order.first(), Some((OrderKey::Key, _)));
            if !key_order {
                list.retain(|(_, b)| b.count >= *min_doc_count);
            }
            sort_buckets(&mut list, order, &d.subs);
            let other = other + cut_buckets(&mut list, *size, *min_doc_count, key_order);
            // (the ids of joined documents are no part of the answer)
            if !crate::joinagg::is_own(&d.name) {
                cx.budget.add(list.len())?;
            }
            let fty = ty(field);
            let format = date_format(d.format.as_deref(), fty.as_ref());
            let mut out = Vec::new();
            for (k, b) in list {
                let mut o = Map::new();
                match (&k, &fty) {
                    (TKey::S(s), Some(FType::Ip)) => {
                        o.insert("key".into(), J::String(crate::ip::key_text(s)));
                    }
                    (TKey::S(s), Some(FType::Version)) => {
                        o.insert("key".into(), J::String(crate::version::text(s)));
                    }
                    (TKey::S(s), _) => {
                        o.insert("key".into(), J::String(s.to_string()));
                    }
                    (TKey::I(i), Some(FType::Date { .. })) => {
                        o.insert("key".into(), json!(i));
                        o.insert("key_as_string".into(), J::String(date_text(format, *i)));
                    }
                    (TKey::I(i), Some(FType::Boolean)) => {
                        o.insert("key".into(), json!(i));
                        o.insert(
                            "key_as_string".into(),
                            J::String(if *i != 0 { "true".into() } else { "false".into() }),
                        );
                    }
                    (TKey::I(i), _) => {
                        o.insert("key".into(), json!(i));
                    }
                    (TKey::F(f), fty) => {
                        let v = f64::from_bits(*f);
                        let key = if v.is_nan() { "NaN".into() } else { num_json(v) };
                        o.insert("key".into(), key);
                        // (what a script made of the values of a date or a boolean)
                        let text = match fty {
                            Some(FType::Date { .. }) => Some(date_text(format, v as i64)),
                            Some(FType::Boolean) => Some((v != 0.0).to_string()),
                            _ => None,
                        };
                        o.extend(text.map(|t| ("key_as_string".into(), J::String(t))));
                    }
                }
                o.insert("doc_count".into(), json!(b.count));
                if *show_error {
                    // the shards that sent no bucket for the term may have left it out
                    let of = held.get(&k).map_or(0, |e| error.saturating_sub(*e) as i64);
                    let of = if error == u64::MAX { -1 } else { of };
                    o.insert("doc_count_error_upper_bound".into(), json!(of));
                }
                render_subs(d, b.subs, cx, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            crate::util::object([
                (
                    "doc_count_error_upper_bound",
                    json!(if error == u64::MAX { -1i64 } else { error as i64 }),
                ),
                ("sum_other_doc_count", json!(other)),
                ("buckets", out.into()),
            ])
        }
        (Kind::Missing { .. } | Kind::Filter(_) | Kind::Global(_) | Kind::Nested { .. }, St::One(b))
        | (Kind::ReverseNested { .. }, St::Rev(b, _)) => {
            let mut o = Map::new();
            o.insert("doc_count".into(), json!(b.count));
            render_subs(d, b.subs, cx, &mut o)?;
            J::Object(o)
        }
        (
            Kind::Filters {
                named,
                adjacency: Some(sep),
                ..
            },
            St::Many(bs),
        ) => {
            // the buckets with documents, by key
            const MAX_KEYS: usize = 32 << 20;
            let mut out: Vec<(String, Map<String, J>)> = Vec::new();
            let mut bytes = 0;
            let n = filters_of(named.len());
            // (the order of `named_docs`)
            let of = (0..n)
                .map(|i| (i, None))
                .chain((0..n).flat_map(|i| (i + 1..n).map(move |j| (i, Some(j)))));
            for ((i, j), b) in of.zip(bs) {
                if b.count == 0 {
                    continue;
                }
                let one = &named[i].0;
                let other = j.map(|j| &named[j].0);
                bytes += one.len() + other.map_or(0, |o| sep.len() + o.len());
                if bytes > MAX_KEYS {
                    return Err(EsError::illegal(format!(
                        "The keys of the buckets of an [adjacency_matrix] are longer than [{MAX_KEYS}] bytes together"
                    )));
                }
                let n = match other {
                    Some(o) => format!("{one}{sep}{o}"),
                    None => one.clone(),
                };
                let mut o = Map::new();
                o.insert("key".into(), json!(n));
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push((n, o));
            }
            cx.budget.add(out.len())?;
            out.sort_by(|a, b| utf16_cmp(&a.0, &b.0));
            crate::util::object([("buckets", named_buckets(d, out, false)?)])
        }
        (
            Kind::Filters {
                named, keyed, listed, ..
            },
            St::Many(bs),
        ) => {
            let keyed = &(*keyed && !*listed);
            cx.budget.add(bs.len())?;
            let mut out = Vec::with_capacity(bs.len());
            for ((n, _), b) in named.iter().zip(bs) {
                let mut o = Map::new();
                if *listed {
                    o.insert("key".into(), json!(n));
                }
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push((n.clone(), o));
            }
            crate::util::object([("buckets", named_buckets(d, out, *keyed)?)])
        }
        (
            Kind::Range {
                ranges,
                keyed,
                date,
                field,
                ..
            },
            St::Many(bs),
        ) => {
            cx.budget.add(bs.len())?;
            let mut out = Vec::with_capacity(bs.len());
            // a range over a date field prints its bounds as dates: in the zone of a date_range, by the format
            // of the aggregation or of the field
            let fty = ty(field);
            let utc = (d.format.clone(), crate::tz::Zone::UTC);
            let as_date = date
                .as_ref()
                .or_else(|| matches!(fty, Some(FType::Date { .. })).then_some(&utc));
            let numf = number_format(d, &|f: &str| cx.types.get(f).cloned());
            let flags = matches!(fty, Some(FType::Boolean));
            let text = |v: f64| match (as_date, &numf) {
                _ if flags => (v != 0.0).to_string(),
                (Some((format, zone)), _) => {
                    crate::datemath::format_date(date_format(format.as_deref(), fty.as_ref()), v as i64, zone)
                }
                (None, Some(f)) => f.f64(v),
                (None, None) => fmt_num(v),
            };
            let shown = |v: f64| match flags {
                true => J::Bool(v != 0.0),
                false => J::String(text(v)),
            };
            let strings = flags || as_date.is_some() || numf.is_some();
            // (the buckets come by their bounds, an open one first and last; a shard sends them as the request has them)
            let mut sorted: Vec<_> = ranges.iter().zip(bs).collect();
            sorted.sort_by(|((_, f1, t1), _), ((_, f2, t2), _)| {
                let low = |f: &Option<f64>| f.unwrap_or(f64::NEG_INFINITY);
                let high = |t: &Option<f64>| t.unwrap_or(f64::INFINITY);
                low(f1).total_cmp(&low(f2)).then(high(t1).total_cmp(&high(t2)))
            });
            for ((key, from, to), b) in sorted {
                // (an infinite bound is none)
                let (from, to) = (from.filter(|x| !x.is_infinite()), to.filter(|x| !x.is_infinite()));
                let k = key
                    .clone()
                    .unwrap_or_else(|| format!("{}-{}", from.map_or("*".into(), text), to.map_or("*".into(), text)));
                let mut o = Map::new();
                if !*keyed {
                    o.insert("key".into(), J::String(k.clone()));
                }
                if let Some(f) = from {
                    let shown_from = match f.is_nan() {
                        true => J::String("NaN".into()),
                        false => crate::util_fmt::double_json(f),
                    };
                    o.insert("from".into(), shown_from);
                    if strings {
                        o.insert("from_as_string".into(), shown(f));
                    }
                }
                if let Some(t) = to {
                    o.insert("to".into(), num_json(t));
                    if strings {
                        o.insert("to_as_string".into(), shown(t));
                    }
                }
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push((k, o));
            }
            crate::util::object([("buckets", named_buckets(d, out, *keyed)?)])
        }
        (Kind::IpRange { ranges, keyed, .. }, St::Many(bs)) => {
            cx.budget.add(bs.len())?;
            let mut out = Vec::with_capacity(bs.len());
            for (rg, b) in ranges.iter().zip(bs) {
                let mut o = Map::new();
                if !*keyed {
                    o.insert("key".into(), J::String(rg.key.clone()));
                }
                if let Some(f) = &rg.from {
                    o.insert("from".into(), J::String(crate::ip::key_text(f)));
                }
                if let Some(t) = &rg.to {
                    o.insert("to".into(), J::String(crate::ip::key_text(t)));
                }
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push((rg.key.clone(), o));
            }
            crate::util::object([("buckets", named_buckets(d, out, *keyed)?)])
        }
        (Kind::TimeSeries { keyed, size }, St::Comp(map, _)) => {
            let mut list: Vec<(Arc<str>, Bucket)> = map
                .into_iter()
                .filter_map(|(mut k, b)| match k.pop() {
                    Some(Some(TKey::S(s))) => Some((s, b)),
                    _ => None,
                })
                .collect();
            list.sort_by(|a, b| a.0.cmp(&b.0));
            list.truncate(*size);
            cx.budget.add(list.len())?;
            let mut out = Vec::with_capacity(list.len());
            for (series, b) in list {
                let mut o = Map::new();
                o.insert("key".into(), crate::tseries::key_part(&series));
                if *keyed {
                    let name = o["key"].as_object().map(crate::tseries::key_text).unwrap_or_default();
                    o.insert(BUCKET_NAME.into(), J::String(name));
                }
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            if !*keyed {
                return Ok(crate::util::object([("buckets", out.into())]));
            }
            crate::util::object([("buckets", by_name(out))])
        }
        (
            Kind::IpPrefix {
                prefix_length,
                is_ipv6,
                append_prefix_length,
                keyed,
                min_doc_count,
                ..
            },
            St::Comp(map, _),
        ) => {
            // networks in address order: their keys are fixed-width hex
            let mut list: Vec<(Arc<str>, Bucket)> = map
                .into_iter()
                .filter(|(_, b)| b.count >= *min_doc_count)
                .filter_map(|(mut k, b)| match k.pop() {
                    Some(Some(TKey::S(s))) => Some((s, b)),
                    _ => None,
                })
                .collect();
            list.sort_by(|a, b| a.0.cmp(&b.0));
            cx.budget.add(list.len())?;
            let quad = |x: u32| std::net::Ipv4Addr::from(x).to_string();
            let netmask = match u32::try_from(32 - *prefix_length) {
                Ok(host_bits) if !*is_ipv6 => quad(u32::MAX.checked_shl(host_bits).unwrap_or(0)),
                _ => String::new(),
            };
            let mut out = Vec::with_capacity(list.len());
            for (net, b) in list {
                let mut key = if *is_ipv6 {
                    crate::ip::key_text(&net)
                } else {
                    quad(u32::from_str_radix(&net, 16).unwrap_or(0))
                };
                if *append_prefix_length {
                    key.push_str(&format!("/{prefix_length}"));
                }
                let mut o = Map::new();
                if !*keyed {
                    o.insert("key".into(), J::String(key.clone()));
                }
                if !*is_ipv6 {
                    o.insert("netmask".into(), J::String(netmask.clone()));
                }
                o.insert("doc_count".into(), json!(b.count));
                o.insert("is_ipv6".into(), J::Bool(*is_ipv6));
                o.insert("prefix_length".into(), json!(prefix_length));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push((key, o));
            }
            crate::util::object([("buckets", named_buckets(d, out, *keyed)?)])
        }
        (
            Kind::Histogram {
                interval,
                offset,
                min_doc_count,
                date,
                field,
                months,
                zone,
                format,
                bounds,
                keyed,
                order,
                shift,
                ..
            },
            St::Hist(h, _),
        ) => {
            let mut out = Vec::new();
            let keys: Vec<f64> = h.keys().map(|k| key2f(*k)).collect();
            let mut entries: Vec<(f64, Bucket)> = keys.into_iter().zip(h.into_values()).collect();
            entries.sort_by(|a, b| a.0.total_cmp(&b.0));
            // (only a script gives numbers that are none. Elasticsearch passes over this one: it stands for no key yet)
            entries.retain(|e| e.0 != f64::NEG_INFINITY);
            let utc_zone = crate::tz::Zone::UTC;
            let zone = zone.as_ref().unwrap_or(&utc_zone);
            // the bucket a value falls into (as in collection: on the wall clock of the zone)
            let by = Buckets {
                interval: *interval,
                offset: *offset,
                months: *months,
                zone: date.then_some(zone),
            };
            let floor = |v: f64| by.key(v);
            // empty buckets between the first and last when min_doc_count = 0; extended_bounds widen the range
            let (low, high) = (bounds.0.map(floor), bounds.1.map(floor));
            let range = match (entries.first(), entries.last()) {
                (Some((a, _)), Some((z, _))) => {
                    Some((low.map_or(*a, |lo| lower(*a, lo)), high.map_or(*z, |hi| higher(*z, hi))))
                }
                // (nothing was found: the bounds alone, when both are given)
                _ => low.zip(high),
            };
            // (nor has `NaN` anything between it and the others)
            let nan = match entries.last() {
                Some((k, _)) if k.is_nan() => entries.pop(),
                _ => None,
            };
            let range = match &nan {
                Some(_) => entries.last().map_or(low.zip(high), |z| {
                    range.map(|(a, _)| (a, high.map_or(z.0, |hi| higher(z.0, hi))))
                }),
                None => range,
            };
            if let Some((first, last)) = range.filter(|(a, z)| *min_doc_count == 0 && (a < z || entries.is_empty())) {
                let exact = *months > 0 || by.by_instant().is_some();
                let half = if exact { 0.5 } else { interval / 2.0 };
                let keys = by.between(first, last, &cx.budget)?;
                let mut filled = Vec::with_capacity(keys.len().max(entries.len()));
                let mut it = entries.into_iter().peekable();
                for k in keys {
                    // collected buckets below the grid point (possible only through float rounding) are kept
                    while it.peek().is_some_and(|(x, _)| *x <= k - half) {
                        filled.extend(it.next());
                    }
                    match it.peek() {
                        Some((x, _)) if (*x - k).abs() < half => filled.extend(it.next()),
                        _ => {
                            // (each brings the buckets below it that are always there)
                            crate::util::in_time();
                            crate::memgov::check_search("<agg>")?;
                            let mut gap = Bucket {
                                count: 0,
                                subs: d.subs.iter().map(new_state).collect(),
                            };
                            suborder::filled(&d.subs, &mut gap);
                            filled.push((k, gap));
                        }
                    }
                }
                filled.extend(it);
                entries = filled;
            }
            entries.extend(nan);
            if let Some(order) = order {
                // (a stable sort: buckets that compare equal stay in key order)
                entries.retain(|(_, b)| b.count >= *min_doc_count);
                sort_by_cached(
                    &mut entries[..],
                    order,
                    &d.subs,
                    |t| &t.1,
                    |a, ka, b, kb| {
                        for (i, (k, desc)) in order.iter().enumerate() {
                            let o = match k {
                                OrderKey::Count => a.1.count.cmp(&b.1.count),
                                OrderKey::Key => a.0.total_cmp(&b.0),
                                OrderKey::Path(_) => {
                                    let o = cmp_opt(ka[i], kb[i], *desc);
                                    if o.is_ne() {
                                        return o;
                                    }
                                    continue;
                                }
                            };
                            let o = if *desc { o.reverse() } else { o };
                            if o.is_ne() {
                                return o;
                            }
                        }
                        std::cmp::Ordering::Equal
                    },
                );
            }
            let _ = is_date(d, None);
            // a date range field prints keys as dates too, by the format of its mapping
            let field_type = ty(field);
            let numeric_key = !*date && matches!(field_type, Some(FType::Range(_)));
            // a date histogram over a number field prints its keys by the field's format, as ES does
            // (`NumberFieldType.docValueFormat`: `DocValueFormat.RAW`, a `DecimalFormat` under `format`):
            // a long key and no date text
            let number_dates = *date && field_type.as_ref().is_some_and(is_number_type);
            let as_date = !number_dates
                && (*date
                    || matches!(
                        field_type,
                        Some(FType::Date { .. } | FType::Range(crate::ranges::RangeKind::Date { .. }))
                    ));
            let format = date_format(format.as_deref(), field_type.as_ref()).map(String::from);
            let number = number_format(d, &ty);
            for (k, b) in entries {
                if b.count < *min_doc_count {
                    continue;
                }
                cx.budget.add(1)?;
                let mut o = Map::new();
                if as_date {
                    // the instant the key stands for is the response key
                    let instant = by.instant(k as i64).saturating_add(*shift as i64);
                    let text = if format.is_none() && zone.is_utc() {
                        date_text(None, instant)
                    } else {
                        crate::datemath::format_date(format.as_deref(), instant, zone)
                    };
                    o.insert("key_as_string".into(), J::String(text));
                    // (a numeric histogram over a date range keeps its fractional key)
                    o.insert("key".into(), if numeric_key { json!(k) } else { json!(instant) });
                } else if number_dates {
                    o.insert("key".into(), json!(by.instant(k as i64).saturating_add(*shift as i64)));
                } else {
                    o.insert("key".into(), if k.is_nan() { json!("NaN") } else { num_json(k) });
                }
                if *keyed {
                    // (its string form for dates, and for numbers with a format)
                    let name = match (o.get("key_as_string"), o.get("key")) {
                        (Some(J::String(s)), _) => s.clone(),
                        (_, Some(key)) => match number.as_ref().and_then(|f| format_number(f, key, true)) {
                            Some(s) => s,
                            None => match key {
                                J::String(s) => s.clone(),
                                // (a long key of a date histogram over a number field: `Long.toString`)
                                k if k.is_i64() => k.to_string(),
                                k => crate::util_fmt::java_double_string(k.as_f64().unwrap_or(0.0)),
                            },
                        },
                        _ => String::new(),
                    };
                    o.insert(BUCKET_NAME.into(), J::String(name));
                }
                o.insert("doc_count".into(), json!(b.count));
                let outer = cx.span.replace(match *date {
                    true => {
                        let at = by.instant(k as i64).saturating_add(*shift as i64);
                        months_last(at, *months, Some(zone))
                    }
                    false => cx.span.get(),
                });
                render_subs(d, b.subs, cx, &mut o)?;
                cx.span.set(outer);
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            if *keyed {
                crate::util::object([("buckets", by_name(out))])
            } else {
                crate::util::object([("buckets", out.into())])
            }
        }
        (
            Kind::TopHits {
                size,
                from,
                sort,
                ip_sorts,
                ..
            },
            St::Top(mut list, total, _),
        ) => {
            list.sort_by(|a, b| top_cmp(sort, a, b));
            // hits in score order report the best score of the bucket
            let max_score = match list.first() {
                Some(best) if sort.is_empty() => crate::search::score_json(best.2),
                _ => J::Null,
            };
            let hits: Vec<J> = list
                .into_iter()
                .skip(*from)
                .take(*size)
                .map(|(keys, src, score, idx, id, nested)| {
                    let (nested, mut extra) = match nested {
                        J::Array(mut parts) if parts.len() == 2 => {
                            let extra = match parts.pop() {
                                Some(J::Object(extra)) => extra,
                                _ => Map::new(),
                            };
                            (parts.pop().unwrap_or(J::Null), extra)
                        }
                        other => (other, Map::new()),
                    };
                    let mut h = Map::new();
                    h.insert("_index".into(), json!(idx));
                    if extra.shift_remove("_id").is_none() {
                        h.insert("_id".into(), json!(id));
                    }
                    if !nested.is_null() {
                        h.insert("_nested".into(), nested);
                    }
                    // (the order of `SearchHit`)
                    let mut take = |h: &mut Map<String, J>, names: &[&str]| {
                        for name in names {
                            if let Some(v) = extra.shift_remove(*name) {
                                h.insert(name.to_string(), v);
                            }
                        }
                    };
                    take(&mut h, &["_version", "_seq_no", "_primary_term"]);
                    let score = if sort.is_empty() {
                        crate::search::score_json(score)
                    } else {
                        J::Null
                    };
                    h.insert("_score".into(), score);
                    take(&mut h, &["_routing", "_ignored"]);
                    if !src.is_null() {
                        h.insert("_source".into(), src);
                    }
                    take(&mut h, &["fields", "ignored_field_values"]);
                    if let Some(keys) = extra.shift_remove("sort") {
                        h.insert("sort".into(), keys);
                    } else if !sort.is_empty() {
                        // (as a node before 1.6 answers)
                        let keys = J::Array(
                            keys.iter()
                                .enumerate()
                                .map(|(i, k)| match k {
                                    crate::search::SK::S(Some(x)) if i < 64 && ip_sorts >> i & 1 == 1 => {
                                        J::String(crate::ip::key_text(x))
                                    }
                                    other => crate::search::sort_key_json(other),
                                })
                                .collect(),
                        );
                        h.insert("sort".into(), keys);
                    }
                    J::Object(h)
                })
                .collect();
            crate::util::object([(
                "hits",
                crate::util::object([
                    ("total", json!({"value": total, "relation": "eq"})),
                    ("max_score", json!(max_score)),
                    ("hits", J::Array(hits)),
                ]),
            )])
        }
        (Kind::X(x), St::X(s)) => ext::render(d, x, *s, cx)?,
        _ => J::Null,
    })
}

/// A bound of a range bucket in its generated key, as `Double.toString` prints it (`0.0-100.0`, `1.0E7-*`).
fn fmt_num(v: f64) -> String {
    crate::util_fmt::java_double_string(v)
}

/// How many milliseconds the months last that begin at or before the instant `at`, from there on: an offset moves the
/// beginnings of the buckets, not the months. (The clocks may change in them.)
fn months_last(at: i64, months: u32, zone: Option<&crate::tz::Zone>) -> Option<f64> {
    use crate::util_fmt::{add_months, month_floor};
    let zone = zone.unwrap_or(&crate::tz::Zone::UTC);
    let end = (months > 0).then(|| add_months(month_floor(zone.to_local(at), months), months))?;
    Some(zone.to_utc(end).saturating_sub(at) as f64)
}

/// Where a bucket carries the name it gets in an object of buckets, until it is there: an aggregation in it may be called
/// `key`.
const BUCKET_NAME: &str = "\0name";

/// Buckets that carry their names as an object.
fn by_name(buckets: Vec<Map<String, J>>) -> J {
    let mut out = Map::new();
    for mut b in buckets {
        if let Some(J::String(name)) = b.shift_remove(BUCKET_NAME) {
            out.insert(name, J::Object(b));
        }
    }
    J::Object(out)
}

/// The buckets of an aggregation with their names: pipelines run over them, then they are printed as a list or as an
/// object by name.
fn named_buckets(d: &AggDef, buckets: Vec<(String, Map<String, J>)>, keyed: bool) -> EsResult<J> {
    let piped = d.subs.iter().any(|s| is_parent_pipeline(&s.kind));
    if !piped {
        return Ok(match keyed {
            true => J::Object(buckets.into_iter().map(|(k, b)| (k, J::Object(b))).collect()),
            false => J::Array(buckets.into_iter().map(|(_, b)| J::Object(b)).collect()),
        });
    }
    // (pipelines drop and move buckets: each carries its name meanwhile)
    let mut list: Vec<Map<String, J>> = buckets
        .into_iter()
        .map(|(k, mut b)| {
            if keyed {
                b.insert(BUCKET_NAME.into(), J::String(k.clone()));
                b.entry("key").or_insert(J::String(k));
            }
            b
        })
        .collect();
    apply_pipelines(&d.subs, &mut list)?;
    if !keyed {
        return Ok(list.into());
    }
    for b in list.iter_mut() {
        if b.get("key").is_some_and(J::is_string) {
            b.shift_remove("key");
        }
    }
    Ok(by_name(list))
}

/// Renders the sub-aggregations of a bucket of `d` into `o`, in the order the reduces of the bucket leave them
/// ([`suborder`]), then its sibling pipelines.
fn render_subs(d: &AggDef, mut states: Vec<St>, cx: &RenderCx<'_>, o: &mut Map<String, J>) -> EsResult<()> {
    let subs = &d.subs;
    // (the bucket: its keys and numbers, a name for each aggregation in it)
    let own: usize = o.iter().map(|(_, v)| 96 + crate::util::json_heap(v)).sum();
    let names: usize = subs.iter().map(|d| d.name.len() + 128).sum();
    crate::memgov::made(own + names, "<reduce_aggs>");
    let (order, below) = suborder::order(subs, &mut states, suborder::of_kind(d), cx);
    let around = cx.passes.replace(below);
    match order {
        None => {
            for (d, s) in subs.iter().zip(states) {
                if !is_pipeline(&d.kind) {
                    o.insert(d.name.clone(), render(d, s, cx)?);
                }
            }
        }
        Some(order) => {
            for &i in order.iter() {
                let s = std::mem::replace(&mut states[i], St::None);
                o.insert(subs[i].name.clone(), render(&subs[i], s, cx)?);
            }
        }
    }
    cx.passes.set(around);
    sibling_pipelines(subs, o)
}

/// Sibling pipelines of a level, computed from the aggregations rendered next to them.
fn sibling_pipelines(defs: &[AggDef], o: &mut Map<String, J>) -> EsResult<()> {
    let siblings = |d: &&AggDef| matches!(&d.kind, Kind::Pipe(p) if p.is_sibling());
    if let Some(p) = SAMPLED.get().filter(|_| defs.iter().any(|d| siblings(&d))) {
        // (they see the scaled counts; the response itself is scaled at the end, once: see `SAMPLED`)
        let all: usize = o.iter().map(|(k, v)| k.len() + 128 + crate::util::json_heap(v)).sum();
        crate::memgov::made(all, "<reduce_aggs>");
        let mut scaled = o.clone();
        rsampler::scale_rendered(defs, &mut scaled, p);
        unscaled(|| sibling_pipelines(defs, &mut scaled))?;
        for d in defs.iter().filter(siblings) {
            if let Some(v) = scaled.remove(&d.name) {
                o.insert(d.name.clone(), v);
            }
        }
        return Ok(());
    }
    for d in defs {
        if let Kind::Pipe(p) = &d.kind {
            if p.is_sibling() {
                crate::util::in_time();
                let mut v = crate::pipeline::apply_sibling(p, o)?;
                if let Some(f) = pipeline_format(d)? {
                    add_number_strings(&mut v, &f, false);
                }
                crate::pipeline::put(o, &d.name, with_meta(d, v));
            }
        }
    }
    Ok(())
}

/// bucket_script and bucket_sort over buckets (after the reduce).
/// The `format` of a pipeline aggregation: it prints the numbers the pipeline computes.
fn pipeline_format(d: &AggDef) -> EsResult<Option<crate::decfmt::DecFmt>> {
    d.format
        .as_deref()
        .map(|f| crate::decfmt::DecFmt::parse(f).map_err(EsError::illegal))
        .transpose()
}

thread_local! {
    /// The probability of the `random_sampler` being rendered. Its doc counts are scaled when all below it is
    /// rendered, but the pipelines in it work on scaled ones, as in Elasticsearch, where they run after the reduce.
    static SAMPLED: std::cell::Cell<Option<f64>> = const { std::cell::Cell::new(None) };
}

/// Runs `f` with [`SAMPLED`] set.
fn sampled<T>(p: Option<f64>, f: impl FnOnce() -> T) -> T {
    struct Back(Option<f64>);
    impl Drop for Back {
        fn drop(&mut self) {
            SAMPLED.set(self.0);
        }
    }
    let _back = Back(SAMPLED.replace(p));
    f()
}

fn unscaled<T>(f: impl FnOnce() -> T) -> T {
    sampled(None, f)
}

fn apply_pipelines(subs: &[AggDef], buckets: &mut Vec<Map<String, J>>) -> EsResult<()> {
    if let Some(p) = SAMPLED.get().filter(|_| subs.iter().any(|d| is_pipeline(&d.kind))) {
        const AT: &str = "\0at";
        let all: usize = buckets
            .iter()
            .flat_map(|b| b.iter())
            .map(|(k, v)| k.len() + 128 + crate::util::json_heap(v))
            .sum();
        crate::memgov::take(all, "<reduce_aggs>");
        let mut scaled = buckets.clone();
        for (i, b) in scaled.iter_mut().enumerate() {
            rsampler::scale_bucket(subs, b, p);
            b.insert(AT.into(), json!(i));
        }
        unscaled(|| apply_pipelines(subs, &mut scaled))?;
        // (what the pipelines computed, and the buckets they left in their order)
        let mut from: Vec<Option<Map<String, J>>> = std::mem::take(buckets).into_iter().map(Some).collect();
        for mut s in scaled {
            let at = s.get(AT).and_then(|i| i.as_u64()).unwrap_or(0) as usize;
            let Some(mut b) = from.get_mut(at).and_then(Option::take) else {
                continue;
            };
            for d in subs.iter().filter(|d| is_pipeline(&d.kind)) {
                if let Some(v) = s.remove(&d.name) {
                    b.insert(d.name.clone(), v);
                }
            }
            buckets.push(b);
        }
        return Ok(());
    }
    name_classes(subs);
    for d in subs {
        crate::util::paced(1 + buckets.len());
        apply_pipeline(d, buckets)?;
        if !matches!(d.kind, Kind::Pipe(_) | Kind::BucketScript { .. }) {
            continue;
        }
        if let Some(f) = pipeline_format(d)? {
            for b in buckets.iter_mut() {
                if let Some(v) = b.get_mut(&d.name) {
                    add_number_strings(v, &f, false);
                }
            }
        }
        if d.meta.is_some() {
            for v in buckets.iter_mut().filter_map(|b| b.get_mut(&d.name)) {
                *v = with_meta(d, v.take());
            }
        }
    }
    Ok(())
}

/// What `bucket_sort` compares: a number, or the characters of a text key.
enum SortVal {
    Int(i64),
    Num(f64),
    Text(Vec<u16>),
}

impl SortVal {
    fn cmp(&self, other: &SortVal) -> std::cmp::Ordering {
        match (self, other) {
            (SortVal::Num(a), SortVal::Num(b)) => a.total_cmp(b),
            (SortVal::Int(a), SortVal::Int(b)) => a.cmp(b),
            (SortVal::Int(a), SortVal::Num(b)) => cmp_mixed(*a, *b),
            (SortVal::Num(a), SortVal::Int(b)) => cmp_mixed(*b, *a).reverse(),
            (SortVal::Text(a), SortVal::Text(b)) => a.cmp(b),
            (_, SortVal::Text(_)) => std::cmp::Ordering::Less,
            (SortVal::Text(_), _) => std::cmp::Ordering::Greater,
        }
    }
}

fn apply_pipeline(d: &AggDef, buckets: &mut Vec<Map<String, J>>) -> EsResult<()> {
    {
        match &d.kind {
            Kind::BucketScript { paths, script, gap } => {
                // the values of a bucket under the names of its paths; `None`: the gap policy leaves the bucket out
                let given = |b: &Map<String, J>| {
                    let one = |(var, p): &(String, String)| {
                        let v = gap.value(b, p);
                        (!gap.skips(v)).then(|| (var.clone(), v))
                    };
                    paths.iter().map(one).collect::<Option<Vec<_>>>()
                };
                let mut run = script.open()?;
                for i in 0..buckets.len() {
                    crate::util::paced(64);
                    let Some(vars) = given(&buckets[i]) else { continue };
                    let before = || buckets[..i].iter().filter_map(given).collect();
                    let v = run.run(&vars, before, None).map_err(EsError::reduce_failure)?;
                    let x = match crate::painless::as_f64(&v) {
                        Some(x) => x,
                        None if matches!(v, crate::painless::V::Null) => continue,
                        None => {
                            return Err(EsError::reduce_failure(EsError::new(400, "aggregation_execution_exception", "buckets_path must reference either a number value or a single value numeric metric aggregation, got: [Boolean]")));
                        }
                    };
                    crate::pipeline::put(&mut buckets[i], &d.name, json!({"value": crate::pipeline::num(x)}));
                }
            }
            Kind::Pipe(p) if !p.is_sibling() => {
                crate::pipeline::apply_parent(p, &d.name, buckets)?;
            }
            Kind::BucketSort { sort, from, size, gap } => {
                if !sort.is_empty() {
                    // (a bucket the gap policy leaves without any of the values is dropped)
                    let key = |b: &Map<String, J>, path: &str| match (path, b.get("key")) {
                        ("_key", Some(J::String(s))) => Some(SortVal::Text(s.encode_utf16().collect())),
                        // (an aggregation that is named so stands in the place of the key)
                        ("_key", Some(J::Object(_))) => b
                            .get(BUCKET_NAME)
                            .and_then(|s| s.as_str())
                            .map(|s| SortVal::Text(s.encode_utf16().collect())),
                        ("_key", k) => k.and_then(|k| match k.as_i64() {
                            Some(i) => Some(SortVal::Int(i)),
                            None => k.as_f64().map(SortVal::Num),
                        }),
                        _ => gap.value(b, path).filter(|v| !gap.skips(Some(*v))).map(SortVal::Num),
                    };
                    let each = sort.len() * std::mem::size_of::<Option<SortVal>>() + 128;
                    crate::memgov::take(buckets.len().saturating_mul(each), "<reduce_aggs>");
                    let mut keyed: Vec<(Vec<Option<SortVal>>, Map<String, J>)> = std::mem::take(buckets)
                        .into_iter()
                        .map(|b| (sort.iter().map(|(p, _)| key(&b, p)).collect(), b))
                        .collect();
                    keyed.retain(|(k, _)| !gap.skips(None) || k.iter().any(|x| x.is_some()));
                    keyed.sort_by(|a, b| {
                        for (i, (_, desc)) in sort.iter().enumerate() {
                            // a bucket without this value goes after those with one, in either order
                            let o = match (&a.0[i], &b.0[i]) {
                                (Some(x), Some(y)) if *desc => y.cmp(x),
                                (Some(x), Some(y)) => x.cmp(y),
                                (x, y) => x.is_none().cmp(&y.is_none()),
                            };
                            if o != std::cmp::Ordering::Equal {
                                return o;
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                    *buckets = keyed.into_iter().map(|x| x.1).collect();
                }
                let start = (*from).min(buckets.len());
                let end = size.map_or(buckets.len(), |s| from.saturating_add(s).min(buckets.len()));
                buckets.truncate(end);
                buckets.drain(..start);
            }
            _ => {}
        }
    }
    Ok(())
}

/// The types of the fields of a search over indices that may differ in them: numbers of which some are fractions are
/// doubles, else the first index decides. The terms of strings and those of numbers cannot be brought together.
fn common_types(defs: &[AggDef], shards: &[ShardAggs]) -> EsResult<HashMap<String, FType>> {
    let text = |t: &FType| t.is_text() || matches!(t, FType::Keyword { .. } | FType::Ip | FType::Version);
    let mut types: HashMap<String, FType> = HashMap::new();
    let mut apart: std::collections::HashSet<&str> = Default::default();
    for (k, t) in shards.iter().flat_map(|s| &s.types) {
        match types.get_mut(k) {
            None => {
                types.insert(k.clone(), t.clone());
            }
            Some(mine) => {
                if text(mine) != text(t) {
                    apart.insert(k);
                }
                if is_number_type(mine) && is_number_type(t) && t.is_float() && !mine.is_float() {
                    *mine = FType::Double;
                }
            }
        }
    }
    fn check(defs: &[AggDef], apart: &std::collections::HashSet<&str>) -> EsResult<()> {
        for d in defs {
            let what = match &d.kind {
                Kind::X(x) if matches!(&**x, ext::XDef::RareTerms { .. } | ext::XDef::SigTerms(_)) => {
                    let mut fields = x.fields().into_iter();
                    let apart = fields.any(|f| apart.contains(f));
                    apart.then(|| "the field you gave in the aggregation query".to_string())
                }
                Kind::Terms { field, .. } if apart.contains(field.as_str()) => {
                    Some("the field you gave in the aggregation query".to_string())
                }
                Kind::MultiTerms { sources, .. } => sources
                    .iter()
                    .position(|s| apart.contains(s.field.as_str()))
                    .map(|i| format!("the field in position{} in the aggregation query", i + 1)),
                _ => None,
            };
            if let Some(what) = what {
                return Err(EsError::reduce_failure(EsError::illegal(format!(
                    "Merging/Reducing the aggregations failed when computing the aggregation [{}] because {what} \
                     existed as two different types in two different indices",
                    d.name
                ))));
            }
            check(&d.subs, apart)?;
        }
        Ok(())
    }
    if !apart.is_empty() {
        check(defs, &apart)?;
    }
    Ok(types)
}

/// Reduce shard results (in shard order) and emit the output.
pub fn reduce(spec: &J, mut shards: Vec<ShardAggs>) -> EsResult<J> {
    let _compiled = xstats::Compiled::new();
    let mut defs = parse(spec)?;
    check_single(&defs)?;
    let n = shards.len();
    for s in shards.iter_mut() {
        s.finish_shard(n);
    }
    let mut states: Vec<St> = defs.iter().map(new_state).collect();
    // the sets of a top-level cardinality are not merged: its value is estimated from the shard sets
    let mut card_parts: Vec<Option<Vec<Card>>> = defs
        .iter()
        .map(|d| matches!(d.kind, Kind::Cardinality { .. }).then(Vec::new))
        .collect();
    let types = common_types(&defs, &shards)?;
    for s in shards.iter_mut() {
        let whole = |t: &FType| is_number_type(t) && !t.is_float();
        let wide = |f: &str| types.get(f).is_some_and(FType::is_float) && s.types.get(f).is_some_and(whole);
        if s.types.keys().any(|f| wide(f)) {
            as_doubles(&defs, &mut s.states, &wide)?;
        }
    }
    for s in shards {
        crate::memgov::check_search("<reduce_aggs>")?;
        crate::util::in_time();
        for (i, st) in s.states.into_iter().enumerate() {
            match (&mut card_parts[i], st) {
                (Some(parts), St::Card(set)) => parts.push(set),
                // (the reduce of one answer leaves its metrics as they are)
                (_, st @ St::Nums(_)) if n == 1 => states[i] = st,
                (_, st) => merge_state(&defs[i], &mut states[i], st, false),
            }
        }
    }
    bind_ip(&mut defs, &|f| types.get(f).cloned())?;
    finalize_subs(&defs, &mut states);
    let keep = wants_kept_cards(&defs);
    let kept = crate::util::lend(&KEPT_CARDS, keep.then(Vec::new));
    let mut out = reduce_render(&defs, states, card_parts, &types, n)?;
    drop(kept);
    if keep {
        drop_kept_cards(&mut out);
    }
    Ok(out)
}

fn reduce_render(
    defs: &[AggDef],
    states: Vec<St>,
    card_parts: Vec<Option<Vec<Card>>>,
    types: &HashMap<String, FType>,
    n: usize,
) -> EsResult<J> {
    let cx = RenderCx::new(types, limits::max_buckets(), n);
    let mut rendered: Vec<(&str, J)> = Vec::with_capacity(defs.len());
    for ((d, s), parts) in defs.iter().zip(states).zip(card_parts) {
        if let (Kind::Cardinality { precision, ip, .. }, Some(parts)) = (&d.kind, parts) {
            let card = card_estimate_parts(&parts, *precision, *ip);
            rendered.push((&d.name, render_with(d, s, &cx, Some(card))?));
            continue;
        }
        if let Kind::Pipe(p) = &d.kind {
            if let Some((what, _)) = p.sequential_name() {
                return Err(EsError::new(400, "action_request_validation_exception", format!("Validation Failed: 1: {what} aggregation [{}] must have a histogram, date_histogram or auto_date_histogram as parent but doesn't have a parent;", d.name)));
            }
        }
        if is_parent_pipeline(&d.kind) {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!(
                    "Validation Failed: 1: {} aggregation [{}] must be declared inside of another aggregation;",
                    match &d.kind {
                        Kind::BucketSort { .. } => "bucket_sort",
                        Kind::Pipe(p) if matches!(p.op, crate::pipeline::Op::Normalize(_)) => "normalize",
                        Kind::Pipe(p) if matches!(p.op, crate::pipeline::Op::Selector(..)) => "bucket_selector",
                        _ => "bucket_script",
                    },
                    d.name
                ),
            ));
        }
        if is_pipeline(&d.kind) {
            continue;
        }
        rendered.push((&d.name, render(d, s, &cx)?));
    }
    // the top level is reduced (and reordered) when two or more shard results come together: see `suborder`
    let mut out = Map::new();
    if n > 1 && rendered.len() > 1 {
        let names: Vec<&str> = rendered.iter().map(|(k, _)| *k).collect();
        let mut slots: Vec<Option<(&str, J)>> = rendered.into_iter().map(Some).collect();
        for i in suborder::reduced(&names, suborder::Passes::of(suborder::Pass::Many)) {
            if let Some((k, v)) = slots[i].take() {
                out.insert(k.to_string(), v);
            }
        }
    } else {
        for (k, v) in rendered {
            out.insert(k.to_string(), v);
        }
    }
    sibling_pipelines(defs, &mut out)?;
    Ok(J::Object(out))
}

impl ShardAggs {
    /// Aggregation field types (for formatting date and boolean keys).
    pub fn record_types(&mut self, ctx: &ShardCtx<'_>) {
        fn walk(defs: &[AggDef], ctx: &ShardCtx<'_>, out: &mut HashMap<String, FType>) {
            for d in defs {
                let f = match &d.kind {
                    Kind::Terms { field, .. }
                    | Kind::Metric { field, .. }
                    | Kind::Histogram { field, .. }
                    | Kind::Range { field, .. }
                    | Kind::Cardinality { field, .. }
                    | Kind::Percentiles { field, .. } => Some(field),
                    _ => None,
                };
                for f in f.map(String::as_str).into_iter().chain(number_field(d)) {
                    if let Some(t) = field_type(ctx, f) {
                        out.insert(f.to_string(), t);
                    }
                }
                if let Kind::MultiTerms { sources, .. } | Kind::Composite { sources, .. } = &d.kind {
                    for s in sources {
                        if let Some(t) = field_type(ctx, &s.field) {
                            out.insert(s.field.clone(), t);
                        }
                    }
                }
                if let Kind::TopHits { sort, .. } = &d.kind {
                    for s in sort {
                        if let crate::search::SortField::Field(f) = &s.field {
                            if let Some(fd) = ctx.mapping.get(f) {
                                out.insert(f.clone(), fd.ty.clone());
                            }
                        }
                    }
                }
                if let Kind::X(x) = &d.kind {
                    for f in x.fields() {
                        if let Some(t) = field_type(ctx, f) {
                            out.insert(f.to_string(), t);
                        }
                    }
                }
                walk(&d.subs, ctx, out);
            }
        }
        walk(&self.defs, ctx, &mut self.types);
    }
}

/// top_hits on the wire: `_source` as a JSON string (bincode cannot handle serde_json::Value), after a mark
/// whether it is the stored text ([`crate::util::raw_json`], whose own mark is known in this process only).
mod top_wire {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use serde_json::Value as J;
    type Row = (Vec<crate::search::SK>, J, f32, String, String, J);
    pub fn serialize<S: Serializer>(v: &[Row], s: S) -> Result<S::Ok, S::Error> {
        let w: Vec<(&Vec<crate::search::SK>, String, f32, &String, &String, String)> = v
            .iter()
            .map(|r| {
                let src = match crate::util::raw_text(&r.1) {
                    Some(text) => format!("r{text}"),
                    None => format!("j{}", r.1),
                };
                (&r.0, src, r.2, &r.3, &r.4, r.5.to_string())
            })
            .collect();
        w.serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Row>, D::Error> {
        let w: Vec<(Vec<crate::search::SK>, String, f32, String, String, String)> = Vec::deserialize(d)?;
        w.into_iter()
            .map(|r| {
                let nested = crate::jsonin::from_str(&r.5).map_err(serde::de::Error::custom)?;
                let src = match (r.1.strip_prefix('r'), r.1.strip_prefix('j')) {
                    (Some(text), _) => crate::util::raw_json(text),
                    (_, Some(text)) => crate::jsonin::from_str(text).map_err(serde::de::Error::custom)?,
                    _ => return Err(serde::de::Error::custom("a _source without its mark")),
                };
                Ok((r.0, src, r.2, r.3, r.4, nested))
            })
            .collect()
    }
}

impl ShardAggs {
    /// Restore definitions after transfer over the network (they are not serialized).
    pub fn attach_defs(&mut self, spec: &J) -> EsResult<()> {
        self.defs = parse(spec)?;
        let types = &self.types;
        bind_ip(&mut self.defs, &|f| types.get(f).cloned())?;
        Ok(())
    }
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn states_of_nums_over_shards() {
        let vals: Vec<f64> = (0..500u32)
            .map(|i| f64::from(i.wrapping_mul(7919) % 10_007) / 100.0)
            .collect();
        // `t_test`: the sums of an `extended_stats` of each side
        let op = NumsOp::TTest(2, 2);
        let (mut all, mut a, mut b) = (
            op.start(),
            crate::aggmath::ExtMet::default(),
            crate::aggmath::ExtMet::default(),
        );
        for shard in vals.chunks(130) {
            let mut acc = op.start();
            let (mut x, mut y) = (crate::aggmath::ExtMet::default(), crate::aggmath::ExtMet::default());
            for v in shard {
                op.add(&mut acc, *v, v * 0.7);
                x.add(*v);
                y.add(v * 0.7);
            }
            op.sent(&mut acc);
            op.merge(&mut all, &acc);
            a.merge(&x);
            b.merge(&y);
        }
        let want = [500.0, a.sum.value, a.sum_sq.value, 500.0, b.sum.value, b.sum_sq.value];
        assert_eq!(all[..6], want);
        // shapes: the shards of a lower dimension do not count, the weights are compensated sums
        let op = NumsOp::GeoCentroid;
        let state = |shapes: &[(u8, f64, f64)]| {
            let mut acc = op.start();
            for &(dim, w, lat) in shapes {
                centroid_add(&mut acc, dim, w, w * lat, w);
            }
            op.sent(&mut acc);
            acc
        };
        let mut all = op.start();
        for s in [
            state(&[(0, 1.0, 5.0)]),
            state(&[]),
            state(&[(1, 2.0, 3.0), (0, 1.0, 9.0)]),
            state(&[(0, 1.0, 1.0)]),
            state(&[(1, 2.0, 5.0)]),
        ] {
            op.merge(&mut all, &s);
        }
        assert_eq!((all[0] / all[6], all[4]), (4.0, 3.0));
        let mut w = crate::aggs::Kahan::default();
        (0..10).for_each(|_| w.add(0.1));
        assert_eq!(state(&[(1, 0.1, 1.0); 10])[6], w.value);
        // points: one shard keeps its centroid, a reduce of it alone multiplies and divides
        let mut acc = op.start();
        vals.iter().take(49).for_each(|v| op.add(&mut acc, *v / 2.0, *v));
        let q = acc[0] / acc[6];
        op.sent(&mut acc);
        op.sent(&mut acc);
        assert_eq!((acc[0], acc[4], acc[6]), (q, 49.0, 1.0));
        let mut one = op.start();
        op.merge(&mut one, &acc);
        op.alone(&mut acc);
        assert_eq!(one[0] / one[6], acc[0]);
        assert_eq!(acc[0], q * 49.0 / 49.0);
    }

    #[test]
    fn cardinality_of_shard_sets_equals_that_of_their_union() {
        let key = |i: u64, kind: u64| match kind {
            0 => TKey::S(format!("v{}", i * 7919 % 1_000_003).into()),
            1 => TKey::I((i * 31) as i64 - 5000),
            // stored `ip` keys among other strings
            3 if i.is_multiple_of(4) => TKey::S(crate::ip::key(&[(i % 251) as u8; 16]).into()),
            3 => TKey::S(format!("{:032x}", i * 7919).replace('0', "g").into()),
            _ => TKey::F(((i as f64) * 0.25).to_bits()),
        };
        // a value as the collectors add it: hashed into the sketch where its hash does not depend on the binding
        let add = |c: &mut Card, k: &TKey, precision: u32| match k {
            TKey::S(s) => c.add_arc(precision, s),
            TKey::I(i) => c.add_bits(precision, *i as u64),
            TKey::F(bits) => c.add_bits(precision, *bits),
        };
        // sizes around the linear-counting threshold of precision 14 (3072) and the parallel path (65536)
        for (n, kind, precision) in [
            (10, 0, 14),
            (3000, 0, 14),
            (4000, 1, 14),
            (90_000, 0, 14),
            (200_000, 2, 16),
            (70_000, 1, 4),
            (5000, 3, 14),
            (300, 3, 9),
        ] {
            let mut parts: Vec<Card> = (0..5).map(|_| Default::default()).collect();
            let mut hashed: Vec<Card> = (0..5).map(|_| Default::default()).collect();
            let mut union = Card::default();
            for i in 0..n {
                // overlapping parts: a value lands in one or two of them
                let k = key(i, kind);
                parts[(i % 5) as usize].keys.insert(k.clone());
                // the same values, some hashed while collecting and some kept as keys
                let h = &mut hashed[(i % 5) as usize];
                match i % 3 {
                    0 => {
                        h.keys.insert(k.clone());
                    }
                    _ => add(h, &k, precision),
                }
                if i % 3 == 0 {
                    parts[((i / 3) % 5) as usize].keys.insert(k.clone());
                    add(&mut hashed[((i / 3) % 5) as usize], &k, precision);
                }
                union.keys.insert(k);
            }
            // merged the way the reduce of sub-aggregations merges states
            let mut merged = Card::default();
            for h in hashed.iter().cloned() {
                merged.merge(h);
            }
            for ip in [false, true] {
                let want = card_estimate(&union, precision, ip);
                let what = format!("n {n}, kind {kind}, precision {precision}, ip {ip}");
                assert_eq!(card_estimate_parts(&parts, precision, ip), want, "{what}");
                assert_eq!(card_estimate_parts(&hashed, precision, ip), want, "{what}, hashed");
                assert_eq!(card_estimate(&merged, precision, ip), want, "{what}, merged");
            }
        }
    }

    #[test]
    fn bucket_budget_counts_the_whole_response() {
        let b = BucketBudget::new(10);
        b.add(4).unwrap();
        b.fits(6.0).unwrap();
        assert!(b.fits(7.0).is_err());
        b.add(6).unwrap();
        let e = b.add(1).unwrap_err();
        assert_eq!((e.status, e.typ.as_str()), (400, "too_many_buckets_exception"));
        assert!(e.reason.contains("[search.max_buckets]"));
        assert!(e.extra.iter().any(|(k, v)| k == "max_buckets" && v == &json!(10)));
    }

    #[test]
    fn gap_keys_are_bounded_and_always_advance() {
        let big = BucketBudget::new(limits::MAX_BUCKETS);
        assert_eq!(
            gap_keys(0.0, 10.0, 2.5, 0, &big).unwrap(),
            vec![0.0, 2.5, 5.0, 7.5, 10.0]
        );
        // keys are computed from the first one: no accumulated drift
        let k = gap_keys(0.0, 1.0, 0.1, 0, &big).unwrap();
        assert_eq!(k.len(), 11);
        assert_eq!(k[10], 1.0);
        // a range that needs more buckets than allowed is rejected before anything is allocated
        let e = gap_keys(0.0, 1e12, 1.0, 0, &big).unwrap_err();
        assert_eq!(e.typ, "too_many_buckets_exception");
        assert!(gap_keys(0.0, f64::MAX, f64::MIN_POSITIVE, 0, &big).is_err());
        // interval below the float resolution of the keys (k + interval == k): terminates, no duplicate keys
        let k = gap_keys(1e17, 1e17 + 1024.0, 1.0, 0, &big).unwrap();
        assert!(k.len() <= 1025 && k.windows(2).all(|w| w[0] < w[1]));
        // calendar months
        let jan = crate::util_fmt::month_floor(0, 1);
        let dec = crate::util_fmt::add_months(jan, 11);
        let k = gap_keys(jan as f64, dec as f64, 1.0, 1, &big).unwrap();
        assert_eq!(k.len(), 12);
        assert_eq!(k[11], dec as f64);
        let far = crate::util_fmt::add_months(jan, 12 * 9000);
        assert!(gap_keys(jan as f64, far as f64, 1.0, 1, &big).is_err());
    }

    #[test]
    fn histogram_gap_filling_respects_max_buckets() {
        let defs = parse(&json!({"h": {"histogram": {"field": "v", "interval": 1.0}}})).unwrap();
        let mut h = BTreeMap::new();
        for v in [0.0, 3.0] {
            h.insert(f2key(v), Bucket { count: 1, subs: vec![] });
        }
        let types = HashMap::new();
        let cx = RenderCx::new(&types, limits::MAX_BUCKETS, 1);
        let out = render(&defs[0], St::Hist(h, vec![]), &cx).unwrap();
        let keys: Vec<f64> = out["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["key"].as_f64().unwrap())
            .collect();
        assert_eq!(keys, vec![0.0, 1.0, 2.0, 3.0]);
        assert_eq!(out["buckets"][1]["doc_count"], json!(0));

        // two far-apart values with a tiny interval: an error, not an endless loop or a huge allocation
        let mut h = BTreeMap::new();
        for v in [0.0, 1e15] {
            h.insert(f2key(v), Bucket { count: 1, subs: vec![] });
        }
        let cx = RenderCx::new(&types, limits::MAX_BUCKETS, 1);
        let e = render(&defs[0], St::Hist(h, vec![]), &cx).unwrap_err();
        assert_eq!((e.status, e.typ.as_str()), (400, "too_many_buckets_exception"));
    }

    #[test]
    fn nested_buckets_share_one_budget() {
        // filters(3) x filters(3): 3 + 9 buckets
        let spec = json!({"a": {"filters": {"filters": [{"match_all": {}}, {"match_all": {}}, {"match_all": {}}]},
            "aggs": {"b": {"filters": {"filters": [{"match_all": {}}, {"match_all": {}}, {"match_all": {}}]}}}}});
        let defs = parse(&spec).unwrap();
        let types = HashMap::new();
        for (max, ok) in [(12, true), (11, false)] {
            let cx = RenderCx::new(&types, max, 1);
            assert_eq!(
                render(&defs[0], new_state(&defs[0]), &cx).is_ok(),
                ok,
                "max_buckets = {max}"
            );
        }
    }

    #[test]
    fn bucket_sort_window_never_panics() {
        let bucket = |i: u64| {
            let mut m = Map::new();
            m.insert("key".into(), json!(i));
            m.insert("doc_count".into(), json!(i));
            m
        };
        let run = |from: usize, size: Option<usize>| {
            let subs = vec![AggDef {
                name: "s".into(),
                kind: Kind::BucketSort {
                    gap: crate::pipeline::Gap::Skip,
                    sort: vec![],
                    from,
                    size,
                },
                subs: vec![],
                format: None,
                meta: None,
            }];
            let mut buckets: Vec<_> = (0..5).map(bucket).collect();
            apply_pipelines(&subs, &mut buckets).unwrap();
            buckets.iter().map(|b| b["key"].as_u64().unwrap()).collect::<Vec<_>>()
        };
        assert_eq!(run(1, Some(2)), vec![1, 2]);
        assert_eq!(run(3, None), vec![3, 4]);
        assert_eq!(run(4, Some(usize::MAX)), vec![4]);
        assert_eq!(run(usize::MAX, Some(usize::MAX)), Vec::<u64>::new());
        assert_eq!(run(9, Some(1)), Vec::<u64>::new());
    }

    #[test]
    fn pipeline_and_top_hits_parameters_are_validated() {
        let sort = |body: J| parse(&json!({"t": {"terms": {"field": "k"}, "aggs": {"s": {"bucket_sort": body}}}}));
        assert!(sort(json!({"from": 2, "size": 3})).is_ok());
        for bad in [
            json!({"from": -1}),
            json!({"size": 0}),
            json!({"size": -5}),
            json!({"from": "x"}),
        ] {
            let e = sort(bad.clone()).unwrap_err();
            assert_eq!(e.status, 400, "{bad}");
        }
        let top = |body: J| parse(&json!({"h": {"top_hits": body}}));
        assert!(top(json!({"size": 100})).is_ok());
        assert!(top(json!({"size": 90, "from": 10})).is_ok());
        // (the limit is that of each index)
        assert!(top(json!({"size": 101})).is_ok());
    }
}
