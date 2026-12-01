//! Агрегации с семантикой Elasticsearch: состояние собирается на каждом шарде (с теми же ограничениями,
//! что у ES: shard_size у terms, компенсированное суммирование Кэхэна в порядке документов), затем сводится
//! в порядке шардов. Пайплайны (bucket_script, bucket_sort) выполняются после сведения.
use crate::error::{EsError, EsResult};
use crate::index::{Dv, SegState};
use crate::mapping::{FType, FieldDef};
use crate::query::{self, ShardCtx, Q};
use crate::script;
use roaring::RoaringBitmap;
use serde_json::{json, Map, Value as J};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Компенсированная сумма как `CompensatedSum` в ES.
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

#[derive(Clone, Debug)]
pub enum OrderKey {
    Count,
    Key,
    Path(String),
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
    },
    Metric {
        kind: MetricKind,
        field: String,
        missing: Option<J>,
    },
    Cardinality {
        field: String,
        precision: u32,
    },
    Missing {
        field: String,
    },
    Filter(Q),
    Filters {
        named: Vec<(String, Q)>,
        keyed: bool,
    },
    /// `months` > 0 — календарный интервал в месяцах (месяц, квартал, год), иначе фиксированный `interval`
    Histogram {
        field: String,
        interval: f64,
        offset: f64,
        min_doc_count: u64,
        date: bool,
        months: u32,
    },
    Range {
        field: String,
        ranges: Vec<(Option<String>, Option<f64>, Option<f64>)>,
        keyed: bool,
    },
    TopHits {
        size: usize,
        from: usize,
        sort: Vec<crate::search::SortSpec>,
        source: crate::search::SourceFilter,
    },
    BucketScript {
        paths: Vec<(String, String)>,
        script: String,
    },
    BucketSort {
        sort: Vec<(String, bool)>,
        from: usize,
        size: Option<usize>,
    },
}

#[derive(Clone, Debug)]
pub struct AggDef {
    pub name: String,
    pub kind: Kind,
    pub subs: Vec<AggDef>,
}

fn field_of(v: &J, agg: &str) -> EsResult<String> {
    v.get("field")
        .and_then(|f| f.as_str())
        .map(String::from)
        .ok_or_else(|| {
            if v.get("script").is_some() {
                EsError::unsupported(format!("scripts in [{agg}] aggregations"))
            } else {
                EsError::illegal(format!(
                    "Required one of fields [field, script], but none were specified. for [{agg}]"
                ))
            }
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
    Ok(match v {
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
    })
}

pub fn parse(spec: &J) -> EsResult<Vec<AggDef>> {
    let m = spec
        .as_object()
        .ok_or_else(|| EsError::parsing("aggregations must be an object"))?;
    let mut out = Vec::new();
    for (name, body) in m {
        let b = body
            .as_object()
            .ok_or_else(|| EsError::parsing(format!("Expected [START_OBJECT] under [{name}]")))?;
        let subs = match b.get("aggs").or(b.get("aggregations")) {
            Some(s) => parse(s)?,
            None => vec![],
        };
        let mut kind = None;
        for (k, v) in b {
            if matches!(k.as_str(), "aggs" | "aggregations" | "meta") {
                continue;
            }
            if kind.is_some() {
                return Err(EsError::parsing(format!(
                    "Found two aggregation type definitions in [{name}]: [{k}]"
                )));
            }
            let num = |key: &str| v.get(key).and_then(|x| x.as_u64());
            kind = Some(match k.as_str() {
                "terms" => Kind::Terms {
                    field: field_of(v, k)?,
                    size: num("size").unwrap_or(10) as usize,
                    shard_size: num("shard_size").map(|x| x as usize),
                    min_doc_count: num("min_doc_count").unwrap_or(1),
                    order: parse_order(v.get("order"))?,
                    missing: v.get("missing").cloned(),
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
                    missing: v.get("missing").cloned(),
                },
                "cardinality" => Kind::Cardinality {
                    field: field_of(v, k)?,
                    precision: crate::hll::precision_from_threshold(
                        v.get("precision_threshold")
                            .and_then(|x| x.as_u64())
                            .unwrap_or(3000)
                            .min(40_000),
                    ),
                },
                "missing" => Kind::Missing { field: field_of(v, k)? },
                "filter" => Kind::Filter(query::parse(v)?),
                "filters" => {
                    let f = v
                        .get("filters")
                        .ok_or_else(|| EsError::parsing("[filters] requires filters"))?;
                    match f {
                        J::Object(m) => Kind::Filters {
                            named: m
                                .iter()
                                .map(|(n, q)| Ok((n.clone(), query::parse(q)?)))
                                .collect::<EsResult<_>>()?,
                            keyed: true,
                        },
                        J::Array(a) => Kind::Filters {
                            named: a
                                .iter()
                                .enumerate()
                                .map(|(i, q)| Ok((i.to_string(), query::parse(q)?)))
                                .collect::<EsResult<_>>()?,
                            keyed: false,
                        },
                        _ => return Err(EsError::parsing("[filters] malformed")),
                    }
                }
                "histogram" | "date_histogram" => {
                    let date = k == "date_histogram";
                    let mut months = 0u32;
                    let mut cal_offset = 0.0;
                    let interval = if date {
                        if let Some(tz) = v.get("time_zone").and_then(|x| x.as_str()) {
                            if !matches!(tz, "UTC" | "Z" | "+00:00" | "Etc/UTC" | "GMT") {
                                return Err(EsError::unsupported(format!(
                                    "date_histogram time_zone [{tz}] (only UTC)"
                                )));
                            }
                        }
                        if let Some(c) = v.get("calendar_interval").and_then(|x| x.as_str()) {
                            match c {
                                "1m" | "minute" => 60_000.0,
                                "1h" | "hour" => 3_600_000.0,
                                "1d" | "day" => 86_400_000.0,
                                // календарная неделя начинается с понедельника (эпоха — четверг)
                                "1w" | "week" => {
                                    cal_offset = 4.0 * 86_400_000.0;
                                    604_800_000.0
                                }
                                "1M" | "month" => {
                                    months = 1;
                                    1.0
                                }
                                "1q" | "quarter" => {
                                    months = 3;
                                    1.0
                                }
                                "1y" | "year" => {
                                    months = 12;
                                    1.0
                                }
                                other => {
                                    return Err(EsError::illegal(format!(
                                        "The supplied interval [{other}] could not be parsed as a calendar interval."
                                    )))
                                }
                            }
                        } else {
                            let s = v
                                .get("fixed_interval")
                                .or(v.get("interval"))
                                .and_then(|x| x.as_str())
                                .unwrap_or("1d");
                            parse_interval(s)?
                        }
                    } else {
                        v.get("interval")
                            .and_then(|x| x.as_f64())
                            .ok_or_else(|| EsError::illegal("[interval] must be >0 for histogram aggregation"))?
                    };
                    if interval <= 0.0 {
                        return Err(EsError::illegal("[interval] must be >0 for histogram aggregation"));
                    }
                    Kind::Histogram {
                        field: field_of(v, k)?,
                        interval,
                        offset: v.get("offset").and_then(|x| x.as_f64()).unwrap_or(0.0) + cal_offset,
                        min_doc_count: num("min_doc_count").unwrap_or(0),
                        date,
                        months,
                    }
                }
                "range" => Kind::Range {
                    field: field_of(v, k)?,
                    ranges: v
                        .get("ranges")
                        .and_then(|r| r.as_array())
                        .map(|a| {
                            a.iter()
                                .map(|r| {
                                    (
                                        r.get("key").and_then(|x| x.as_str()).map(String::from),
                                        r.get("from").and_then(|x| x.as_f64()),
                                        r.get("to").and_then(|x| x.as_f64()),
                                    )
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                    keyed: v.get("keyed").and_then(|x| x.as_bool()).unwrap_or(false),
                },
                "top_hits" => {
                    let body = json!({"sort": v.get("sort").cloned().unwrap_or(J::Array(vec![])), "_source": v.get("_source").cloned().unwrap_or(J::Bool(true))});
                    let req = crate::search::SearchReq::parse(&body, &[])?;
                    Kind::TopHits {
                        size: num("size").unwrap_or(3) as usize,
                        from: num("from").unwrap_or(0) as usize,
                        sort: req.sort,
                        source: req.source,
                    }
                }
                "bucket_script" => {
                    let paths = match v.get("buckets_path") {
                        Some(J::Object(m)) => m
                            .iter()
                            .map(|(k, p)| (k.clone(), p.as_str().unwrap_or("").to_string()))
                            .collect(),
                        _ => return Err(EsError::parsing("[bucket_script] requires buckets_path object")),
                    };
                    let script = match v.get("script") {
                        Some(J::String(s)) => s.clone(),
                        Some(J::Object(o)) => o.get("source").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                        _ => return Err(EsError::parsing("[bucket_script] requires script")),
                    };
                    Kind::BucketScript { paths, script }
                }
                "bucket_sort" => {
                    let sort = match v.get("sort") {
                        None => vec![],
                        Some(J::Array(a)) => a
                            .iter()
                            .filter_map(|x| match x {
                                J::String(s) => Some((s.clone(), false)),
                                J::Object(m) => m.iter().next().map(|(k, o)| {
                                    (
                                        k.clone(),
                                        o.get("order")
                                            .and_then(|x| x.as_str())
                                            .or(o.as_str())
                                            .is_some_and(|s| s == "desc"),
                                    )
                                }),
                                _ => None,
                            })
                            .collect(),
                        Some(_) => return Err(EsError::parsing("[bucket_sort] sort malformed")),
                    };
                    Kind::BucketSort {
                        sort,
                        from: num("from").unwrap_or(0) as usize,
                        size: num("size").map(|x| x as usize),
                    }
                }
                other => return Err(EsError::unsupported(format!("aggregation type [{other}]"))),
            });
        }
        let kind = kind.ok_or_else(|| EsError::parsing(format!("Missing definition for aggregation [{name}]")))?;
        out.push(AggDef {
            name: name.clone(),
            kind,
            subs,
        });
    }
    Ok(out)
}

/// Ключ корзины гистограммы → i64 с тем же порядком, что у f64 (для BTreeMap и слияния кучей).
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

fn parse_interval(s: &str) -> EsResult<f64> {
    let (n, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: f64 = if n.is_empty() {
        1.0
    } else {
        n.parse()
            .map_err(|_| EsError::illegal(format!("failed to parse interval [{s}]")))?
    };
    let ms = match unit {
        "ms" => 1.0,
        "s" | "second" => 1000.0,
        "m" | "minute" => 60_000.0,
        "h" | "hour" => 3_600_000.0,
        "d" | "day" => 86_400_000.0,
        "w" | "week" => 604_800_000.0,
        _ => return Err(EsError::illegal(format!("failed to parse interval [{s}]"))),
    };
    Ok(n * ms)
}

// ------------------------------------------------------------------ состояние на шарде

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

/// Корзины terms: порядок вставки стабилен (индексы корзин можно кэшировать по ординалам).
pub type BMap = indexmap::IndexMap<TKey, Bucket, rustc_hash::FxBuildHasher>;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub enum St {
    Met(Met),
    Card(rustc_hash::FxHashSet<TKey>),
    Terms {
        buckets: BMap,
        other: u64,
        error: u64,
        shard_size: usize,
        truncated_len: usize,
        pending: Vec<Vec<(TKey, Bucket)>>,
    },
    One(Box<Bucket>),
    Many(Vec<Bucket>),
    Hist(BTreeMap<i64, Bucket>, Vec<Vec<(i64, Bucket)>>),
    Top(#[serde(with = "top_wire")] Vec<(Vec<crate::search::SK>, J, f32, String, String)>),
    None,
}

fn new_state(d: &AggDef) -> St {
    match &d.kind {
        Kind::Metric { .. } => St::Met(Met::default()),
        Kind::Cardinality { .. } => St::Card(rustc_hash::FxHashSet::default()),
        Kind::Terms { .. } => St::Terms {
            buckets: BMap::default(),
            other: 0,
            error: 0,
            shard_size: 0,
            truncated_len: 0,
            pending: Vec::new(),
        },
        Kind::Missing { .. } | Kind::Filter(_) => St::One(Box::new(Bucket {
            count: 0,
            subs: d.subs.iter().map(new_state).collect(),
        })),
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
        Kind::Histogram { .. } => St::Hist(BTreeMap::new(), Vec::new()),
        Kind::TopHits { .. } => St::Top(Vec::new()),
        Kind::BucketScript { .. } | Kind::BucketSort { .. } => St::None,
    }
}

/// Подготовленный к сегменту узел: колонки и предвычисленные фильтры.
struct Prep {
    dv: Option<Arc<Dv>>,
    field: Option<FieldDef>,
    docs: Vec<RoaringBitmap>,
    /// корневая агрегация (одно состояние на запрос): можно кэшировать слоты корзин по ординалам
    root: bool,
    /// код словаря сегмента → индекс корзины в BMap (u32::MAX — ещё нет); только для корневых terms
    slots: Vec<u32>,
    /// корневая cardinality по keyword: встреченные коды словаря сегмента (битовый набор)
    seen: Vec<u64>,
    /// метаполе _index: один ключ на весь шард
    const_key: Option<TKey>,
    subs: Vec<Prep>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ShardAggs {
    #[serde(skip)]
    defs: Vec<AggDef>,
    states: Vec<St>,
    single_shard: bool,
    types: HashMap<String, FType>,
}

fn prep(d: &AggDef, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Prep> {
    let field_name = match &d.kind {
        Kind::Terms { field, .. }
        | Kind::Metric { field, .. }
        | Kind::Cardinality { field, .. }
        | Kind::Missing { field }
        | Kind::Histogram { field, .. }
        | Kind::Range { field, .. } => Some(field.as_str()),
        _ => None,
    };
    let field = field_name.and_then(|f| ctx.mapping.get(f)).cloned();
    if let Some(f) = &field {
        if f.ty.is_text() {
            return Err(EsError::illegal(format!(
                "Fielddata is disabled on [{}] in [{}]. Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead.",
                f.path, ctx.index.name
            )));
        }
    }
    let dv = match &field {
        Some(f) => Some(st.seg.dv(f.col)?),
        None => None,
    };
    let docs = match &d.kind {
        Kind::Filter(q) => vec![ctx.eval(q, st, false)?.docs],
        Kind::Filters { named, .. } => named
            .iter()
            .map(|(_, q)| Ok(ctx.eval(q, st, false)?.docs))
            .collect::<EsResult<_>>()?,
        _ => vec![],
    };
    let card = match dv.as_deref() {
        Some(Dv::K { dict, .. }) => dict.len(),
        _ => 0,
    };
    let const_key = (field_name == Some("_index")).then(|| TKey::S(Arc::from(ctx.index.name.as_str())));
    Ok(Prep {
        dv,
        field,
        docs,
        root: false,
        slots: Vec::new(),
        seen: Vec::new(),
        const_key,
        subs: d.subs.iter().map(|s| prep(s, ctx, st)).collect::<EsResult<_>>()?,
    })
}

fn key_of(p: &mut Prep, row: usize) -> Option<TKey> {
    if let Some(k) = &p.const_key {
        return Some(k.clone());
    }
    let dv = p.dv.as_ref()?;
    match &**dv {
        Dv::K { .. } => dv.str_arc(row).map(TKey::S),
        Dv::I { .. } => dv.i64(row).map(TKey::I),
        Dv::F { .. } => dv.f64(row).map(|f| TKey::F(f.to_bits())),
        Dv::Missing => None,
    }
}

/// Числовая колонка как срезы (без разбора варианта на каждой строке).
enum NumCol<'a> {
    F(&'a [f64], Option<&'a cdb_codec::Bitmap>),
    I(&'a [i64], Option<&'a cdb_codec::Bitmap>),
    None,
}

impl NumCol<'_> {
    fn of(dv: Option<&Dv>) -> NumCol<'_> {
        match dv {
            Some(Dv::F { vals, valid }) => NumCol::F(vals, valid.as_ref()),
            Some(Dv::I { vals, valid }) => NumCol::I(vals, valid.as_ref()),
            _ => NumCol::None,
        }
    }
    #[inline(always)]
    fn get(&self, r: usize) -> Option<f64> {
        match self {
            NumCol::F(v, b) => (r < v.len() && b.is_none_or(|b| b.get(r))).then(|| v[r]),
            NumCol::I(v, b) => (r < v.len() && b.is_none_or(|b| b.get(r))).then(|| v[r] as f64),
            NumCol::None => None,
        }
    }
}

#[inline(always)]
fn met_add(m: &mut Met, kind: MetricKind, v: Option<f64>) {
    // то же, что ветка Metric в collect_one (без параметра missing)
    if let Some(v) = v {
        m.count += 1;
        if kind != MetricKind::ValueCount {
            m.sum.add(v);
            m.min = m.min.min(v);
            m.max = m.max.max(v);
        }
    }
}

/// Плотный цикл для корневой агрегации, если её форма поддержана; иначе false (общий построчный путь).
fn fast_collect(d: &AggDef, p: &mut Prep, s: &mut St, docs: &RoaringBitmap, rows: u32) -> bool {
    // запрос покрывает весь сегмент: идём по диапазону строк, без итератора битовой карты
    // (две статически скомпилированные версии цикла, без виртуального вызова на строку)
    if docs.len() == rows as u64 {
        fast_inner(d, p, s, 0..rows)
    } else {
        fast_inner(d, p, s, docs.iter())
    }
}

fn fast_inner<I: Iterator<Item = u32>>(d: &AggDef, p: &mut Prep, s: &mut St, it: I) -> bool {
    let mut it = Some(it);
    let mut rows_of = || it.take().into_iter().flatten();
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
        (Kind::Terms { missing: None, .. }, St::Terms { buckets, .. }) if p.const_key.is_none() => {
            let Some(Dv::K { codes, valid, dict }) = p.dv.as_deref() else {
                return false;
            };
            // подагрегации: только простые метрики по числовым колонкам без missing
            let mut subs: Vec<(MetricKind, NumCol<'_>)> = Vec::with_capacity(d.subs.len());
            for (sd, sp) in d.subs.iter().zip(p.subs.iter()) {
                match &sd.kind {
                    Kind::Metric {
                        kind, missing: None, ..
                    } if sd.subs.is_empty() => {
                        let col = NumCol::of(sp.dv.as_deref());
                        if matches!(col, NumCol::None) {
                            return false;
                        }
                        subs.push((*kind, col));
                    }
                    _ => return false,
                }
            }
            let mut slots = vec![u32::MAX; dict.len()];
            for row in rows_of() {
                let r = row as usize;
                if r >= codes.len() || !valid.as_ref().is_none_or(|b| b.get(r)) {
                    continue;
                }
                let c = codes[r] as usize;
                let idx = match slots[c] {
                    u32::MAX => {
                        let e = buckets.entry(TKey::S(dict[c].clone()));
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
                b.count += 1;
                for (j, (kind, col)) in subs.iter().enumerate() {
                    if let St::Met(m) = &mut b.subs[j] {
                        met_add(m, *kind, col.get(r));
                    }
                }
            }
            true
        }
        _ => false,
    }
}

fn collect_one(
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
                    .or_else(|| missing.as_ref().and_then(|x| x.as_f64()));
            if let Some(v) = v {
                m.count += 1;
                if *kind != MetricKind::ValueCount {
                    m.sum.add(v);
                    m.min = m.min.min(v);
                    m.max = m.max.max(v);
                }
            } else if *kind == MetricKind::ValueCount && p.dv.as_ref().is_some_and(|dv| dv.has(r)) {
                m.count += 1;
            }
        }
        (Kind::Cardinality { .. }, St::Card(set)) => {
            // keyword: ключ — общий указатель словаря сегмента; клон только для нового значения
            if let Some(dv) = p.dv.as_deref() {
                if let (Dv::K { dict, .. }, Some(c)) = (dv, dv.code(r)) {
                    if p.root {
                        // корневая: только отметка кода; строки — один раз на сегмент (flush_seen)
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
                // -0.0 и +0.0 — одно значение (как при хешировании long-битов sortable double в ES — нет, различны)
                set.insert(k);
            }
        }
        (Kind::Terms { missing, .. }, St::Terms { buckets, .. }) => {
            // быстрый путь: keyword по ординалу словаря сегмента. Для корневой агрегации — массив слотов
            // «код → индекс корзины» (без хеширования строки на каждой строке), иначе — поиск по ключу.
            if p.const_key.is_none() {
                let Prep {
                    dv, root, slots, subs, ..
                } = &mut *p;
                if let Some(dv) = dv.as_deref() {
                    if let (Dv::K { dict, .. }, Some(c)) = (dv, dv.code(r)) {
                        let c = c as usize;
                        let idx = if *root {
                            if slots.is_empty() {
                                *slots = vec![u32::MAX; dict.len()];
                            }
                            match slots[c] {
                                u32::MAX => {
                                    let key = TKey::S(dict[c].clone());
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
                            let e = buckets.entry(key);
                            let i = e.index();
                            e.or_insert_with(|| Bucket {
                                count: 0,
                                subs: d.subs.iter().map(new_state).collect(),
                            });
                            i
                        };
                        if let Some((_, b)) = buckets.get_index_mut(idx) {
                            b.count += 1;
                            for (i, sd) in d.subs.iter().enumerate() {
                                collect_one(sd, &mut subs[i], &mut b.subs[i], row, score, ctx, st)?;
                            }
                        }
                        return Ok(());
                    }
                }
            }
            let k = key_of(p, r).or_else(|| {
                missing.as_ref().map(|m| match (m, p.field.as_ref().map(|f| &f.ty)) {
                    (J::String(s), _) => TKey::S(Arc::from(s.as_str())),
                    (J::Number(n), Some(t)) if t.is_float() => TKey::F(n.as_f64().unwrap_or(0.0).to_bits()),
                    (J::Number(n), _) => TKey::I(n.as_i64().unwrap_or(0)),
                    (other, _) => TKey::S(Arc::from(other.to_string())),
                })
            });
            if let Some(k) = k {
                let b = buckets.entry(k).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += 1;
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (Kind::Missing { .. }, St::One(b)) => {
            if !p.dv.as_ref().is_some_and(|dv| dv.has(r)) {
                b.count += 1;
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (Kind::Filter(_), St::One(b)) => {
            if p.docs[0].contains(row) {
                b.count += 1;
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (Kind::Filters { .. }, St::Many(bs)) => {
            for (j, b) in bs.iter_mut().enumerate() {
                if p.docs[j].contains(row) {
                    b.count += 1;
                    for (i, sd) in d.subs.iter().enumerate() {
                        collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                    }
                }
            }
        }
        (Kind::Range { ranges, .. }, St::Many(bs)) => {
            if let Some(v) = p.dv.as_ref().and_then(|dv| dv.f64(r)) {
                for (j, (_, from, to)) in ranges.iter().enumerate() {
                    if from.is_none_or(|f| v >= f) && to.is_none_or(|t| v < t) {
                        bs[j].count += 1;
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
                ..
            },
            St::Hist(h, _),
        ) => {
            if let Some(v) = p.dv.as_ref().and_then(|dv| dv.f64(r)) {
                let key = if *months > 0 {
                    crate::util_fmt::month_floor(v as i64, *months) as f64
                } else {
                    ((v - offset) / interval).floor() * interval + offset
                };
                let b = h.entry(f2key(key)).or_insert_with(|| Bucket {
                    count: 0,
                    subs: d.subs.iter().map(new_state).collect(),
                });
                b.count += 1;
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut p.subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (
            Kind::TopHits {
                size,
                from,
                sort,
                source,
            },
            St::Top(list),
        ) => {
            let mapping = ctx.mapping;
            let mut keys = Vec::new();
            for s in sort {
                keys.push(match &s.field {
                    crate::search::SortField::Field(f) => match mapping.get(f) {
                        Some(fd) => {
                            let dv = st.seg.dv(fd.col)?;
                            match &fd.ty {
                                FType::Keyword { .. } => crate::search::SK::S(dv.str(r).map(Arc::from)),
                                t if t.is_float() => {
                                    dv.f64(r)
                                        .map(crate::search::SK::F)
                                        .unwrap_or(crate::search::SK::F(if s.desc {
                                            f64::NEG_INFINITY
                                        } else {
                                            f64::INFINITY
                                        }))
                                }
                                _ => dv
                                    .i64(r)
                                    .map(crate::search::SK::I)
                                    .unwrap_or(crate::search::SK::I(if s.desc { i64::MIN } else { i64::MAX })),
                            }
                        }
                        None => crate::search::SK::S(None),
                    },
                    _ => crate::search::SK::Score(score),
                });
            }
            let raw = st.seg.source(row)?;
            let src: J = serde_json::from_slice(&raw).unwrap_or(J::Null);
            let src = crate::search::filter_source(&src, source).unwrap_or(J::Null);
            list.push((keys, src, score, ctx.index.name.clone(), st.seg.ids[r].to_string()));
            if list.len() > (from + size) * 4 + 64 {
                list.sort_by(|a, b| crate::search::cmp_keys(sort, &a.0, &b.0));
                list.truncate(from + size);
            }
        }
        _ => {}
    }
    Ok(())
}

impl ShardAggs {
    pub fn new(spec: &J, ctx: &ShardCtx<'_>) -> EsResult<ShardAggs> {
        let defs = parse(spec)?;
        let states = defs.iter().map(new_state).collect();
        let mut a = ShardAggs {
            defs,
            states,
            single_shard: false,
            types: HashMap::new(),
        };
        a.record_types(ctx);
        Ok(a)
    }

    pub fn collect(
        &mut self,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        docs: &RoaringBitmap,
        scores: Option<&[f32]>,
    ) -> EsResult<()> {
        let mut preps: Vec<Prep> = self.defs.iter().map(|d| prep(d, ctx, st)).collect::<EsResult<_>>()?;
        for p in preps.iter_mut() {
            p.root = true;
        }
        // колоночные сборщики для частых корневых форм (terms по keyword с метриками, метрики, cardinality):
        // один плотный цикл по строкам на агрегацию, без разбора вариантов на каждой строке
        let mut generic: Vec<usize> = Vec::new();
        for (i, d) in self.defs.iter().enumerate() {
            if !fast_collect(d, &mut preps[i], &mut self.states[i], docs, st.seg.rows) {
                generic.push(i);
            }
        }
        if !generic.is_empty() {
            for row in docs {
                let score = scores.map_or(0.0, |s| s[row as usize]);
                for &i in &generic {
                    collect_one(&self.defs[i], &mut preps[i], &mut self.states[i], row, score, ctx, st)?;
                }
            }
        }
        // встреченные коды корневых cardinality → значения
        for (p, s) in preps.iter().zip(self.states.iter_mut()) {
            if let (St::Card(set), Some(dv)) = (s, p.dv.as_deref()) {
                if let Dv::K { dict, .. } = dv {
                    for (w, bits) in p.seen.iter().enumerate() {
                        let mut b = *bits;
                        while b != 0 {
                            let c = w * 64 + b.trailing_zeros() as usize;
                            b &= b - 1;
                            set.insert(TKey::S(dict[c].clone()));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Обрезка terms до shard_size на шарде (как в ES перед отправкой на координатор).
    pub fn finish_shard(&mut self, num_shards: usize) {
        self.single_shard = num_shards == 1;
        fn walk(defs: &[AggDef], states: &mut [St], single: bool) {
            for (d, s) in defs.iter().zip(states.iter_mut()) {
                match (&d.kind, s) {
                    (
                        Kind::Terms {
                            size,
                            shard_size,
                            order,
                            min_doc_count,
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
                        for b in buckets.values_mut() {
                            walk(&d.subs, &mut b.subs, single);
                        }
                        let ssz = shard_size
                            .unwrap_or(if single {
                                *size
                            } else {
                                (*size as f64 * 1.5 + 10.0) as usize
                            })
                            .max(*size);
                        *ss = ssz;
                        let mut list: Vec<(TKey, Bucket)> = buckets.drain(..).collect();
                        list.retain(|(_, b)| b.count >= (*min_doc_count).min(1));
                        let total: u64 = list.iter().map(|(_, b)| b.count).sum();
                        top_buckets(&mut list, ssz, order, &d.subs);
                        *truncated_len = list.len();
                        let kept: u64 = list.iter().map(|(_, b)| b.count).sum();
                        *other = total - kept;
                        let key_order = matches!(order.first(), Some((OrderKey::Key, _)));
                        let count_desc = matches!(order.first(), Some((OrderKey::Count, true)));
                        // запрос к единственному шарду: ES сообщает ошибку 0 (счётчики точные)
                        *error = if single || list.is_empty() || list.len() < ssz || key_order {
                            0
                        } else if count_desc {
                            list.iter().map(|(_, b)| b.count).min().unwrap_or(0)
                        } else {
                            u64::MAX // -1: неизвестна
                        };
                        *buckets = list.into_iter().collect();
                    }
                    (_, St::One(b)) => walk(&d.subs, &mut b.subs, single),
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
                    // на координатор уходит только значение суммы, без компенсации
                    (_, St::Met(m)) => m.sum.delta = 0.0,
                    _ => {}
                }
            }
        }
        let single = self.single_shard;
        walk(&self.defs, &mut self.states, single);
    }
}

/// Значение одиночной метрики подагрегации (для сортировки и путей).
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
                MetricKind::Min => (m.count > 0).then_some(m.min),
                MetricKind::Max => (m.count > 0).then_some(m.max),
                MetricKind::Avg | MetricKind::Stats => (m.count > 0).then(|| m.sum.value / m.count as f64),
            }
        }
        (Kind::Cardinality { precision, .. }, St::Card(c)) => Some(card_estimate(c, *precision) as f64),
        _ => None,
    }
}

fn bucket_path_value(subs: &[AggDef], b: &Bucket, path: &str) -> Option<f64> {
    if path == "_count" {
        return Some(b.count as f64);
    }
    let (name, sub) = match path.split_once('.') {
        Some((n, s)) => (n, Some(s)),
        None => match path.split_once('>') {
            Some(_) => return None,
            None => (path, None),
        },
    };
    let i = subs.iter().position(|s| s.name == name)?;
    metric_value(&subs[i], &b.subs[i], sub)
}

fn cmp_key(a: &TKey, b: &TKey) -> std::cmp::Ordering {
    match (a, b) {
        (TKey::S(x), TKey::S(y)) => x.as_bytes().cmp(y.as_bytes()),
        (TKey::I(x), TKey::I(y)) => x.cmp(y),
        (TKey::F(x), TKey::F(y)) => f64::from_bits(*x).total_cmp(&f64::from_bits(*y)),
        (x, y) => x.cmp(y),
    }
}

fn sort_buckets(list: &mut [(TKey, Bucket)], order: &[(OrderKey, bool)], subs: &[AggDef]) {
    list.sort_by(|a, b| bucket_cmp(a, b, order, subs));
}

/// Лучшие `n` корзин в порядке `order` (линейный отбор + сортировка только отобранных).
fn top_buckets(list: &mut Vec<(TKey, Bucket)>, n: usize, order: &[(OrderKey, bool)], subs: &[AggDef]) {
    if n > 0 && list.len() > n {
        list.select_nth_unstable_by(n - 1, |a, b| bucket_cmp(a, b, order, subs));
        list.truncate(n);
    } else if n == 0 {
        list.clear();
    }
    sort_buckets(list, order, subs);
}

fn bucket_cmp(
    a: &(TKey, Bucket),
    b: &(TKey, Bucket),
    order: &[(OrderKey, bool)],
    subs: &[AggDef],
) -> std::cmp::Ordering {
    {
        for (k, desc) in order {
            let o = match k {
                OrderKey::Count => a.1.count.cmp(&b.1.count),
                OrderKey::Key => cmp_key(&a.0, &b.0),
                OrderKey::Path(p) => {
                    let (x, y) = (bucket_path_value(subs, &a.1, p), bucket_path_value(subs, &b.1, p));
                    x.unwrap_or(f64::NEG_INFINITY)
                        .partial_cmp(&y.unwrap_or(f64::NEG_INFINITY))
                        .unwrap_or(std::cmp::Ordering::Equal)
                }
            };
            let o = if *desc { o.reverse() } else { o };
            if o != std::cmp::Ordering::Equal {
                return o;
            }
        }
        // ES всегда добавляет _key asc как последний критерий
        cmp_key(&a.0, &b.0)
    }
}

// ------------------------------------------------------------------ сведение шардов

/// `plain`: метрика внутри многокорзинной агрегации. По эталону ES 9.5.7 (сверка с суммами отдельных шардов
/// через preference=_shards:N) такие метрики сводятся компенсированной суммой в обратном порядке шардов,
/// а метрики верхнего уровня и одиночных корзин — в прямом. Суммы шардов копятся в `parts` и сводятся в `finalize`.
fn merge_state(d: &AggDef, into: &mut St, from: St, plain: bool) {
    match (into, from) {
        (St::Met(a), St::Met(b)) => {
            a.count += b.count;
            let _ = plain;
            a.sum.add(b.sum.value);
            a.min = a.min.min(b.min);
            a.max = a.max.max(b.max);
        }
        (St::Card(a), St::Card(b)) => a.extend(b),
        (
            St::Terms {
                other, error, pending, ..
            },
            St::Terms {
                buckets: b2,
                other: o2,
                error: e2,
                ..
            },
        ) => {
            *other += o2;
            *error = if *error == u64::MAX || e2 == u64::MAX {
                u64::MAX
            } else {
                *error + e2
            };
            // корзины шарда копятся; слияние — в finalize, через очередь по ключу (как reduceMergeSort в ES)
            let mut list: Vec<(TKey, Bucket)> = b2.into_iter().collect();
            list.sort_by(|a, b| cmp_key(&a.0, &b.0));
            pending.push(list);
        }
        (St::One(a), St::One(b)) => merge_bucket(&d.subs, a, *b, plain),
        (St::Many(a), St::Many(b)) => {
            for (x, y) in a.iter_mut().zip(b) {
                merge_bucket(&d.subs, x, y, true);
            }
        }
        (St::Hist(_, pending), St::Hist(b, _)) => pending.push(b.into_iter().collect()),
        (St::Top(a), St::Top(b)) => a.extend(b),
        _ => {}
    }
}

/// Значение cardinality, как его оценивает ES (HyperLogLog++), по точному множеству ключей.
fn card_estimate(set: &rustc_hash::FxHashSet<TKey>, precision: u32) -> u64 {
    let hashes: Vec<u64> = set
        .iter()
        .map(|k| match k {
            TKey::S(s) => crate::hll::murmur3_128_h1(s.as_bytes()),
            TKey::I(i) => crate::hll::mix64(*i as u64),
            TKey::F(bits) => crate::hll::mix64(*bits),
        })
        .collect();
    crate::hll::estimate(&hashes, precision)
}

/// Слияние корзин шардов через Lucene PriorityQueue (двоичная куча, строгий lessThan), как
/// `AbstractInternalTerms.reduceMergeSort` / `InternalHistogram.reduceBuckets` в ES: корзины с равным ключом
/// сводятся в порядке извлечения из кучи — от него зависит порядок компенсированного суммирования подметрик.
fn heap_merge<K: Clone>(
    lists: Vec<Vec<(K, Bucket)>>,
    less: impl Fn(&K, &K) -> bool,
    eq: impl Fn(&K, &K) -> bool,
) -> Vec<(K, Vec<Bucket>)> {
    let mut lists: Vec<std::collections::VecDeque<(K, Bucket)>> =
        lists.into_iter().filter(|l| !l.is_empty()).map(Into::into).collect();
    // куча индексов списков, 1-based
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
            // pop: последний элемент на вершину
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
        St::One(b) => finalize_subs(&d.subs, &mut b.subs),
        St::Many(bs) => bs.iter_mut().for_each(|b| finalize_subs(&d.subs, &mut b.subs)),
        _ => {}
    }
}

fn finalize_subs(defs: &[AggDef], states: &mut [St]) {
    for (d, s) in defs.iter().zip(states.iter_mut()) {
        finalize(d, s);
    }
}

fn merge_bucket(subs: &[AggDef], into: &mut Bucket, from: Bucket, plain: bool) {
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

fn is_date(d: &AggDef, f: Option<&FieldDef>) -> bool {
    let _ = d;
    matches!(f.map(|f| &f.ty), Some(FType::Date { .. }))
}

/// Вывод одного узла после сведения. `fields` — типы полей для форматирования ключей.
fn render(d: &AggDef, s: St, types: &HashMap<String, FType>) -> EsResult<J> {
    let ty = |f: &str| types.get(f).cloned();
    Ok(match (&d.kind, s) {
        (Kind::Metric { kind, field, .. }, St::Met(m)) => {
            let date = matches!(ty(field), Some(FType::Date { .. }));
            let fmt_date = |v: f64| crate::util_fmt::date_string(v as i64);
            let some = m.count > 0;
            match kind {
                MetricKind::Sum => json!({"value": m.sum.value}),
                MetricKind::ValueCount => json!({"value": m.count}),
                MetricKind::Min | MetricKind::Max => {
                    let v = if *kind == MetricKind::Min { m.min } else { m.max };
                    if !some {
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
        (Kind::Cardinality { precision, .. }, St::Card(c)) => json!({"value": card_estimate(&c, *precision)}),
        (
            Kind::Terms {
                field,
                size,
                order,
                min_doc_count,
                ..
            },
            St::Terms {
                buckets, other, error, ..
            },
        ) => {
            let mut list: Vec<(TKey, Bucket)> = buckets.into_iter().collect();
            list.retain(|(_, b)| b.count >= *min_doc_count);
            sort_buckets(&mut list, order, &d.subs);
            let mut other = other;
            if list.len() > *size {
                other += list[*size..].iter().map(|(_, b)| b.count).sum::<u64>();
                list.truncate(*size);
            }
            let fty = ty(field);
            let mut out = Vec::new();
            for (k, b) in list {
                let mut o = Map::new();
                match (&k, &fty) {
                    (TKey::S(s), _) => {
                        o.insert("key".into(), J::String(s.to_string()));
                    }
                    (TKey::I(i), Some(FType::Date { .. })) => {
                        o.insert("key".into(), json!(i));
                        o.insert("key_as_string".into(), J::String(crate::util_fmt::date_string(*i)));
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
                    (TKey::F(f), _) => {
                        o.insert("key".into(), num_json(f64::from_bits(*f)));
                    }
                }
                o.insert("doc_count".into(), json!(b.count));
                render_subs(&d.subs, b.subs, types, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            json!({"doc_count_error_upper_bound": if error == u64::MAX { -1i64 } else { error as i64 }, "sum_other_doc_count": other, "buckets": out})
        }
        (Kind::Missing { .. } | Kind::Filter(_), St::One(b)) => {
            let mut o = Map::new();
            o.insert("doc_count".into(), json!(b.count));
            render_subs(&d.subs, b.subs, types, &mut o)?;
            J::Object(o)
        }
        (Kind::Filters { named, keyed }, St::Many(bs)) => {
            let mut keyed_out = Map::new();
            let mut arr = Vec::new();
            for ((n, _), b) in named.iter().zip(bs) {
                let mut o = Map::new();
                o.insert("doc_count".into(), json!(b.count));
                render_subs(&d.subs, b.subs, types, &mut o)?;
                if *keyed {
                    keyed_out.insert(n.clone(), J::Object(o));
                } else {
                    arr.push(J::Object(o));
                }
            }
            json!({"buckets": if *keyed { J::Object(keyed_out) } else { J::Array(arr) }})
        }
        (Kind::Range { ranges, keyed, .. }, St::Many(bs)) => {
            let mut arr = Vec::new();
            let mut km = Map::new();
            for ((key, from, to), b) in ranges.iter().zip(bs) {
                let k = key.clone().unwrap_or_else(|| {
                    format!(
                        "{}-{}",
                        from.map_or("*".into(), fmt_num),
                        to.map_or("*".into(), fmt_num)
                    )
                });
                let mut o = Map::new();
                o.insert("key".into(), J::String(k.clone()));
                if let Some(f) = from {
                    o.insert("from".into(), json!(f));
                }
                if let Some(t) = to {
                    o.insert("to".into(), json!(t));
                }
                o.insert("doc_count".into(), json!(b.count));
                render_subs(&d.subs, b.subs, types, &mut o)?;
                if *keyed {
                    o.remove("key");
                    km.insert(k, J::Object(o));
                } else {
                    arr.push(J::Object(o));
                }
            }
            json!({"buckets": if *keyed { J::Object(km) } else { J::Array(arr) }})
        }
        (
            Kind::Histogram {
                interval,
                min_doc_count,
                date,
                field,
                months,
                ..
            },
            St::Hist(h, _),
        ) => {
            let mut out = Vec::new();
            let keys: Vec<f64> = h.keys().map(|k| key2f(*k)).collect();
            let mut entries: Vec<(f64, Bucket)> = keys.into_iter().zip(h.into_values()).collect();
            entries.sort_by(|a, b| a.0.total_cmp(&b.0));
            // пустые корзины между первой и последней при min_doc_count = 0
            if *min_doc_count == 0 && entries.len() > 1 {
                let (first, last) = (entries[0].0, entries[entries.len() - 1].0);
                let mut filled = Vec::new();
                let mut it = entries.into_iter().peekable();
                let mut k = first;
                let half = if *months > 0 { 0.5 } else { interval / 2.0 };
                while k <= last + half {
                    match it.peek() {
                        Some((x, _)) if (*x - k).abs() < half => {
                            filled.push(it.next().unwrap_or((k, Bucket::default())))
                        }
                        _ => filled.push((
                            k,
                            Bucket {
                                count: 0,
                                subs: d.subs.iter().map(new_state).collect(),
                            },
                        )),
                    }
                    k = if *months > 0 {
                        crate::util_fmt::add_months(k as i64, *months) as f64
                    } else {
                        k + interval
                    };
                }
                entries = filled;
            }
            let _ = is_date(d, None);
            let as_date = *date || matches!(ty(field), Some(FType::Date { .. }));
            for (k, b) in entries {
                if b.count < *min_doc_count {
                    continue;
                }
                let mut o = Map::new();
                if as_date {
                    o.insert(
                        "key_as_string".into(),
                        J::String(crate::util_fmt::date_string(k as i64)),
                    );
                    o.insert("key".into(), json!(k as i64));
                } else {
                    o.insert("key".into(), json!(k));
                }
                o.insert("doc_count".into(), json!(b.count));
                render_subs(&d.subs, b.subs, types, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            json!({"buckets": out})
        }
        (Kind::TopHits { size, from, sort, .. }, St::Top(mut list)) => {
            let total = list.len();
            list.sort_by(|a, b| crate::search::cmp_keys(sort, &a.0, &b.0).then(a.4.cmp(&b.4)));
            let hits: Vec<J> = list
                .into_iter()
                .skip(*from)
                .take(*size)
                .map(|(keys, src, score, idx, id)| {
                    let mut h = json!({"_index": idx, "_id": id, "_score": if sort.is_empty() { crate::search::score_json(score) } else { J::Null }, "_source": src});
                    if !sort.is_empty() {
                        h["sort"] = J::Array(keys.iter().map(|k| match k {
                            crate::search::SK::F(f) => num_json(*f),
                            crate::search::SK::I(i) => json!(i),
                            crate::search::SK::S(s) => s.as_ref().map_or(J::Null, |x| J::String(x.to_string())),
                            crate::search::SK::Score(s) => crate::search::score_json(*s),
                        }).collect());
                    }
                    h
                })
                .collect();
            json!({"hits": {"total": {"value": total, "relation": "eq"}, "max_score": null, "hits": hits}})
        }
        _ => J::Null,
    })
}

fn fmt_num(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{v:.1}")
    } else {
        format!("{v}")
    }
}

fn render_subs(
    subs: &[AggDef],
    states: Vec<St>,
    types: &HashMap<String, FType>,
    o: &mut Map<String, J>,
) -> EsResult<()> {
    for (d, s) in subs.iter().zip(states) {
        if matches!(d.kind, Kind::BucketScript { .. } | Kind::BucketSort { .. }) {
            continue;
        }
        o.insert(d.name.clone(), render(d, s, types)?);
    }
    Ok(())
}

/// Значение по пути `buckets_path` внутри выведенной корзины.
fn path_value(b: &Map<String, J>, path: &str) -> Option<f64> {
    if path == "_count" {
        return b.get("doc_count").and_then(|x| x.as_f64());
    }
    if path == "_key" {
        return b.get("key").and_then(|x| x.as_f64());
    }
    let (name, sub) = match path.split_once('.') {
        Some((n, s)) => (n, Some(s)),
        None => (path, None),
    };
    let v = b.get(name)?;
    match sub {
        Some(s) => v.get(s).and_then(|x| x.as_f64()),
        None => v.get("value").and_then(|x| x.as_f64()),
    }
}

/// bucket_script и bucket_sort над корзинами (после сведения).
fn apply_pipelines(subs: &[AggDef], buckets: &mut Vec<Map<String, J>>) -> EsResult<()> {
    for d in subs {
        match &d.kind {
            Kind::BucketScript { paths, script } => {
                let prog = script::compile(script)?;
                for b in buckets.iter_mut() {
                    let mut params = HashMap::new();
                    let mut skip = false;
                    for (var, p) in paths {
                        match path_value(b, p) {
                            Some(v) if !v.is_nan() => {
                                params.insert(var.clone(), script::Val::Num(v));
                            }
                            _ => skip = true,
                        }
                    }
                    if skip {
                        continue;
                    }
                    let v = prog.eval(&params, &|_| None)?;
                    let x = match v {
                        script::Val::Num(x) => x,
                        script::Val::Bool(_) | script::Val::Null | script::Val::Str(_) => {
                            return Err(EsError::new(400, "aggregation_execution_exception", "buckets_path must reference either a number value or a single value numeric metric aggregation, got: [Boolean]"));
                        }
                    };
                    b.insert(d.name.clone(), json!({"value": num_json(x)}));
                }
            }
            Kind::BucketSort { sort, from, size } => {
                if !sort.is_empty() {
                    let mut keyed: Vec<(Vec<Option<f64>>, Map<String, J>)> = std::mem::take(buckets)
                        .into_iter()
                        .map(|b| (sort.iter().map(|(p, _)| path_value(&b, p)).collect(), b))
                        .collect();
                    // gap_policy skip: корзины без значения сортировки отбрасываются
                    keyed.retain(|(k, _)| k.iter().all(|x| x.is_some()));
                    keyed.sort_by(|a, b| {
                        for (i, (_, desc)) in sort.iter().enumerate() {
                            let o = a.0[i]
                                .unwrap_or(0.0)
                                .partial_cmp(&b.0[i].unwrap_or(0.0))
                                .unwrap_or(std::cmp::Ordering::Equal);
                            let o = if *desc { o.reverse() } else { o };
                            if o != std::cmp::Ordering::Equal {
                                return o;
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                    *buckets = keyed.into_iter().map(|x| x.1).collect();
                }
                let end = size.map_or(buckets.len(), |s| (*from + s).min(buckets.len()));
                let start = (*from).min(buckets.len());
                *buckets = buckets.drain(start..end).collect();
            }
            _ => {}
        }
    }
    Ok(())
}

/// Свести результаты шардов (в порядке шардов) и вывести.
pub fn reduce(spec: &J, mut shards: Vec<ShardAggs>) -> EsResult<J> {
    let defs = parse(spec)?;
    let n = shards.len();
    for s in shards.iter_mut() {
        s.finish_shard(n);
    }
    let mut states: Vec<St> = defs.iter().map(new_state).collect();
    let mut types: HashMap<String, FType> = HashMap::new();
    for (si, s) in shards.into_iter().enumerate() {
        let _ = si;
        for (i, st) in s.states.into_iter().enumerate() {
            merge_state(&defs[i], &mut states[i], st, false);
        }
        for (k, v) in s.types {
            types.insert(k, v);
        }
    }
    finalize_subs(&defs, &mut states);
    let mut out = Map::new();
    for (d, s) in defs.iter().zip(states) {
        if matches!(d.kind, Kind::BucketScript { .. } | Kind::BucketSort { .. }) {
            return Err(EsError::new(400, "action_request_validation_exception", format!("Validation Failed: 1: bucket_script aggregation [{}] must be declared inside of another aggregation;", d.name)));
        }
        out.insert(d.name.clone(), render(d, s, &types)?);
    }
    Ok(J::Object(out))
}

impl ShardAggs {
    /// Типы полей агрегаций (для форматирования ключей дат и логических значений).
    pub fn record_types(&mut self, ctx: &ShardCtx<'_>) {
        fn walk(defs: &[AggDef], ctx: &ShardCtx<'_>, out: &mut HashMap<String, FType>) {
            for d in defs {
                let f = match &d.kind {
                    Kind::Terms { field, .. } | Kind::Metric { field, .. } | Kind::Histogram { field, .. } => {
                        Some(field)
                    }
                    _ => None,
                };
                if let Some(f) = f {
                    if let Some(fd) = ctx.mapping.get(f) {
                        out.insert(f.clone(), fd.ty.clone());
                    }
                }
                walk(&d.subs, ctx, out);
            }
        }
        walk(&self.defs, ctx, &mut self.types);
    }
}

/// top_hits на проводе: `_source` как строка JSON (bincode не умеет serde_json::Value).
mod top_wire {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use serde_json::Value as J;
    type Row = (Vec<crate::search::SK>, J, f32, String, String);
    pub fn serialize<S: Serializer>(v: &[Row], s: S) -> Result<S::Ok, S::Error> {
        let w: Vec<(&Vec<crate::search::SK>, String, f32, &String, &String)> =
            v.iter().map(|r| (&r.0, r.1.to_string(), r.2, &r.3, &r.4)).collect();
        w.serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Row>, D::Error> {
        let w: Vec<(Vec<crate::search::SK>, String, f32, String, String)> = Vec::deserialize(d)?;
        Ok(w.into_iter()
            .map(|r| (r.0, serde_json::from_str(&r.1).unwrap_or(J::Null), r.2, r.3, r.4))
            .collect())
    }
}

impl ShardAggs {
    /// Восстановить определения после передачи по сети (они не сериализуются).
    pub fn attach_defs(&mut self, spec: &J) -> EsResult<()> {
        self.defs = parse(spec)?;
        Ok(())
    }
}
