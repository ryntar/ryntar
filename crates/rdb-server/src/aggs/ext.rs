//! Aggregations collected off the common path: `rare_terms`, `top_metrics`, `sampler` and
//! `diversified_sampler`. Every row of these goes through [`collect`] (reached from `collect_special`), so
//! the collectors of the frequent aggregations do not know about them.
//!
//! Some of them choose their documents from the whole shard before any sub-aggregation may see one (the
//! samplers keep the best-scoring documents). Those remember the documents while the segments are collected
//! and collect their sub-aggregations in [`replay_all`], after the last segment — in document order, as
//! Elasticsearch replays its deferred collections.
use super::*;
use crate::btree::BTreeSet;
use crate::search::{SegKeys, SortField, SortSpec, SK};
use std::cell::Cell;

thread_local! {
    /// The position in the shard of the segment being collected (set by [`enter_segment`]).
    static CUR_SEG: Cell<u32> = const { Cell::new(0) };
    /// For every `diversified_sampler` of the shard being collected that keys its terms in the order it
    /// meets them (`execution_hint: map`), by the address of its definition: the first term it met.
    static FIRST_TERM: std::cell::RefCell<HashMap<usize, TKey>> = std::cell::RefCell::new(HashMap::new());
    /// For every `auto_date_histogram` of the shard being collected that has a state per bucket of its
    /// parent, by the address of its definition: what those states share.
    static AUTO_SHARED: std::cell::RefCell<HashMap<usize, autodate::Shared>> = std::cell::RefCell::new(HashMap::new());
}

/// Called when the collection of a shard starts: whether some aggregation of the request collects its
/// sub-aggregations in [`replay_all`].
pub(super) fn begin_shard(defs: &[AggDef]) -> bool {
    let deferred = any_deferred(defs);
    if deferred {
        FIRST_TERM.with(|f| f.borrow_mut().clear());
        AUTO_SHARED.with(|f| f.borrow_mut().clear());
    }
    deferred
}

/// Tells the aggregations that behave differently below an aggregation of several buckets that they are
/// (`many`: some enclosing aggregation has several buckets).
pub(super) fn mark_many(defs: &mut [AggDef], many: bool) {
    for d in defs {
        let below = many
            || !matches!(
                &d.kind,
                Kind::Filter(_)
                    | Kind::Missing { .. }
                    | Kind::Global(_)
                    | Kind::Nested { .. }
                    | Kind::ReverseNested { .. }
            ) && !matches!(&d.kind, Kind::X(x) if matches!(**x, XDef::Sampler { .. } | XDef::Random(_)));
        if let Kind::X(x) = &mut d.kind {
            match Arc::get_mut(x) {
                Some(XDef::AutoDate(def)) => def.many = many,
                Some(XDef::Vwh(def)) => def.many = many,
                _ => {}
            }
        }
        mark_many(&mut d.subs, below);
    }
}

/// The parts of the sub-aggregations of a bucket that Elasticsearch does not carry from one reduce into
/// the next: buckets waiting to be merged are merged, and the compensation of the sums is dropped.
pub(super) fn settle(subs: &[AggDef], b: &mut Bucket) {
    finalize_subs(subs, &mut b.subs);
    zero_deltas(subs, &mut b.subs);
}

fn zero_deltas(defs: &[AggDef], states: &mut [St]) {
    for (d, s) in defs.iter().zip(states.iter_mut()) {
        match s {
            St::Met(m) => m.sum.delta = 0.0,
            St::Ext(m) => {
                m.sum.delta = 0.0;
                m.sum_sq.delta = 0.0;
            }
            St::Nums(acc) => {
                if let Kind::Nums { op, .. } = &d.kind {
                    op.sent(acc);
                }
            }
            St::Terms { buckets, .. } => buckets.values_mut().for_each(|b| zero_deltas(&d.subs, &mut b.subs)),
            St::One(b) | St::Rev(b, _) => zero_deltas(&d.subs, &mut b.subs),
            St::Many(bs) => bs.iter_mut().for_each(|b| zero_deltas(&d.subs, &mut b.subs)),
            St::Hist(h, _) => h.values_mut().for_each(|b| zero_deltas(&d.subs, &mut b.subs)),
            St::Comp(map, _) | St::MTerms(map, ..) => map.values_mut().for_each(|b| zero_deltas(&d.subs, &mut b.subs)),
            St::X(x) => match &mut **x {
                XSt::Buckets(map) => map.values_mut().for_each(|b| zero_deltas(&d.subs, &mut b.subs)),
                XSt::Sampler { bucket, .. } => zero_deltas(&d.subs, &mut bucket.subs),
                XSt::Sig(sig) => {
                    let parts = sig.parts.iter_mut().flat_map(|p| p.buckets.iter_mut());
                    for (_, b, _) in parts.chain(sig.merged.iter_mut()) {
                        zero_deltas(&d.subs, &mut b.subs);
                    }
                }
                XSt::Auto(auto) => auto.buckets_mut().for_each(|b| zero_deltas(&d.subs, &mut b.subs)),
                XSt::Vwh(v) => v.buckets_mut().for_each(|b| zero_deltas(&d.subs, &mut b.subs)),
                XSt::Random(b) => zero_deltas(&d.subs, &mut b.subs),
                XSt::Stats(super::xstats::SSt::Rate { sum }) => sum.delta = 0.0,
                XSt::TopM { .. } | XSt::Stats(_) => {}
            },
            _ => {}
        }
    }
}

/// Calls `f` with the states of the sub-aggregations of every bucket of a state of this module.
pub(super) fn each_subs(x: &mut XSt, f: &mut dyn FnMut(&mut [St]) -> EsResult<()>) -> EsResult<()> {
    match x {
        XSt::Buckets(map) => map.values_mut().try_for_each(|b| f(&mut b.subs)),
        XSt::Sampler { bucket, .. } => f(&mut bucket.subs),
        XSt::Sig(sig) => {
            let mut parts = sig.parts.iter_mut().flat_map(|p| p.buckets.iter_mut());
            parts.try_for_each(|(_, b, _)| f(&mut b.subs))
        }
        XSt::Auto(auto) => auto.buckets_mut().try_for_each(|b| f(&mut b.subs)),
        XSt::Vwh(v) => v.buckets_mut().try_for_each(|b| f(&mut b.subs)),
        XSt::Random(b) => f(&mut b.subs),
        XSt::TopM { .. } | XSt::Stats(_) => Ok(()),
    }
}

/// What Elasticsearch refuses when it builds the aggregations of a request on a shard, documents or not, for
/// the aggregations of this module that check there (`parent`: below another aggregation).
pub(super) fn check_shard(defs: &[AggDef], ctx: &ShardCtx<'_>, parent: bool) -> EsResult<()> {
    for d in defs {
        if let Kind::X(x) = &d.kind {
            match &**x {
                XDef::Random(_) => rsampler::check(d, parent)?,
                XDef::Vwh(def) => def.check(ctx)?,
                XDef::Stats(def) => xstats::check_scripted(def, &d.name)?,
                XDef::TopMetrics { size, .. } => top_metrics_size(*size)?,
                XDef::AutoDate(def) => auto_date_target(def.target())?,
                _ => {}
            }
        }
        check_shard(&d.subs, ctx, true)?;
    }
    Ok(())
}

fn top_metrics_size(size: usize) -> EsResult<()> {
    if size > 10 {
        return Err(EsError::illegal(format!(
            "[top_metrics.size] must not be more than [10] but was [{size}]. This limit can be set by \
             changing the [index.top_metrics_max_size] index level setting."
        )));
    }
    Ok(())
}

fn auto_date_target(target: i64) -> EsResult<()> {
    if target > autodate::MAX_TARGET {
        return Err(EsError::illegal(format!(
            "buckets must be less than {}",
            autodate::MAX_TARGET
        )));
    }
    Ok(())
}

/// Called before a segment is collected, when the request has an aggregation that remembers documents.
pub(super) fn enter_segment(ctx: &ShardCtx<'_>, st: &SegState) {
    let at = ctx.snap.segs.iter().position(|s| Arc::ptr_eq(&s.seg, &st.seg));
    CUR_SEG.with(|c| c.set(at.unwrap_or(0) as u32));
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // one value per aggregation of a request, behind an `Arc`
pub enum XDef {
    /// `rare_terms`: the terms of at most `max_doc_count` documents
    RareTerms {
        field: String,
        max_doc_count: u64,
        missing: Option<J>,
        filter: Option<Arc<TermFilter>>,
    },
    /// `top_metrics`: the values of `metrics` of the `size` documents that sort first
    TopMetrics {
        metrics: Vec<String>,
        /// what the documents without a value of each of them count as
        missing: Vec<Option<J>>,
        sort: Vec<SortSpec>,
        size: usize,
    },
    /// `sampler` and `diversified_sampler`: the `shard_size` best-scoring documents of every shard
    Sampler {
        shard_size: usize,
        diverse: Option<Diverse>,
    },
    SigTerms(SigDef),
    AutoDate(autodate::AutoDef),
    /// `geo_distance`
    GeoDistance(geoagg::DistDef),
    /// `geohash_grid`, `geotile_grid`
    GeoGrid(geoagg::GridDef),
    /// `string_stats`, `matrix_stats`, `rate`
    Stats(xstats::SDef),
    /// `variable_width_histogram`
    Vwh(vwh::VwhDef),
    /// `random_sampler`
    Random(rsampler::RsDef),
}

/// `significant_terms`: the terms that are more frequent in the documents of the bucket than in the
/// background.
#[derive(Debug)]
pub struct SigDef {
    field: String,
    size: usize,
    /// how many terms a shard sends
    shard_size: usize,
    min_doc_count: u64,
    shard_min_doc_count: u64,
    filter: Option<Arc<TermFilter>>,
    /// `background_filter`: the documents the background frequencies are counted in
    background: Option<Q>,
    heuristic: sig::Heuristic,
    /// `execution_hint: map`
    map: bool,
    /// `significant_text`: the `_source` fields the text is read from (the field itself when empty)
    text: Option<Vec<String>>,
}

/// What makes a sample diverse: at most `per_value` documents with the same value of `field`.
#[derive(Debug)]
pub struct Diverse {
    field: String,
    per_value: usize,
    hint: Hint,
    /// the value the documents without one count as
    missing: Option<J>,
}

/// `execution_hint` of a `diversified_sampler`: how Elasticsearch turns a term into the number it compares.
/// The numbers decide one thing, which term the documents without a value are grouped with (they have the
/// number 0).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Hint {
    /// the ordinal of the term in the shard: 0 is the smallest term
    Ordinals,
    /// the position of the term among those met so far: 0 is the first term met
    Map,
    /// a hash of the term: no term has 0 (short of a hash that happens to be 0)
    BytesHash,
}

impl XDef {
    /// See [`suborder::Buckets`].
    pub(super) fn bucket_order(&self) -> suborder::Buckets {
        use suborder::Buckets;
        match self {
            XDef::RareTerms { .. } => Buckets::Terms,
            XDef::GeoGrid(_) | XDef::AutoDate(_) | XDef::Vwh(_) | XDef::SigTerms(_) => Buckets::Keyed,
            _ => Buckets::Fixed,
        }
    }

    /// The fields whose types the rendering needs.
    pub(super) fn fields(&self) -> Vec<&str> {
        match self {
            XDef::RareTerms { field, .. } => vec![field],
            XDef::TopMetrics { metrics, sort, .. } => {
                let mut out: Vec<&str> = metrics.iter().map(|m| m.as_str()).collect();
                if let Some(SortField::Field(f)) = sort.first().map(|s| &s.field) {
                    out.push(f);
                }
                out
            }
            XDef::Sampler { diverse, .. } => diverse.iter().map(|d| d.field.as_str()).collect(),
            XDef::SigTerms(def) => vec![&def.field],
            XDef::AutoDate(def) => vec![&def.field],
            XDef::GeoDistance(def) => vec![&def.field],
            XDef::GeoGrid(def) => vec![&def.field],
            XDef::Stats(def) => def.fields(),
            XDef::Vwh(def) => vec![&def.field],
            XDef::Random(_) => Vec::new(),
        }
    }

    /// the field an aggregation prints by its `format`, for the kinds that do
    pub(super) fn format_field(&self) -> Option<&str> {
        match self {
            XDef::Stats(def) => def.format_field(),
            XDef::RareTerms { field, .. } => Some(field),
            XDef::SigTerms(def) => Some(&def.field),
            _ => None,
        }
    }

    pub(super) fn type_name(&self) -> &'static str {
        match self {
            XDef::RareTerms { .. } => "rare_terms",
            XDef::TopMetrics { .. } => "top_metrics",
            XDef::Sampler { diverse: None, .. } => "sampler",
            XDef::Sampler { .. } => "diversified_sampler",
            XDef::SigTerms(def) if def.text.is_some() => "significant_text",
            XDef::SigTerms(_) => "significant_terms",
            XDef::AutoDate(_) => "auto_date_histogram",
            XDef::GeoDistance(_) => "geo_distance",
            XDef::GeoGrid(def) if def.tile => "geotile_grid",
            XDef::GeoGrid(def) if def.hex => "geohex_grid",
            XDef::GeoGrid(_) => "geohash_grid",
            XDef::Stats(def) => def.type_name(),
            XDef::Vwh(_) => "variable_width_histogram",
            XDef::Random(_) => "random_sampler",
        }
    }
}

/// A document remembered for [`replay_all`]: segment, row, score.
type SDoc = (u32, u32, f32);

/// The sort value of a `top_metrics` row.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum TmKey {
    I(i64),
    F(f64),
}

impl TmKey {
    fn cmp(&self, other: &TmKey) -> std::cmp::Ordering {
        match (self, other) {
            (TmKey::I(a), TmKey::I(b)) => a.cmp(b),
            (TmKey::F(a), TmKey::F(b)) => a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal),
            (TmKey::I(a), TmKey::F(b)) => (*a as f64).partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal),
            (TmKey::F(a), TmKey::I(b)) => a.partial_cmp(&(*b as f64)).unwrap_or(std::cmp::Ordering::Equal),
        }
    }
}

/// A metric value of a `top_metrics` row.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub enum TmVal {
    Null,
    I(i64),
    F(f64),
    S(Arc<str>),
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct TmRow {
    key: TmKey,
    vals: Vec<TmVal>,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub enum XSt {
    /// buckets by term, in the order the terms were first seen
    Buckets(BMap),
    /// `top_metrics`. On a shard `rows` is the array Elasticsearch's `BucketedSort` keeps: filled from its
    /// end while fewer than `size` rows have come (`heap` false; held here in arrival order), then a binary
    /// heap with the worst row at the root. A finished shard has them sorted; the sorted lists of the shards
    /// wait in `parts` for the reduce.
    TopM {
        rows: Vec<TmRow>,
        heap: bool,
        parts: Vec<Vec<TmRow>>,
    },
    /// the documents of the sample while the shard is collected, then the bucket of the sample
    Sampler {
        docs: Vec<SDoc>,
        #[serde(skip)]
        diverse: Option<Box<DiverseQueue>>,
        bucket: Bucket,
    },
    /// `significant_terms`
    Sig(SigSt),
    /// `auto_date_histogram`
    Auto(autodate::AutoSt),
    /// `string_stats`, `matrix_stats`, `rate`
    Stats(xstats::SSt),
    /// `variable_width_histogram`
    Vwh(vwh::VwhSt),
    /// `random_sampler`: its bucket
    Random(Bucket),
}

/// The state of a `significant_terms`.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct SigSt {
    /// while the shard is collected: the terms in the order they were first met
    map: BMap,
    /// the documents of the bucket: of the shard while it is collected, of all shards after the reduce
    subset: u64,
    /// after the reduce: the documents of the background
    superset: u64,
    /// what the shards send
    parts: Vec<SigPart>,
    /// after the reduce: the terms of all shards in the order they arrived, with their background
    /// frequencies, and the number of terms the first shard sent
    merged: Vec<(TKey, Bucket, u64)>,
    first_len: usize,
}

impl SigSt {
    /// What was reduced already is one part of what is to be reduced again.
    fn reopen(&mut self) {
        if self.parts.is_empty() && self.superset > 0 {
            self.parts.push(SigPart {
                subset: self.subset,
                superset: self.superset,
                mapped: true,
                buckets: std::mem::take(&mut self.merged),
            });
        }
    }

    /// The buckets after the reduce.
    pub(super) fn buckets_mut(&mut self) -> impl Iterator<Item = &mut Bucket> {
        self.merged.iter_mut().map(|(_, b, _)| b)
    }
}

/// The terms a shard found significant, the best first.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct SigPart {
    subset: u64,
    superset: u64,
    /// the shard maps the field
    mapped: bool,
    /// (term, bucket, background frequency)
    buckets: Vec<(TKey, Bucket, u64)>,
}

pub(super) fn new_state(x: &XDef, d: &AggDef) -> XSt {
    match x {
        XDef::RareTerms { .. } => XSt::Buckets(BMap::default()),
        XDef::TopMetrics { .. } => XSt::TopM {
            rows: Vec::new(),
            heap: false,
            parts: Vec::new(),
        },
        XDef::Sampler { .. } => XSt::Sampler {
            docs: Vec::new(),
            diverse: None,
            bucket: new_bucket(d),
        },
        XDef::SigTerms(_) => XSt::Sig(SigSt::default()),
        XDef::AutoDate(_) => XSt::Auto(autodate::AutoSt::default()),
        // (every range has a bucket, with or without documents)
        XDef::GeoDistance(def) => XSt::Buckets(
            (0..def.ranges.len())
                .map(|i| (TKey::I(i as i64), new_bucket(d)))
                .collect(),
        ),
        XDef::GeoGrid(_) => XSt::Buckets(BMap::default()),
        XDef::Stats(def) => XSt::Stats(xstats::new_state(def)),
        XDef::Vwh(_) => XSt::Vwh(vwh::VwhSt::default()),
        XDef::Random(_) => XSt::Random(new_bucket(d)),
    }
}

fn new_bucket(d: &AggDef) -> Bucket {
    Bucket {
        count: 0,
        subs: d.subs.iter().map(super::new_state).collect(),
    }
}

/// Whether some aggregation of the tree collects its sub-aggregations in [`replay_all`].
fn any_deferred(defs: &[AggDef]) -> bool {
    defs.iter().any(|d| {
        matches!(&d.kind, Kind::X(x) if matches!(**x, XDef::Sampler { .. } | XDef::SigTerms(_) | XDef::AutoDate(_) | XDef::Vwh(_)))
            || any_deferred(&d.subs)
    })
}

// ------------------------------------------------------------------ parsing

pub(super) fn x_field_error(agg: &str, key: &str, why: String) -> EsError {
    let mut e = EsError::x_content(format!("[{agg}] failed to parse field [{key}]"));
    e.extra = vec![(
        "caused_by".into(),
        json!({"type": "illegal_argument_exception", "reason": why}),
    )];
    e
}

/// Refuses the parameters an aggregation does not know, as Elasticsearch's object parsers do.
pub(super) fn known_fields(agg: &str, v: &J, known: &[&str]) -> EsResult<()> {
    for k in v.as_object().into_iter().flat_map(|o| o.keys()) {
        if !known.contains(&k.as_str()) {
            return Err(EsError::x_content(format!("[{agg}] unknown field [{k}]")));
        }
    }
    Ok(())
}

/// The definition of an aggregation of this module, `None` when `kind` is not one.
pub(super) fn parse(kind: &str, name: &str, v: &J) -> EsResult<Option<XDef>> {
    Ok(Some(match kind {
        "rare_terms" => {
            known_fields(
                kind,
                v,
                &[
                    "field",
                    "max_doc_count",
                    "precision",
                    "include",
                    "exclude",
                    "missing",
                    "value_type",
                    "format",
                ],
            )?;
            let max_doc_count = match v.get("max_doc_count") {
                None => 1,
                Some(x) => match x.as_i64() {
                    Some(n) if (1..=100).contains(&n) => n as u64,
                    Some(n) if n < 1 => {
                        return Err(x_field_error(
                            kind,
                            "max_doc_count",
                            format!("[max_doc_count] must be greater than 0. Found [{n}] in [{name}]"),
                        ))
                    }
                    _ => {
                        return Err(x_field_error(
                            kind,
                            "max_doc_count",
                            format!("[max_doc_count] must be smallerthan 100in [{name}]"),
                        ))
                    }
                },
            };
            // the precision of Elasticsearch's filter of frequent terms: checked, and not needed here
            if let Some(p) = v.get("precision") {
                if !p.as_f64().is_some_and(|p| p >= 0.00001) {
                    return Err(x_field_error(
                        kind,
                        "precision",
                        "[precision] must be greater than 0.00001".into(),
                    ));
                }
            }
            XDef::RareTerms {
                field: field_of(v, kind)?,
                max_doc_count,
                missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                filter: TermFilter::parse(v)?,
            }
        }
        "top_metrics" => {
            known_fields(kind, v, &["metrics", "sort", "size"])?;

            let metrics = match v.get("metrics") {
                None => return Err(EsError::request("Required [metrics]")),
                Some(J::Array(a)) => a.iter().map(|m| field_of(m, kind)).collect::<EsResult<Vec<_>>>()?,
                Some(m) => vec![field_of(m, kind)?],
            };
            let list = match v.get("metrics") {
                Some(J::Array(a)) => &a[..],
                Some(m) => std::slice::from_ref(m),
                None => &[],
            };
            let missing = list.iter().map(|m| m.get("missing").filter(|m| !m.is_null()).cloned());
            let missing = missing.collect();
            let Some(sort) = v.get("sort") else {
                return Err(EsError::request("Required [sort]"));
            };
            let mut req = crate::search::SearchReq::parse(&json!({ "sort": sort }), &[])?;
            // (by the score alone, best first, is no sort of a search)
            if req.sort.is_empty() && sort.as_array().is_none_or(|s| !s.is_empty()) {
                req.sort.push(crate::search::SortSpec::score());
            }
            let built = |why: &str| {
                let mut e = EsError::x_content("Failed to build [top_metrics] after last required field arrived");
                e.extra = vec![(
                    "caused_by".into(),
                    json!({"type": "illegal_argument_exception", "reason": why}),
                )];
                e
            };
            if req.sort.len() != 1 {
                return Err(built("[sort] must contain exactly one sort"));
            }
            let size = match v.get("size") {
                None => 1,
                Some(x) => match x.as_i64() {
                    Some(n) if n >= 1 => n as usize,
                    _ => return Err(built("[size] must be more than 0")),
                },
            };
            XDef::TopMetrics {
                metrics,
                missing,
                sort: req.sort,
                size,
            }
        }
        "sampler" | "diversified_sampler" => {
            let diversified = kind == "diversified_sampler";
            if diversified {
                known_fields(
                    kind,
                    v,
                    &[
                        "shard_size",
                        "field",
                        "max_docs_per_value",
                        "execution_hint",
                        "script",
                        "missing",
                    ],
                )?;
            } else {
                for k in v.as_object().into_iter().flat_map(|o| o.keys()) {
                    if k != "shard_size" {
                        return Err(EsError::parsing(format!(
                            "Unsupported property \"{k}\" for aggregation \"{name}"
                        )));
                    }
                }
            }
            let count = |key: &str, default: usize| -> EsResult<usize> {
                match v.get(key) {
                    None => Ok(default),
                    Some(x) => x
                        .as_u64()
                        .filter(|n| *n <= i32::MAX as u64)
                        .map(|n| n as usize)
                        .ok_or_else(|| EsError::x_content(format!("[{kind}] failed to parse field [{key}]"))),
                }
            };
            let hint = match v.get("execution_hint").and_then(|h| h.as_str()) {
                None | Some("global_ordinals") => Hint::Ordinals,
                Some("map") => Hint::Map,
                Some("bytes_hash") => Hint::BytesHash,
                Some(hint) => {
                    return Err(EsError::illegal(format!(
                        "Unknown `execution_hint`: [{hint}], expected any of [map, global_ordinals, bytes_hash]"
                    )))
                }
            };
            XDef::Sampler {
                shard_size: count("shard_size", 100)?,
                diverse: match diversified {
                    true => Some(Diverse {
                        field: field_of(v, kind)?,
                        per_value: count("max_docs_per_value", 1)?,
                        hint,
                        missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
                    }),
                    false => None,
                },
            }
        }
        "auto_date_histogram" => XDef::AutoDate(autodate::AutoDef::parse(name, v)?),
        "variable_width_histogram" => XDef::Vwh(vwh::VwhDef::parse(name, v)?),
        "random_sampler" => XDef::Random(rsampler::RsDef::parse(v)?),
        "geo_distance" => XDef::GeoDistance(geoagg::DistDef::parse(name, v)?),
        "geohash_grid" | "geotile_grid" | "geohex_grid" => XDef::GeoGrid(geoagg::GridDef::parse(kind, name, v)?),
        "significant_terms" | "significant_text" => {
            let text = kind == "significant_text";
            known_fields(
                kind,
                v,
                &[
                    "filter_duplicate_text",
                    "source_fields",
                    "field",
                    "size",
                    "shard_size",
                    "min_doc_count",
                    "shard_min_doc_count",
                    "include",
                    "exclude",
                    "background_filter",
                    "execution_hint",
                    "jlh",
                    "percentage",
                    "chi_square",
                    "gnd",
                    "mutual_information",
                    "script_heuristic",
                    "format",
                    "value_type",
                ],
            )?;
            let count = |key: &str, least: i64| -> EsResult<Option<u64>> {
                match v.get(key) {
                    None => Ok(None),
                    Some(x) => match x.as_i64() {
                        Some(n) if n >= least => Ok(Some(n as u64)),
                        Some(n) => Err(x_field_error(
                            kind,
                            key,
                            format!(
                                "[{key}] must be greater than {}. Found [{n}] in [{name}]",
                                if least == 0 { "or equal to 0" } else { "0" }
                            ),
                        )),
                        None => Err(EsError::x_content(format!("[{kind}] failed to parse field [{key}]"))),
                    },
                }
            };
            let given = |k: &&&str| !text && v.get(**k).is_some();
            if let Some(key) = ["filter_duplicate_text", "source_fields"].iter().find(given) {
                return Err(EsError::x_content(format!("[{kind}] unknown field [{key}]")));
            }
            if text && v.get("filter_duplicate_text").and_then(|x| x.as_bool()) == Some(true) {
                return Err(EsError::unsupported(
                    "[significant_text] with [filter_duplicate_text: true]",
                ));
            }
            if text && v.get("background_filter").is_some() {
                return Err(EsError::unsupported("[significant_text] with a [background_filter]"));
            }
            let size = count("size", 1)?.unwrap_or(10) as usize;
            let min_doc_count = count("min_doc_count", 0)?.unwrap_or(3);
            let map = match v.get("execution_hint").and_then(|h| h.as_str()) {
                None | Some("global_ordinals") => false,
                Some("map") => true,
                Some(hint) => {
                    return Err(EsError::illegal(format!(
                        "Unknown `execution_hint`: [{hint}], expected any of [map, global_ordinals]"
                    )))
                }
            };
            XDef::SigTerms(SigDef {
                field: field_of(v, kind)?,
                size,
                // a shard sends twice what a `terms` would: a term can be significant overall and
                // unremarkable on every shard
                shard_size: match count("shard_size", 1)? {
                    Some(n) => n as usize,
                    None => 2 * ((size as f64 * 1.5 + 10.0) as usize),
                },
                min_doc_count,
                shard_min_doc_count: count("shard_min_doc_count", 0)?.unwrap_or(0),
                filter: TermFilter::parse(v)?,
                background: match v.get("background_filter") {
                    Some(q) => Some(query::parse(q)?),
                    None => None,
                },
                heuristic: sig::Heuristic::parse(v)?,
                map,
                text: text.then(|| match v.get("source_fields") {
                    // (a field named twice gives no word more)
                    Some(J::Array(a)) => {
                        let names: indexmap::IndexSet<&str> = a.iter().filter_map(J::as_str).collect();
                        names.into_iter().map(String::from).collect()
                    }
                    Some(J::String(x)) => vec![x.clone()],
                    _ => Vec::new(),
                }),
            })
        }
        other => match xstats::parse(other, name, v)? {
            Some(def) => XDef::Stats(def),
            None => return Ok(None),
        },
    }))
}

// ------------------------------------------------------------------ per segment

/// How a metric of a `top_metrics` is read from its column.
#[derive(Clone, Copy, PartialEq)]
enum MetricCol {
    /// `version` keys, printed as versions
    Version,
    /// the average of the values, rounded: integers, dates, booleans
    Long,
    /// the average of the values
    Double,
    /// the smallest term
    Term,
    /// an `ip` field: the smallest address, printed as one
    Addr,
}

/// What an aggregation of this module reads in one segment.
pub struct XPrep {
    /// the position of the segment in the shard
    seg: u32,
    /// the column of the field and its further values
    dv: Option<Arc<Dv>>,
    multi: Option<Arc<crate::index::MultiCol>>,
    /// the field is an `ip` field
    ip: bool,
    /// `rare_terms` over an `ip` field: the filter with its addresses as keys
    filter: Option<Arc<TermFilter>>,
    /// the key of the documents without a value
    missing: Option<TKey>,
    /// `diversified_sampler`: the same, where `missing` is the least term
    absent: Option<TKey>,
    /// `top_metrics`: the sort keys and the position of the segment's first row in the shard
    keys: Option<(SegKeys, i64)>,
    /// `top_metrics`: the columns of the metrics
    metrics: Vec<(Arc<Dv>, Option<Arc<crate::index::MultiCol>>, MetricCol)>,
    /// `top_metrics`: what the documents without a value of each of them have
    instead: Vec<TmVal>,
    /// `top_metrics`: the sort field is of a type Elasticsearch sorts as 32-bit integers
    int_sort: bool,
    /// the field is not mapped: nothing is collected
    unmapped: bool,
    /// the latitudes and the longitudes of a `geo_point` field
    geo: Option<crate::index::GeoPts>,
    /// the shapes of a `geo_shape` field, per row
    shapes: Option<Arc<Vec<Option<Arc<Vec<Vec<Vec<(f64, f64)>>>>>>>>,
    /// `auto_date_histogram`: the instant the documents without a value have
    missing_instant: Option<i64>,
    /// the aggregations of `xstats`: the column of every field, `None` where it is not mapped
    cols: Vec<Option<(Arc<Dv>, Option<Arc<crate::index::MultiCol>>)>>,
    /// the map script of a `scripted_metric`
    pub(super) map: Option<Box<xstats::MapRun>>,
    /// `variable_width_histogram`: the value of the documents without one
    missing_f64: Option<f64>,
    /// `random_sampler`: the rows of the sample (`None`: every row) and whether the sub-aggregations collect
    /// nothing here (the sampler counts nothing then)
    sample: Option<RoaringBitmap>,
    noop: bool,
    /// `significant_text`: the analyzer of the field and the `_source` paths of the text
    text: Option<(Arc<crate::analysis::Analyzer>, Vec<String>, Option<FieldDef>)>,
}

pub(super) use crate::fielddata::disabled as fielddata_error;

pub(super) fn unsupported_field(f: &FieldDef, agg: &str) -> EsError {
    EsError::illegal(format!(
        "Field [{}] of type [{}] is not supported for aggregation [{agg}]",
        f.path,
        f.type_name()
    ))
}

/// The values of a field in a segment: its column, or the terms of a text field with `fielddata`.
fn column_of(ctx: &ShardCtx<'_>, st: &SegState, f: &FieldDef, bad: &mut super::scripts::Failed) -> EsResult<Column> {
    if crate::fielddata::enabled(f) {
        let (dv, multi) = crate::fielddata::column(ctx, st, f)?;
        return Ok((dv, Some(multi)));
    }
    super::values_of(ctx, st, f, false, bad)
}

pub(super) type Column = (Arc<Dv>, Option<Arc<crate::index::MultiCol>>);

/// Whether the values of a field are terms or whole numbers a bucket can be keyed by.
fn term_like(f: &FieldDef) -> bool {
    let ty = &f.ty;
    crate::fielddata::enabled(f)
        || !ty.is_float()
            && !ty.is_text()
            && !matches!(
                ty,
                FType::GeoPoint | FType::GeoShape | FType::Range(_) | FType::DenseVector(_)
            )
}

/// The key the documents without a value count as, of the type the column holds.
/// `format`: that of the aggregation.
fn missing_key(missing: Option<&J>, f: Option<&FieldDef>, format: Option<&str>) -> EsResult<Option<TKey>> {
    let ty = f.map(|f| &f.ty);
    missing
        .map(|m| Ok(super::missing_term_key(&super::missing_term(m, ty, format)?, ty)))
        .transpose()
}

pub(super) fn prep(
    d: &AggDef,
    x: &XDef,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    bad: &mut super::scripts::Failed,
) -> EsResult<XPrep> {
    let mut p = XPrep {
        seg: CUR_SEG.with(|c| c.get()),
        dv: None,
        multi: None,
        ip: false,
        filter: None,
        missing: None,
        absent: None,
        keys: None,
        metrics: Vec::new(),
        instead: Vec::new(),
        int_sort: false,
        unmapped: false,
        geo: None,
        shapes: None,
        missing_instant: None,
        cols: Vec::new(),
        map: None,
        missing_f64: None,
        sample: None,
        noop: false,
        text: None,
    };
    let mut column = |p: &mut XPrep, f: &FieldDef| -> EsResult<()> {
        (p.dv, p.multi) = column_of(ctx, st, f, bad).map(|(dv, multi)| (Some(dv), multi))?;
        p.ip = matches!(f.ty, FType::Ip);
        Ok(())
    };
    // (those that count the terms of all documents, or read points and shapes, have no runtime fields)
    if let XDef::SigTerms(_) | XDef::GeoDistance(_) | XDef::GeoGrid(_) = x {
        if let Some(name) = x.fields().into_iter().find(|f| ctx.runtime_field(f).is_some()) {
            let what = x.type_name();
            return Err(EsError::unsupported(format!("[{what}] on the runtime field [{name}]")));
        }
    }
    match x {
        XDef::RareTerms {
            field, missing, filter, ..
        } => {
            let f = known(ctx, field);
            let f = f.as_deref();
            if let Some(f) = f {
                if f.ty.is_text() && !crate::fielddata::enabled(f) {
                    return Err(fielddata_error(f, ctx));
                }
                if f.ty.is_float() {
                    return Err(EsError::illegal(
                        "RareTerms aggregation does not support floating point fields.",
                    ));
                }
                if !term_like(f) {
                    return Err(unsupported_field(f, x.type_name()));
                }
                column(&mut p, f)?;
            }
            p.missing = missing_key(missing.as_ref(), f, d.format.as_deref())?;
            if matches!(p.missing, Some(TKey::F(_))) {
                return Err(EsError::illegal(
                    "RareTerms aggregation does not support floating point fields.",
                ));
            }
            let typed = |flt: &Arc<TermFilter>| flt.typed(&d.name, f.map(|f| &f.ty), d.format.as_deref());
            p.filter = filter.as_ref().map(typed).transpose()?;
        }
        XDef::TopMetrics {
            metrics,
            missing,
            sort,
            size,
        } => {
            top_metrics_size(*size)?;
            match &sort[0].field {
                SortField::Doc | SortField::ShardDoc => {
                    return Err(EsError::illegal("sorting by _doc is not supported"))
                }
                SortField::Field(name) => match known(ctx, name).as_deref() {
                    None if sort[0].unmapped.is_some() => {}
                    None => {
                        return Err(EsError::new(
                            400,
                            "query_shard_exception",
                            format!("No mapping found for [{name}] in order to sort on"),
                        ))
                    }
                    Some(f) if f.ty.is_text() => return Err(fielddata_error(f, ctx)),
                    Some(f) if f.nested.is_some() => {
                        return Err(EsError::new(
                            400,
                            "query_shard_exception",
                            format!("it is mandatory to set the [nested] context on the nested sort field: [{name}]."),
                        ))
                    }
                    Some(f) if !(f.ty.is_numeric() || matches!(f.ty, FType::Date { .. } | FType::Boolean)) => {
                        return Err(EsError::illegal(format!(
                            "error building sort for field [{name}] of type [{}] in index [{}]: only supported on \
                             numeric fields",
                            f.type_name(),
                            ctx.index.name
                        )))
                    }
                    Some(f) => p.int_sort = matches!(f.ty, FType::Integer | FType::Short | FType::Byte),
                },
                _ => {}
            }
            let before = ctx.snap.segs.iter().take_while(|s| !Arc::ptr_eq(&s.seg, &st.seg));
            let base: i64 = before.map(|s| s.seg.rows as i64).sum();
            p.keys = Some((SegKeys::new(sort, ctx, st)?, base));
            for (name, missing) in metrics.iter().zip(missing) {
                let f = known(ctx, name);
                let key = missing_key(missing.as_ref(), f.as_deref(), None)?;
                let instead = |key: TKey| match (key, f.as_deref().map(|f| &f.ty), missing) {
                    // (of no field: as it is given)
                    (TKey::S(s), None, Some(J::Number(n))) => n.as_i64().map_or(TmVal::S(s), TmVal::I),
                    (TKey::S(s), Some(FType::Ip), _) => TmVal::S(Arc::from(crate::ip::key_text(&s))),
                    (TKey::S(s), Some(FType::Version), _) => TmVal::S(Arc::from(crate::version::text(&s))),
                    (TKey::S(s), ..) => TmVal::S(s),
                    (TKey::I(i), Some(t), _) if t.is_float() => TmVal::F(i as f64),
                    (TKey::I(i), ..) => TmVal::I(i),
                    (TKey::F(b), ..) => TmVal::F(f64::from_bits(b)),
                };
                p.instead.push(key.map_or(TmVal::Null, instead));
                p.metrics.push(match f.as_deref() {
                    None => (Arc::new(Dv::Missing), None, MetricCol::Long),
                    Some(f) if f.ty.is_text() => return Err(fielddata_error(f, ctx)),
                    Some(f) => {
                        let how = match &f.ty {
                            FType::Ip => MetricCol::Addr,
                            FType::Version => MetricCol::Version,
                            FType::Keyword { .. } => MetricCol::Term,
                            FType::Date { .. } | FType::Boolean => MetricCol::Long,
                            t if t.is_float() => MetricCol::Double,
                            t if t.is_numeric() => MetricCol::Long,
                            _ => return Err(unsupported_field(f, x.type_name())),
                        };
                        let (dv, multi) = super::values_of(ctx, st, f, false, bad)?;
                        (dv, multi, how)
                    }
                });
            }
        }
        XDef::GeoDistance(geoagg::DistDef { field, .. }) | XDef::GeoGrid(geoagg::GridDef { field, .. }) => {
            if matches!(x, XDef::GeoDistance(def) if def.ranges.is_empty()) {
                return Err(EsError::illegal(format!(
                    "No [ranges] specified for the [{}] aggregation",
                    d.name
                )));
            }
            match ctx.mapping.get(field) {
                None => p.unmapped = true,
                Some(f) if matches!(f.ty, FType::GeoPoint) => {
                    p.geo = Some(crate::index::GeoPts::open(&st.seg, f.col)?);
                }
                Some(f) if matches!(f.ty, FType::GeoShape) && matches!(x, XDef::GeoGrid(_)) => {
                    p.shapes = Some(st.seg.shapes.get(&f.path).cloned().unwrap_or_default());
                }
                Some(f) => return Err(unsupported_field(f, x.type_name())),
            }
        }
        XDef::Stats(def) => {
            xstats::check(def, &d.name, ctx)?;
            if let xstats::SDef::Scripted(def) = def {
                p.map = Some(Box::new(def.bind(ctx, st)?));
            }
            for name in def.fields() {
                p.cols.push(match known(ctx, name).as_deref() {
                    Some(f) => Some(super::values_of(ctx, st, f, false, bad)?),
                    None => None,
                });
            }
        }
        XDef::AutoDate(def) => {
            auto_date_target(def.target())?;
            p.unmapped = true;
            if let Some(f) = known(ctx, &def.field).as_deref() {
                if f.ty.is_text() {
                    return Err(fielddata_error(f, ctx));
                }
                if !(f.ty.is_numeric() || matches!(f.ty, FType::Date { .. } | FType::Boolean)) {
                    return Err(unsupported_field(f, x.type_name()));
                }
                if let (FType::Boolean, true) = (&f.ty, d.format.is_some()) {
                    return Err(EsError::illegal(format!(
                        "Field [{}] of type [boolean] does not support custom formats",
                        f.path
                    )));
                }
                p.unmapped = false;
                column(&mut p, f)?;
                p.missing_instant = def.missing_value(Some(&f.ty), d.format.as_deref())?;
            }
        }
        XDef::Vwh(def) => {
            def.check(ctx)?;
            p.missing_f64 = def.missing_value()?;
            p.unmapped = true;
            if let Some(f) = known(ctx, &def.field).as_deref() {
                p.unmapped = false;
                column(&mut p, f)?;
            }
        }
        XDef::Random(def) => {
            p.noop = rsampler::subs_no_op(&d.subs, ctx);
            if def.sampled().is_some() {
                let hash = def.shard_seed.unwrap_or_else(|| rsampler::shard_random_seed(ctx));
                p.sample = Some(def.sample(hash, st.seg.rows));
            }
        }
        XDef::SigTerms(def) if def.text.is_some() => {
            p.unmapped = true;
            if let (Some(f), Some(paths)) = (ctx.mapping.get(&def.field), &def.text) {
                let analyzer = match &f.ty {
                    FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => {
                        ctx.index.analyzers.get(analyzer)?
                    }
                    FType::Keyword { .. } => ctx.index.analyzers.get("keyword")?,
                    _ => return Err(unsupported_field(f, x.type_name())),
                };
                let paths = if paths.is_empty() {
                    vec![def.field.clone()]
                } else {
                    paths.clone()
                };
                p.unmapped = false;
                let keyword = matches!(f.ty, FType::Keyword { .. }).then(|| f.clone());
                p.text = Some((analyzer, paths, keyword));
                p.filter = sig_filter(def, f, d)?;
            }
        }
        XDef::SigTerms(def) => {
            p.unmapped = true;
            if let Some(f) = ctx.mapping.get(&def.field) {
                if f.ty.is_text() && !crate::fielddata::enabled(f) {
                    return Err(fielddata_error(f, ctx));
                }
                if f.ty.is_float() {
                    return Err(EsError::illegal(format!(
                        "Aggregation [{}] does not support floating point values",
                        d.name
                    )));
                }
                if !term_like(f) {
                    return Err(unsupported_field(f, x.type_name()));
                }
                p.unmapped = false;
                column(&mut p, f)?;
                p.filter = sig_filter(def, f, d)?;
            }
        }
        XDef::Sampler { diverse, .. } => {
            if let Some(Diverse {
                field, hint, missing, ..
            }) = diverse
            {
                p.unmapped = missing.is_none();
                p.absent = missing_key(missing.as_ref(), known(ctx, field).as_deref(), None)?;
                if let Some(f) = known(ctx, field).as_deref() {
                    if f.ty.is_text() && !crate::fielddata::enabled(f) {
                        return Err(fielddata_error(f, ctx));
                    }
                    if !(term_like(f) || f.ty.is_float()) || matches!(f.ty, FType::Ip) {
                        return Err(unsupported_field(f, x.type_name()));
                    }
                    p.unmapped = false;
                    column(&mut p, f)?;
                    // the term that has the number 0 when terms are numbered by their ordinals: the smallest
                    // term of the shard
                    if let (Some(Dv::K { .. }), Hint::Ordinals) = (p.dv.as_deref().map(Dv::whole), hint) {
                        let key = (ctx.scope_path().unwrap_or_default().to_string(), f.path.clone());
                        let kept = ctx.agg_kept.least.lock().ok().and_then(|m| m.get(&key).cloned());
                        let least = match kept {
                            Some(l) => l,
                            None => {
                                let mut least: Option<Arc<str>> = None;
                                for s in &ctx.snap.segs {
                                    if let Dv::K { dict, .. } = column_of(ctx, s, f, &mut Default::default())?.0.whole()
                                    {
                                        if let Some(m) = dict.iter().min() {
                                            if least.as_ref().is_none_or(|l| m < l) {
                                                least = Some(m.clone());
                                            }
                                        }
                                    }
                                }
                                if let Ok(mut m) = ctx.agg_kept.least.lock() {
                                    m.insert(key, least.clone());
                                }
                                least
                            }
                        };
                        p.missing = least.map(TKey::S);
                    }
                }
            }
        }
    }
    Ok(p)
}

/// The include/exclude filter of a `significant_terms` over the keys of a field: addresses become keys, and
/// a pattern is refused where the terms are not strings.
fn sig_filter(def: &SigDef, f: &FieldDef, d: &AggDef) -> EsResult<Option<Arc<TermFilter>>> {
    def.filter
        .as_ref()
        .map(|flt| flt.typed(&d.name, Some(&f.ty), d.format.as_deref()))
        .transpose()
}

/// The terms of a row, ascending: the distinct terms of a keyword column, every value of a number column.
pub(super) fn row_terms(dv: &Dv, multi: Option<&crate::index::MultiCol>, row: u32) -> Vec<TKey> {
    use crate::index::MvVals;
    let Some((dv, r)) = dv.place(row as usize) else {
        return Vec::new();
    };
    let mut keys: Vec<TKey> = match dv {
        Dv::K { .. } => dv.str_arc(r).map(TKey::S),
        Dv::I { .. } => dv.i64(r).map(TKey::I),
        Dv::F { .. } => dv.f64(r).map(|f| TKey::F(f.to_bits())),
        Dv::Part { .. } | Dv::Missing => None,
    }
    .into_iter()
    .collect();
    if let Some(m) = multi {
        for i in m.range(row) {
            let k = match (m.vals(), dv) {
                (MvVals::K(c), Dv::K { dict, .. }) => dict.get(c.get(i) as usize).map(|s| TKey::S(s.clone())),
                (MvVals::I(v), _) => Some(TKey::I(v.get(i))),
                (MvVals::F(v), _) => Some(TKey::F(v.get(i).to_bits())),
                _ => None,
            };
            if let Some(k) = k {
                if keys.last() != Some(&k) || !matches!(k, TKey::S(_)) {
                    keys.push(k);
                }
            }
        }
    }
    keys
}

/// The points of a row as Elasticsearch's doc values hold them: (latitude, longitude).
fn geo_points(xp: &XPrep, row: u32) -> Vec<(f64, f64)> {
    let mut out = Vec::new();
    if let Some(pts) = &xp.geo {
        pts.each(row, |la, lo| out.push(crate::geo::quantize(la, lo)));
    }
    out
}

/// The buckets of a grid a shard keeps: the fullest ones, of equally full ones those of the larger cell
/// number.
fn top_cells(map: &mut BMap, n: usize) {
    map.sort_by(|ka, a, kb, b| b.count.cmp(&a.count).then(cmp_key(kb, ka)));
    map.truncate(n);
}

/// Whether a shard may have a bucket for `key` besides those of `map`.
pub(super) fn one_more(map: &BMap, key: &TKey) -> EsResult<()> {
    match map.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS && !map.contains_key(key) {
        true => Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS)),
        false => Ok(()),
    }
}

/// One row of an aggregation of this module.
#[allow(clippy::too_many_arguments)]
pub(super) fn collect(
    d: &AggDef,
    x: &XDef,
    p: &mut Prep,
    s: &mut XSt,
    row: u32,
    score: f32,
    ctx: &ShardCtx<'_>,
    st: &SegState,
) -> EsResult<()> {
    let Prep { x: xp, subs, .. } = p;
    let Some(xp) = xp.as_deref_mut() else { return Ok(()) };
    match (x, s) {
        (XDef::Stats(def), XSt::Stats(st)) => xstats::collect(def, st, &xp.cols, &mut xp.map, row, score)?,
        (XDef::RareTerms { max_doc_count, .. }, XSt::Buckets(map)) => {
            let mut keys = match xp.dv.as_deref() {
                Some(dv) => row_terms(dv, xp.multi.as_deref(), row),
                None => Vec::new(),
            };
            if keys.is_empty() {
                keys.extend(xp.missing.clone());
            }
            // (Elasticsearch passes over a first value equal to the largest long)
            if keys.first() == Some(&TKey::I(i64::MAX)) {
                keys.remove(0);
            }
            for k in keys {
                if xp.filter.as_ref().is_some_and(|f| !f.accepts(&k)) {
                    continue;
                }
                one_more(map, &k)?;
                let b = map.entry(k).or_insert_with(|| new_bucket(d));
                b.count += crate::doccount::here();
                // (a term that is not rare any more is in no answer: only its number is kept)
                if b.count > *max_doc_count {
                    if b.count - crate::doccount::here() <= *max_doc_count && !d.subs.is_empty() {
                        b.subs = new_bucket(d).subs;
                    }
                    continue;
                }
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (XDef::TopMetrics { sort, size, .. }, XSt::TopM { rows, heap, .. }) => {
            let Some((keys, base)) = &xp.keys else { return Ok(()) };
            let key = match keys.of(row, score, base + row as i64)?.first() {
                // a document without a value sorts as the largest or smallest value of the type
                Some(SK::I(i64::MAX)) if xp.int_sort => TmKey::I(i32::MAX as i64),
                Some(SK::I(i64::MIN)) if xp.int_sort => TmKey::I(i32::MIN as i64),
                Some(SK::I(i)) => TmKey::I(*i),
                Some(SK::F(f)) => TmKey::F(*f),
                Some(SK::Score(s)) => TmKey::F(*s as f64),
                _ => return Ok(()),
            };
            // `better(a, b)`: a sorts before b
            let desc = sort[0].desc;
            let better = |a: &TmKey, b: &TmKey| if desc { a.cmp(b).is_gt() } else { a.cmp(b).is_lt() };
            if *heap {
                if !better(&key, &rows[0].key) {
                    return Ok(());
                }
                rows[0] = TmRow {
                    key,
                    vals: metric_values(xp, row),
                };
                sift_down(rows, 0, &better);
            } else {
                // (every bucket keeps its own rows, of any number of metrics)
                crate::memgov::check_search("<agg>")?;
                rows.push(TmRow {
                    key,
                    vals: metric_values(xp, row),
                });
                if rows.len() == *size {
                    // the array was filled from its end
                    rows.reverse();
                    *heap = true;
                    for parent in (0..*size / 2).rev() {
                        sift_down(rows, parent, &better);
                    }
                }
            }
        }
        (XDef::GeoDistance(def), XSt::Buckets(map)) => {
            // a document counts once in every range one of its points falls into
            let distances: Vec<f64> = geo_points(xp, row)
                .into_iter()
                .map(|(a, b)| def.distance(a, b))
                .collect();
            crate::util::paced(def.ranges.len() * distances.len());
            for (i, (_, from, to)) in def.ranges.iter().enumerate() {
                if !distances.iter().any(|d| *d >= *from && to.is_none_or(|to| *d < to)) {
                    continue;
                }
                let b = map.entry(TKey::I(i as i64)).or_insert_with(|| new_bucket(d));
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (XDef::GeoGrid(def), XSt::Buckets(map)) => {
            // a document counts once in every cell one of its points lies in
            let mut cells: Vec<i64> = match &xp.shapes {
                Some(sh) => match sh.get(row as usize) {
                    Some(Some(x)) => def.shape_cells(x)?,
                    _ => Vec::new(),
                },
                None => geo_points(xp, row)
                    .into_iter()
                    .filter_map(|(lat, lon)| def.cell(lat, lon))
                    .collect(),
            };
            cells.sort_unstable();
            cells.dedup();
            if cells.len() > 64 {
                crate::memgov::check_search("<agg>")?;
            }
            for cell in cells {
                one_more(map, &TKey::I(cell))?;
                let b = map.entry(TKey::I(cell)).or_insert_with(|| new_bucket(d));
                b.count += crate::doccount::here();
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (XDef::AutoDate(def), XSt::Auto(auto)) => {
            let Some(dv) = xp.dv.as_deref() else { return Ok(()) };
            use crate::index::MvVals;
            let r = row as usize;
            let mut values: Vec<i64> = dv.i64(r).or_else(|| dv.f64(r).map(|f| f as i64)).into_iter().collect();
            if let (false, Some(m)) = (values.is_empty(), xp.multi.as_deref()) {
                match m.vals() {
                    MvVals::I(v) => values.extend(v.slice(m.range(row))),
                    MvVals::F(v) => values.extend(v.slice(m.range(row)).map(|f| f as i64)),
                    MvVals::K(_) => {}
                }
            }
            if values.is_empty() {
                values.extend(xp.missing_instant);
            }
            let doc = (!d.subs.is_empty()).then_some((xp.seg, row, score));
            if def.many {
                AUTO_SHARED.with(|shared| {
                    let mut shared = shared.borrow_mut();
                    let shared = shared.entry(d as *const AggDef as usize).or_default();
                    auto.collect(def, &values, Some(shared), doc)
                });
            } else {
                auto.collect(def, &values, None, doc);
            }
        }
        (XDef::Vwh(def), XSt::Vwh(v)) => {
            let values = match xp.dv.as_deref() {
                Some(dv) => vwh::row_values(dv, xp.multi.as_deref(), row),
                None => Vec::new(),
            };
            let doc = (!d.subs.is_empty()).then_some((xp.seg, row, score));
            if values.is_empty() {
                if let Some(m) = xp.missing_f64 {
                    v.collect(def, m, doc);
                }
            }
            for val in values {
                v.collect(def, val, doc);
            }
        }
        (XDef::Random(_), XSt::Random(b)) => {
            if xp.noop || xp.sample.as_ref().is_some_and(|s| !s.contains(row)) {
                return Ok(());
            }
            b.count += crate::doccount::here();
            for (i, sd) in d.subs.iter().enumerate() {
                collect_one(sd, &mut subs[i], &mut b.subs[i], row, score, ctx, st)?;
            }
        }
        (XDef::SigTerms(_), XSt::Sig(sig)) => {
            if xp.unmapped {
                return Ok(());
            }
            sig.subset += 1;
            let keys = match (&xp.text, xp.dv.as_deref()) {
                (Some((analyzer, paths, keyword)), _) => {
                    text_terms(analyzer, paths, keyword.as_ref(), &st.seg.seen(row)?)
                }
                (None, Some(dv)) => {
                    let mut keys = row_terms(dv, xp.multi.as_deref(), row);
                    keys.dedup();
                    keys
                }
                (None, None) => Vec::new(),
            };
            for k in keys {
                if xp.filter.as_ref().is_some_and(|f| !f.accepts(&k)) {
                    continue;
                }
                one_more(&sig.map, &k)?;
                let b = sig.map.entry(k).or_insert_with(|| new_bucket(d));
                b.count += 1;
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut subs[i], &mut b.subs[i], row, score, ctx, st)?;
                }
            }
        }
        (
            XDef::Sampler { shard_size, diverse },
            XSt::Sampler {
                docs, diverse: queue, ..
            },
        ) => {
            if xp.unmapped {
                return Ok(());
            }
            if d.subs.is_empty() {
                return Err(EsError::illegal(
                    "Sampler aggregation must be used with child aggregations.",
                ));
            }
            if *shard_size == 0 {
                return Err(EsError::illegal(
                    "numHits must be > 0; please use TotalHitCountCollectorManager if you just need the total hit \
                     count",
                ));
            }
            let doc = (xp.seg, row, score);
            match diverse {
                None => {
                    docs.push(doc);
                    if docs.len() > shard_size * 4 + 64 {
                        best_docs(docs, *shard_size);
                    }
                }
                Some(Diverse { per_value, hint, .. }) => {
                    // the number Elasticsearch compares: a term stands for its own, except the one that has
                    // the number 0, which the documents without a value have too
                    let key = || -> EsResult<TKey> {
                        let of_row = |dv: &Dv| row_terms(dv, xp.multi.as_deref(), row);
                        let mut keys = xp.dv.as_deref().map_or_else(Vec::new, of_row);
                        if keys.is_empty() {
                            keys.extend(xp.absent.clone());
                        }
                        if keys.len() > 1 {
                            return Err(EsError::illegal(
                                "Sample diversifying key must be a single valued-field",
                            ));
                        }
                        Ok(match keys.pop() {
                            None => TKey::I(0),
                            Some(TKey::F(bits)) => TKey::I(f64::from_bits(bits) as i64),
                            Some(k @ TKey::I(_)) => k,
                            Some(k @ TKey::S(_)) => {
                                let zero = match hint {
                                    Hint::Ordinals => xp.missing.as_ref() == Some(&k),
                                    Hint::BytesHash => false,
                                    Hint::Map => FIRST_TERM.with(|f| {
                                        let mut f = f.borrow_mut();
                                        *f.entry(d as *const AggDef as usize).or_insert_with(|| k.clone()) == k
                                    }),
                                };
                                if zero {
                                    TKey::I(0)
                                } else {
                                    k
                                }
                            }
                        })
                    };
                    queue
                        .get_or_insert_with(Default::default)
                        .insert(doc, key, *shard_size, *per_value)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// `downHeap` of Elasticsearch's `BucketedSort`: the worst row goes to the root.
fn sift_down(rows: &mut [TmRow], mut parent: usize, better: &dyn Fn(&TmKey, &TmKey) -> bool) {
    loop {
        let mut worst = parent;
        let left = parent * 2 + 1;
        if left < rows.len() {
            if better(&rows[worst].key, &rows[left].key) {
                worst = left;
            }
            let right = left + 1;
            if right < rows.len() && better(&rows[worst].key, &rows[right].key) {
                worst = right;
            }
        }
        if worst == parent {
            return;
        }
        rows.swap(worst, parent);
        parent = worst;
    }
}

/// The values of the metrics of a `top_metrics` for one row.
fn metric_values(xp: &XPrep, row: u32) -> Vec<TmVal> {
    use crate::index::MvVals;
    let r = row as usize;
    xp.metrics
        .iter()
        .zip(&xp.instead)
        .map(|((dv, multi, how), instead)| {
            if !dv.has(r) {
                return instead.clone();
            }
            let more = multi
                .as_deref()
                .map(|m| (m, m.range(row)))
                .filter(|(_, r)| !r.is_empty());
            match how {
                MetricCol::Term => dv.str_arc(r).map_or(TmVal::Null, TmVal::S),
                MetricCol::Addr => dv
                    .str(r)
                    .map_or(TmVal::Null, |k| TmVal::S(Arc::from(crate::ip::key_text(k)))),
                MetricCol::Version => dv
                    .str(r)
                    .map_or(TmVal::Null, |k| TmVal::S(Arc::from(crate::version::text(k)))),
                MetricCol::Long => {
                    let Some(first) = dv.i64(r).or_else(|| dv.f64(r).map(|f| f as i64)) else {
                        return TmVal::Null;
                    };
                    match more {
                        None => TmVal::I(first),
                        Some((m, range)) => {
                            let n = range.len() as f64 + 1.0;
                            let total: i64 = match m.vals() {
                                MvVals::I(v) => first.wrapping_add(v.slice(range).fold(0i64, |a, b| a.wrapping_add(b))),
                                MvVals::F(v) => first + v.slice(range).sum::<f64>() as i64,
                                MvVals::K(_) => first,
                            };
                            // (Java's Math.round)
                            TmVal::I(crate::present::java_round(total as f64 / n) as i64)
                        }
                    }
                }
                MetricCol::Double => {
                    let Some(first) = dv.f64(r) else { return TmVal::Null };
                    match more {
                        None => TmVal::F(first),
                        Some((m, range)) => {
                            let n = range.len() as f64 + 1.0;
                            let mut total = first;
                            match m.vals() {
                                MvVals::F(v) => v.slice(range).for_each(|x| total += x),
                                MvVals::I(v) => v.slice(range).for_each(|x| total += x as f64),
                                MvVals::K(_) => {}
                            }
                            TmVal::F(total / n)
                        }
                    }
                }
            }
        })
        .collect()
}

/// Keeps the `n` best-scoring documents; of equal scores the earlier document, as Lucene's collector does.
fn best_docs(docs: &mut Vec<SDoc>, n: usize) {
    docs.sort_by(|a, b| b.2.total_cmp(&a.2).then((a.0, a.1).cmp(&(b.0, b.1))));
    docs.truncate(n);
}

/// A document in the queues of a diversified sample, ordered as Lucene orders them: the lower score first,
/// of equal scores the later document first.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Ranked(i32, std::cmp::Reverse<(u32, u32)>);

impl Ranked {
    fn of(doc: SDoc) -> Ranked {
        // the bits of a float, as a signed integer that orders the way the floats do
        let bits = doc.2.to_bits() as i32;
        Ranked(
            if bits < 0 { bits ^ i32::MAX } else { bits },
            std::cmp::Reverse((doc.0, doc.1)),
        )
    }
    fn doc(&self) -> SDoc {
        let bits = if self.0 < 0 { self.0 ^ i32::MAX } else { self.0 };
        (self.1 .0 .0, self.1 .0 .1, f32::from_bits(bits as u32))
    }
}

/// The sample of a `diversified_sampler` while it is collected: Lucene's `DiversifiedTopDocsCollector`, whose
/// queues hold a total order, so sorted sets give the same documents as its heaps.
#[derive(Clone, Debug, Default)]
pub struct DiverseQueue {
    all: BTreeSet<Ranked>,
    by_key: HashMap<TKey, BTreeSet<Ranked>>,
    key_of: HashMap<Ranked, TKey>,
}

impl DiverseQueue {
    /// `key` is asked for only when the document can enter the sample, as Lucene does.
    fn insert(&mut self, doc: SDoc, key: impl FnOnce() -> EsResult<TKey>, size: usize, per_key: usize) -> EsResult<()> {
        if per_key == 0 {
            return Ok(());
        }
        let new = Ranked::of(doc);
        if self.all.len() == size && self.all.first().is_some_and(|worst| new < *worst) {
            return Ok(());
        }
        let key = key()?;
        let group = self.by_key.entry(key.clone()).or_default();
        if group.len() < per_key {
            group.insert(new.clone());
            self.key_of.insert(new.clone(), key);
            if self.all.len() < size {
                self.all.insert(new);
            } else if let Some(worst) = self.all.pop_first() {
                // the document that leaves the sample leaves the queue of its key too
                self.all.insert(new);
                if let Some(k) = self.key_of.remove(&worst) {
                    if let Some(g) = self.by_key.get_mut(&k) {
                        g.pop_first();
                        if g.is_empty() {
                            self.by_key.remove(&k);
                        }
                    }
                }
            }
        } else if group.first().is_some_and(|worst| *worst < new) {
            // the key has its share: the new document takes the place of the worst one of the key
            if let Some(worst) = group.pop_first() {
                self.all.remove(&worst);
                self.key_of.remove(&worst);
            }
            group.insert(new.clone());
            self.key_of.insert(new.clone(), key);
            self.all.insert(new);
        }
        Ok(())
    }
}

// ------------------------------------------------------------------ after the last segment

/// Runs `f` with the context and segment the sub-aggregations of a node are collected in: the segment of the
/// shard itself, or the table of nested objects the enclosing `nested` / `reverse_nested` aggregations
/// (`hops`) lead to. `None` when the segment has no such table.
pub(super) fn with_level<R>(
    ctx: &ShardCtx<'_>,
    st: &SegState,
    hops: &[&AggDef],
    f: &mut dyn FnMut(&ShardCtx<'_>, &SegState) -> EsResult<R>,
) -> EsResult<Option<R>> {
    let Some((hop, rest)) = hops.split_first() else {
        return f(ctx, st).map(Some);
    };
    match crate::nested::agg_level(ctx, st, &hop.kind, &hop.name)? {
        Some((ctx, st)) => with_level(&ctx, &st, rest, f),
        None => Ok(None),
    }
}

/// Where [`replay`] collects a remembered document.
trait Targets {
    /// The bucket of the `i`-th document.
    fn bucket(&mut self, i: usize) -> Option<&mut Bucket>;
}

/// Every document goes into the one bucket.
struct OneBucket<'a>(&'a mut Bucket);

impl Targets for OneBucket<'_> {
    fn bucket(&mut self, _: usize) -> Option<&mut Bucket> {
        Some(self.0)
    }
}

/// The `i`-th document goes into the bucket at the `i`-th position.
struct ByOrd<'a>(&'a [u32], &'a mut [vwh::VBucket]);

impl Targets for ByOrd<'_> {
    fn bucket(&mut self, i: usize) -> Option<&mut Bucket> {
        let at = *self.0.get(i)? as usize;
        self.1.get_mut(at).map(|b| b.bucket_mut())
    }
}

/// The `i`-th document goes into the bucket of the `i`-th key.
struct ByKey<'a>(&'a [i64], &'a mut BTreeMap<i64, Bucket>);

impl Targets for ByKey<'_> {
    fn bucket(&mut self, i: usize) -> Option<&mut Bucket> {
        self.1.get_mut(self.0.get(i)?)
    }
}

/// Collects the sub-aggregations of `d` for the remembered documents (sorted by segment and row), each into
/// the bucket `target` names for it.
fn replay(d: &AggDef, docs: &[SDoc], ctx: &ShardCtx<'_>, hops: &[&AggDef], target: &mut dyn Targets) -> EsResult<()> {
    if d.subs.is_empty() {
        return Ok(());
    }
    if let Ok(mut f) = ctx.agg_kept.filters.lock() {
        f.get_or_insert_default();
    }
    let mut at = 0;
    while at < docs.len() {
        crate::util::in_time();
        let seg = docs[at].0;
        let end = at + docs[at..].iter().take_while(|x| x.0 == seg).count();
        let (start, group) = (at, &docs[at..end]);
        at = end;
        let Some(st) = ctx.snap.segs.get(seg as usize) else {
            continue;
        };
        with_level(ctx, st, hops, &mut |lctx, lst| {
            // an aggregation below that remembers documents takes the segment from here
            CUR_SEG.with(|c| c.set(seg));
            let mut preps: Vec<Prep> = d
                .subs
                .iter()
                .map(|s| super::prep(s, lctx, lst))
                .collect::<EsResult<_>>()?;
            let counts = match lctx.scope.is_none() {
                true => crate::doccount::of(lctx, lst)?,
                false => None,
            };
            let here = crate::doccount::Scope::new();
            for (n, doc) in group.iter().enumerate() {
                here.at(&counts, doc.1);
                if n % 1024 == 0 {
                    crate::memgov::check_search("<agg>")?;
                }
                crate::util::paced(preps.len());
                let Some(bucket) = target.bucket(start + n) else {
                    continue;
                };
                for (i, sd) in d.subs.iter().enumerate() {
                    collect_one(sd, &mut preps[i], &mut bucket.subs[i], doc.1, doc.2, lctx, lst)?;
                }
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// Where [`replay_all`] is in the tree of aggregations.
#[derive(Default)]
pub(super) struct Walk<'d> {
    /// the enclosing `nested` / `reverse_nested` aggregations
    hops: Vec<&'d AggDef>,
    /// some enclosing aggregation has several buckets
    many: bool,
    /// the background statistics of the `significant_terms` of the shard, by the address of the definition
    backgrounds: HashMap<(usize, bool), Arc<Background>>,
}

/// After the last segment of a shard: every aggregation that waited for the whole shard finishes its
/// collection, the outer ones first — the samplers collect the sub-aggregations of their documents, a
/// `significant_terms` chooses its terms.
pub(super) fn replay_all<'d>(
    defs: &'d [AggDef],
    states: &mut [St],
    ctx: &ShardCtx<'_>,
    w: &mut Walk<'d>,
) -> EsResult<()> {
    for (d, s) in defs.iter().zip(states.iter_mut()) {
        if d.subs.is_empty() && !matches!(d.kind, Kind::X(_)) {
            continue;
        }
        let hop = matches!(d.kind, Kind::Nested { .. } | Kind::ReverseNested { .. });
        if hop {
            w.hops.push(d);
        }
        let was_many = w.many;
        match s {
            St::Terms { buckets, .. } => {
                w.many = true;
                for b in buckets.values_mut() {
                    replay_all(&d.subs, &mut b.subs, ctx, w)?;
                }
            }
            St::One(b) | St::Rev(b, _) => replay_all(&d.subs, &mut b.subs, ctx, w)?,
            St::Many(bs) => {
                w.many = true;
                for b in bs {
                    replay_all(&d.subs, &mut b.subs, ctx, w)?;
                }
            }
            St::Hist(h, _) => {
                w.many = true;
                for b in h.values_mut() {
                    replay_all(&d.subs, &mut b.subs, ctx, w)?;
                }
            }
            St::Comp(map, _) | St::MTerms(map, ..) => {
                w.many = true;
                for b in map.values_mut() {
                    replay_all(&d.subs, &mut b.subs, ctx, w)?;
                }
            }
            St::X(x) => {
                if let (Kind::X(def), XSt::Auto(auto)) = (&d.kind, &mut **x) {
                    if let XDef::AutoDate(def) = &**def {
                        // the rounding of the shard is final: the documents go into its buckets
                        let (mut buckets, keys) = auto.finish(d, def);
                        let docs = std::mem::take(&mut auto.docs);
                        replay(d, &docs, ctx, &w.hops, &mut ByKey(&keys, &mut buckets))?;
                        auto.set_part(buckets);
                    }
                }
                if let (Kind::X(def), XSt::Vwh(v)) = (&d.kind, &mut **x) {
                    if let XDef::Vwh(def) = &**def {
                        // the clusters of the shard are final: the documents go into their buckets
                        let (mut buckets, ords) = v.finish(d, def);
                        let docs = std::mem::take(&mut v.docs);
                        replay(d, &docs, ctx, &w.hops, &mut ByOrd(&ords, &mut buckets))?;
                        v.set_part(buckets);
                    }
                }
                if let (Kind::X(def), XSt::Sig(sig)) = (&d.kind, &mut **x) {
                    if let XDef::SigTerms(def) = &**def {
                        sig_shard(d, def, sig, ctx, w)?;
                    }
                }
                if let (Kind::X(def), XSt::Sampler { docs, diverse, bucket }) = (&d.kind, &mut **x) {
                    if let XDef::Sampler { shard_size, .. } = &**def {
                        match diverse.take() {
                            Some(q) => *docs = q.all.iter().map(Ranked::doc).collect(),
                            None => best_docs(docs, *shard_size),
                        }
                        docs.sort_by_key(|x| (x.0, x.1));
                        bucket.count = docs.len() as u64;
                        let docs = std::mem::take(docs);
                        replay(d, &docs, ctx, &w.hops, &mut OneBucket(bucket))?;
                    }
                }
                match &mut **x {
                    XSt::Buckets(map) => {
                        w.many = true;
                        for b in map.values_mut() {
                            replay_all(&d.subs, &mut b.subs, ctx, w)?;
                        }
                    }
                    XSt::Sig(sig) => {
                        w.many = true;
                        for part in sig.parts.iter_mut() {
                            for (_, b, _) in part.buckets.iter_mut() {
                                replay_all(&d.subs, &mut b.subs, ctx, w)?;
                            }
                        }
                    }
                    XSt::Auto(auto) => {
                        w.many = true;
                        for b in auto.buckets_mut() {
                            replay_all(&d.subs, &mut b.subs, ctx, w)?;
                        }
                    }
                    XSt::Vwh(v) => {
                        w.many = true;
                        for b in v.buckets_mut() {
                            replay_all(&d.subs, &mut b.subs, ctx, w)?;
                        }
                    }
                    XSt::Sampler { bucket, .. } | XSt::Random(bucket) => replay_all(&d.subs, &mut bucket.subs, ctx, w)?,
                    XSt::TopM { .. } | XSt::Stats(_) => {}
                }
            }
            _ => {}
        }
        w.many = was_many;
        if hop {
            w.hops.pop();
        }
    }
    Ok(())
}

/// The documents and term frequencies a `significant_terms` compares the documents of a bucket with, for
/// one shard.
struct Background {
    /// the documents of the background
    superset: u64,
    /// per term, the documents of the background that have it
    freq: HashMap<TKey, u64, TermHash>,
    /// `min_doc_count: 0` over terms: every term of the shard, ascending
    terms: Vec<TKey>,
    /// for a text: the documents of the background in each segment, where they are not all of them
    counted: Vec<RoaringBitmap>,
}

impl Background {
    /// In how many documents of the background a text field has the term.
    fn of_text(&self, ctx: &ShardCtx<'_>, f: &FieldDef, t: &str) -> EsResult<u64> {
        let mut n = 0;
        // (keywords have their dictionary: no index of a text is made of them)
        if matches!(f.ty, FType::Keyword { .. }) {
            if self.counted.is_empty() {
                return Ok(ctx.local_keyword_term_stats(f, t)?.0);
            }
            let q = query::parse(&json!({"term": {&f.path: t}}))?;
            for (st, there) in ctx.snap.segs.iter().zip(&self.counted) {
                crate::util::in_time();
                n += ctx.eval(&q, st, false)?.docs.intersection_len(there);
            }
            return Ok(n);
        }
        for (i, st) in ctx.snap.segs.iter().enumerate() {
            let tf = ctx.seg_text_field(st, f)?;
            n += match self.counted.get(i) {
                None => tf.term_info(t)?.map_or(0, |x| x.df as u64),
                Some(there) => tf.term(t).map_or(0, |p| {
                    crate::util::paced(1 + p.docs.len() / 8);
                    p.docs.iter().filter(|d| there.contains(**d)).count() as u64
                }),
            };
        }
        Ok(n)
    }
}

/// The background of a `significant_terms` on this shard, as Elasticsearch counts it. The background is the
/// documents matching `background_filter`, else all documents. Deleted documents that are still in their
/// segment count as Lucene counts them: in the number of documents when nothing filters the background (an
/// index with nested fields is always filtered, to leave the nested objects out), and in the frequency of a
/// term where that is read from the terms dictionary (keyword and boolean fields, no filter). A term of a
/// nested field is counted in the documents that have it in some object.
/// `terms`: whether the documents of each term are wanted, not only how many documents there are.
fn background(def: &SigDef, ctx: &ShardCtx<'_>, terms: bool) -> EsResult<Background> {
    let mut bg = Background {
        superset: 0,
        freq: HashMap::default(),
        terms: Vec::new(),
        counted: Vec::new(),
    };
    let field = ctx.mapping.get(&def.field);
    let filtered = def.background.is_some() || !ctx.mapping.nested.is_empty();
    let from_dictionary =
        field.is_some_and(|f| f.nested.is_none() && matches!(f.ty, FType::Keyword { .. } | FType::Boolean));
    for st in &ctx.snap.segs {
        let mut all = RoaringBitmap::new();
        all.insert_range(0..st.seg.rows);
        let live = |mut docs: RoaringBitmap| {
            if let Some(d) = &st.deletes {
                docs -= &**d;
            }
            docs
        };
        let counted = match &def.background {
            Some(q) => live(ctx.eval(q, st, false)?.docs),
            None if filtered || !from_dictionary => live(all.clone()),
            None => all.clone(),
        };
        crate::util::in_time();
        bg.superset += if filtered { counted.len() } else { st.seg.rows as u64 };
        let Some(f) = field.filter(|_| terms) else { continue };
        if def.text.is_some() {
            // (the frequencies of a text are those of its index, asked for the terms a shard sends)
            if filtered {
                bg.counted.push(counted);
            }
            continue;
        }
        match &f.nested {
            None => {
                let (dv, multi) = column_of(ctx, st, f, &mut Default::default())?;
                if let (0, Dv::K { dict, .. }) = (def.min_doc_count, dv.whole()) {
                    crate::memgov::check_room(dict.len() * std::mem::size_of::<TKey>(), "<agg>")?;
                    bg.terms.extend(dict.iter().map(|t| TKey::S(t.clone())));
                }
                for (n, row) in counted.iter().enumerate() {
                    if n % 1024 == 0 {
                        crate::util::paced(1024);
                        crate::memgov::check_search("<agg>")?;
                    }
                    let mut keys = row_terms(&dv, multi.as_deref(), row);
                    crate::util::paced(keys.len());
                    keys.dedup();
                    for k in keys {
                        *bg.freq.entry(k).or_default() += 1;
                    }
                }
            }
            Some(path) => {
                let Some(level) = crate::nested::agg_down(ctx, st, path)? else {
                    continue;
                };
                let (dv, multi) = column_of(ctx, &level.st, f, &mut Default::default())?;
                if let (0, Dv::K { dict, .. }) = (def.min_doc_count, dv.whole()) {
                    crate::memgov::check_room(dict.len() * std::mem::size_of::<TKey>(), "<agg>")?;
                    bg.terms.extend(dict.iter().map(|t| TKey::S(t.clone())));
                }
                for (n, row) in counted.iter().enumerate() {
                    if n % 1024 == 0 {
                        crate::util::paced(1024);
                        crate::memgov::check_search("<agg>")?;
                    }
                    let mut keys = Vec::new();
                    for object in crate::nested::children(&level.join, row) {
                        keys.extend(row_terms(&dv, multi.as_deref(), object as u32));
                        crate::util::paced(1);
                    }
                    crate::util::paced(keys.len());
                    keys.sort();
                    keys.dedup();
                    for k in keys {
                        *bg.freq.entry(k).or_default() += 1;
                    }
                }
            }
        }
    }
    bg.terms.sort();
    bg.terms.dedup();
    Ok(bg)
}

/// `significant_text`: the terms of the text of a document, each once, in the order they come.
/// `keyword`: the field, if it is one of keywords.
fn text_terms(
    analyzer: &crate::analysis::Analyzer,
    paths: &[String],
    keyword: Option<&FieldDef>,
    raw: &[u8],
) -> Vec<TKey> {
    use std::borrow::Cow;
    fn values<'a>(j: &'a J, parts: &[&str], out: &mut Vec<Cow<'a, str>>) {
        match (j, parts.split_first()) {
            (J::Array(a), _) => a.iter().for_each(|x| values(x, parts, out)),
            (J::String(s), None) => out.push(s.into()),
            // (they are indexed by their text as well)
            (J::Number(_) | J::Bool(_), None) => out.push(j.to_string().into()),
            (J::Object(m), Some((first, rest))) => {
                if let Some(x) = m.get(*first) {
                    values(x, rest, out);
                }
                // (a dotted name written as one key)
                let longest = m.keys().map(String::len).max().unwrap_or(0);
                let mut name = first.to_string();
                for n in 1..parts.len() {
                    name.push('.');
                    name.push_str(parts[n]);
                    if name.len() > longest {
                        break;
                    }
                    if let Some(x) = m.get(&name) {
                        values(x, &parts[n + 1..], out);
                    }
                }
            }
            _ => {}
        }
    }
    let Ok(src) = crate::jsonin::from_slice::<J>(raw) else {
        return Vec::new();
    };
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for path in paths {
        crate::util::paced(16 + path.len());
        let parts: Vec<&str> = path.split('.').collect();
        let mut texts = Vec::new();
        values(&src, &parts, &mut texts);
        for t in texts {
            crate::util::paced(t.len());
            for tok in analyzer.analyze(&t) {
                let term = keyword.map_or(Cow::Borrowed(tok.term.as_str()), |f| f.normalize(&tok.term));
                if !seen.contains(&*term) {
                    seen.insert(term.to_string());
                    out.push(TKey::S((&*term).into()));
                }
            }
        }
    }
    out
}

/// What a shard sends for a `significant_terms`: its `shard_size` best terms by the score they have on the
/// shard, taken through the same queue, in the same order, as Elasticsearch takes them.
fn sig_shard<'d>(d: &'d AggDef, def: &SigDef, sig: &mut SigSt, ctx: &ShardCtx<'_>, w: &mut Walk<'d>) -> EsResult<()> {
    // (a bucket without a term compares nothing: the values of the whole shard are not read for it)
    let terms = !sig.map.is_empty() || def.min_doc_count == 0;
    let of = (d as *const AggDef as usize, terms);
    let bg = match w.backgrounds.get(&of) {
        Some(bg) => bg.clone(),
        None => {
            let bg = Arc::new(background(def, ctx, terms)?);
            w.backgrounds.insert(of, bg.clone());
            bg
        }
    };
    let field = ctx.mapping.get(&def.field);
    let mut map = std::mem::take(&mut sig.map);
    // `min_doc_count: 0`: every term of the shard is a candidate, whatever documents the bucket has
    let every_term = def.min_doc_count == 0 && !bg.terms.is_empty() && !def.map;
    if let (true, Some(f)) = (every_term, field) {
        let filter = sig_filter(def, f, d)?;
        for k in &bg.terms {
            if !map.contains_key(k) && filter.as_ref().is_none_or(|f| f.accepts(k)) {
                crate::memgov::check_search("<agg>")?;
                one_more(&map, k)?;
                map.insert(k.clone(), new_bucket(d));
            }
        }
    }
    let mut list: Vec<(TKey, Bucket)> = map.into_iter().collect();
    // Elasticsearch goes through the terms of a keyword field in their order when it counts them in an
    // array by ordinal — a single bucket, no sub-aggregations, no include/exclude — or wants every term,
    // and in the order it met them otherwise
    let by_ordinal = field.is_some_and(|f| matches!(f.ty, FType::Keyword { .. } | FType::Ip))
        && !def.map
        && !w.many
        && d.subs.is_empty()
        && def.filter.is_none();
    if by_ordinal || every_term {
        list.sort_by(|a, b| cmp_key(&a.0, &b.0));
    }
    let keep = list.len().min(def.shard_size);
    let mut heap = Heap::new(|a: &(f64, usize, u64), b: &(f64, usize, u64)| a.0 < b.0);
    for (i, (k, b)) in list.iter().enumerate() {
        if b.count < def.shard_min_doc_count {
            continue;
        }
        let freq = match (&def.text, field, k) {
            (Some(_), Some(f), TKey::S(t)) => bg.of_text(ctx, f, t)?,
            _ => bg.freq.get(k).copied().unwrap_or(0),
        };
        let score = def.heuristic.score(b.count, sig.subset, freq, bg.superset)?;
        heap.insert_with_overflow((score, i, freq), keep);
    }
    let mut picked = Vec::with_capacity(heap.items.len());
    while let Some((_, i, freq)) = heap.pop() {
        picked.push((i, freq));
    }
    picked.reverse();
    let mut list: Vec<Option<(TKey, Bucket)>> = list.into_iter().map(Some).collect();
    sig.parts = vec![SigPart {
        subset: sig.subset,
        superset: bg.superset,
        mapped: field.is_some(),
        buckets: picked
            .into_iter()
            .filter_map(|(i, freq)| list[i].take().map(|(k, b)| (k, b, freq)))
            .collect(),
    }];
    Ok(())
}

// ------------------------------------------------------------------ shard result, reduce, response

/// The state a shard sends: `walk` finishes the states of the sub-aggregations of a bucket.
pub(super) fn finish_shard(_d: &AggDef, x: &XDef, s: &mut XSt, _single: bool, walk: &mut dyn FnMut(&mut [St])) {
    match (x, s) {
        (x, XSt::Buckets(map)) => {
            if let XDef::GeoGrid(def) = x {
                top_cells(map, def.shard_size);
            }
            map.values_mut().for_each(|b| walk(&mut b.subs))
        }
        (_, XSt::Sampler { bucket, .. }) => walk(&mut bucket.subs),
        (_, XSt::Sig(sig)) => {
            for part in sig.parts.iter_mut() {
                part.buckets.iter_mut().for_each(|(_, b, _)| walk(&mut b.subs));
            }
        }
        (_, XSt::Auto(auto)) => auto.buckets_mut().for_each(|b| walk(&mut b.subs)),
        (_, XSt::Vwh(v)) => v.buckets_mut().for_each(|b| walk(&mut b.subs)),
        (_, XSt::Random(b)) => walk(&mut b.subs),
        (XDef::Stats(def), XSt::Stats(st)) => xstats::finish_shard(def, st),
        (XDef::TopMetrics { sort, .. }, XSt::TopM { rows, heap, .. }) => {
            // the array as Elasticsearch holds it, sorted stably
            if !*heap {
                rows.reverse();
            }
            let desc = sort[0].desc;
            rows.sort_by(|a, b| if desc { b.key.cmp(&a.key) } else { a.key.cmp(&b.key) });
        }
        _ => {}
    }
}

pub(super) fn merge(d: &AggDef, into: &mut XSt, from: XSt) {
    match (into, from) {
        (XSt::Buckets(a), XSt::Buckets(b)) => {
            for (k, bucket) in b {
                match a.get_mut(&k) {
                    Some(mine) => merge_bucket(&d.subs, mine, bucket, true),
                    None => {
                        a.insert(k, bucket);
                    }
                }
            }
        }
        (XSt::Sampler { bucket: a, .. }, XSt::Sampler { bucket: b, .. }) => merge_bucket(&d.subs, a, b, false),
        (XSt::Sig(a), XSt::Sig(mut b)) => {
            a.reopen();
            b.reopen();
            a.parts.extend(b.parts);
        }
        (XSt::Auto(a), XSt::Auto(b)) => a.merge(b),
        (XSt::Vwh(a), XSt::Vwh(b)) => a.merge(b),
        (XSt::Random(a), XSt::Random(b)) => merge_bucket(&d.subs, a, b, false),
        (XSt::Stats(a), XSt::Stats(b)) => xstats::merge(a, b),
        (
            XSt::TopM { rows, parts, .. },
            XSt::TopM {
                rows: more,
                parts: more_parts,
                ..
            },
        ) => {
            if !rows.is_empty() {
                parts.push(std::mem::take(rows));
            }
            if !more.is_empty() {
                parts.push(more);
            }
            parts.extend(more_parts);
        }
        _ => {}
    }
}

/// Lucene's `PriorityQueue` (a binary heap with a strict `less`), whose order of equal elements the reduces
/// of Elasticsearch show in their results.
pub(super) struct Heap<T, L: Fn(&T, &T) -> bool> {
    items: Vec<T>,
    less: L,
}

impl<T, L: Fn(&T, &T) -> bool> Heap<T, L> {
    pub(super) fn new(less: L) -> Self {
        Heap {
            items: Vec::new(),
            less,
        }
    }

    pub(super) fn top(&self) -> Option<&T> {
        self.items.first()
    }

    /// Puts `item` in the place of the top.
    pub(super) fn replace_top(&mut self, item: T) {
        if self.items.is_empty() {
            self.add(item);
        } else {
            self.items[0] = item;
            self.update_top();
        }
    }

    pub(super) fn add(&mut self, item: T) {
        self.items.push(item);
        let mut i = self.items.len() - 1;
        while i > 0 {
            let parent = i.div_ceil(2) - 1;
            if !(self.less)(&self.items[i], &self.items[parent]) {
                break;
            }
            self.items.swap(i, parent);
            i = parent;
        }
    }

    /// Restores the order after the top changed.
    fn update_top(&mut self) {
        let n = self.items.len();
        let mut i = 0;
        loop {
            let (left, right) = (2 * i + 1, 2 * i + 2);
            let mut j = left;
            if right < n && (self.less)(&self.items[right], &self.items[left]) {
                j = right;
            }
            if j >= n || !(self.less)(&self.items[j], &self.items[i]) {
                return;
            }
            self.items.swap(i, j);
            i = j;
        }
    }

    pub(super) fn pop(&mut self) -> Option<T> {
        if self.items.is_empty() {
            return None;
        }
        let top = self.items.swap_remove(0);
        self.update_top();
        Some(top)
    }

    /// Adds `item` to a queue that holds at most `max`: once full, it replaces the top if the top is less.
    fn insert_with_overflow(&mut self, item: T, max: usize) {
        if self.items.len() < max {
            self.add(item);
        } else if !self.items.is_empty() && (self.less)(&self.items[0], &item) {
            self.items[0] = item;
            self.update_top();
        }
    }
}

pub(super) fn finalize(d: &AggDef, s: &mut XSt) {
    match s {
        XSt::Buckets(map) => map.values_mut().for_each(|b| finalize_subs(&d.subs, &mut b.subs)),
        XSt::Sampler { bucket, .. } => finalize_subs(&d.subs, &mut bucket.subs),
        XSt::Sig(sig) => {
            // the shards that map the field, in order: sizes add up, and so do the buckets and background
            // frequencies of a term, over the shards that sent the term
            // (one that was reduced before stays as it is)
            if sig.parts.is_empty() {
                return;
            }
            let parts: Vec<SigPart> = std::mem::take(&mut sig.parts)
                .into_iter()
                .filter(|p| p.mapped)
                .collect();
            sig.subset = parts.iter().map(|p| p.subset).sum();
            sig.superset = parts.iter().map(|p| p.superset).sum();
            sig.first_len = parts.first().map_or(0, |p| p.buckets.len());
            let mut at: HashMap<TKey, usize> = HashMap::new();
            for part in parts {
                for (k, b, freq) in part.buckets {
                    match at.get(&k) {
                        Some(i) => {
                            merge_bucket(&d.subs, &mut sig.merged[*i].1, b, true);
                            sig.merged[*i].2 += freq;
                        }
                        None => {
                            at.insert(k.clone(), sig.merged.len());
                            sig.merged.push((k, b, freq));
                        }
                    }
                }
            }
            for (_, b, _) in sig.merged.iter_mut() {
                finalize_subs(&d.subs, &mut b.subs);
            }
        }
        XSt::Auto(auto) => {
            let Kind::X(x) = &d.kind else { return };
            let XDef::AutoDate(def) = &**x else { return };
            auto.reduce(d, def);
        }
        XSt::Vwh(v) => {
            let Kind::X(x) = &d.kind else { return };
            let XDef::Vwh(def) = &**x else { return };
            v.reduce(d, def);
        }
        XSt::Random(bucket) => finalize_subs(&d.subs, &mut bucket.subs),
        XSt::Stats(_) => {}
        XSt::TopM { rows, parts, .. } => {
            let Kind::X(x) = &d.kind else { return };
            let XDef::TopMetrics { sort, size, .. } = &**x else {
                return;
            };
            if parts.is_empty() {
                return;
            }
            // the sorted lists of the shards are merged through a queue of their heads
            let desc = sort[0].desc;
            let lists = std::mem::take(parts);
            let mut heap = Heap::new(|a: &(usize, usize), b: &(usize, usize)| {
                let o = lists[a.0][a.1].key.cmp(&lists[b.0][b.1].key);
                if desc {
                    o.is_gt()
                } else {
                    o.is_lt()
                }
            });
            for (i, l) in lists.iter().enumerate() {
                if !l.is_empty() {
                    heap.add((i, 0));
                }
            }
            let mut picked = Vec::new();
            while picked.len() < *size && !heap.items.is_empty() {
                let (list, at) = heap.items[0];
                picked.push((list, at));
                if at + 1 < lists[list].len() {
                    heap.items[0] = (list, at + 1);
                    heap.update_top();
                } else {
                    heap.pop();
                }
            }
            drop(heap);
            *rows = picked.into_iter().map(|(l, i)| lists[l][i].clone()).collect();
        }
    }
}

/// The value a path through a `top_metrics` names: the metric of its first row.
pub(super) fn metric_value(x: &XDef, s: &XSt, sub: Option<&str>) -> Option<f64> {
    let (metrics, rows) = match (x, s) {
        (XDef::TopMetrics { metrics, .. }, XSt::TopM { rows, .. }) => (metrics, rows),
        (XDef::Stats(def), XSt::Stats(st)) => return xstats::rate_value(def, st),
        _ => return None,
    };
    let at = metrics.iter().position(|m| Some(m.as_str()) == sub)?;
    match rows.first()?.vals.get(at)? {
        TmVal::I(i) => Some(*i as f64),
        TmVal::F(f) => Some(*f),
        _ => None,
    }
}

/// The key of a terms-like bucket as the response prints it.
fn key_into(o: &mut Map<String, J>, k: &TKey, fty: Option<&FType>, format: Option<&str>) {
    match (k, fty) {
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
            o.insert("key_as_string".into(), J::String((*i != 0).to_string()));
        }
        (TKey::I(i), _) => {
            o.insert("key".into(), json!(i));
        }
        (TKey::F(f), _) => {
            o.insert("key".into(), num_json(f64::from_bits(*f)));
        }
    }
}

pub(super) fn render(d: &AggDef, x: &XDef, s: XSt, cx: &RenderCx<'_>) -> EsResult<J> {
    let ty = |f: &str| cx.types.get(f);
    Ok(match (x, s) {
        (XDef::Stats(def @ xstats::SDef::Scripted(_)), XSt::Stats(st)) => xstats::render_scripted(def, st)?,
        (XDef::Stats(def), XSt::Stats(st)) => {
            if let xstats::SSt::Matrix(run) = &st {
                run.checked(&d.name)?;
            }
            xstats::render(def, st, cx.span.get())
        }
        (
            XDef::RareTerms {
                field, max_doc_count, ..
            },
            XSt::Buckets(map),
        ) => {
            let mut list: Vec<(TKey, Bucket)> = map.into_iter().filter(|(_, b)| b.count <= *max_doc_count).collect();
            list.sort_by(|a, b| a.1.count.cmp(&b.1.count).then_with(|| cmp_key(&a.0, &b.0)));
            cx.budget.add(list.len())?;
            let fty = ty(field);
            let format = date_format(d.format.as_deref(), fty);
            let mut out = Vec::with_capacity(list.len());
            for (k, b) in list {
                let mut o = Map::new();
                key_into(&mut o, &k, fty, format);
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            json!({ "buckets": out })
        }
        (XDef::GeoDistance(def), XSt::Buckets(mut map)) => {
            cx.budget.add(def.ranges.len())?;
            let mut out = Vec::with_capacity(def.ranges.len());
            for (i, (key, from, to)) in def.ranges.iter().enumerate() {
                let b = map.swap_remove(&TKey::I(i as i64)).unwrap_or_else(|| new_bucket(d));
                let key = key.clone().unwrap_or_else(|| {
                    let low = if *from == 0.0 { "*".into() } else { fmt_num(*from) };
                    format!("{low}-{}", to.map_or("*".into(), fmt_num))
                });
                let mut o = Map::new();
                if !def.keyed {
                    o.insert("key".into(), J::String(key.clone()));
                }
                o.insert("from".into(), json!(from));
                if let Some(to) = to {
                    o.insert("to".into(), json!(to));
                }
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push((key, o));
            }
            crate::util::object([("buckets", super::named_buckets(d, out, def.keyed)?)])
        }
        (XDef::GeoGrid(def), XSt::Buckets(mut map)) => {
            top_cells(&mut map, def.size);
            cx.budget.add(map.len())?;
            let mut out = Vec::with_capacity(map.len());
            for (k, b) in map {
                let TKey::I(cell) = k else { continue };
                let mut o = Map::new();
                o.insert("key".into(), J::String(def.key(cell)));
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            json!({ "buckets": out })
        }
        (XDef::AutoDate(def), XSt::Auto(auto)) => {
            let fty = ty(&def.field);
            let format = date_format(d.format.as_deref(), fty);
            let zone = def.zone();
            if auto.too_many {
                return Err(crate::query::limits::too_many_buckets(cx.budget.max));
            }
            let (buckets, interval) = auto.take(def);
            cx.budget.add(buckets.len())?;
            let mut out = Vec::with_capacity(buckets.len());
            for (k, b) in buckets {
                let instant = def.instant(k);
                let mut o = Map::new();
                // (a histogram over numbers prints its keys as numbers only)
                if matches!(fty, Some(FType::Date { .. })) {
                    let text = if format.is_none() && zone.is_utc() {
                        date_text(None, instant)
                    } else {
                        crate::datemath::format_date(format, instant, zone)
                    };
                    o.insert("key_as_string".into(), J::String(text));
                } else if matches!(fty, Some(FType::Boolean)) {
                    o.insert("key_as_string".into(), J::String((instant != 0).to_string()));
                }
                o.insert("key".into(), json!(instant));
                o.insert("doc_count".into(), json!(b.count));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            json!({"buckets": out, "interval": interval})
        }
        (XDef::Vwh(_), XSt::Vwh(v)) => {
            let buckets = v.take();
            cx.budget.add(buckets.len())?;
            let format = d.format.as_deref().and_then(|f| crate::decfmt::DecFmt::parse(f).ok());
            let mut out = Vec::with_capacity(buckets.len());
            for b in buckets {
                out.push(b.render(d, format.as_ref(), cx)?);
            }
            apply_pipelines(&d.subs, &mut out)?;
            json!({ "buckets": out })
        }
        (XDef::Random(def), XSt::Random(mut bucket)) => {
            let mut o = Map::new();
            o.insert("seed".into(), json!(def.seed));
            if let Some(s) = def.shard_seed {
                o.insert("shard_seed".into(), json!(s));
            }
            o.insert("probability".into(), crate::util_fmt::double_json(def.p));
            o.insert("doc_count".into(), json!(bucket.count));
            match def.sampled() {
                Some(p) => {
                    rsampler::scale_states(&d.subs, &mut bucket.subs, p);
                    let mut subs = Map::new();
                    sampled(Some(p), || render_subs(d, bucket.subs, cx, &mut subs))?;
                    rsampler::scale_rendered(&d.subs, &mut subs, p);
                    o.extend(subs);
                }
                None => render_subs(d, bucket.subs, cx, &mut o)?,
            }
            J::Object(o)
        }
        (XDef::SigTerms(def), XSt::Sig(sig)) => {
            let Some(fty) = ty(&def.field) else {
                return Ok(json!({ "buckets": [] }));
            };
            let format = date_format(d.format.as_deref(), Some(fty));
            // Elasticsearch keeps the terms of the shards in a hash table keyed by their text and takes
            // the best `size` from it through a queue: among terms of equal score, the order of the table
            // decides
            let names: Vec<String> = sig
                .merged
                .iter()
                .map(|(k, ..)| match (k, fty) {
                    (TKey::S(s), FType::Ip) => crate::ip::key_text(s),
                    (TKey::S(s), FType::Version) => crate::version::text(s),
                    (TKey::S(s), _) => s.to_string(),
                    (TKey::I(i), FType::Date { .. }) => date_text(format, *i),
                    (TKey::I(i), FType::Boolean) => (*i != 0).to_string(),
                    (TKey::I(i), _) => i.to_string(),
                    (TKey::F(f), _) => f64::from_bits(*f).to_string(),
                })
                .collect();
            let names: Vec<&str> = names.iter().map(|n| n.as_str()).collect();
            let keep = def.size.min(sig.merged.len());
            let mut heap = Heap::new(|a: &(f64, usize), b: &(f64, usize)| a.0 < b.0);
            for i in sig::paged_map_order(&names, sig.first_len) {
                let (_, b, freq) = &sig.merged[i];
                let score = def.heuristic.score(b.count, sig.subset, *freq, sig.superset)?;
                if score > 0.0 && b.count >= def.min_doc_count {
                    heap.insert_with_overflow((score, i), keep);
                }
            }
            let mut picked = Vec::with_capacity(heap.items.len());
            while let Some(x) = heap.pop() {
                picked.push(x);
            }
            picked.reverse();
            cx.budget.add(picked.len())?;
            let mut merged: Vec<Option<(TKey, Bucket, u64)>> = sig.merged.into_iter().map(Some).collect();
            let mut out = Vec::with_capacity(picked.len());
            for (score, i) in picked {
                let Some((k, b, freq)) = merged[i].take() else { continue };
                let mut o = Map::new();
                key_into(&mut o, &k, Some(fty), format);
                if let (TKey::I(i), FType::Boolean) = (&k, fty) {
                    // (the one place a boolean key is printed as a boolean)
                    o.insert("key_as_string".into(), J::Bool(*i != 0));
                }
                o.insert("doc_count".into(), json!(b.count));
                o.insert("score".into(), num_json(score));
                o.insert("bg_count".into(), json!(freq));
                render_subs(d, b.subs, cx, &mut o)?;
                out.push(o);
            }
            apply_pipelines(&d.subs, &mut out)?;
            json!({"doc_count": sig.subset, "bg_count": sig.superset, "buckets": out})
        }
        (XDef::Sampler { diverse, .. }, XSt::Sampler { bucket, .. }) => {
            let mut o = Map::new();
            o.insert("doc_count".into(), json!(bucket.count));
            // a sample by a field no index maps has no sub-aggregations
            if diverse.as_ref().is_some_and(|d| ty(&d.field).is_none()) {
                return Ok(J::Object(o));
            }
            render_subs(d, bucket.subs, cx, &mut o)?;
            J::Object(o)
        }
        (XDef::TopMetrics { metrics, sort, .. }, XSt::TopM { rows, .. }) => {
            let sort_ty = match &sort[0].field {
                SortField::Field(f) => ty(f),
                _ => None,
            };
            let long_text = |i: i64, fty: Option<&FType>| match fty {
                Some(FType::Date { .. }) => J::String(date_text(date_format(None, fty), i)),
                Some(FType::Boolean) => J::String((i != 0).to_string()),
                _ => json!(i),
            };
            let top: Vec<J> = rows
                .into_iter()
                .map(|r| {
                    let key = match r.key {
                        TmKey::I(i) => long_text(i, sort_ty),
                        TmKey::F(f) => num_json(f),
                    };
                    let vals: Map<String, J> = metrics
                        .iter()
                        .zip(r.vals)
                        .map(|(name, v)| {
                            let j = match v {
                                TmVal::Null => J::Null,
                                TmVal::I(i) => long_text(i, ty(name)),
                                TmVal::F(f) => num_json(f),
                                TmVal::S(s) => J::String(s.to_string()),
                            };
                            (name.clone(), j)
                        })
                        .collect();
                    json!({"sort": [key], "metrics": vals})
                })
                .collect();
            json!({ "top": top })
        }
        _ => J::Null,
    })
}
