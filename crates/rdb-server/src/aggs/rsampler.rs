//! `random_sampler`: a single bucket of the documents of the query, all of them at `probability` 1.0, else a
//! random sample drawn as Elasticsearch 9.5.7 draws it (`RandomSamplerAggregator`, `RandomSamplingQuery`,
//! `FastGeometric`): per segment, a `SplittableRandom` seeded with `BitMixer.mix(hash ^ seed)` feeds a geometric
//! distribution of gaps between the sampled rows (`hash`: `shard_seed`, else the shard's random seed, which
//! Elasticsearch takes from the hash of its shard id and so of the index's UUID). After the reduce, the
//! sub-aggregations are scaled up by the probability (`finalizeSampling` of each aggregation).
//!
//! The sample equals Elasticsearch's only when the seed of the shard is the same (`shard_seed` given) and the
//! shard holds the same segments with the same rows (deleted ones included) in the same order.
use super::*;

#[derive(Debug)]
pub struct RsDef {
    /// `probability`, 0.0 when not given (refused when the shard builds the aggregation)
    pub p: f64,
    pub seed: i32,
    pub shard_seed: Option<i32>,
}

/// `[random_sampler] failed to parse field [key]`, caused by the setter's refusal `why`.
fn field_error(key: &str, why: String) -> EsError {
    let mut e = EsError::x_content(format!("[{{pos}}] [random_sampler] failed to parse field [{key}]"));
    e.extra = vec![(
        "caused_by".into(),
        json!({"type": "illegal_argument_exception", "reason": why}),
    )];
    e.at_value(key)
}

/// A seed Elasticsearch would draw (`Randomness.get().nextInt()`) when the request gives none.
pub(crate) fn random_seed() -> i32 {
    use std::hash::{BuildHasher, Hasher};
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    h.write_u64(nanos);
    h.finish() as i32
}

impl RsDef {
    /// The parser of `RandomSamplerAggregationBuilder`: `probability` (a double), `seed` and `shard_seed`
    /// (ints); the setter of the probability refuses what is not in (0, 0.5] or exactly 1.0.
    pub fn parse(v: &J) -> EsResult<RsDef> {
        const KIND: &str = "random_sampler";
        let mut def = RsDef {
            p: 0.0,
            seed: random_seed(),
            shard_seed: None,
        };
        let Some(o) = v.as_object() else {
            return Ok(def);
        };
        for (k, x) in o {
            let bad = || EsError::x_content(format!("[{{pos}}] [{KIND}] failed to parse field [{k}]")).at_value(k);
            match k.as_str() {
                "probability" => {
                    let p = match x {
                        J::Number(n) => n.as_f64().ok_or_else(bad)?,
                        J::String(s) => super::params::number_text(s).map_err(|e| super::params::failed(KIND, k, e))?,
                        _ => return Err(bad()),
                    };
                    let shown = crate::util_fmt::java_double_string(p);
                    if p <= 0.0 {
                        return Err(field_error(
                            k,
                            format!("[probability] must be greater than 0.0, was [{shown}]"),
                        ));
                    }
                    if p > 0.5 && p != 1.0 {
                        return Err(field_error(
                            k,
                            format!("[probability] must be between 0.0 and 0.5 or exactly 1.0, was [{shown}]"),
                        ));
                    }
                    def.p = p;
                }
                "seed" | "shard_seed" => {
                    let n = java_int(x).ok_or_else(bad)?;
                    if k == "seed" {
                        def.seed = n;
                    } else {
                        def.shard_seed = Some(n);
                    }
                }
                _ => return Err(EsError::x_content(format!("[{{pos}}] [{KIND}] unknown field [{k}]")).at_key(k)),
            }
        }
        Ok(def)
    }

    /// The probability as `SamplingContext` uses it: sampled below 1.0.
    pub fn sampled(&self) -> Option<f64> {
        (self.p < 1.0).then_some(self.p)
    }

    /// The rows of a segment of `max_doc` rows the sampling query matches.
    pub fn sample(&self, hash: i32, max_doc: u32) -> RoaringBitmap {
        let mut out = RoaringBitmap::new();
        let mut rng = SplittableRandom::new(mix32(hash ^ self.seed) as i64);
        let mut geo = FastGeometric::new(self.p);
        // `RandomSamplingIterator.nextDoc`: the gaps add up from -1
        let mut doc: i32 = -1;
        loop {
            // (an `int` that wraps, as in Java: a gap past the largest one ends the walk)
            crate::util::paced(1);
            doc = doc.wrapping_add(geo.next(&mut || rng.next_int()));
            if doc < 0 || doc as u32 >= max_doc {
                break;
            }
            out.insert(doc as u32);
        }
        out
    }
}

/// An `int` field of an object parser: whole numbers, numbers with a fraction (truncated), numeric strings.
fn java_int(v: &J) -> Option<i32> {
    let f = match v {
        J::Number(n) => match n.as_i64() {
            Some(i) => return i32::try_from(i).ok(),
            None => n.as_f64()?,
        },
        J::String(s) => s.trim().parse::<f64>().ok()?,
        _ => return None,
    };
    (f.is_finite() && f >= i32::MIN as f64 && f <= i32::MAX as f64).then_some(f as i32)
}

/// HPPC's `BitMixer.mix(int)` (MurmurHash3's finalizer).
fn mix32(k: i32) -> i32 {
    let mut k = k as u32;
    k = (k ^ (k >> 16)).wrapping_mul(0x85eb_ca6b);
    k = (k ^ (k >> 13)).wrapping_mul(0xc2b2_ae35);
    (k ^ (k >> 16)) as i32
}

/// `java.util.SplittableRandom`, as far as `nextInt()` goes.
struct SplittableRandom {
    seed: u64,
}

impl SplittableRandom {
    const GOLDEN_GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;

    fn new(seed: i64) -> Self {
        SplittableRandom { seed: seed as u64 }
    }

    fn next_int(&mut self) -> i32 {
        self.seed = self.seed.wrapping_add(Self::GOLDEN_GAMMA);
        let mut z = self.seed;
        z = (z ^ (z >> 33)).wrapping_mul(0x62a9_d9ed_7997_05f5);
        ((z ^ (z >> 28)).wrapping_mul(0xcb24_d0a5_c88c_35b3) >> 32) as i32
    }
}

const BITS: u32 = 13;
const SHIFT: u32 = 23 - BITS;
const BIASES: [f32; 3] = [
    -0.49294917f32 / 256.0f32,
    4.750151f32 / 65536.0f32,
    31.557305f32 / 4294967296.0f32,
];
const PERMITTED_BITS_PER_SAMPLE: [i32; 3] = [8, 16, 32];
const PERMITTED_SAMPLE_RANGES: [f32; 3] = [256.0, 65536.0, 4294967296.0];

/// `FastGeometric.LOOKUP_TABLE_FOR_FAST_LOG_2`.
fn log_table() -> &'static [f32] {
    static TABLE: rdb_common::sync::OnceLock<Vec<f32>> = rdb_common::sync::OnceLock::new();
    TABLE.get_or_init(|| {
        let len = 1usize << (BITS + 1);
        let dx: u32 = 1 << SHIFT;
        let mut x: u32 = 0x3F80_0000 + dx / 2;
        let log2 = 2.0f64.ln() as f32;
        let mut t = Vec::with_capacity(len);
        for _ in 0..len {
            t.push(((f32::from_bits(x) as f64).ln() as f32) / log2);
            x = x.wrapping_add(dx);
        }
        t
    })
}

fn fast_log2(x: f32) -> f32 {
    let bits = x.to_bits();
    let log2x = ((bits >> 23) & 0xFF) as i32 - 127;
    let mantissa = bits & 0x7F_FFFF;
    log_table()[(mantissa >> SHIFT) as usize] + log2x as f32
}

/// `FastGeometric`: samples of a geometric distribution from a stream of random ints.
struct FastGeometric {
    current: usize,
    samples: Vec<i32>,
    norm: f32,
    rng_range: f32,
    log2_rng_range: f32,
    bias: f32,
    mask: u32,
    bits_per_sample: u32,
    need: usize,
}

impl FastGeometric {
    fn new(p: f64) -> Self {
        let bits = (1.5 * ((0.01f64.ln() / (1.0 - p).ln()) - 1.0).ln() / 2.0f64.ln()) as i32;
        let pos = match PERMITTED_BITS_PER_SAMPLE.binary_search(&bits) {
            Ok(i) => i,
            Err(i) => i.min(PERMITTED_BITS_PER_SAMPLE.len() - 1),
        };
        let bits_per_sample = PERMITTED_BITS_PER_SAMPLE[pos] as u32;
        let need = (32 / bits_per_sample) as usize;
        // `Integer.MAX_VALUE >>> (32 - bitsPerSample - 1)` (a shift by -1 is a shift by 31)
        let mask = (i32::MAX as u32) >> ((32 - bits_per_sample as i32 - 1) & 31);
        FastGeometric {
            current: need - 1,
            samples: vec![0; need],
            norm: (2.0f64.ln() / (1.0 - p).ln()) as f32,
            rng_range: PERMITTED_SAMPLE_RANGES[pos],
            log2_rng_range: fast_log2(PERMITTED_SAMPLE_RANGES[pos]),
            bias: BIASES[pos],
            mask,
            bits_per_sample,
            need,
        }
    }

    fn next(&mut self, rng: &mut dyn FnMut() -> i32) -> i32 {
        self.current += 1;
        if self.current == self.need {
            self.generate(rng());
            self.current = 0;
        }
        self.samples[self.current].wrapping_add(1)
    }

    fn generate(&mut self, rn: i32) {
        if self.need == 1 {
            let u = 0.5f32 * self.rng_range + rn as f32 + 0.5f32;
            self.samples[0] = (self.norm * (fast_log2(u) - self.log2_rng_range)) as i32;
        } else {
            let mut shift = self.bits_per_sample;
            let mut i = 0;
            while shift <= 32 {
                // (Java masks the shift distance of an int to five bits: 32 is 0)
                let u = (((rn as u32) >> (shift & 31)) & self.mask) as f32 + 0.5f32;
                self.samples[i] = (self.norm * (fast_log2(u) - self.log2_rng_range + self.bias)) as i32;
                i += 1;
                shift += self.bits_per_sample;
            }
        }
    }
}

/// The random seed of a shard in Elasticsearch: `ShardId.hashCode()`, from the index name, its UUID and the
/// shard number. (The UUIDs of two servers differ, so the samples do too unless `shard_seed` is given.)
pub fn shard_random_seed(ctx: &ShardCtx<'_>) -> i32 {
    let index = xstats::java_string_hash(&ctx.index.name)
        .wrapping_mul(31)
        .wrapping_add(xstats::java_string_hash(&ctx.index.uuid));
    index.wrapping_mul(31).wrapping_add(ctx.shard as i32)
}

/// The type of an aggregation as Elasticsearch names it in its messages, and whether it can be sampled
/// (`AggregationBuilder.supportsSampling`).
pub(super) fn sampling_type(d: &AggDef) -> (&'static str, bool) {
    match &d.kind {
        Kind::Metric { .. }
        | Kind::Terms { .. }
        | Kind::Cardinality { .. }
        | Kind::Histogram { .. }
        | Kind::ExtStats { .. }
        | Kind::Range { .. }
        | Kind::IpRange { .. }
        | Kind::Composite { .. } => (agg_name(d), true),
        Kind::Missing { .. } => ("missing", false),
        Kind::IpPrefix { .. } => ("ip_prefix", false),
        Kind::TimeSeries { .. } => ("time_series", false),
        Kind::Percentiles { shape, ranks, .. } => (
            match shape {
                PctShape::Mad => "median_absolute_deviation",
                PctShape::Boxplot => "boxplot",
                _ if *ranks => "percentile_ranks",
                _ => "percentiles",
            },
            !matches!(shape, PctShape::Boxplot),
        ),
        Kind::Filter(_) => ("filter", true),
        Kind::Filters { adjacency: Some(_), .. } => ("adjacency_matrix", true),
        Kind::Filters { .. } => ("filters", true),
        Kind::TopHits { .. } => ("top_hits", true),
        Kind::MultiTerms { .. } => ("multi_terms", true),
        Kind::Nums { op, .. } => match op {
            NumsOp::WeightedAvg => ("weighted_avg", true),
            NumsOp::GeoBounds => ("geo_bounds", true),
            NumsOp::GeoCentroid => ("geo_centroid", true),
            NumsOp::TTest(..) => ("t_test", true),
            #[allow(unreachable_patterns)]
            _ => ("this", false),
        },
        Kind::Global(_) => ("global", false),
        Kind::Nested { .. } => ("nested", false),
        Kind::ReverseNested { .. } => ("reverse_nested", false),
        Kind::X(x) => match &**x {
            ext::XDef::RareTerms { .. } => ("rare_terms", true),
            ext::XDef::TopMetrics { .. } => ("top_metrics", true),
            ext::XDef::Sampler { diverse: None, .. } => ("sampler", false),
            ext::XDef::Sampler { .. } => ("diversified_sampler", false),
            ext::XDef::SigTerms(_) => (x.type_name(), true),
            ext::XDef::AutoDate(_) => ("auto_date_histogram", true),
            ext::XDef::GeoDistance(_) => ("geo_distance", true),
            ext::XDef::GeoGrid(_) => (x.type_name(), true),
            ext::XDef::Stats(s) => (s.type_name(), s.type_name() != "string_stats"),
            ext::XDef::Vwh(_) => ("variable_width_histogram", false),
            ext::XDef::Random(_) => ("random_sampler", false),
        },
        // pipelines are not among the aggregations a sampler checks
        Kind::Pipe(_) | Kind::BucketScript { .. } | Kind::BucketSort { .. } => ("", true),
    }
}

/// What `RandomSamplerAggregationBuilder.doBuild` refuses, for a `random_sampler` (`parent`: it is below
/// another aggregation).
pub fn check(d: &AggDef, parent: bool) -> EsResult<()> {
    let Kind::X(x) = &d.kind else { return Ok(()) };
    let ext::XDef::Random(def) = &**x else { return Ok(()) };
    let name = &d.name;
    if parent {
        return Err(EsError::illegal(format!(
            "[random_sampler] aggregation [{name}] cannot have a parent aggregation"
        )));
    }
    // (pipelines do not count)
    if d.subs.iter().all(|s| is_pipeline(&s.kind)) {
        return Err(EsError::illegal(format!(
            "[random_sampler] aggregation [{name}] must have sub-aggregations"
        )));
    }
    if def.p == 0.0 {
        return Err(EsError::illegal(format!(
            "[random_sampler] aggregation [{name}] must have [probability] set"
        )));
    }
    fn walk(subs: &[AggDef], name: &str) -> EsResult<()> {
        for s in subs.iter().filter(|s| !is_pipeline(&s.kind)) {
            let (ty, ok) = sampling_type(s);
            if !ok {
                return Err(EsError::illegal(format!(
                    "[random_sampler] aggregation [{name}] does not support sampling [{ty}] aggregation [{}]",
                    s.name
                )));
            }
            walk(&s.subs, name)?;
        }
        Ok(())
    }
    walk(&d.subs, name)
}

/// Whether the collector of an aggregation does nothing on this shard (Elasticsearch's `NO_OP_COLLECTOR`):
/// an aggregation of the values of a field the index does not map, without `missing`.
fn no_op(d: &AggDef, ctx: &ShardCtx<'_>) -> bool {
    let unmapped = |f: &str| ctx.mapping.get(f).is_none() && ctx.runtime_field(f).is_none();
    match &d.kind {
        Kind::Metric { field, missing, .. } | Kind::Terms { field, missing, .. } => {
            missing.is_none() && unmapped(field)
        }
        Kind::Cardinality { field, missing, .. } => missing.is_none() && unmapped(field),
        Kind::ExtStats { field, missing, .. } | Kind::Percentiles { field, missing, .. } => {
            missing.is_none() && unmapped(field)
        }
        Kind::Histogram { field, missing, .. } | Kind::Range { field, missing, .. } => {
            missing.is_none() && unmapped(field)
        }
        Kind::IpRange { field, missing, .. } => missing.is_none() && unmapped(field),
        // (one of two fields collects as long as the other is there)
        Kind::Nums {
            op: NumsOp::GeoBounds | NumsOp::GeoCentroid,
            fields,
            ..
        } => fields.iter().all(|f| unmapped(f)),
        Kind::X(x) => match &**x {
            ext::XDef::RareTerms { field, missing, .. } => missing.is_none() && unmapped(field),
            ext::XDef::SigTerms(_) | ext::XDef::GeoDistance(_) | ext::XDef::GeoGrid(_) => {
                x.fields().into_iter().all(unmapped)
            }
            ext::XDef::AutoDate(def) => def.missing.is_none() && unmapped(&def.field),
            _ => false,
        },
        Kind::Pipe(_) | Kind::BucketScript { .. } | Kind::BucketSort { .. } => true,
        _ => false,
    }
}

/// `sub.isNoop()` of `RandomSamplerAggregator.getLeafCollector`: every sub-aggregation collects nothing,
/// and so the sampler counts nothing either.
pub fn subs_no_op(subs: &[AggDef], ctx: &ShardCtx<'_>) -> bool {
    subs.iter().all(|s| no_op(s, ctx))
}

/// `SamplingContext.scaleUp(long)`: `Math.round(value * (1.0 / p))`.
pub fn scale_long(v: i64, p: f64) -> i64 {
    let x = v as f64 * (1.0 / p);
    // (`Math.round`: the nearest long, halves up)
    let f = x.floor();
    (if x - f >= 0.5 { f + 1.0 } else { f }) as i64
}

/// `finalizeSampling` of the metrics of a tree, on their states before they are rendered: counts and sums
/// are scaled up; averages, extremes, cardinalities, percentiles and hits are left as they are. (The doc
/// counts of the buckets are scaled in the rendered response: [`scale_rendered`].)
pub fn scale_states(defs: &[AggDef], states: &mut [St], p: f64) {
    for (d, s) in defs.iter().zip(states.iter_mut()) {
        scale_state(d, s, p);
    }
}

fn scale_state(d: &AggDef, s: &mut St, p: f64) {
    let subs = |b: &mut Bucket| scale_states(&d.subs, &mut b.subs, p);
    match (&d.kind, s) {
        (Kind::Metric { kind, .. }, St::Met(m)) => match kind {
            MetricKind::Sum => {
                m.sum.value /= p;
                m.sum.delta = 0.0;
            }
            MetricKind::ValueCount => m.count = scale_long(m.count as i64, p) as u64,
            MetricKind::Stats => {
                m.count = scale_long(m.count as i64, p) as u64;
                m.sum.value /= p;
                m.sum.delta = 0.0;
            }
            _ => {}
        },
        (Kind::ExtStats { .. }, St::Ext(m)) => {
            m.count = scale_long(m.count as i64, p) as u64;
            m.sum.value /= p;
            m.sum.delta = 0.0;
            m.sum_sq.value /= p;
            m.sum_sq.delta = 0.0;
        }
        (_, St::Terms { buckets, .. }) => buckets.values_mut().for_each(subs),
        (_, St::One(b)) | (_, St::Rev(b, _)) => subs(b),
        (_, St::Many(bs)) => bs.iter_mut().for_each(subs),
        (_, St::Hist(h, parts)) => {
            h.values_mut().for_each(subs);
            parts.iter_mut().flat_map(|p| p.iter_mut()).for_each(|(_, b)| subs(b));
        }
        (_, St::Comp(map, _)) | (_, St::MTerms(map, ..)) => map.values_mut().for_each(subs),
        (Kind::X(x), St::X(st)) => match (&**x, &mut **st) {
            // `rate`: its sum (`scaleUp(double)`)
            (ext::XDef::Stats(_), ext::XSt::Stats(xstats::SSt::Rate { sum })) => {
                sum.value /= p;
                sum.delta = 0.0;
            }
            (_, ext::XSt::Buckets(map)) => map.values_mut().for_each(subs),
            (_, ext::XSt::Auto(auto)) => auto.buckets_mut().for_each(subs),
            (_, ext::XSt::Sig(sig)) => sig.buckets_mut().for_each(subs),
            _ => {}
        },
        _ => {}
    }
}

/// `finalizeSampling` of the bucket aggregations of a tree, on the rendered response `o` holding them: the
/// doc counts of their buckets and the counts of terms aggregations, then the same below every bucket.
pub fn scale_rendered(defs: &[AggDef], o: &mut Map<String, J>, p: f64) {
    for d in defs.iter().filter(|d| !is_pipeline(&d.kind)) {
        if let Some(j) = o.get_mut(&d.name) {
            scale_json(d, j, p);
        }
    }
}

/// The doc count of a rendered bucket and all counts below it.
pub fn scale_bucket(defs: &[AggDef], b: &mut Map<String, J>, p: f64) {
    if let Some(n) = b.get("doc_count").and_then(|v| v.as_i64()) {
        b.insert("doc_count".into(), json!(scale_long(n, p)));
    }
    scale_rendered(defs, b, p);
}

fn scale_json(d: &AggDef, j: &mut J, p: f64) {
    let scale = |v: &mut J| {
        if let Some(n) = v.as_i64() {
            *v = json!(scale_long(n, p));
        }
    };
    let Some(o) = j.as_object_mut() else { return };
    let sig = matches!(&d.kind, Kind::X(x) if matches!(**x, ext::XDef::SigTerms(_)));
    match &d.kind {
        Kind::Filter(_) => {
            if let Some(v) = o.get_mut("doc_count") {
                scale(v);
            }
            scale_rendered(&d.subs, o, p);
            return;
        }
        Kind::Terms { .. } | Kind::MultiTerms { .. } => {
            for k in ["doc_count_error_upper_bound", "sum_other_doc_count"] {
                if let Some(v) = o.get_mut(k) {
                    scale(v);
                }
            }
        }
        // (its statistics are computed first, then the counts are scaled: `MatrixStatsResults`)
        Kind::X(x) if x.type_name() == "matrix_stats" => {
            if let Some(v) = o.get_mut("doc_count") {
                scale(v);
            }
            let fields = o.get_mut("fields").and_then(|f| f.as_array_mut());
            for f in fields.into_iter().flatten() {
                if let Some(v) = f.get_mut("count") {
                    scale(v);
                }
            }
            return;
        }
        Kind::Histogram { .. }
        | Kind::Range { .. }
        | Kind::IpRange { .. }
        | Kind::Filters { .. }
        | Kind::Composite { .. }
        | Kind::X(_) => {
            if sig {
                for k in ["doc_count", "bg_count"] {
                    if let Some(v) = o.get_mut(k) {
                        scale(v);
                    }
                }
            }
        }
        // (the centroid stays, its count is scaled: `InternalCentroid`)
        Kind::Nums {
            op: NumsOp::GeoCentroid,
            ..
        } => {
            if let Some(v) = o.get_mut("count") {
                scale(v);
            }
            return;
        }
        // metrics: scaled on their states
        _ => return,
    }
    let mut each = |b: &mut J| {
        if let Some(b) = b.as_object_mut() {
            for k in ["doc_count", "bg_count", "doc_count_error_upper_bound"] {
                if k == "bg_count" && !sig {
                    continue;
                }
                if let Some(v) = b.get_mut(k) {
                    scale(v);
                }
            }
            scale_rendered(&d.subs, b, p);
        }
    };
    match o.get_mut("buckets") {
        Some(J::Array(a)) => a.iter_mut().for_each(&mut each),
        Some(J::Object(m)) => m.values_mut().for_each(&mut each),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_random_streams() {
        // `new SplittableRandom(0).nextInt()` and HPPC's `BitMixer.mix(1)`
        let mut r = SplittableRandom::new(0);
        let first = r.next_int();
        let mut z: u64 = 0x9e37_79b9_7f4a_7c15;
        z = (z ^ (z >> 33)).wrapping_mul(0x62a9_d9ed_7997_05f5);
        assert_eq!(
            first,
            ((z ^ (z >> 28)).wrapping_mul(0xcb24_d0a5_c88c_35b3) >> 32) as i32
        );
        assert_eq!(mix32(0), 0);
        assert_ne!(mix32(1), 1);
    }

    #[test]
    fn tiny_probabilities_end_at_once() {
        for p in [1e-8, 1e-10, 1e-17, 1e-300, f64::MIN_POSITIVE] {
            for seed in 0..200 {
                let def = RsDef {
                    p,
                    seed,
                    shard_seed: None,
                };
                assert!(def.sample(1, u32::MAX >> 1).len() < 200, "{p}");
            }
        }
    }

    #[test]
    fn geometric_gaps_average_one_over_p() {
        for p in [0.5, 0.1, 0.01, 0.001] {
            let def = RsDef {
                p,
                seed: 7,
                shard_seed: Some(3),
            };
            let n = 2_000_000u32;
            let got = def.sample(3, n).len() as f64;
            let want = n as f64 * p;
            assert!((got - want).abs() < want * 0.1 + 10.0, "p {p}: {got} of {want}");
            // the same seeds draw the same sample
            assert_eq!(def.sample(3, 1000), def.sample(3, 1000));
        }
    }

    #[test]
    fn scale_up_rounds_halves_up() {
        assert_eq!(scale_long(3, 0.5), 6);
        assert_eq!(scale_long(1, 0.4), 3); // 2.5
        assert_eq!(scale_long(-1, 0.4), -2); // -2.5
        assert_eq!(scale_long(0, 0.1), 0);
    }
}
