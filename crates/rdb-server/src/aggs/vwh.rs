//! `variable_width_histogram`: Elasticsearch's one-pass clustering of the values of a numeric field into at
//! most `buckets` buckets, done as `VariableWidthHistogramAggregator` and `InternalVariableWidthHistogram` of
//! Elasticsearch 9.5.7 do it, step for step.
//!
//! A shard collects its values in document order (segment by segment, row by row; every value of a
//! document, repeated ones too). The first `initial_buffer` values are only buffered; then (or after the last document, when
//! fewer came) the buffer is sorted and cut into `shard_size * 3 / 4` runs of equal length, each a cluster
//! (`MergeBucketsPhase.bucketBufferedDocs`). Every later value goes to the cluster with the nearest centroid,
//! or starts a cluster of its own when it is further than twice the average distance between the centroids
//! and fewer than `shard_size` clusters exist (`MergeBucketsPhase.collectValue`). The shard sends its
//! clusters ordered by centroid. The reduce merges clusters of equal centroid, then the two with the nearest
//! centroids until `buckets` are left, and finally merges neighbours with equal minimum and moves the bounds
//! of overlapping neighbours to their midpoint (`InternalVariableWidthHistogram.getLeaderReducer`).
//!
//! The result therefore depends on the order the values arrive in and on how they are spread over shards,
//! as Elasticsearch's does: it equals Elasticsearch's when the documents of every shard are in the same
//! order (one segment each, or the same segments).
//!
//! Faithful to Elasticsearch where its code does something unexpected:
//! - when the buffer is clustered, the document in buffer slot `b` goes to cluster `sorted[b] / per_bucket`
//!   (`sorted[b]`: the slot of the `b`-th smallest value) instead of to the cluster of its own value: the doc
//!   counts are those of the clusters, but the sub-aggregations of a bucket see other documents of the buffer
//!   unless the values came in ascending order;
//! - every value of a document with several values is collected, so the document counts once per value in the
//!   doc counts and in the sub-aggregations (the check meant to skip a repeated value never does);
//! - the final reduce does not re-sort the merged buckets by their minimum (it sorts a list it then drops).
use super::*;

/// `MergeBucketsPhase.mergePhaseInitialBucketCount`: three quarters of the shard size.
fn initial_clusters(shard_size: usize) -> usize {
    (shard_size as i64 * 3 / 4) as usize
}

/// Java's `Double.compare`.
fn java_cmp(a: f64, b: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    if a < b {
        return Less;
    }
    if a > b {
        return Greater;
    }
    let bits = |x: f64| {
        if x.is_nan() {
            0x7ff8_0000_0000_0000i64
        } else {
            x.to_bits() as i64
        }
    };
    bits(a).cmp(&bits(b))
}

/// Java's `Math.min` (NaN wins, -0.0 is smaller than 0.0).
fn java_min(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        return f64::NAN;
    }
    if a == 0.0 && b == 0.0 {
        return if a.is_sign_negative() { a } else { b };
    }
    if a <= b {
        a
    } else {
        b
    }
}

/// Java's `Math.max`.
fn java_max(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        return f64::NAN;
    }
    if a == 0.0 && b == 0.0 {
        return if a.is_sign_positive() { a } else { b };
    }
    if a >= b {
        a
    } else {
        b
    }
}

/// The definition of a `variable_width_histogram`.
#[derive(Debug)]
pub struct VwhDef {
    pub field: String,
    /// `buckets`: the number of buckets the reduce leaves at most
    pub target: usize,
    shard_size: usize,
    initial_buffer: usize,
    missing: Option<J>,
    /// the name of the aggregation, for the messages of the checks of a shard
    name: String,
    /// the aggregation is below one that collects several buckets (set by [`ext::mark_many`])
    pub many: bool,
}

/// An `int` field of an object parser: whole numbers, numbers with a fraction (truncated, as Jackson reads
/// them) and numeric strings. `None` when the value is none of these or out of range.
fn java_int(v: &J) -> Option<i64> {
    let f = match v {
        J::Number(n) => match n.as_i64() {
            Some(i) => return (i32::MIN as i64..=i32::MAX as i64).contains(&i).then_some(i),
            None => n.as_f64()?,
        },
        J::String(s) => s.trim().parse::<f64>().ok()?,
        _ => return None,
    };
    (f.is_finite() && f >= i32::MIN as f64 && f <= i32::MAX as f64).then_some(f as i64)
}

/// `[variable_width_histogram] failed to parse field [key]`, caused by the setter's refusal `why`.
fn field_error(key: &str, why: String) -> EsError {
    let mut e = EsError::x_content(format!(
        "[{{pos}}] [variable_width_histogram] failed to parse field [{key}]"
    ));
    e.extra = vec![(
        "caused_by".into(),
        json!({"type": "illegal_argument_exception", "reason": why}),
    )];
    e.at_value(key)
}

impl VwhDef {
    /// The parser of `VariableWidthHistogramAggregationBuilder` (an `ObjectParser` with the fields of a values
    /// source: field, missing, value_type, script, format, time_zone).
    pub fn parse(name: &str, v: &J) -> EsResult<VwhDef> {
        const KIND: &str = "variable_width_histogram";
        for k in v.as_object().into_iter().flat_map(|o| o.keys()) {
            if ![
                "field",
                "missing",
                "value_type",
                "script",
                "format",
                "time_zone",
                "buckets",
                "shard_size",
                "initial_buffer",
            ]
            .contains(&k.as_str())
            {
                return Err(EsError::x_content(format!("[{{pos}}] [{KIND}] unknown field [{k}]")).at_key(k));
            }
        }
        // the setters refuse in the order the fields come; the request names them in any order
        let mut target: i64 = 10;
        let mut shard_size: i64 = -1;
        let mut initial_buffer: i64 = -1;
        for (k, x) in v.as_object().into_iter().flat_map(|o| o.iter()) {
            let slot = match k.as_str() {
                "buckets" => &mut target,
                "shard_size" => &mut shard_size,
                "initial_buffer" => &mut initial_buffer,
                _ => continue,
            };
            let n = java_int(x).ok_or_else(|| {
                EsError::x_content(format!("[{{pos}}] [{KIND}] failed to parse field [{k}]")).at_value(k)
            })?;
            match k.as_str() {
                "buckets" if n <= 0 => {
                    return Err(field_error(k, format!("buckets must be greater than [0] for [{name}]")))
                }
                "shard_size" if n <= 1 => {
                    return Err(field_error(
                        k,
                        format!("shard_size must be greater than [1] for [{name}]"),
                    ))
                }
                "initial_buffer" if n <= 0 => {
                    return Err(field_error(
                        k,
                        format!("initial_buffer must be greater than [0] for [{name}]"),
                    ))
                }
                _ => {}
            }
            *slot = n;
        }
        // `getShardSize`, `getInitialBuffer`
        let shard_size = if shard_size == -1 { target * 50 } else { shard_size };
        let initial_buffer = if initial_buffer == -1 {
            (10 * shard_size).min(50_000)
        } else {
            initial_buffer
        };
        Ok(VwhDef {
            field: field_of(v, KIND)?,
            target: target as usize,
            shard_size: shard_size as usize,
            initial_buffer: initial_buffer as usize,
            missing: v.get("missing").filter(|m| !m.is_null()).cloned(),
            name: name.to_string(),
            many: false,
        })
    }

    /// What Elasticsearch refuses when it builds the aggregation on a shard (`innerBuild`, the values
    /// source registry, `doCreateInternal`), in its order. Done for every shard, documents or not.
    pub fn check(&self, ctx: &ShardCtx<'_>) -> EsResult<()> {
        let name = &self.name;
        let f = known(ctx, &self.field);
        let f = f.as_deref();
        if let Some(f) = f {
            if f.ty.is_text() {
                return Err(ext::fielddata_error(f, ctx));
            }
        }
        let max = limits::max_buckets();
        if self.target > max {
            return Err(EsError::illegal(format!("buckets must be less than {max}")));
        }
        if self.initial_buffer < self.target {
            return Err(EsError::illegal(format!(
                "initial_buffer must be at least buckets but was [{}<{}] for [{name}]",
                self.initial_buffer, self.target
            )));
        }
        let merge_init = initial_clusters(self.shard_size);
        if merge_init < self.target {
            return Err(EsError::illegal(format!(
                "3/4 of shard_size must be at least buckets but was [{merge_init}<{}] for [{name}]",
                self.target
            )));
        }
        if let Some(f) = f {
            // only numbers: a date, a boolean, a keyword... is a values source of another type
            if !f.ty.is_numeric() || matches!(f.ty, FType::Date { .. } | FType::Boolean) {
                return Err(ext::unsupported_field(f, "variable_width_histogram"));
            }
        }
        if self.many {
            return Err(EsError::illegal(
                "[variable_width_histogram] cannot be nested inside an aggregation that collects more than a single \
                 bucket.",
            ));
        }
        Ok(())
    }

    /// The value of the documents without one, `None` without `missing`.
    pub fn missing_value(&self) -> EsResult<Option<f64>> {
        Ok(match &self.missing {
            None => None,
            Some(J::Number(n)) => n.as_f64(),
            Some(J::String(s)) => {
                Some(crate::util_fmt::parse_java_double(s).ok_or_else(|| {
                    EsError::new(400, "number_format_exception", format!("For input string: \"{s}\""))
                })?)
            }
            Some(J::Bool(b)) => Some(if *b { 1.0 } else { 0.0 }),
            Some(other) => {
                return Err(EsError::new(
                    400,
                    "number_format_exception",
                    format!("For input string: \"{other}\""),
                ))
            }
        })
    }
}

/// A cluster of the merge phase.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
struct Cluster {
    min: f64,
    max: f64,
    centroid: f64,
    /// `clusterSizes` (a double in Elasticsearch)
    size: f64,
    /// documents (values) in the cluster
    count: u64,
    /// stable name of the cluster: what the remembered documents point at while clusters move
    id: u32,
}

/// The most clusters of a block of [`Clusters`].
const BLOCK: usize = if cfg!(test) { 8 } else { 1024 };

/// The clusters in the order of their centroids, in blocks: Elasticsearch keeps them in one array and moves all that
/// follow for each new one, which is quadratic for a large `shard_size`.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
#[serde(from = "Vec<Cluster>", into = "Vec<Cluster>")]
struct Clusters {
    /// none is empty
    blocks: Vec<Vec<Cluster>>,
    /// the position of the first cluster of each block
    starts: Vec<usize>,
    len: usize,
}

impl From<Vec<Cluster>> for Clusters {
    fn from(v: Vec<Cluster>) -> Clusters {
        let mut out = Clusters::default();
        v.into_iter().for_each(|c| out.push(c));
        out
    }
}

impl From<Clusters> for Vec<Cluster> {
    fn from(c: Clusters) -> Vec<Cluster> {
        c.blocks.into_iter().flatten().collect()
    }
}

impl Clusters {
    fn len(&self) -> usize {
        self.len
    }

    /// The block of position `i` and the place in it.
    fn place(&self, i: usize) -> (usize, usize) {
        if self.blocks.len() == 1 {
            return (0, i);
        }
        let b = self.starts.partition_point(|&s| s <= i) - 1;
        (b, i - self.starts[b])
    }

    fn push(&mut self, c: Cluster) {
        match self.blocks.last_mut() {
            Some(b) if b.len() < BLOCK => b.push(c),
            _ => {
                self.starts.push(self.len);
                self.blocks.push(vec![c]);
            }
        }
        self.len += 1;
    }

    /// Puts `c` before the cluster at `i`, or at the end.
    fn insert(&mut self, i: usize, c: Cluster) {
        if i == self.len {
            return self.push(c);
        }
        let (b, at) = self.place(i);
        self.blocks[b].insert(at, c);
        self.len += 1;
        self.starts[b + 1..].iter_mut().for_each(|s| *s += 1);
        if self.blocks[b].len() > BLOCK {
            let rest = self.blocks[b].split_off(BLOCK / 2);
            self.starts.insert(b + 1, self.starts[b] + BLOCK / 2);
            self.blocks.insert(b + 1, rest);
        }
    }
}

impl std::ops::Index<usize> for Clusters {
    type Output = Cluster;
    fn index(&self, i: usize) -> &Cluster {
        let (b, at) = self.place(i);
        &self.blocks[b][at]
    }
}

impl std::ops::IndexMut<usize> for Clusters {
    fn index_mut(&mut self, i: usize) -> &mut Cluster {
        let (b, at) = self.place(i);
        &mut self.blocks[b][at]
    }
}

/// A bucket a shard sends, or one of the reduce.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct VBucket {
    centroid: f64,
    min: f64,
    max: f64,
    bucket: Bucket,
}

/// The state of a `variable_width_histogram`.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct VwhSt {
    /// the buffer phase: the values so far, and for how many documents each stands (empty once it is sent)
    buffer: Vec<(f64, u64)>,
    /// the merge phase has started (the buffer was clustered)
    merging: bool,
    /// the clusters, ordered by centroid
    clusters: Clusters,
    avg_distance: f64,
    /// with sub-aggregations: every value collected, as (segment, row, score), and the bucket it is in (the
    /// buffer slot during the buffer phase, the cluster id after)
    pub docs: Vec<(u32, u32, f32)>,
    ords: Vec<u32>,
    /// what the shards send, in shard order
    parts: Vec<Vec<VBucket>>,
    /// after the reduce
    out: Option<Vec<VBucket>>,
}

impl VwhSt {
    /// One value of a document, in the order Elasticsearch collects them. `doc` is remembered when there are
    /// sub-aggregations.
    pub fn collect(&mut self, def: &VwhDef, val: f64, doc: Option<(u32, u32, f32)>) {
        if !self.merging {
            // `BufferValuesPhase.collectValue`
            if self.buffer.len() < def.initial_buffer {
                if let Some(doc) = doc {
                    self.docs.push(doc);
                    self.ords.push(self.buffer.len() as u32);
                }
                self.buffer.push((val, crate::doccount::here()));
            }
            if self.buffer.len() == def.initial_buffer {
                self.cluster_buffer(def);
            }
            return;
        }
        // `MergeBucketsPhase.collectValue`
        let mut ord = self.nearest(val);
        let distance = (self.clusters[ord].centroid - val).abs();
        if distance > 2.0 * self.avg_distance && self.clusters.len() < def.shard_size {
            let id = self.clusters.len() as u32;
            if id.is_multiple_of(1024) {
                crate::memgov::tick("<agg>");
                crate::util::in_time();
            }
            if let Some(doc) = doc {
                self.docs.push(doc);
                self.ords.push(id);
            }
            if val > self.clusters[ord].centroid {
                ord += 1;
            }
            let c = Cluster {
                min: val,
                max: val,
                centroid: val,
                size: 1.0,
                count: crate::doccount::here(),
                id,
            };
            self.clusters.insert(ord, c);
            self.update_avg();
        } else {
            self.add_to(ord, val);
            if let Some(doc) = doc {
                self.docs.push(doc);
                self.ords.push(self.clusters[ord].id);
            }
            if ord == 0 || ord == self.clusters.len() - 1 {
                self.update_avg();
            }
        }
    }

    /// `updateAvgBucketDistance`: the centroids are sorted, so the first and the last give the average.
    fn update_avg(&mut self) {
        let n = self.clusters.len();
        self.avg_distance = (self.clusters[n - 1].centroid - self.clusters[0].centroid) / (n as f64 - 1.0);
    }

    /// `addToCluster`
    fn add_to(&mut self, ord: usize, val: f64) {
        let c = &mut self.clusters[ord];
        c.max = java_max(c.max, val);
        c.min = java_min(c.min, val);
        c.centroid = ((c.centroid * c.size) + val) / (c.size + 1.0);
        c.size += 1.0;
        c.count += crate::doccount::here();
    }

    /// `getNearestBucket`: `BigArrays.DoubleBinarySearcher` over the centroids (there is always a cluster).
    fn nearest(&self, value: f64) -> usize {
        let c = |i: usize| self.clusters[i].centroid;
        let compare = |i: usize| java_cmp(c(i), value);
        let distance = |i: usize| (c(i) - value).abs();
        let closest = |a: usize, b: usize| if distance(a) < distance(b) { a } else { b };
        let (mut from, mut to) = (0i64, self.clusters.len() as i64 - 1);
        while from < to {
            let mid = ((from + to) as u64 >> 1) as i64;
            match compare(mid as usize) {
                std::cmp::Ordering::Equal => return mid as usize,
                std::cmp::Ordering::Less => {
                    if mid < to {
                        if compare(mid as usize + 1).is_gt() {
                            return closest(mid as usize, mid as usize + 1);
                        }
                    } else if mid == to {
                        return mid as usize;
                    }
                    from = mid + 1;
                }
                std::cmp::Ordering::Greater => {
                    if mid > from {
                        if compare(mid as usize - 1).is_lt() {
                            return closest(mid as usize, mid as usize - 1);
                        }
                    } else if mid == 0 {
                        return mid as usize;
                    }
                    to = mid - 1;
                }
            }
        }
        from as usize
    }

    /// `MergeBucketsPhase.bucketBufferedDocs`: the buffer, sorted, in runs of equal length.
    fn cluster_buffer(&mut self, def: &VwhDef) {
        self.merging = true;
        let buffer = std::mem::take(&mut self.buffer);
        let n = buffer.len();
        let num_buckets = initial_clusters(def.shard_size);
        // (`InPlaceMergeSorter`: stable)
        let mut sorted: Vec<usize> = (0..n).collect();
        sorted.sort_by(|&a, &b| {
            crate::util::paced(1);
            java_cmp(buffer[a].0, buffer[b].0)
        });
        let per_bucket = (n as f64 / num_buckets as f64).ceil() as i32 as usize;
        let per_bucket = per_bucket.max(1);
        let mut ord = 0usize;
        for (i, &slot) in sorted.iter().enumerate() {
            crate::util::paced(1);
            let val = buffer[slot].0;
            if ord == self.clusters.len() {
                self.clusters.push(Cluster {
                    min: val,
                    max: val,
                    centroid: val,
                    size: 1.0,
                    count: 1,
                    id: ord as u32,
                });
            } else {
                self.add_to(ord, val);
            }
            if (i + 1) % per_bucket == 0 {
                ord += 1;
            }
        }
        // the merge map Elasticsearch applies to the buffered documents: slot `b` → `sorted[b] / per_bucket`
        // (their weights go that way, too; where each is 1 that is the length of the run)
        for k in 0..self.clusters.len() {
            self.clusters[k].count = 0;
        }
        for (b, (_, weight)) in buffer.iter().enumerate() {
            self.clusters[sorted[b] / per_bucket].count += weight;
        }
        for o in self.ords.iter_mut() {
            *o = (sorted[*o as usize] / per_bucket) as u32;
        }
        if n > 1 {
            self.update_avg();
        }
    }

    /// After the last segment of the shard: its buckets in the order of the clusters, and for every remembered
    /// value the bucket it is collected into.
    pub fn finish(&mut self, d: &AggDef, def: &VwhDef) -> (Vec<VBucket>, Vec<u32>) {
        if !self.merging {
            self.cluster_buffer(def);
        }
        let clusters: Vec<Cluster> = std::mem::take(&mut self.clusters).into();
        crate::memgov::take(
            clusters.len() * (size_of::<VBucket>() + d.subs.len() * size_of::<St>()),
            "<agg>",
        );
        let mut pos = vec![0u32; clusters.len()];
        for (i, c) in clusters.iter().enumerate() {
            pos[c.id as usize] = i as u32;
        }
        let ords = std::mem::take(&mut self.ords)
            .into_iter()
            .map(|id| pos[id as usize])
            .collect();
        let buckets = clusters
            .into_iter()
            .map(|c| {
                crate::util::paced(1);
                VBucket {
                    centroid: c.centroid,
                    min: c.min,
                    max: c.max,
                    bucket: Bucket {
                        count: c.count,
                        subs: d.subs.iter().map(super::new_state).collect(),
                    },
                }
            })
            .collect();
        (buckets, ords)
    }

    /// The result of the shard: ordered by centroid ("shards must return buckets ordered by centroid").
    pub fn set_part(&mut self, mut buckets: Vec<VBucket>) {
        buckets.sort_by(|a, b| java_cmp(a.centroid, b.centroid));
        self.parts = vec![buckets];
    }

    pub fn buckets_mut(&mut self) -> impl Iterator<Item = &mut Bucket> {
        let parts = self.parts.iter_mut().flat_map(|p| p.iter_mut());
        let out = self.out.iter_mut().flat_map(|o| o.iter_mut());
        parts.chain(out).map(|b| &mut b.bucket)
    }

    pub fn merge(&mut self, from: VwhSt) {
        // a state that was reduced already goes on as one more shard
        if let Some(out) = self.out.take() {
            self.parts.push(out);
        }
        self.parts.extend(from.parts);
        if let Some(out) = from.out {
            self.parts.push(out);
        }
    }

    /// The reduce of `InternalVariableWidthHistogram` (a final one).
    pub fn reduce(&mut self, d: &AggDef, def: &VwhDef) {
        let parts: Vec<Vec<VBucket>> = std::mem::take(&mut self.parts)
            .into_iter()
            .filter(|p| !p.is_empty())
            .collect();
        if parts.is_empty() && self.out.is_some() {
            return;
        }
        // `reduceBucket`: bounds of all, centroid weighted by the doc counts, sub-aggregations reduced in order
        let reduce_bucket = |group: Vec<VBucket>| -> VBucket {
            crate::util::paced(group.len());
            let mut min = f64::INFINITY;
            let mut max = f64::NEG_INFINITY;
            let mut sum = 0.0f64;
            let mut it = group.into_iter();
            let first = it.next().unwrap_or_else(|| unreachable!());
            min = java_min(min, first.min);
            max = java_max(max, first.max);
            sum += first.bucket.count as f64 * first.centroid;
            let mut into = first.bucket;
            for b in it {
                min = java_min(min, b.min);
                max = java_max(max, b.max);
                sum += b.bucket.count as f64 * b.centroid;
                merge_bucket(&d.subs, &mut into, b.bucket, true);
            }
            ext::settle(&d.subs, &mut into);
            VBucket {
                centroid: sum / into.count as f64,
                min,
                max,
                bucket: into,
            }
        };
        // the buckets of the shards through a queue by centroid; equal centroids become one
        let mut lists: Vec<std::iter::Peekable<std::vec::IntoIter<VBucket>>> =
            parts.into_iter().map(|p| p.into_iter().peekable()).collect();
        let less = |a: &(f64, usize), b: &(f64, usize)| java_cmp(a.0, b.0).is_lt();
        let mut queue = ext::Heap::new(less);
        for (i, l) in lists.iter_mut().enumerate() {
            if let Some(b) = l.peek() {
                queue.add((b.centroid, i));
            }
        }
        let mut list: Vec<VBucket> = Vec::new();
        let mut group: Vec<VBucket> = Vec::new();
        let mut key = queue.top().map(|t| t.0);
        while let Some(&(c, i)) = queue.top() {
            if key.is_some_and(|k| java_cmp(c, k).is_ne()) {
                list.push(reduce_bucket(std::mem::take(&mut group)));
                key = Some(c);
            }
            group.extend(lists[i].next());
            match lists[i].peek() {
                Some(next) => queue.replace_top((next.centroid, i)),
                None => {
                    queue.pop();
                }
            }
        }
        if !group.is_empty() {
            list.push(reduce_bucket(group));
        }
        // merged as planned: each range of neighbours becomes one bucket, the last range first, the buckets
        // of a range taken from its end back to its start
        let with_plan = |list: &mut Vec<VBucket>, plan: Vec<(usize, usize)>| {
            let mut slots: Vec<Option<VBucket>> = std::mem::take(list).into_iter().map(Some).collect();
            let mut out: Vec<VBucket> = Vec::with_capacity(plan.len());
            for &(start, end) in plan.iter().rev() {
                if start == end {
                    out.push(slots[start].take().unwrap_or_else(|| unreachable!()));
                    continue;
                }
                let mut group: Vec<VBucket> = (start..=end).rev().filter_map(|i| slots[i].take()).collect();
                for b in group.iter_mut() {
                    suborder::again(&d.subs, &mut b.bucket);
                }
                out.push(reduce_bucket(group));
            }
            out.reverse();
            *list = out;
        };
        // `mergeBucketsIfNeeded`: the two nearest centroids merge until `buckets` are left
        if list.len() > def.target {
            // (start, end, centroid, doc count)
            let mut ranges: Vec<(usize, usize, f64, u64)> = list
                .iter()
                .enumerate()
                .map(|(i, b)| (i, i, b.centroid, b.bucket.count))
                .collect();
            merge_nearest(&mut ranges, def.target);
            with_plan(&mut list, ranges.into_iter().map(|r| (r.0, r.1)).collect());
        }
        // the final reduce: neighbours with the same minimum merge, overlapping bounds meet in the middle
        let mut plan: Vec<(usize, usize)> = Vec::with_capacity(list.len());
        for (i, b) in list.iter().enumerate() {
            match plan.last_mut() {
                Some(last) if list[last.0].min == b.min => last.1 = i,
                _ => plan.push((i, i)),
            }
        }
        if plan.len() < list.len() {
            with_plan(&mut list, plan);
        }
        for i in 1..list.len() {
            if list[i].min < list[i - 1].max {
                list[i].min = (list[i - 1].max + list[i].min) / 2.0;
                list[i - 1].max = list[i].min;
            }
        }
        self.out = Some(list);
    }

    /// The buckets after the reduce.
    pub fn take(self) -> Vec<VBucket> {
        self.out.unwrap_or_default()
    }
}

/// The values of a row as Elasticsearch's `SortedNumericDoubleValues` give them: ascending, repeated ones too.
/// (The aggregator compares each value with a `prevVal` to skip repeats, but never assigns it: every value
/// takes part with a document count of its own, and the sub-aggregations get the document once per value.)
pub fn row_values(dv: &Dv, multi: Option<&crate::index::MultiCol>, row: u32) -> Vec<f64> {
    let mut vals: Vec<f64> = ext::row_terms(dv, multi, row)
        .into_iter()
        .filter_map(|k| match k {
            TKey::I(i) => Some(i as f64),
            TKey::F(b) => Some(f64::from_bits(b)),
            TKey::S(_) => None,
        })
        .collect();
    if vals.len() > 1 {
        vals.sort_by(|a, b| java_cmp(*a, *b));
    }
    vals
}

impl VBucket {
    pub fn bucket_mut(&mut self) -> &mut Bucket {
        &mut self.bucket
    }

    /// The bucket as the response prints it: `min`, `key` (the centroid), `max` (each with its text under a
    /// `format`), `doc_count`, then the sub-aggregations.
    pub(super) fn render(
        self,
        d: &AggDef,
        format: Option<&crate::decfmt::DecFmt>,
        cx: &RenderCx<'_>,
    ) -> EsResult<Map<String, J>> {
        let mut o = Map::new();
        for (k, v) in [("min", self.min), ("key", self.centroid), ("max", self.max)] {
            o.insert(k.into(), num_json(v));
            if let Some(f) = format {
                o.insert(format!("{k}_as_string"), J::String(f.f64(v)));
            }
        }
        o.insert("doc_count".into(), json!(self.bucket.count));
        render_subs(d, self.bucket.subs, cx, &mut o)?;
        Ok(o)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn def(target: usize, shard_size: usize, initial_buffer: usize) -> VwhDef {
        VwhDef {
            field: "v".into(),
            target,
            shard_size,
            initial_buffer,
            missing: None,
            name: "h".into(),
            many: false,
        }
    }

    #[test]
    fn clusters_in_blocks_are_as_in_one_array() {
        let c = |id: u32| Cluster {
            min: 0.0,
            max: 0.0,
            centroid: id as f64,
            size: 1.0,
            count: 1,
            id,
        };
        let (mut blocks, mut plain) = (Clusters::default(), Vec::new());
        let mut s = 7u64;
        for id in 0..2000u32 {
            s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            // (at the front, at the end, anywhere)
            let at = match id % 5 {
                0 => 0,
                1 => plain.len(),
                _ => (s >> 33) as usize % (plain.len() + 1),
            };
            blocks.insert(at, c(id));
            plain.insert(at, id);
            assert_eq!(blocks.len(), plain.len());
            let i = (s >> 20) as usize % plain.len();
            assert_eq!(blocks[i].id, plain[i]);
        }
        assert!((0..plain.len()).all(|i| blocks[i].id == plain[i]));
        let all: Vec<Cluster> = blocks.into();
        assert!(all.iter().map(|c| c.id).eq(plain));
    }

    #[test]
    fn values_that_fall_do_not_move_all_clusters() {
        let def = def(10, 1_000_000, 5_000);
        let mut st = VwhSt::default();
        (0..5_000).for_each(|i| st.collect(&def, i as f64 / 1000.0, None));
        let mut seen = 5_000;
        for i in 1..5_000 {
            st.collect(&def, i as f64 * -1000.0, None);
            seen += 1;
        }
        // (nearly every one a cluster of its own, before all others)
        assert!(st.clusters.len() > 9_000, "{}", st.clusters.len());
        let at = |i: usize| &st.clusters[i];
        assert!((1..st.clusters.len()).all(|i| at(i - 1).centroid < at(i).centroid));
        assert_eq!((0..st.clusters.len()).map(|i| at(i).count).sum::<u64>(), seen);
    }

    fn agg() -> AggDef {
        AggDef {
            name: "h".into(),
            kind: Kind::Global(None),
            subs: Vec::new(),
            format: None,
            meta: None,
        }
    }

    fn run(def: &VwhDef, shards: &[&[f64]]) -> Vec<(f64, f64, f64, u64)> {
        let d = agg();
        let mut total = VwhSt::default();
        for vals in shards {
            let mut st = VwhSt::default();
            for v in *vals {
                st.collect(def, *v, None);
            }
            let (buckets, _) = st.finish(&d, def);
            st.set_part(buckets);
            total.merge(st);
        }
        total.reduce(&d, def);
        total
            .take()
            .into_iter()
            .map(|b| (b.min, b.centroid, b.max, b.bucket.count))
            .collect()
    }

    #[test]
    fn binary_search_takes_the_nearest_centroid() {
        let mut st = VwhSt::default();
        for c in [1.0, 4.0, 10.0, 11.0] {
            st.clusters.push(Cluster {
                min: c,
                max: c,
                centroid: c,
                size: 1.0,
                count: 1,
                id: 0,
            });
        }
        assert_eq!(st.nearest(0.0), 0);
        assert_eq!(st.nearest(2.4), 0);
        // a tie goes to the second index `getClosestIndex` is given: below the middle element the lower
        // neighbour, above it the upper one
        assert_eq!(st.nearest(2.5), 0);
        assert_eq!(st.nearest(7.0), 2);
        assert_eq!(st.nearest(6.9), 1);
        assert_eq!(st.nearest(10.4), 2);
        assert_eq!(st.nearest(99.0), 3);
    }

    #[test]
    fn nearest_centroids_merge_down_to_the_target() {
        // one cluster per value (75 initial clusters), equal values become one bucket, then 39 joins 60 and
        // 151 joins 200; a merged range sums its buckets from its end back
        let out = run(&def(2, 100, 1000), &[&[151.0, 200.0, 39.0, 60.0, 60.0, 200.0]]);
        assert_eq!(
            out,
            vec![(39.0, 159.0 / 3.0, 60.0, 3), (151.0, (400.0 + 151.0) / 3.0, 200.0, 3)]
        );
    }

    #[test]
    fn fewer_values_than_buckets_keep_one_bucket_per_value() {
        let out = run(&def(10, 500, 5000), &[&[3.0, 1.0, 2.0, 2.0]]);
        assert_eq!(out, vec![(1.0, 1.0, 1.0, 1), (2.0, 2.0, 2.0, 2), (3.0, 3.0, 3.0, 1)]);
    }

    #[test]
    fn merge_phase_opens_clusters_for_distant_values() {
        // a buffer of 4 values clustered into 3 (shard_size 4) then values far away
        let d = def(2, 4, 4);
        let mut st = VwhSt::default();
        for v in [1.0, 2.0, 3.0, 4.0] {
            st.collect(&d, v, None);
        }
        assert!(st.merging);
        // per bucket: ceil(4 / 3) = 2 → clusters {1,2}, {3,4}
        assert_eq!(st.clusters.len(), 2);
        assert_eq!(st.avg_distance, 2.0);
        st.collect(&d, 100.0, None);
        assert_eq!(st.clusters.len(), 3);
        assert_eq!(st.clusters[2].centroid, 100.0);
        // the shard is full (shard_size 4 not reached yet: one more)
        st.collect(&d, -100.0, None);
        assert_eq!(st.clusters.len(), 4);
        assert_eq!(st.clusters[0].centroid, -100.0);
        st.collect(&d, 1000.0, None);
        assert_eq!(st.clusters.len(), 4);
    }

    #[test]
    fn the_buffer_map_scrambles_documents_of_unsorted_input() {
        let d = def(2, 4, 100);
        let mut st = VwhSt::default();
        // slots 0..4 hold 2, 4, 1, 3: the sorted slots are [2, 0, 3, 1], two per bucket
        for (i, v) in [2.0, 4.0, 1.0, 3.0].into_iter().enumerate() {
            st.collect(&d, v, Some((0, i as u32, 0.0)));
        }
        let (buckets, ords) = st.finish(&agg(), &d);
        assert_eq!((buckets[0].centroid, buckets[1].centroid), (1.5, 3.5));
        // slot b goes to sorted[b] / 2: the value 2 (slot 0) to the bucket of 3 and 4, the value 4 (slot 1)
        // to the bucket of 1 and 2
        assert_eq!(ords, vec![1, 0, 1, 0]);
        assert_eq!((buckets[0].bucket.count, buckets[1].bucket.count), (2, 2));
    }

    #[test]
    fn same_min_and_overlapping_bounds_at_the_final_reduce() {
        // two shards: their clusters overlap
        let out = run(&def(2, 4, 100), &[&[1.0, 5.0], &[2.0, 6.0]]);
        // four buckets 1, 2, 5, 6 → nearest centroids merge: (1,2) then (5,6)
        assert_eq!(out, vec![(1.0, 1.5, 2.0, 2), (5.0, 5.5, 6.0, 2)]);
        let out = run(&def(1, 4, 100), &[&[1.0], &[1.0, 9.0]]);
        assert_eq!(out, vec![(1.0, 11.0 / 3.0, 9.0, 3)]);
    }
}

/// Merges the two neighbours whose centroids are nearest (the first such pair) until `target` ranges are left.
/// A range: start, end, centroid, documents.
fn merge_nearest(ranges: &mut Vec<(usize, usize, f64, u64)>, target: usize) {
    use crate::btree::BTreeSet;
    // (non-negative distances order as their bits; a NaN is never the smallest)
    let key = |a: f64, b: f64| match b - a {
        d if d.is_nan() || d == f64::INFINITY => u64::MAX,
        d if d > 0.0 => d.to_bits() + (1 << 63),
        // (-0.0 and 0.0, or centroids that round to the same number: nearer than any other two)
        0.0 => 1 << 63,
        d => !(-d).to_bits() & !(1 << 63),
    };
    let n = ranges.len();
    let mut next: Vec<usize> = (1..=n).collect();
    let mut prev: Vec<usize> = (0..n).map(|i| i.wrapping_sub(1)).collect();
    let mut pairs: BTreeSet<(u64, usize)> = (1..n).map(|i| (key(ranges[i - 1].2, ranges[i].2), i - 1)).collect();
    let mut left = n;
    while left > target {
        crate::util::paced(1);
        let Some((_, i)) = pairs.pop_first() else { break };
        let j = next[i];
        let (before, after) = (prev[i], next[j]);
        if before < n {
            pairs.remove(&(key(ranges[before].2, ranges[i].2), before));
        }
        if after < n {
            pairs.remove(&(key(ranges[j].2, ranges[after].2), j));
        }
        let other = ranges[j];
        let r = &mut ranges[i];
        r.0 = r.0.min(other.0);
        r.1 = r.1.max(other.1);
        if r.3 + other.3 > 0 {
            r.2 = ((r.2 * r.3 as f64) + (other.2 * other.3 as f64)) / (r.3 + other.3) as f64;
            r.3 += other.3;
        }
        next[i] = after;
        if after < n {
            prev[after] = i;
            pairs.insert((key(ranges[i].2, ranges[after].2), i));
        }
        if before < n {
            pairs.insert((key(ranges[before].2, ranges[i].2), before));
        }
        // (a range that was merged away)
        next[j] = usize::MAX;
        left -= 1;
    }
    let mut at = 0;
    ranges.retain(|_| {
        at += 1;
        next[at - 1] != usize::MAX
    });
}

#[test]
fn nearest_ranges_merge_as_one_by_one() {
    let mut x = 7u64;
    for n in [2usize, 5, 40, 200] {
        let mut c = -3.0;
        let mut a: Vec<(usize, usize, f64, u64)> = (0..n)
            .map(|i| {
                x = x
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                c += (x >> 60) as f64 / 2.0;
                (i, i, c, 1 + (x >> 50) % 5)
            })
            .collect();
        let mut b = a.clone();
        let target = n / 3 + 1;
        merge_nearest(&mut a, target);
        while b.len() > target {
            let (mut closest, mut smallest) = (0, f64::INFINITY);
            for i in 0..b.len() - 1 {
                if b[i + 1].2 - b[i].2 < smallest {
                    closest = i;
                    smallest = b[i + 1].2 - b[i].2;
                }
            }
            let o = b.remove(closest + 1);
            let r = &mut b[closest];
            r.1 = o.1;
            r.2 = ((r.2 * r.3 as f64) + (o.2 * o.3 as f64)) / (r.3 + o.3) as f64;
            r.3 += o.3;
        }
        assert_eq!(a, b);
    }
}
