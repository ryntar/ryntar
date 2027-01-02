//! Numeric building blocks of the metric aggregations: the quantile sketch behind `percentiles` and
//! `percentile_ranks`, and the accumulator behind `extended_stats`.
use crate::aggs::Kahan;
use rdb_common::float::{higher, lower};

/// Default `tdigest.compression`.
pub const DEFAULT_COMPRESSION: f64 = 100.0;

/// A double's key in the order of `f64::total_cmp` (the same transform), as a signed integer.
#[inline]
fn total_key(v: f64) -> i64 {
    let b = v.to_bits() as i64;
    b ^ ((((b >> 63) as u64) >> 1) as i64)
}

/// The double of a [`total_key`].
#[inline]
fn from_total_key(k: i64) -> f64 {
    f64::from_bits((k ^ ((((k >> 63) as u64) >> 1) as i64)) as u64)
}

/// Quantile sketch with the behaviour of Elasticsearch's default (`HybridDigest`): while it holds at most
/// `20 × compression` values they are all kept and quantiles are exact (linear interpolation between the two
/// closest ranks); beyond that the values are folded into a t-digest of bounded size.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct Digest {
    /// values not folded into centroids yet (unsorted)
    vals: Vec<f64>,
    /// (mean, weight), ascending by mean; empty while the sketch is exact
    centroids: Vec<(f64, f64)>,
    min: f64,
    max: f64,
    compression: f64,
}

/// What lies `part` of `all` on the way from `a` to `b`, also where their distance is larger than a double can be.
fn between(a: f64, b: f64, part: f64, all: f64) -> f64 {
    let x = a + (b - a) * part / all;
    match x.is_finite() {
        true => x,
        false => a * (1.0 - part / all) + b * (part / all),
    }
}

/// A value a digest cannot take: only a script gives one.
#[cold]
#[inline(never)]
fn refused(v: f64) -> ! {
    let text = crate::util_fmt::java_double_string(v);
    crate::memgov::raise(crate::error::EsError::illegal(format!("Invalid value: {text}")))
}

impl Digest {
    pub fn new(compression: f64) -> Digest {
        Digest {
            vals: Vec::new(),
            centroids: Vec::new(),
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            compression: compression.clamp(10.0, 10_000.0),
        }
    }

    /// Values kept exactly before the sketch becomes approximate.
    fn exact_limit(&self) -> usize {
        (20.0 * self.compression) as usize
    }

    #[inline]
    pub fn add(&mut self, v: f64) {
        if !v.is_finite() {
            refused(v);
        }
        self.min = lower(self.min, v);
        self.max = higher(self.max, v);
        self.vals.push(v);
        // an approximate sketch folds its buffer in portions; an exact one — once it outgrows the limit
        if self.vals.len() > self.exact_limit() {
            self.compress();
        }
    }

    /// [`Digest::add`] of every value, in order, with the bounds kept in locals (the per-value stores of
    /// `add` through `&mut self` cannot stay in registers beside the pushes): the same operations in the
    /// same order, so the same digest.
    pub fn add_all(&mut self, vals: impl Iterator<Item = f64>) {
        let limit = self.exact_limit();
        let (mut min, mut max) = (self.min, self.max);
        for v in vals {
            if !v.is_finite() {
                refused(v);
            }
            min = lower(min, v);
            max = higher(max, v);
            self.vals.push(v);
            if self.vals.len() > limit {
                (self.min, self.max) = (min, max);
                self.compress();
            }
        }
        (self.min, self.max) = (min, max);
    }

    /// [`Digest::add_all`] of the longs `vals` in order: a run of values up to the next compression at a time,
    /// the bounds of a run folded in order before it is appended. The same values in the same buffers, the
    /// same compressions, so the same digest.
    pub fn add_ints(&mut self, vals: &[i64]) {
        let limit = self.exact_limit();
        let mut rest = vals;
        while !rest.is_empty() {
            // pushes until the buffer holds more than the limit (it never does between calls)
            let room = (limit + 1).saturating_sub(self.vals.len()).max(1);
            let (run, tail) = rest.split_at(room.min(rest.len()));
            let (mut min, mut max) = (self.min, self.max);
            for &v in run {
                let v = v as f64;
                min = lower(min, v);
                max = higher(max, v);
            }
            (self.min, self.max) = (min, max);
            self.vals.extend(run.iter().map(|&v| v as f64));
            if self.vals.len() > limit {
                self.compress();
            }
            rest = tail;
        }
    }

    /// Adds `v` `count` times in O(1) amortised work: small counts are kept exactly, a large count becomes
    /// one weighted centroid (a histogram field's bucket can carry billions).
    pub fn add_weighted(&mut self, v: f64, count: u64) {
        if v.is_nan() || count == 0 {
            return;
        }
        let room = self.exact_limit().saturating_sub(self.vals.len()) as u64;
        if self.centroids.is_empty() && count <= room {
            for _ in 0..count {
                self.add(v);
            }
            return;
        }
        self.min = lower(self.min, v);
        self.max = higher(self.max, v);
        // (folded together once there are many, or when the sketch is asked)
        self.centroids.push((v, count as f64));
        if self.centroids.len() > self.exact_limit() {
            self.compress();
        }
    }

    /// Whether there is more than the centroids of the last compression, in order.
    fn is_loose(&self) -> bool {
        let most = 4 * self.compression as usize + 16;
        !self.vals.is_empty() || self.centroids.len() > most || !self.centroids.is_sorted_by(|a, b| a.0 <= b.0)
    }

    pub fn merge(&mut self, other: Digest) {
        self.min = lower(self.min, other.min);
        self.max = higher(self.max, other.max);
        self.vals.extend(other.vals);
        if !other.centroids.is_empty() {
            self.centroids.extend(other.centroids);
            self.compress();
        } else if self.vals.len() > self.exact_limit() || !self.centroids.is_empty() {
            self.compress();
        }
    }

    #[cfg(test)]
    pub fn count(&self) -> f64 {
        self.vals.len() as f64 + self.centroids.iter().map(|c| c.1).sum::<f64>()
    }

    /// Folds everything into centroids of bounded number: small near the tails (precise extreme quantiles),
    /// larger in the middle.
    fn compress(&mut self) {
        let cents: Vec<(f64, f64)> = std::mem::take(&mut self.centroids);
        let all = if cents.is_sorted_by(|a, b| a.0.total_cmp(&b.0).is_le()) {
            // the centroids of the last compression are in order: the values sorted apart and merged in, a
            // centroid before a value with the same mean — the order the stable sort of the centroids followed
            // by the values gives (values with equal keys are the same bits and weigh 1 each)
            let mut keys: Vec<i64> = self.vals.drain(..).map(total_key).collect();
            keys.sort_unstable();
            let mut all: Vec<(f64, f64)> = Vec::with_capacity(cents.len() + keys.len());
            let mut ci = cents.into_iter().peekable();
            for k in keys {
                while let Some(c) = ci.next_if(|c| total_key(c.0) <= k) {
                    all.push(c);
                }
                all.push((from_total_key(k), 1.0));
            }
            all.extend(ci);
            all
        } else {
            let mut all = cents;
            all.extend(self.vals.drain(..).map(|v| (v, 1.0)));
            all.sort_by(|a, b| a.0.total_cmp(&b.0));
            all
        };
        if all.is_empty() {
            return;
        }
        let total: f64 = all.iter().map(|c| c.1).sum();
        // Scale function k2 (the default of the Elasticsearch digest): the size of a centroid is proportional
        // to q(1 − q), so the tails — where percentiles such as 99.9 live — are kept almost value by value.
        // As in the reference MergingDigest, the public compression is doubled internally.
        let delta = 2.0 * self.compression;
        let z = 4.0 * (total / delta).max(1.0).ln() + 24.0;
        let k = |q: f64| {
            let q = q.clamp(1e-15, 1.0 - 1e-15);
            delta / z * (q / (1.0 - q)).ln()
        };
        let mut out: Vec<(f64, f64)> = Vec::with_capacity((delta as usize * 2).min(all.len()));
        let mut done = 0.0;
        let (mut mean, mut weight) = all[0];
        let mut k_start = k(0.0);
        for &(m, w) in &all[1..] {
            // the centroid may grow while it spans less than one unit of the scale function
            if k((done + weight + w) / total) - k_start <= 1.0 {
                mean = between(mean, m, w, weight + w);
                weight += w;
            } else {
                out.push((mean, weight));
                done += weight;
                k_start = k(done / total);
                mean = m;
                weight = w;
            }
        }
        out.push((mean, weight));
        out.shrink_to_fit();
        self.centroids = out;
    }

    /// Smallest and largest value added (infinities for an empty sketch).
    pub fn bounds(&self) -> (f64, f64) {
        (self.min, self.max)
    }

    /// Median absolute deviation: the median of the distances of the values from their median.
    pub fn mad(&mut self) -> Option<f64> {
        let median = self.quantile(0.5)?;
        let mut dev = Digest::new(self.compression);
        for v in &self.vals {
            dev.add((v - median).abs());
        }
        if !self.centroids.is_empty() {
            dev.centroids = self.centroids.iter().map(|(m, w)| ((m - median).abs(), *w)).collect();
            dev.compress();
        }
        dev.quantile(0.5)
    }

    /// The whiskers of a box plot as Elasticsearch finds them: the least value above the fence `lo` (whatever `hi` is),
    /// and the largest up to `hi`; NaN and negative infinity where there is none. An approximate sketch answers with the
    /// means of its centroids.
    pub fn whiskers(&self, lo: f64, hi: f64) -> (f64, f64) {
        let mut out = (f64::NAN, f64::NEG_INFINITY);
        let points = self.vals.iter().copied().chain(self.centroids.iter().map(|c| c.0));
        for v in points.chain([self.min, self.max]) {
            if v > lo && !(out.0 <= v) {
                out.0 = v;
            }
            if v <= hi {
                out.1 = higher(out.1, v);
            }
        }
        out
    }

    /// The value at quantile `q` (0..=1); `None` for an empty sketch.
    pub fn quantile(&mut self, q: f64) -> Option<f64> {
        self.settle();
        self.quantile_of(q)
    }

    /// Puts what it holds in order, once for all the points that are asked of it then.
    pub fn settle(&mut self) {
        if self.centroids.is_empty() {
            self.vals.sort_unstable_by(|a, b| a.total_cmp(b));
        } else if self.is_loose() {
            self.compress();
        }
    }

    /// [`Digest::quantile`] of a sketch that is in order ([`Digest::settle`]).
    pub fn quantile_of(&self, q: f64) -> Option<f64> {
        crate::util::paced(1 + self.centroids.len());
        let q = q.clamp(0.0, 1.0);
        if self.centroids.is_empty() {
            if self.vals.is_empty() {
                return None;
            }
            let index = q * (self.vals.len() - 1) as f64;
            let low = index.floor() as usize;
            let high = index.ceil() as usize;
            let w = index - low as f64;
            return Some(between(self.vals[low], self.vals[high], w, 1.0));
        }
        let c = &self.centroids;
        let n = c.len();
        let total: f64 = c.iter().map(|x| x.1).sum();
        if n == 1 {
            return Some(c[0].0);
        }
        let avg = |x1: f64, w1: f64, x2: f64, w2: f64| {
            let x = (x1 * w1 + x2 * w2) / (w1 + w2);
            let x = if x.is_finite() { x } else { between(x1, x2, w2, w1 + w2) };
            // (`clamp` panics where a bound is no number)
            x.max(x1.min(x2)).min(x1.max(x2))
        };
        let index = q * total;
        if index < 1.0 {
            return Some(self.min);
        }
        if c[0].1 > 1.0 && index < c[0].1 / 2.0 {
            return Some(between(self.min, c[0].0, (index - 1.0) / (c[0].1 / 2.0 - 1.0), 1.0));
        }
        if index > total - 1.0 {
            return Some(self.max);
        }
        if c[n - 1].1 > 1.0 && total - index <= c[n - 1].1 / 2.0 {
            // (one of weight 2 has nothing between its middle and the largest value)
            let left = total - index - 1.0;
            if left <= 0.0 {
                return Some(self.max);
            }
            return Some(between(self.max, c[n - 1].0, left / (c[n - 1].1 / 2.0 - 1.0), 1.0));
        }
        let mut so_far = c[0].1 / 2.0;
        for i in 0..n - 1 {
            let dw = (c[i].1 + c[i + 1].1) / 2.0;
            if so_far + dw > index {
                let mut left = 0.0;
                if c[i].1 == 1.0 {
                    if index - so_far < 0.5 {
                        return Some(c[i].0);
                    }
                    left = 0.5;
                }
                let mut right = 0.0;
                if c[i + 1].1 == 1.0 {
                    if so_far + dw - index <= 0.5 {
                        return Some(c[i + 1].0);
                    }
                    right = 0.5;
                }
                let z1 = index - so_far - left;
                let z2 = so_far + dw - index - right;
                return Some(avg(c[i].0, z2, c[i + 1].0, z1));
            }
            so_far += dw;
        }
        let z1 = index - total - c[n - 1].1 / 2.0;
        let z2 = c[n - 1].1 / 2.0 - z1;
        Some(avg(c[n - 1].0, z1, self.max, z2))
    }

    /// The fraction of values below `x`, interpolated between the values as Elasticsearch does (those equal to the
    /// smallest or the largest count half); `None` for an empty sketch.
    pub fn cdf(&mut self, x: f64) -> Option<f64> {
        self.settle();
        self.cdf_of(x)
    }

    /// [`Digest::cdf`] of a sketch that is in order ([`Digest::settle`]).
    pub fn cdf_of(&self, x: f64) -> Option<f64> {
        crate::util::paced(1 + self.centroids.len());
        if self.centroids.is_empty() {
            if self.vals.is_empty() {
                return None;
            }
            let v = &self.vals;
            let below = v.partition_point(|v| *v < x);
            let not_above = v.partition_point(|v| *v <= x);
            if below == 0 || not_above == v.len() {
                return Some((below as f64 + (not_above - below) as f64 / 2.0) / v.len() as f64);
            }
            // each value weighs 1, spread evenly from halfway to the one before it to halfway to the one after it
            let half = |i: usize| (v[i + 1] - v[i]) / 2.0;
            let i = match not_above - 1 {
                i if x < v[i] + half(i) => i,
                i => i + 1,
            };
            let right = half(i.min(v.len() - 2));
            let left = if i == 0 { right } else { half(i - 1) };
            let part = (x - (v[i] - left)) / (v[i] + right - (v[i] - left));
            return Some(((i as f64 + part) / v.len() as f64).max(0.0));
        }
        if x < self.min {
            return Some(0.0);
        }
        if x > self.max {
            return Some(1.0);
        }
        // cumulative weight at the centre of each centroid, interpolated linearly between centres
        let c = &self.centroids;
        let total: f64 = c.iter().map(|w| w.1).sum();
        if x == self.min || x == self.max {
            // (those equal to it count half; one there is at least)
            let of = |there: &dyn Fn(f64) -> bool| c.iter().filter(|w| there(w.0)).map(|w| w.1).sum::<f64>();
            let equal = of(&|mean| mean == x).max(1.0);
            let part = match x == self.min {
                true => equal / 2.0,
                false => total - equal / 2.0,
            };
            return Some(part / total);
        }
        let (mut prev_x, mut prev_w) = (self.min, 0.0);
        let mut so_far = 0.0;
        for &(mean, w) in c {
            let mid = so_far + w / 2.0;
            if x < mean {
                let span = mean - prev_x;
                let f = if span > 0.0 { (x - prev_x) / span } else { 1.0 };
                return Some((prev_w + (mid - prev_w) * f) / total);
            }
            (prev_x, prev_w) = (mean, mid);
            so_far += w;
        }
        let span = self.max - prev_x;
        let f = if span > 0.0 { (x - prev_x) / span } else { 1.0 };
        Some((prev_w + (total - prev_w) * f) / total)
    }
}

/// State of `extended_stats`: what `stats` keeps plus the sum of squares, both sums compensated.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct ExtMet {
    pub count: u64,
    pub sum: Kahan,
    pub sum_sq: Kahan,
    pub min: f64,
    pub max: f64,
}

impl Default for ExtMet {
    fn default() -> Self {
        ExtMet {
            count: 0,
            sum: Kahan::default(),
            sum_sq: Kahan::default(),
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }
}

impl ExtMet {
    #[inline]
    pub fn add(&mut self, v: f64) {
        self.count += 1;
        self.sum.add(v);
        self.sum_sq.add(v * v);
        self.min = lower(self.min, v);
        self.max = higher(self.max, v);
    }

    pub fn merge(&mut self, o: &ExtMet) {
        self.count += o.count;
        self.sum.add(o.sum.value);
        self.sum_sq.add(o.sum_sq.value);
        self.min = lower(self.min, o.min);
        self.max = higher(self.max, o.max);
    }

    pub fn avg(&self) -> Option<f64> {
        (self.count > 0).then(|| self.sum.value / self.count as f64)
    }

    /// Population variance; `None` for an empty set.
    pub fn variance(&self) -> Option<f64> {
        let n = self.count as f64;
        (self.count > 0).then(|| not_below_zero((self.sum_sq.value - self.sum.value * self.sum.value / n) / n))
    }

    /// Sampling variance (n − 1 in the denominator); `None` below two values.
    pub fn variance_sampling(&self) -> Option<f64> {
        let n = self.count as f64;
        (self.count > 1).then(|| not_below_zero((self.sum_sq.value - self.sum.value * self.sum.value / n) / (n - 1.0)))
    }
}

/// (`f64::max` would make a zero of NaN)
fn not_below_zero(v: f64) -> f64 {
    if v < 0.0 {
        0.0
    } else {
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The compression as it was before the merge of sorted values: one stable sort of everything.
    fn compress_reference(d: &mut Digest) {
        let mut all: Vec<(f64, f64)> = std::mem::take(&mut d.centroids);
        all.extend(d.vals.drain(..).map(|v| (v, 1.0)));
        if all.is_empty() {
            return;
        }
        all.sort_by(|a, b| a.0.total_cmp(&b.0));
        d.vals = Vec::new();
        // the same fold as `compress`, on the sorted list
        let total: f64 = all.iter().map(|c| c.1).sum();
        let delta = 2.0 * d.compression;
        let z = 4.0 * (total / delta).max(1.0).ln() + 24.0;
        let k = |q: f64| {
            let q = q.clamp(1e-15, 1.0 - 1e-15);
            delta / z * (q / (1.0 - q)).ln()
        };
        let mut out: Vec<(f64, f64)> = Vec::new();
        let mut done = 0.0;
        let (mut mean, mut weight) = all[0];
        let mut k_start = k(0.0);
        for &(m, w) in &all[1..] {
            if k((done + weight + w) / total) - k_start <= 1.0 {
                mean += (m - mean) * w / (weight + w);
                weight += w;
            } else {
                out.push((mean, weight));
                done += weight;
                k_start = k(done / total);
                mean = m;
                weight = w;
            }
        }
        out.push((mean, weight));
        d.centroids = out;
    }

    fn bits(d: &Digest) -> Vec<(u64, u64)> {
        d.centroids.iter().map(|c| (c.0.to_bits(), c.1.to_bits())).collect()
    }

    #[test]
    fn adding_a_run_of_longs_equals_adding_them_one_by_one() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for case in 0..30 {
            let compression = [10.0, 20.0, 100.0, 333.0][case % 4];
            let (mut a, mut b) = (Digest::new(compression), Digest::new(compression));
            // runs of different lengths, around and across the buffer limit, with repeats and extremes
            for _ in 0..(1 + case % 6) {
                let n = match next() % 4 {
                    0 => (next() % 5) as usize,
                    1 => (20.0 * compression) as usize + (next() % 3) as usize - 1,
                    _ => (next() % 60_000) as usize,
                };
                let vals: Vec<i64> = (0..n)
                    .map(|_| match next() % 8 {
                        0 => 0,
                        1 => i64::MIN + (next() % 3) as i64,
                        2 => i64::MAX - (next() % 3) as i64,
                        3..=5 => (next() % 100) as i64,
                        _ => next() as i64 >> (next() % 40),
                    })
                    .collect();
                a.add_ints(&vals);
                b.add_all(vals.iter().map(|&v| v as f64));
                assert_eq!(bits(&a), bits(&b), "case {case}");
                assert_eq!(
                    a.vals.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
                    b.vals.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
                );
                assert_eq!((a.min.to_bits(), a.max.to_bits()), (b.min.to_bits(), b.max.to_bits()));
            }
            for q in [0.0, 0.01, 0.5, 0.99, 1.0] {
                assert_eq!(
                    a.quantile(q).map(f64::to_bits),
                    b.quantile(q).map(f64::to_bits),
                    "case {case}, {q}"
                );
            }
        }
    }

    #[test]
    fn merged_compression_equals_the_stable_sort() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let specials = [0.0, -0.0, 1e300, -1e300, -1e-300, 5.0];
        for case in 0..40 {
            let compression = [10.0, 20.0, 100.0, 333.0][case % 4];
            let mut a = Digest::new(compression);
            let mut b = Digest::new(compression);
            let n = 500 + (next() % 30_000) as usize;
            for i in 0..n {
                let r = next();
                let v = match r % 10 {
                    0 => specials[(r >> 8) as usize % specials.len()],
                    1..=4 => ((r >> 8) % 50) as f64,
                    _ => ((r >> 11) as f64 / (1u64 << 53) as f64 - 0.3) * 1e4,
                };
                a.add(v);
                // `b`: the same values, every compression done by the reference
                b.vals.push(v);
                b.min = b.min.min(v);
                b.max = b.max.max(v);
                if b.vals.len() > b.exact_limit() {
                    compress_reference(&mut b);
                }
                assert_eq!(bits(&a), bits(&b), "case {case}, value {i}");
                if i % 7919 == 7918 {
                    // a weighted value and a merge (centroids out of order) now and then
                    a.add_weighted(v, 70_000);
                    b.centroids.push((v, 70_000.0));
                    assert_eq!(bits(&a), bits(&b), "case {case}, weighted at {i}");
                }
            }
            let mut other = Digest::new(compression);
            for i in 0..5000 {
                other.add((i * 37 % 1000) as f64);
            }
            let other2 = other.clone();
            a.merge(other);
            b.min = b.min.min(other2.min);
            b.max = b.max.max(other2.max);
            b.vals.extend(other2.vals);
            let had = !other2.centroids.is_empty();
            b.centroids.extend(other2.centroids);
            if had || b.vals.len() > b.exact_limit() || !b.centroids.is_empty() {
                compress_reference(&mut b);
            }
            assert_eq!(bits(&a), bits(&b), "case {case}, merged");
            assert_eq!(a.quantile(0.5).map(f64::to_bits), b.quantile(0.5).map(f64::to_bits));
            assert_eq!(a.mad().map(f64::to_bits), b.mad().map(f64::to_bits));
        }
    }

    #[test]
    fn adding_all_at_once_equals_adding_one_by_one() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        for case in 0..30 {
            let compression = [10.0, 100.0, 333.0][case % 3];
            let mut a = Digest::new(compression);
            let mut b = Digest::new(compression);
            let mut vals = Vec::new();
            for _ in 0..(case * 1777) % 25_000 {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                vals.push(match seed % 8 {
                    0 => 0.0,
                    1 => -0.0,
                    2 => 7.0,
                    _ => ((seed >> 11) % 5000) as f64 - 1000.0,
                });
            }
            for chunk in vals.chunks(3001) {
                chunk.iter().for_each(|v| a.add(*v));
                b.add_all(chunk.iter().copied());
                a.add_weighted(chunk[0], 5);
                b.add_weighted(chunk[0], 5);
            }
            assert_eq!(bits(&a), bits(&b), "case {case}");
            assert_eq!(
                a.vals.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
                b.vals.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
            );
            assert_eq!((a.min.to_bits(), a.max.to_bits()), (b.min.to_bits(), b.max.to_bits()));
        }
    }

    fn digest(vals: impl IntoIterator<Item = f64>) -> Digest {
        let mut d = Digest::new(DEFAULT_COMPRESSION);
        for v in vals {
            d.add(v);
        }
        d
    }

    #[test]
    fn small_sets_are_exact() {
        let mut d = digest([10.0, 20.0, 30.0, 40.0, 50.0]);
        assert_eq!(d.quantile(0.0), Some(10.0));
        assert_eq!(d.quantile(0.5), Some(30.0));
        assert_eq!(d.quantile(1.0), Some(50.0));
        // between ranks: linear interpolation
        assert_eq!(d.quantile(0.25), Some(20.0));
        assert_eq!(d.quantile(0.1), Some(14.0));
        assert_eq!(d.quantile(0.95), Some(48.0));
        assert_eq!(digest([7.0]).quantile(0.99), Some(7.0));
        assert_eq!(digest([]).quantile(0.5), None);
        // ranks: values below, ties counted half
        assert_eq!(d.cdf(30.0), Some(0.5));
        assert_eq!(d.cdf(5.0), Some(0.0));
        assert_eq!(d.cdf(100.0), Some(1.0));
        assert_eq!(d.cdf(35.0), Some(0.6));
        assert_eq!(digest([]).cdf(1.0), None);
    }

    #[test]
    fn merging_keeps_small_sets_exact() {
        let mut a = digest((0..500).map(|i| i as f64));
        a.merge(digest((500..1000).map(|i| i as f64)));
        assert_eq!(a.count(), 1000.0);
        assert_eq!(a.quantile(0.5), Some(499.5));
        assert_eq!(a.quantile(0.99), Some(989.01));
    }

    #[test]
    fn large_sets_are_close_and_bounded() {
        let n = 200_000;
        // a skewed distribution, inserted in a scattered order
        let value = |i: u64| ((i * 7919) % n) as f64;
        let mut d = Digest::new(DEFAULT_COMPRESSION);
        let mut parts: Vec<Digest> = (0..4).map(|_| Digest::new(DEFAULT_COMPRESSION)).collect();
        for i in 0..n {
            d.add(value(i).powf(1.5));
            parts[(i % 4) as usize].add(value(i).powf(1.5));
        }
        assert!(d.centroids.len() < 1000, "{} centroids", d.centroids.len());
        let mut merged = Digest::new(DEFAULT_COMPRESSION);
        for p in parts {
            merged.merge(p);
        }
        assert_eq!(merged.count(), n as f64);
        // accuracy of a t-digest is a matter of rank: the value returned for q must sit at a rank close to
        // q, and closer the nearer q is to an end
        let rank = |v: f64| v.powf(1.0 / 1.5) / (n - 1) as f64;
        for q in [0.001f64, 0.01, 0.25, 0.5, 0.75, 0.99, 0.999] {
            let tolerance = 0.25 * f64::sqrt(q * (1.0 - q)) / DEFAULT_COMPRESSION + 2e-4;
            for sketch in [&mut d, &mut merged] {
                let got = sketch.quantile(q).unwrap();
                assert!(
                    (rank(got) - q).abs() < tolerance,
                    "q={q}: rank {} (value {got})",
                    rank(got)
                );
                // the rank the sketch reports for that value is the quantile asked for
                let back = sketch.cdf(got).unwrap();
                assert!((back - q).abs() < 4.0 * tolerance, "q={q}: cdf {back}");
            }
        }
        assert_eq!(d.quantile(0.0), Some(0.0));
        assert_eq!(d.quantile(1.0), Some(((n - 1) as f64).powf(1.5)));
    }

    #[test]
    fn extended_statistics() {
        let mut m = ExtMet::default();
        for v in [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0] {
            m.add(v);
        }
        assert_eq!((m.count, m.sum.value, m.sum_sq.value), (8, 40.0, 232.0));
        assert_eq!(m.avg(), Some(5.0));
        assert_eq!(m.variance(), Some(4.0));
        assert_eq!(m.variance_sampling(), Some(32.0 / 7.0));
        let mut half = ExtMet::default();
        half.add(2.0);
        half.add(4.0);
        let mut rest = ExtMet::default();
        for v in [4.0, 4.0, 5.0, 5.0, 7.0, 9.0] {
            rest.add(v);
        }
        half.merge(&rest);
        assert_eq!(half.variance(), Some(4.0));
        assert_eq!(ExtMet::default().variance(), None);
        let mut one = ExtMet::default();
        one.add(3.0);
        assert_eq!((one.variance(), one.variance_sampling()), (Some(0.0), None));
    }
}
