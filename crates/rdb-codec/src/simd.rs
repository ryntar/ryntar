//! Compute kernels with the implementation chosen at startup by CPU capabilities.
//!
//! The kernels are written in a form the compiler vectorizes on its own; on x86-64 the same code is additionally
//! compiled with `avx2` and selected at startup; on ARM64 NEON is part of the baseline.
use crate::bitmap::Bitmap;
use rdb_common::float::{higher, lower, with_zeros};
use std::sync::OnceLock;

#[inline(always)]
fn sum_impl(v: &[f64]) -> f64 {
    let mut acc = [0.0f64; 8];
    let mut chunks = v.chunks_exact(8);
    for c in &mut chunks {
        for i in 0..8 {
            acc[i] += c[i];
        }
    }
    let mut s = ((acc[0] + acc[4]) + (acc[1] + acc[5])) + ((acc[2] + acc[6]) + (acc[3] + acc[7]));
    for x in chunks.remainder() {
        s += *x;
    }
    s
}

#[inline(always)]
fn minmax_impl(v: &[f64]) -> (f64, f64) {
    let (mut mn, mut mx) = ([f64::INFINITY; 4], [f64::NEG_INFINITY; 4]);
    let mut chunks = v.chunks_exact(4);
    for c in &mut chunks {
        for i in 0..4 {
            mn[i] = if c[i] < mn[i] { c[i] } else { mn[i] };
            mx[i] = if c[i] > mx[i] { c[i] } else { mx[i] };
        }
    }
    let (mut a, mut b) = (
        lower(lower(mn[0], mn[1]), lower(mn[2], mn[3])),
        higher(higher(mx[0], mx[1]), higher(mx[2], mx[3])),
    );
    for x in chunks.remainder() {
        a = lower(a, *x);
        b = higher(b, *x);
    }
    with_zeros(a, b, v)
}

#[inline(always)]
fn range_impl(v: &[f64], lo: f64, hi: f64, out: &mut [u64]) {
    for (w, c) in out.iter_mut().zip(v.chunks(64)) {
        let mut bits = 0u64;
        for (i, x) in c.iter().enumerate() {
            bits |= ((*x >= lo && *x <= hi) as u64) << i;
        }
        *w = bits;
    }
}

struct Kernels {
    name: &'static str,
    sum: fn(&[f64]) -> f64,
    minmax: fn(&[f64]) -> (f64, f64),
    range: fn(&[f64], f64, f64, &mut [u64]),
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    #[target_feature(enable = "avx2")]
    pub fn sum(v: &[f64]) -> f64 {
        super::sum_impl(v)
    }
    #[target_feature(enable = "avx2")]
    pub fn minmax(v: &[f64]) -> (f64, f64) {
        super::minmax_impl(v)
    }
    #[target_feature(enable = "avx2")]
    pub fn range(v: &[f64], lo: f64, hi: f64, out: &mut [u64]) {
        super::range_impl(v, lo, hi, out)
    }
}

fn kernels() -> &'static Kernels {
    static K: OnceLock<Kernels> = OnceLock::new();
    K.get_or_init(|| {
        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("avx2") {
            return Kernels {
                name: "avx2",
                // SAFETY: functions with target_feature(avx2) are called only after checking
                // is_x86_feature_detected!("avx2") on the line above.
                sum: |v| unsafe { x86::sum(v) },
                minmax: |v| unsafe { x86::minmax(v) },
                range: |v, lo, hi, out| unsafe { x86::range(v, lo, hi, out) },
            };
        }
        Kernels {
            name: if cfg!(target_arch = "aarch64") {
                "neon"
            } else {
                "baseline"
            },
            sum: |v| sum_impl(v),
            minmax: |v| minmax_impl(v),
            range: |v, lo, hi, out| range_impl(v, lo, hi, out),
        }
    })
}

/// Name of the chosen implementation (for benchmarks and tests).
pub fn level() -> &'static str {
    kernels().name
}

/// Sum and count of the set values.
pub fn sum_f64(v: &[f64], validity: Option<&Bitmap>) -> (f64, u64) {
    let (s, n) = sum_by_lanes(v, validity);
    if s.is_finite() {
        return (s, n);
    }
    // (one of the partial sums went over the largest number: one after the other, as the rows come, they need not)
    let set = |i: &usize| validity.is_none_or(|b| b.get(*i));
    ((0..v.len()).filter(set).fold(0.0, |s, i| s + v[i]), n)
}

fn sum_by_lanes(v: &[f64], validity: Option<&Bitmap>) -> (f64, u64) {
    let k = kernels();
    match validity {
        None => ((k.sum)(v), v.len() as u64),
        Some(b) => {
            let (mut s, mut n) = (0.0, 0u64);
            for (c, &w) in v.chunks(64).zip(b.words()) {
                if w == !0 && c.len() == 64 {
                    s += (k.sum)(c);
                    n += 64;
                } else if w != 0 {
                    // branch-free select: null contributes 0.0 — the loop vectorizes
                    let mut acc = [0.0f64; 4];
                    for (i, x) in c.iter().enumerate() {
                        acc[i & 3] += if (w >> i) & 1 == 1 { *x } else { 0.0 };
                    }
                    s += (acc[0] + acc[2]) + (acc[1] + acc[3]);
                    n += w.count_ones() as u64;
                }
            }
            (s, n)
        }
    }
}

/// Minimum and maximum over the set values; `None` if there are none. NaNs are ignored.
pub fn min_max_f64(v: &[f64], validity: Option<&Bitmap>) -> Option<(f64, f64)> {
    let k = kernels();
    let (mut mn, mut mx) = (f64::INFINITY, f64::NEG_INFINITY);
    match validity {
        None => {
            if v.is_empty() {
                return None;
            }
            (mn, mx) = (k.minmax)(v);
        }
        Some(b) => {
            for (c, &w) in v.chunks(64).zip(b.words()) {
                if w == 0 {
                    continue;
                }
                for (i, x) in c.iter().enumerate() {
                    let ok = (w >> i) & 1 == 1;
                    let (lo, hi) = if ok {
                        (*x, *x)
                    } else {
                        (f64::INFINITY, f64::NEG_INFINITY)
                    };
                    mn = lower(mn, lo);
                    mx = higher(mx, hi);
                }
            }
        }
    }
    (mn <= mx).then_some((mn, mx))
}

/// Bitmap of rows where `lo <= v <= hi` (nulls are not excluded — the caller does that).
pub fn range_f64(v: &[f64], lo: f64, hi: f64) -> Bitmap {
    let mut words = vec![0u64; v.len().div_ceil(64)];
    (kernels().range)(v, lo, hi, &mut words);
    Bitmap::from_words(words, v.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn matches_scalar(v in proptest::collection::vec(-1e6f64..1e6, 0..500), seed in any::<u64>(), lo in -1e6f64..0.0, hi in 0.0f64..1e6) {
            let b = Bitmap::from_fn(v.len(), |i| !rdb_common::hash::hash_u64(seed ^ i as u64).is_multiple_of(3));
            let (s, n) = sum_f64(&v, None);
            let naive: f64 = v.iter().sum();
            prop_assert!((s - naive).abs() <= 1e-6 * (1.0 + naive.abs()));
            prop_assert_eq!(n as usize, v.len());
            let (s, n) = sum_f64(&v, Some(&b));
            let naive: f64 = v.iter().enumerate().filter(|(i, _)| b.get(*i)).map(|(_, x)| *x).sum();
            prop_assert!((s - naive).abs() <= 1e-6 * (1.0 + naive.abs()));
            prop_assert_eq!(n as usize, b.count_ones());
            let mm = min_max_f64(&v, None);
            let nmin = v.iter().cloned().fold(f64::INFINITY, f64::min);
            let nmax = v.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
            prop_assert_eq!(mm, (!v.is_empty()).then_some((nmin, nmax)));
            let r = range_f64(&v, lo, hi);
            for (i, x) in v.iter().enumerate() { prop_assert_eq!(r.get(i), *x >= lo && *x <= hi); }
        }
    }

    /// Every place of the two zeros among others gives `-0.0` as the smallest and `0.0` as the largest.
    #[test]
    fn the_zeros_are_told_apart() {
        let bits = |m: Option<(f64, f64)>| m.map(|(a, b)| (a.to_bits(), b.to_bits()));
        let want = |a: f64, b: f64| Some((a.to_bits(), b.to_bits()));
        for n in [2, 3, 4, 5, 8, 9, 70, 200] {
            let all = Bitmap::new(n, true);
            for at in 0..n {
                let mut v = vec![0.0; n];
                v[at] = -0.0;
                assert_eq!(bits(min_max_f64(&v, None)), want(-0.0, 0.0), "{n} {at}");
                assert_eq!(bits(min_max_f64(&v, Some(&all))), want(-0.0, 0.0), "{n} {at}");
                let v: Vec<f64> = v.iter().map(|x| -x).collect();
                assert_eq!(bits(min_max_f64(&v, None)), want(-0.0, 0.0), "{n} {at}");
                assert_eq!(bits(min_max_f64(&v, Some(&all))), want(-0.0, 0.0), "{n} {at}");
                // (one that has no value does not count)
                let others = Bitmap::from_fn(n, |i| i != at);
                assert_eq!(bits(min_max_f64(&v, Some(&others))), want(-0.0, -0.0), "{n} {at}");
            }
        }
    }

    #[test]
    fn level_is_reported() {
        assert!(["neon", "avx2", "baseline"].contains(&level()));
        assert!(min_max_f64(&[], None).is_none());
        assert!(min_max_f64(&[1.0], Some(&Bitmap::new(1, false))).is_none());
    }

    #[test]
    fn a_sum_does_not_overflow_by_its_lanes() {
        let mut v = [0.0; 16];
        (v[0], v[1], v[8], v[9]) = (1e308, -1e308, 1e308, -1e308);
        assert_eq!(sum_f64(&v, None), (0.0, 16));
        // (the null between them counts for nothing)
        v[2] = f64::NAN;
        let all_but_one = Bitmap::from_fn(16, |i| i != 2);
        assert_eq!(sum_f64(&v, Some(&all_but_one)), (0.0, 15));
        assert!(sum_f64(&v, None).0.is_nan());
        assert_eq!(sum_f64(&[1e308; 9], None).0, f64::INFINITY);
    }
}
