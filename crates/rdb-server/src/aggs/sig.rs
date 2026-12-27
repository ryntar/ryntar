//! The arithmetic of `significant_terms`: the significance heuristics, and the order in which Elasticsearch's
//! reduce meets the terms (which decides between terms of equal score).
#![allow(clippy::excessive_precision, clippy::approx_constant)] // the constants of fdlibm are kept digit for digit
use crate::error::{EsError, EsResult};
use serde_json::Value as J;

/// How the score of a term is computed from its frequencies in the subset and in the background.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Heuristic {
    Jlh,
    Percentage,
    ChiSquare { include_negatives: bool, superset: bool },
    Gnd { superset: bool },
    MutualInformation { include_negatives: bool, superset: bool },
}

impl Heuristic {
    /// The heuristic of a `significant_terms` body: the one parameter that names a heuristic, JLH by default.
    pub fn parse(v: &J) -> EsResult<Heuristic> {
        let flag = |o: &J, key: &str, default: bool| o.get(key).and_then(|x| x.as_bool()).unwrap_or(default);
        let mut found = None;
        for (k, o) in v.as_object().into_iter().flatten() {
            let h = match k.as_str() {
                "jlh" => Heuristic::Jlh,
                "percentage" => Heuristic::Percentage,
                "chi_square" => Heuristic::ChiSquare {
                    include_negatives: flag(o, "include_negatives", false),
                    superset: flag(o, "background_is_superset", true),
                },
                "gnd" => Heuristic::Gnd {
                    superset: flag(o, "background_is_superset", true),
                },
                "mutual_information" => Heuristic::MutualInformation {
                    include_negatives: flag(o, "include_negatives", false),
                    superset: flag(o, "background_is_superset", true),
                },
                "script_heuristic" => return Err(EsError::unsupported("[script_heuristic] in [significant_terms]")),
                _ => continue,
            };
            found = Some(h);
        }
        Ok(found.unwrap_or(Heuristic::Jlh))
    }

    fn name(&self) -> &'static str {
        match self {
            Heuristic::Jlh => "JLHScore",
            Heuristic::Percentage => "PercentageScore",
            Heuristic::ChiSquare { .. } => "ChiSquare",
            Heuristic::Gnd { .. } => "GND",
            Heuristic::MutualInformation { .. } => "MutualInformation",
        }
    }

    /// The score of a term found in `subset_freq` of the `subset_size` documents of the bucket and in
    /// `superset_freq` of the `superset_size` documents of the background. Frequencies that cannot be are an
    /// error, as in Elasticsearch.
    pub fn score(&self, subset_freq: u64, subset_size: u64, superset_freq: u64, superset_size: u64) -> EsResult<f64> {
        let name = self.name();
        if subset_freq > subset_size {
            return Err(EsError::illegal(format!("subsetFreq > subsetSize, in {name}")));
        }
        if superset_freq > superset_size {
            return Err(EsError::illegal(format!("supersetFreq > supersetSize, in {name}")));
        }
        let (sub_f, sub_n, sup_f, sup_n) = (
            subset_freq as f64,
            subset_size as f64,
            superset_freq as f64,
            superset_size as f64,
        );
        let (include_negatives, superset) = match *self {
            Heuristic::Jlh => {
                if subset_size == 0 || superset_size == 0 {
                    return Ok(0.0);
                }
                let sup_f = if superset_freq == 0 { 1.0 } else { sup_f };
                let subset_probability = sub_f / sub_n;
                let superset_probability = sup_f / sup_n;
                let absolute_change = subset_probability - superset_probability;
                if absolute_change <= 0.0 {
                    return Ok(0.0);
                }
                return Ok(absolute_change * (subset_probability / superset_probability));
            }
            Heuristic::Percentage => {
                return Ok(if superset_freq == 0 { 0.0 } else { sub_f / sup_f });
            }
            Heuristic::ChiSquare {
                include_negatives,
                superset,
            }
            | Heuristic::MutualInformation {
                include_negatives,
                superset,
            } => (include_negatives, superset),
            Heuristic::Gnd { superset } => (true, superset),
        };
        // the contingency table of "contains the term" (first index) against "is in the subset" (second)
        let (n00, n01, n10, n11, n0_, n1_, n_0, n_1, n);
        if superset {
            let hint = ", did you set background_is_superset correctly?";
            if subset_freq > superset_freq {
                return Err(EsError::illegal(format!("subsetFreq > supersetFreq{hint}")));
            }
            if subset_size > superset_size {
                return Err(EsError::illegal(format!("subsetSize > supersetSize{hint}")));
            }
            if superset_freq - subset_freq > superset_size - subset_size {
                return Err(EsError::illegal(format!(
                    "supersetFreq - subsetFreq > supersetSize - subsetSize{hint}"
                )));
            }
            n00 = sup_n - sup_f - (sub_n - sub_f);
            n01 = sub_n - sub_f;
            n10 = sup_f - sub_f;
            n11 = sub_f;
            n0_ = sup_n - sup_f;
            n1_ = sup_f;
            n_0 = sup_n - sub_n;
            n_1 = sub_n;
            n = sup_n;
        } else {
            n00 = sup_n - sup_f;
            n01 = sub_n - sub_f;
            n10 = sup_f;
            n11 = sub_f;
            n0_ = sup_n - sup_f + sub_n - sub_f;
            n1_ = sup_f + sub_f;
            n_0 = sup_n;
            n_1 = sub_n;
            n = sup_n + sub_n;
        }
        Ok(match self {
            Heuristic::ChiSquare { .. } => {
                if !include_negatives && n11 / n_1 < n10 / n_0 {
                    return Ok(f64::NEG_INFINITY);
                }
                let d = n11 * n00 - n01 * n10;
                n * (d * d) / (n_1 * n1_ * n0_ * n_0)
            }
            Heuristic::Gnd { .. } => {
                let (fx, fy, fxy) = (n1_, n_1, n11);
                if fxy == 0.0 {
                    0.0
                } else if fx == fy && fx == fxy {
                    1.0
                } else {
                    let score = (log(fx).max(log(fy)) - log(fxy)) / (log(n) - log(fx).min(log(fy)));
                    exp(-score)
                }
            }
            _ => {
                let term = |nxy: f64, nx_: f64, n_y: f64| {
                    let numerator = (n * nxy).abs();
                    let denominator = (nx_ * n_y).abs();
                    let factor = (nxy / n).abs();
                    if numerator < 1.0e-7 && factor < 1.0e-7 {
                        0.0
                    } else {
                        factor * log(numerator / denominator)
                    }
                };
                let mut score =
                    (term(n00, n0_, n_0) + term(n01, n0_, n_1) + term(n10, n1_, n_0) + term(n11, n1_, n_1)) / log(2.0);
                if score.is_nan() {
                    score = f64::NEG_INFINITY;
                }
                if !include_negatives && n11 / n_1 < n10 / n_0 {
                    score = f64::NEG_INFINITY;
                }
                score
            }
        })
    }
}

/// The natural logarithm as Java computes it (the algorithm of fdlibm's `e_log.c`): the logarithm of the
/// platform's library differs from it in the last bit for some arguments.
fn log(mut x: f64) -> f64 {
    const LN2_HI: f64 = 6.931_471_803_691_238_164_90e-01;
    const LN2_LO: f64 = 1.908_214_929_270_587_700_02e-10;
    const TWO54: f64 = 1.801_439_850_948_198_4e16;
    const LG1: f64 = 6.666_666_666_666_735_130e-01;
    const LG2: f64 = 3.999_999_999_940_941_908e-01;
    const LG3: f64 = 2.857_142_874_366_239_149e-01;
    const LG4: f64 = 2.222_219_843_214_978_396e-01;
    const LG5: f64 = 1.818_357_216_161_805_012e-01;
    const LG6: f64 = 1.531_383_769_920_937_332e-01;
    const LG7: f64 = 1.479_819_860_511_658_591e-01;
    let high = |x: f64| (x.to_bits() >> 32) as i32;
    let mut hx = high(x);
    let lx = x.to_bits() as u32;
    let mut k = 0i32;
    if hx < 0x0010_0000 {
        if (hx & 0x7fff_ffff) as u32 | lx == 0 {
            return f64::NEG_INFINITY;
        }
        if hx < 0 {
            return f64::NAN;
        }
        // a subnormal number is scaled up
        k -= 54;
        x *= TWO54;
        hx = high(x);
    }
    if hx >= 0x7ff0_0000 {
        return x + x;
    }
    k += (hx >> 20) - 1023;
    hx &= 0x000f_ffff;
    let i = (hx + 0x95f64) & 0x10_0000;
    // x or x/2, normalized
    x = f64::from_bits((((hx | (i ^ 0x3ff0_0000)) as u32 as u64) << 32) | (x.to_bits() & 0xffff_ffff));
    k += i >> 20;
    let f = x - 1.0;
    let dk = k as f64;
    if (0x000f_ffff & (2 + hx)) < 3 {
        if f == 0.0 {
            return if k == 0 { 0.0 } else { dk * LN2_HI + dk * LN2_LO };
        }
        let r = f * f * (0.5 - 0.333_333_333_333_333_33 * f);
        return if k == 0 {
            f - r
        } else {
            dk * LN2_HI - ((r - dk * LN2_LO) - f)
        };
    }
    let s = f / (2.0 + f);
    let z = s * s;
    let w = z * z;
    let t1 = w * (LG2 + w * (LG4 + w * LG6));
    let t2 = z * (LG1 + w * (LG3 + w * (LG5 + w * LG7)));
    let r = t2 + t1;
    if ((hx - 0x6147a) | (0x6b851 - hx)) > 0 {
        let hfsq = 0.5 * f * f;
        if k == 0 {
            f - (hfsq - s * (hfsq + r))
        } else {
            dk * LN2_HI - ((hfsq - (s * (hfsq + r) + dk * LN2_LO)) - f)
        }
    } else if k == 0 {
        f - s * (f - r)
    } else {
        dk * LN2_HI - ((s * (f - r) - dk * LN2_LO) - f)
    }
}

/// The exponential as Java computes it (the algorithm of fdlibm's `e_exp.c`).
fn exp(mut x: f64) -> f64 {
    const TWOM1000: f64 = 9.332_636_185_032_188_789_90e-302;
    const O_THRESHOLD: f64 = 7.097_827_128_933_839_730_96e+02;
    const U_THRESHOLD: f64 = -7.451_332_191_019_411_084_20e+02;
    const LN2_HI: f64 = 6.931_471_803_691_238_164_90e-01;
    const LN2_LO: f64 = 1.908_214_929_270_587_700_02e-10;
    const INV_LN2: f64 = 1.442_695_040_888_963_387_00e+00;
    const P1: f64 = 1.666_666_666_666_660_190_37e-01;
    const P2: f64 = -2.777_777_777_701_559_338_42e-03;
    const P3: f64 = 6.613_756_321_437_934_361_17e-05;
    const P4: f64 = -1.653_390_220_546_525_153_90e-06;
    const P5: f64 = 4.138_136_797_057_238_460_39e-08;
    let bits = x.to_bits();
    let negative = bits >> 63 == 1;
    let hx = ((bits >> 32) as u32) & 0x7fff_ffff;
    if hx >= 0x4086_2e42 {
        if hx >= 0x7ff0_0000 {
            return if (hx & 0xf_ffff) | bits as u32 != 0 {
                x + x
            } else if negative {
                0.0
            } else {
                x
            };
        }
        if x > O_THRESHOLD {
            return f64::INFINITY;
        }
        if x < U_THRESHOLD {
            return 0.0;
        }
    }
    let (mut hi, mut lo, mut k) = (0.0, 0.0, 0i32);
    if hx > 0x3fd6_2e42 {
        if hx < 0x3ff0_a2b2 {
            if negative {
                hi = x + LN2_HI;
                lo = -LN2_LO;
                k = -1;
            } else {
                hi = x - LN2_HI;
                lo = LN2_LO;
                k = 1;
            }
        } else {
            k = (INV_LN2 * x + if negative { -0.5 } else { 0.5 }) as i32;
            let t = k as f64;
            hi = x - t * LN2_HI;
            lo = t * LN2_LO;
        }
        x = hi - lo;
    } else if hx < 0x3e30_0000 {
        return 1.0 + x;
    }
    let t = x * x;
    let c = x - t * (P1 + t * (P2 + t * (P3 + t * (P4 + t * P5))));
    if k == 0 {
        return 1.0 - ((x * c) / (c - 2.0) - x);
    }
    let y = 1.0 - ((lo - (x * c) / (2.0 - c)) - hi);
    // k is added to the exponent of y
    let scale = |y: f64, k: i32| f64::from_bits(y.to_bits().wrapping_add(((k as i64) << 52) as u64));
    if k >= -1021 {
        scale(y, k)
    } else {
        scale(y, k + 1000) * TWOM1000
    }
}

/// `String.hashCode()` of Java.
pub fn java_hash(s: &str) -> i32 {
    s.encode_utf16()
        .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c as i32))
}

/// Which slots of a table are taken: bits, and above them a bit for each full word of the level below. Terms may be
/// made to have equal hashes, and probing slot by slot over them is quadratic; here the next free slot is a few steps
/// away wherever the search starts.
struct Full {
    levels: Vec<Vec<u64>>,
    cap: usize,
}

impl Full {
    fn new(cap: usize) -> Full {
        let mut f = Full {
            levels: Vec::new(),
            cap: 0,
        };
        f.grow(cap);
        f
    }

    /// Room for `cap` slots (never fewer than before), the new ones free.
    fn grow(&mut self, cap: usize) {
        self.cap = cap;
        let mut words = cap;
        for level in 0.. {
            words = words.div_ceil(64);
            if level == self.levels.len() {
                // (a level that is new has the full words of the one below it)
                let below = level.checked_sub(1).map(|l| &self.levels[l]);
                let mut bits = vec![0; words];
                for (i, _) in below.into_iter().flatten().enumerate().filter(|(_, w)| **w == u64::MAX) {
                    bits[i / 64] |= 1 << (i % 64);
                }
                self.levels.push(bits);
            } else {
                self.levels[level].resize(words, 0);
            }
            if words == 1 {
                break;
            }
        }
    }

    fn set(&mut self, mut at: usize) {
        for level in &mut self.levels {
            level[at / 64] |= 1 << (at % 64);
            if level[at / 64] != u64::MAX {
                break;
            }
            at /= 64;
        }
    }

    fn clear(&mut self, mut at: usize) {
        for level in &mut self.levels {
            let was_full = level[at / 64] == u64::MAX;
            level[at / 64] &= !(1 << (at % 64));
            if !was_full {
                break;
            }
            at /= 64;
        }
    }

    /// The first free slot at or after `at`, from the start again after the last (there must be one).
    fn free_from(&self, at: usize) -> usize {
        self.next(at).or_else(|| self.next(0)).expect("a table is never full")
    }

    fn next(&self, mut at: usize) -> Option<usize> {
        for (l, level) in self.levels.iter().enumerate() {
            let free = !level.get(at / 64)? & (u64::MAX << (at % 64));
            if free != 0 {
                let mut slot = at / 64 * 64 + free.trailing_zeros() as usize;
                for below in self.levels[..l].iter().rev() {
                    // (past the last word: no slot)
                    slot = slot * 64 + (!below.get(slot)?).trailing_zeros() as usize;
                }
                return Some(slot).filter(|s| *s < self.cap);
            }
            at = at / 64 + 1;
        }
        None
    }
}

/// The order in which Elasticsearch's `ObjectObjectPagedHashMap` — an open-addressing table that starts
/// sized for `capacity` entries — hands back keys put into it in the order given: the positions of the keys
/// (they must be distinct) in table order.
pub fn paged_map_order(keys: &[&str], capacity: usize) -> Vec<usize> {
    const LOAD: f32 = 0.6;
    let wanted = 1 + (capacity as f32 / LOAD) as i64;
    let highest_one_bit = |x: i64| if x <= 0 { 0 } else { 1i64 << (63 - x.leading_zeros()) };
    let mut cap = (highest_one_bit(wanted - 1) << 1).max(1) as usize;
    let mut max_size = (cap as f32 * LOAD) as usize;
    let hashes: Vec<i64> = keys.iter().map(|k| java_hash(k) as i64).collect();
    let mut table: Vec<Option<usize>> = vec![None; cap];
    let mut full = Full::new(cap);
    fn set(table: &mut [Option<usize>], full: &mut Full, hashes: &[i64], item: usize) {
        let mask = table.len() as i64 - 1;
        let slot = full.free_from((hashes[item] & mask) as usize);
        full.set(slot);
        table[slot] = Some(item);
    }
    for item in 0..keys.len() {
        if item >= max_size {
            // grow: the entries of the old slots are put again, then those the first pass pushed past the
            // old end
            let old = cap;
            cap *= 2;
            table.resize(cap, None);
            full.grow(cap);
            for i in 0..old {
                if let Some(moved) = table[i].take() {
                    full.clear(i);
                    set(&mut table, &mut full, &hashes, moved);
                }
            }
            let mut i = old;
            while i < cap {
                let Some(moved) = table[i].take() else { break };
                full.clear(i);
                set(&mut table, &mut full, &hashes, moved);
                i += 1;
            }
            max_size = (cap as f32 * LOAD) as usize;
        }
        set(&mut table, &mut full, &hashes, item);
    }
    table.into_iter().flatten().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const VECTORS: &str = include_str!("testdata/sig_vectors.txt");

    /// Scores computed by the heuristic classes of Elasticsearch 9.5.7 for random frequencies.
    #[test]
    fn heuristics_equal_the_reference_bit_for_bit() {
        let hs = [
            Heuristic::Jlh,
            Heuristic::Percentage,
            Heuristic::ChiSquare {
                include_negatives: false,
                superset: true,
            },
            Heuristic::ChiSquare {
                include_negatives: true,
                superset: true,
            },
            Heuristic::ChiSquare {
                include_negatives: false,
                superset: false,
            },
            Heuristic::ChiSquare {
                include_negatives: true,
                superset: false,
            },
            Heuristic::Gnd { superset: true },
            Heuristic::Gnd { superset: false },
            Heuristic::MutualInformation {
                include_negatives: false,
                superset: true,
            },
            Heuristic::MutualInformation {
                include_negatives: true,
                superset: true,
            },
            Heuristic::MutualInformation {
                include_negatives: false,
                superset: false,
            },
            Heuristic::MutualInformation {
                include_negatives: true,
                superset: false,
            },
        ];
        let mut checked = 0;
        for line in VECTORS.lines().filter(|l| l.starts_with("V ")) {
            let parts: Vec<&str> = line.split(' ').collect();
            let n: Vec<u64> = parts[1..5].iter().map(|x| x.parse().unwrap()).collect();
            for (h, want) in hs.iter().zip(&parts[5..]) {
                let got = h.score(n[0], n[1], n[2], n[3]);
                match (got, *want) {
                    (Err(_), "E") => {}
                    (Ok(x), want) if want != "E" => {
                        let want = f64::from_bits(u64::from_str_radix(want, 16).unwrap());
                        assert!(
                            x.to_bits() == want.to_bits() || (x.is_nan() && want.is_nan()),
                            "{h:?} {n:?}: {x:?} != {want:?}"
                        );
                    }
                    (got, want) => panic!("{h:?} {n:?}: {got:?} against {want}"),
                }
                checked += 1;
            }
        }
        assert!(checked > 1000);
    }

    /// Iteration orders of Elasticsearch's `ObjectObjectPagedHashMap` for the same keys.
    #[test]
    fn paged_map_order_equals_the_reference() {
        let words: Vec<&str> = VECTORS
            .lines()
            .find_map(|l| l.strip_prefix("W "))
            .unwrap()
            .split(' ')
            .collect();
        let mut checked = 0;
        for line in VECTORS.lines().filter(|l| l.starts_with("M ")) {
            let nums: Vec<usize> = line[2..].split(' ').map(|x| x.parse().unwrap()).collect();
            let (capacity, n) = (nums[0], nums[1]);
            assert_eq!(
                paged_map_order(&words[..n], capacity),
                nums[2..],
                "capacity {capacity}, {n} keys"
            );
            checked += 1;
        }
        assert!(checked >= 20);
        assert_eq!(java_hash("é"), 233);
        assert_eq!(java_hash("term-jz"), -1423635887);
    }

    /// Terms of equal hashes, as anybody can make them, take no longer than others: probing slot by slot, these
    /// needed 5 * 10^9 steps.
    #[test]
    fn equal_hashes_are_no_quadratic_work() {
        let keys: Vec<String> = (0..100_000u32)
            .map(|i| (0..17).map(|b| if i >> b & 1 == 1 { "BB" } else { "Aa" }).collect())
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        assert_eq!(java_hash(keys[0]), java_hash(keys[99_999]));
        let start = std::time::Instant::now();
        let got = paged_map_order(&keys, 10);
        assert!(start.elapsed().as_secs() < 5, "{:?}", start.elapsed());
        let mut all = got.clone();
        all.sort_unstable();
        assert!(all.into_iter().eq(0..keys.len()));
        // the order is that of probing slot by slot
        let slow = |keys: &[&str]| {
            let (mut table, mut n) = (vec![None; 16], 0);
            fn put(table: &mut [Option<usize>], hash: i32, item: usize) {
                let mut at = hash as usize & (table.len() - 1);
                while table[at].is_some() {
                    at = (at + 1) & (table.len() - 1);
                }
                table[at] = Some(item);
            }
            for i in 0..keys.len() {
                if n >= (table.len() as f32 * 0.6) as usize {
                    let old = table.len();
                    table.resize(old * 2, None);
                    for at in (0..old).chain(old..2 * old) {
                        match table[at].take() {
                            Some(m) => put(&mut table, java_hash(keys[m]), m),
                            None if at >= old => break,
                            None => {}
                        }
                    }
                }
                put(&mut table, java_hash(keys[i]), i);
                n += 1;
            }
            table.into_iter().flatten().collect::<Vec<usize>>()
        };
        for n in [1, 9, 100, 700, 3000] {
            assert_eq!(paged_map_order(&keys[..n], 5), slow(&keys[..n]), "{n}");
            let mixed: Vec<String> = (0..n)
                .map(|i| format!("{}{}", keys[i % 7], i / 3 * 31 + i % 3))
                .collect();
            let mixed: Vec<&str> = mixed.iter().map(String::as_str).collect();
            assert_eq!(paged_map_order(&mixed, 5), slow(&mixed), "{n} mixed");
        }
    }

    /// `Math.log` and `Math.exp` of the reference's Java.
    #[test]
    fn log_and_exp_equal_java() {
        let mut checked = 0;
        for line in VECTORS.lines() {
            let f: fn(f64) -> f64 = match line.as_bytes().first() {
                Some(b'L') => log,
                Some(b'E') => exp,
                _ => continue,
            };
            let mut nums = line[2..].split(' ').map(|x| u64::from_str_radix(x, 16).unwrap());
            let (x, want) = (f64::from_bits(nums.next().unwrap()), nums.next().unwrap());
            assert_eq!(f(x).to_bits(), want, "{line}");
            checked += 1;
        }
        assert_eq!(checked, 600);
    }
}
