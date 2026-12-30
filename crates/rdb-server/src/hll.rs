//! Cardinality estimation as in Elasticsearch (HyperLogLog++ from `HyperLogLogPlusPlus`):
//! value hash (MurmurHash3 x64_128 h1 for strings, BitMixer.mix64 for numbers), linear counting of
//! encoded 25-bit hashes up to the threshold `(2^p / 4) * 0.75`, then HLL registers and the estimate
//! `m * ln(m / zero registers)`, as long as it is not above the empirical threshold for p.
//! Above that threshold the raw estimate is corrected with the empirical bias tables (`hll_tables`).

const P2: u32 = 25;

fn fmix64(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^= k >> 33;
    k
}

/// MurmurHash3 x64_128, seed 0, first half (h1) — like `MurmurHash3.hash128(...).h1` in ES.
pub fn murmur3_128_h1(data: &[u8]) -> u64 {
    murmur3_128(data).0
}

/// MurmurHash3 x64_128, seed 0: (h1, h2).
pub fn murmur3_128(data: &[u8]) -> (u64, u64) {
    murmur3_128_seeded(data, 0)
}

/// MurmurHash3 x64_128: (h1, h2).
pub fn murmur3_128_seeded(data: &[u8], seed: u64) -> (u64, u64) {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    let (mut h1, mut h2) = (seed, seed);
    let n = data.len() / 16;
    for i in 0..n {
        let b = &data[i * 16..i * 16 + 16];
        let mut k1 = u64::from_le_bytes(b[0..8].try_into().unwrap_or([0; 8]));
        let mut k2 = u64::from_le_bytes(b[8..16].try_into().unwrap_or([0; 8]));
        k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1
            .rotate_left(27)
            .wrapping_add(h2)
            .wrapping_mul(5)
            .wrapping_add(0x52dc_e729);
        k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
        h2 ^= k2;
        h2 = h2
            .rotate_left(31)
            .wrapping_add(h1)
            .wrapping_mul(5)
            .wrapping_add(0x3849_5ab5);
    }
    // the last 0-15 bytes as two little-endian words padded with zeros
    let tail = &data[n * 16..];
    let mut buf = [0u8; 16];
    buf[..tail.len()].copy_from_slice(tail);
    let mut k1 = u64::from_le_bytes(buf[0..8].try_into().unwrap_or([0; 8]));
    let mut k2 = u64::from_le_bytes(buf[8..16].try_into().unwrap_or([0; 8]));
    if tail.len() > 8 {
        k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
        h2 ^= k2;
    }
    if !tail.is_empty() {
        k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
        h1 ^= k1;
    }
    let len = data.len() as u64;
    h1 ^= len;
    h2 ^= len;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = fmix64(h1);
    h2 = fmix64(h2);
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    (h1, h2)
}

/// `com.carrotsearch.hppc.BitMixer.mix64` — hash of numeric values in the cardinality aggregation.
pub fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 32)).wrapping_mul(0x4cd6_944c_5cc2_0b6d);
    z = (z ^ (z >> 29)).wrapping_mul(0xfc12_c5b1_9d32_59e9);
    z ^ (z >> 32)
}

/// HLL precision from precision_threshold (`HyperLogLogPlusPlus.precisionFromThreshold`).
pub fn precision_from_threshold(t: u64) -> u32 {
    let entries = (t as f64 / 0.75).ceil() as u64;
    let bits = 64 - (entries * 4).leading_zeros();
    bits.clamp(4, 18)
}

fn encode(hash: u64, p: u32) -> u32 {
    let e = hash >> (64 - P2);
    let mask = (1u64 << (P2 - p)) - 1;
    if e & mask == 0 {
        let run = 1 + (hash << P2).leading_zeros().min(64 - P2) as u64;
        ((e << 7) | (run << 1) | 1) as u32
    } else {
        (e << 1) as u32
    }
}

const THRESHOLDS: [u64; 15] = [
    10, 20, 40, 80, 220, 400, 900, 1800, 3100, 6500, 11500, 20000, 50000, 120000, 350000,
];

/// Number of nearest raw estimates the bias is interpolated over.
const BIAS_K: usize = 6;

/// `m * ln(m / v)`: the linear-counting estimate for `v` empty slots out of `m`.
fn linear_counting(m: f64, v: f64) -> u64 {
    (m * (m / v).ln()).round() as u64
}

/// The bias of a raw estimate `e` at precision `p`: a weighted mean over the nearest table entries, with
/// the weights paired to the entries the way `AbstractHyperLogLog.estimateBias` pairs them.
fn estimate_bias(e: f64, p: u32) -> f64 {
    let raw = crate::hll_tables::RAW_ESTIMATE_DATA[(p - 4) as usize];
    let bias = crate::hll_tables::BIAS_DATA[(p - 4) as usize];
    let mut weights = [0.0f64; BIAS_K];
    let mut index = bias.len() - BIAS_K;
    for (i, r) in raw.iter().enumerate() {
        let w = 1.0 / (r - e).abs();
        let j = i % BIAS_K;
        if w.is_infinite() {
            return bias[i];
        } else if weights[j] >= w {
            index = i - BIAS_K;
            break;
        }
        weights[j] = w;
    }
    let (mut weight_sum, mut bias_sum) = (0.0, 0.0);
    for (i, w) in weights.iter().enumerate() {
        bias_sum += w * bias[index + i];
        weight_sum += w;
    }
    bias_sum / weight_sum
}

/// Estimate of the number of distinct values from their 64-bit hashes. Up to the linear-counting threshold
/// of the precision the distinct 25-bit encoded hashes are counted (and corrected for their collisions);
/// beyond it the registers give the estimate, with the bias correction of HyperLogLog++.
#[cfg(test)]
pub fn estimate(hashes: &[u64], p: u32) -> u64 {
    let mut s = Sketch::new(p);
    for &h in hashes {
        s.add(h);
    }
    s.estimate()
}

/// The linear-counting threshold of precision `p`: up to this many distinct encoded hashes are counted.
fn lc_threshold(p: u32) -> usize {
    (((1usize << p) / 4) as f64 * 0.75) as usize
}

/// The register (index, run length) an encoded hash stands for: the same as the hash itself gives
/// (`HyperLogLogPlusPlus.decodeIndex` / `decodeRunLen`). An encoded hash keeps the top 25 bits of the hash
/// and, when the bits below the index among them are all zero, the run length of the bits after them.
fn decode(e: u32, p: u32) -> (usize, u8) {
    if e & 1 == 1 {
        let top = e >> 7;
        let run = (e >> 1) & 63;
        ((top >> (P2 - p)) as usize, (P2 - p + run) as u8)
    } else {
        let top = e >> 1;
        let low = top & ((1u32 << (P2 - p)) - 1);
        // the run of the bits after the index, within the P2 - p bits (`low` is not zero here)
        let run = 1 + low.leading_zeros() - (32 - (P2 - p));
        ((top >> (P2 - p)) as usize, run as u8)
    }
}

/// A HyperLogLog++ sketch of precision `p` built from value hashes, as Elasticsearch's collector keeps one:
/// the distinct encoded hashes while there are at most the linear-counting threshold of them, the registers
/// after that. Its estimate is the one [`estimate`] gives for the same hashes in any order and with any
/// repeats, and two sketches merge into the sketch of the union of their hashes.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct Sketch {
    p: u32,
    /// the distinct encoded hashes (empty once the registers are made)
    enc: rustc_hash::FxHashSet<u32>,
    /// `2^p` registers, empty while the encoded hashes are counted
    reg: Vec<u8>,
}

impl Sketch {
    pub fn new(p: u32) -> Sketch {
        Sketch {
            p,
            enc: rustc_hash::FxHashSet::default(),
            reg: Vec::new(),
        }
    }

    #[inline]
    pub fn add(&mut self, h: u64) {
        if self.reg.is_empty() {
            self.add_encoded(encode(h, self.p));
        } else {
            let idx = (h >> (64 - self.p)) as usize;
            let run = (1 + (h << self.p).leading_zeros().min(64 - self.p)) as u8;
            let r = &mut self.reg[idx];
            *r = (*r).max(run);
        }
    }

    fn add_encoded(&mut self, e: u32) {
        if self.reg.is_empty() {
            self.enc.insert(e);
            if self.enc.len() > lc_threshold(self.p) {
                self.upgrade();
            }
        } else {
            let (idx, run) = decode(e, self.p);
            let r = &mut self.reg[idx];
            *r = (*r).max(run);
        }
    }

    /// From counting the encoded hashes to the registers.
    fn upgrade(&mut self) {
        self.reg = vec![0u8; 1 << self.p];
        for e in std::mem::take(&mut self.enc) {
            let (idx, run) = decode(e, self.p);
            self.reg[idx] = self.reg[idx].max(run);
        }
    }

    /// Adds the hashes of `o` (of the same precision).
    pub fn merge(&mut self, mut o: Sketch) {
        debug_assert_eq!(self.p, o.p);
        if self.reg.is_empty() && !o.reg.is_empty() {
            std::mem::swap(self, &mut o);
        }
        if o.reg.is_empty() {
            for e in o.enc {
                self.add_encoded(e);
            }
        } else {
            for (a, b) in self.reg.iter_mut().zip(&o.reg) {
                *a = (*a).max(*b);
            }
        }
    }

    pub fn estimate(&self) -> u64 {
        if self.reg.is_empty() {
            let slots = (1u64 << P2) as f64;
            return linear_counting(slots, slots - self.enc.len() as f64);
        }
        registers_estimate(&self.reg, self.p)
    }
}

/// The estimate of HyperLogLog++ from the `2^p` registers (past the linear-counting phase).
fn registers_estimate(reg: &[u8], p: u32) -> u64 {
    let m = 1usize << p;
    let mf = m as f64;
    // (the reference has constants for 16 and 32 registers only; 64 take the general formula)
    let alpha_mm = match p {
        4 => 0.673,
        5 => 0.697,
        _ => 0.7213 / (1.0 + 1.079 / mf),
    } * mf
        * mf;
    // (summed in register order, as the reference does)
    let mut inv = 0.0f64;
    let mut zeros = 0usize;
    for r in reg {
        inv += 1.0 / (1u64 << r) as f64;
        zeros += (*r == 0) as usize;
    }
    let e1 = alpha_mm / inv;
    let e2 = if e1 <= 5.0 * mf { e1 - estimate_bias(e1, p) } else { e1 };
    let h = if zeros != 0 {
        linear_counting(mf, zeros as f64)
    } else {
        e2.round() as u64
    };
    if h <= THRESHOLDS[(p - 4) as usize] {
        h
    } else {
        e2.round() as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reference_values() {
        // reference MurmurHash3_x64_128 (seed 0): "hello" → h1 = 0xcbd8a7b341bd9b02
        assert_eq!(murmur3_128_h1(b"hello"), 0xcbd8_a7b3_41bd_9b02);
        assert_eq!(precision_from_threshold(3000), 14);
        assert_eq!(precision_from_threshold(1000), 13);
        let hs: Vec<u64> = (0..100u64).map(mix64).collect();
        assert_eq!(estimate(&hs, 14), 100);
    }

    /// Estimates of `HyperLogLogPlusPlus` of Elasticsearch 9.5.7 after collecting `mix64(1..=n)`: one line per
    /// precision, `n:estimate` pairs.
    #[rustfmt::skip]
    const ORACLE: &[(u32, &str)] = &[
        (4, "1:1 2:2 3:3 4:3 5:5 6:6 8:9 10:11 13:13 17:18 23:18 31:21 42:30 57:43 78:75 106:111 145:139 198:159 271:181 371:200 508:308 695:682 952:1541 1304:1827 1786:2650 2446:3039 3351:5502 4590:5680 6288:6519 8614:7650 11801:9504 16167:12490 22148:14185 30342:18912 41568:30597 56948:43929"),
        (5, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:11 13:13 17:18 23:20 31:24 42:36 57:53 78:78 106:102 145:130 198:166 271:209 371:245 508:324 695:585 952:1188 1304:1564 1786:2572 2446:3215 3351:4266 4590:5523 6288:7549 8614:9272 11801:11610 16167:15733 22148:19645 30342:27991 41568:40636 56948:53210"),
        (6, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:18 23:20 31:24 42:37 57:50 78:67 106:101 145:146 198:202 271:266 371:348 508:438 695:661 952:1061 1304:1329 1786:1961 2446:2785 3351:3961 4590:6052 6288:7552 8614:8745 11801:11244 16167:14991 22148:21031 30342:30583 41568:39520 56948:55960"),
        (7, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:28 42:38 57:52 78:70 106:99 145:148 198:203 271:283 371:379 508:478 695:679 952:1005 1304:1335 1786:1880 2446:2592 3351:3958 4590:5726 6288:7188 8614:9310 11801:12619 16167:16016 22148:22803 30342:31998 41568:40536 56948:55493"),
        (8, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:56 78:75 106:102 145:142 198:198 271:271 371:381 508:503 695:686 952:951 1304:1272 1786:1829 2446:2596 3351:3639 4590:5225 6288:6955 8614:9129 11801:12107 16167:15641 22148:21625 30342:30812 41568:41168 56948:56851"),
        (9, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:150 198:210 271:279 371:379 508:521 695:697 952:991 1304:1311 1786:1810 2446:2451 3351:3432 4590:4918 6288:6325 8614:8577 11801:11684 16167:15537 22148:21054 30342:29194 41568:40633 56948:55389"),
        (10, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:205 271:275 371:369 508:509 695:696 952:963 1304:1334 1786:1779 2446:2460 3351:3401 4590:4780 6288:6253 8614:8752 11801:11547 16167:16133 22148:22273 30342:31012 41568:43406 56948:59282"),
        (11, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:198 271:271 371:371 508:509 695:686 952:959 1304:1307 1786:1779 2446:2418 3351:3372 4590:4616 6288:6170 8614:8493 11801:11398 16167:15818 22148:22105 30342:30447 41568:42389 56948:58018"),
        (12, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:198 271:271 371:371 508:508 695:695 952:956 1304:1308 1786:1773 2446:2412 3351:3290 4590:4531 6288:6164 8614:8474 11801:11556 16167:15753 22148:21753 30342:29780 41568:41455 56948:56754"),
        (13, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:198 271:271 371:371 508:508 695:695 952:952 1304:1304 1786:1778 2446:2436 3351:3313 4590:4550 6288:6184 8614:8494 11801:11669 16167:16053 22148:22117 30342:30248 41568:41351 56948:57239"),
        (14, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:198 271:271 371:371 508:508 695:695 952:952 1304:1304 1786:1786 2446:2446 3351:3333 4590:4563 6288:6215 8614:8497 11801:11804 16167:16128 22148:21896 30342:30174 41568:41525 56948:57108"),
        (15, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:198 271:271 371:371 508:508 695:695 952:952 1304:1304 1786:1786 2446:2446 3351:3351 4590:4590 6288:6272 8614:8590 11801:11761 16167:16074 22148:22434 30342:29803 41568:41622 56948:57088"),
        (16, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:198 271:271 371:371 508:508 695:695 952:952 1304:1304 1786:1786 2446:2446 3351:3351 4590:4590 6288:6288 8614:8614 11801:11802 16167:16156 22148:22214 30342:30373 41568:41670 56948:57772"),
        (17, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:198 271:271 371:371 508:508 695:695 952:952 1304:1304 1786:1786 2446:2446 3351:3351 4590:4590 6288:6288 8614:8614 11801:11802 16167:16168 22148:22146 30342:30406 41568:41665 56948:57099"),
        (18, "1:1 2:2 3:3 4:4 5:5 6:6 8:8 10:10 13:13 17:17 23:23 31:31 42:42 57:57 78:78 106:106 145:145 198:198 271:271 371:371 508:508 695:695 952:952 1304:1304 1786:1786 2446:2446 3351:3351 4590:4590 6288:6288 8614:8614 11801:11802 16167:16168 22148:22146 30342:30343 41568:41569 56948:57005"),
    ];

    /// The estimate as it was computed before the linear-counting phase stopped counting at the threshold.
    fn estimate_reference(hashes: &[u64], p: u32) -> u64 {
        let lc_threshold = (((1usize << p) / 4) as f64 * 0.75) as usize;
        let mut enc: Vec<u32> = hashes.iter().map(|h| encode(*h, p)).collect();
        enc.sort_unstable();
        enc.dedup();
        if enc.len() <= lc_threshold {
            let slots = (1u64 << P2) as f64;
            return linear_counting(slots, slots - enc.len() as f64);
        }
        estimate(hashes, p)
    }

    /// The estimate as it was computed before the sketch: the encoded hashes counted up to the threshold, the
    /// registers from all raw hashes.
    fn estimate_direct(hashes: &[u64], p: u32) -> u64 {
        let lc_threshold = (((1usize << p) / 4) as f64 * 0.75) as usize;
        let mut enc: rustc_hash::FxHashSet<u32> = rustc_hash::FxHashSet::default();
        let small = hashes.iter().all(|h| {
            enc.insert(encode(*h, p));
            enc.len() <= lc_threshold
        });
        if small {
            let slots = (1u64 << P2) as f64;
            return linear_counting(slots, slots - enc.len() as f64);
        }
        let mut reg = vec![0u8; 1 << p];
        for &h in hashes {
            let idx = (h >> (64 - p)) as usize;
            let run = 1 + (h << p).leading_zeros().min(64 - p);
            reg[idx] = reg[idx].max(run as u8);
        }
        registers_estimate(&reg, p)
    }

    /// Hashes with long runs of zero bits too (the encoded form keeps a run length then).
    fn test_hashes(n: usize, seed: u64) -> Vec<u64> {
        (0..n as u64)
            .map(|i| {
                let h = mix64(i.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ seed);
                match i % 7 {
                    0 => h & !(((1u64 << 30) - 1) << 20),
                    1 => h & (u64::MAX << 50),
                    2 => h & (u64::MAX << 63),
                    3 => h >> (i % 64),
                    _ => h,
                }
            })
            .collect()
    }

    /// MurmurHash3 x64_128 h1 with the tail read byte by byte, as before the padded read.
    fn murmur3_h1_bytewise(data: &[u8]) -> u64 {
        const C1: u64 = 0x87c3_7b91_1142_53d5;
        const C2: u64 = 0x4cf5_ad43_2745_937f;
        let (mut h1, mut h2) = (0u64, 0u64);
        let n = data.len() / 16;
        for i in 0..n {
            let b = &data[i * 16..i * 16 + 16];
            let mut k1 = u64::from_le_bytes(b[0..8].try_into().unwrap());
            let mut k2 = u64::from_le_bytes(b[8..16].try_into().unwrap());
            k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
            h1 ^= k1;
            h1 = h1
                .rotate_left(27)
                .wrapping_add(h2)
                .wrapping_mul(5)
                .wrapping_add(0x52dc_e729);
            k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
            h2 ^= k2;
            h2 = h2
                .rotate_left(31)
                .wrapping_add(h1)
                .wrapping_mul(5)
                .wrapping_add(0x3849_5ab5);
        }
        let tail = &data[n * 16..];
        let (mut k1, mut k2) = (0u64, 0u64);
        for (i, &b) in tail.iter().enumerate() {
            if i < 8 {
                k1 |= (b as u64) << (8 * i);
            } else {
                k2 |= (b as u64) << (8 * (i - 8));
            }
        }
        if tail.len() > 8 {
            k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
            h2 ^= k2;
        }
        if !tail.is_empty() {
            k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
            h1 ^= k1;
        }
        let len = data.len() as u64;
        h1 ^= len;
        h2 ^= len;
        h1 = h1.wrapping_add(h2);
        h2 = h2.wrapping_add(h1);
        h1 = fmix64(h1);
        h2 = fmix64(h2);
        h1.wrapping_add(h2)
    }

    #[test]
    fn murmur3_equals_the_bytewise_tail_at_every_length() {
        let bytes: Vec<u8> = (0..200u64).map(|i| (mix64(i) >> 13) as u8).collect();
        for len in 0..bytes.len() {
            for start in [0, 1, 7] {
                let d = &bytes[start..(start + len).min(bytes.len())];
                assert_eq!(murmur3_128_h1(d), murmur3_h1_bytewise(d), "length {}", d.len());
            }
        }
        assert_eq!(
            murmur3_128_h1("Ünïcødé ✓".as_bytes()),
            murmur3_h1_bytewise("Ünïcødé ✓".as_bytes())
        );
    }

    #[test]
    fn decoding_an_encoded_hash_gives_the_register_of_the_hash() {
        for p in 4..=18 {
            for h in test_hashes(20_000, p as u64) {
                let idx = (h >> (64 - p)) as usize;
                let run = (1 + (h << p).leading_zeros().min(64 - p)) as u8;
                assert_eq!(decode(encode(h, p), p), (idx, run), "precision {p}, hash {h:#x}");
            }
        }
    }

    #[test]
    fn sketches_and_their_merges_estimate_as_all_hashes_together() {
        for p in [4, 5, 9, 12, 14, 18] {
            let lc = (((1usize << p) / 4) as f64 * 0.75) as usize;
            for n in [0, 1, 7, lc - 1, lc, lc + 1, lc + 2, 2 * lc + 5, 6 * lc, 40_000] {
                let hs = test_hashes(n, n as u64 + p as u64);
                let want = estimate_direct(&hs, p);
                assert_eq!(estimate(&hs, p), want, "precision {p}, {n} hashes");
                // split into parts of different sizes with overlaps, merged in both orders
                for parts in [2usize, 3, 7] {
                    let mut sk: Vec<Sketch> = (0..parts).map(|_| Sketch::new(p)).collect();
                    for (i, &h) in hs.iter().enumerate() {
                        let k = (i * i + i / 3) % parts;
                        sk[k].add(h);
                        if i % 5 == 0 {
                            sk[(k + 1) % parts].add(h);
                        }
                    }
                    let mut fwd = Sketch::new(p);
                    for s in sk.iter().cloned() {
                        fwd.merge(s);
                    }
                    assert_eq!(fwd.estimate(), want, "precision {p}, {n} hashes, {parts} parts");
                    let mut back = sk.pop().unwrap_or_else(|| Sketch::new(p));
                    while let Some(s) = sk.pop() {
                        back.merge(s);
                    }
                    assert_eq!(
                        back.estimate(),
                        want,
                        "precision {p}, {n} hashes, {parts} parts reversed"
                    );
                }
            }
        }
    }

    #[test]
    fn repeated_hashes_and_the_threshold_do_not_change_the_estimate() {
        for p in [4, 10, 14, 18] {
            let lc = (((1usize << p) / 4) as f64 * 0.75) as usize;
            for n in [0, 1, lc - 1, lc, lc + 1, lc + 2, 3 * lc] {
                let hs: Vec<u64> = (1..=n as u64).map(mix64).collect();
                let mut twice = hs.clone();
                twice.extend(hs.iter().rev());
                let want = estimate_reference(&hs, p);
                assert_eq!(estimate(&hs, p), want, "precision {p}, {n} values");
                assert_eq!(estimate(&twice, p), want, "precision {p}, {n} values twice");
            }
        }
    }

    #[test]
    fn estimates_match_the_reference_at_every_precision() {
        for (p, pairs) in ORACLE {
            for pair in pairs.split(' ') {
                let (n, want) = pair.split_once(':').unwrap();
                let (n, want): (u64, u64) = (n.parse().unwrap(), want.parse().unwrap());
                let hs: Vec<u64> = (1..=n).map(mix64).collect();
                assert_eq!(estimate(&hs, *p), want, "precision {p}, {n} values");
            }
        }
    }
}
