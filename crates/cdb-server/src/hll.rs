//! Cardinality estimation as in Elasticsearch (HyperLogLog++ from `HyperLogLogPlusPlus`):
//! value hash (MurmurHash3 x64_128 h1 for strings, BitMixer.mix64 for numbers), linear counting of
//! encoded 25-bit hashes up to the threshold `(2^p / 4) * 0.75`, then HLL registers and the estimate
//! `m * ln(m / zero registers)`, as long as it is not above the empirical threshold for p.
//! Bias correction (bias tables) is not implemented: it is only needed for estimates above the threshold (see compatibility.md).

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
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    let (mut h1, mut h2) = (0u64, 0u64);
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

/// Estimate of the number of distinct values from their 64-bit hashes.
pub fn estimate(hashes: &[u64], p: u32) -> u64 {
    let lc_threshold = (((1usize << p) / 4) as f64 * 0.75) as usize;
    let mut enc: Vec<u32> = hashes.iter().map(|h| encode(*h, p)).collect();
    enc.sort_unstable();
    enc.dedup();
    if enc.len() <= lc_threshold {
        return enc.len() as u64;
    }
    let m = 1usize << p;
    let mut reg = vec![0u8; m];
    for &h in hashes {
        let idx = (h >> (64 - p)) as usize;
        let run = 1 + (h << p).leading_zeros().min(64 - p);
        reg[idx] = reg[idx].max(run as u8);
    }
    let zeros = reg.iter().filter(|r| **r == 0).count();
    if zeros > 0 {
        let lc = (m as f64 * (m as f64 / zeros as f64).ln()).round() as u64;
        if lc <= THRESHOLDS[(p - 4) as usize] {
            return lc;
        }
    }
    let alpha = match p {
        4 => 0.673,
        5 => 0.697,
        6 => 0.709,
        _ => 0.7213 / (1.0 + 1.079 / m as f64),
    };
    let inv: f64 = reg.iter().map(|r| 1.0 / (1u64 << r) as f64).sum();
    (alpha * m as f64 * m as f64 / inv).round() as u64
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
}
