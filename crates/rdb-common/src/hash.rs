//! Stable (independent of the Rust version) hashes: routing, bloom, HLL.

#[inline]
pub fn mix64(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^ (x >> 33)
}

/// 64-bit hash of bytes (reads 8 bytes at a time, murmur3 finalizer).
#[inline]
pub fn hash_bytes(b: &[u8]) -> u64 {
    let mut h: u64 = 0x9e37_79b9_7f4a_7c15 ^ (b.len() as u64).wrapping_mul(0xff51_afd7_ed55_8ccd);
    let mut chunks = b.chunks_exact(8);
    for c in &mut chunks {
        let v = u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]);
        h = (h ^ mix64(v)).rotate_left(27).wrapping_mul(0x9fb2_1c65_1e98_df25);
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        let mut t = [0u8; 8];
        t[..rem.len()].copy_from_slice(rem);
        h = (h ^ mix64(u64::from_le_bytes(t)))
            .rotate_left(27)
            .wrapping_mul(0x9fb2_1c65_1e98_df25);
    }
    mix64(h)
}

#[inline]
pub fn hash_u64(v: u64) -> u64 {
    mix64(v ^ 0x9e37_79b9_7f4a_7c15)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stable_values() {
        // values are pinned: the on-disk shard layout depends on them
        assert_eq!(hash_bytes(b""), 0x9ca0_66f1_a4ab_2eea);
        assert_eq!(hash_bytes(b"abcdefgh\0"), 0x8c79_3b23_899f_af36);
        assert_eq!(hash_u64(1), 0x25b7_75fa_eca8_f520);
        assert_ne!(hash_bytes(b"a"), hash_bytes(b"b"));
        assert_ne!(hash_bytes(b"abcdefgh"), hash_bytes(b"abcdefgh\0"));
        if cfg!(miri) {
            return;
        }
        let mut buckets = [0u32; 16];
        for i in 0..16000u32 {
            buckets[(hash_bytes(format!("k{i}").as_bytes()) % 16) as usize] += 1;
        }
        assert!(buckets.iter().all(|&c| (800..1200).contains(&c)), "{buckets:?}");
    }
}
