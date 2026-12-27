//! HyperLogLog (p = 12, 4096 registers, standard error ≈ 1.6%) with small-range correction.

const P: u32 = 12;
/// Registers, a byte each.
pub const M: usize = 1 << P;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hll {
    reg: Vec<u8>,
}

impl Default for Hll {
    fn default() -> Self {
        Self::new()
    }
}

impl Hll {
    pub fn new() -> Self {
        Hll { reg: vec![0; M] }
    }
    pub const BYTES: usize = M;

    /// Add a 64-bit hash of a value.
    #[inline]
    pub fn add_hash(&mut self, h: u64) {
        let idx = (h >> (64 - P)) as usize;
        let rest = (h << P) | (1 << (P - 1)); // sentinel so that leading_zeros is bounded
        let rank = rest.leading_zeros() as u8 + 1;
        if rank > self.reg[idx] {
            self.reg[idx] = rank;
        }
    }
    pub fn merge(&mut self, o: &Hll) {
        for (a, b) in self.reg.iter_mut().zip(&o.reg) {
            *a = (*a).max(*b);
        }
    }
    pub fn estimate(&self) -> f64 {
        let m = M as f64;
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let sum: f64 = self.reg.iter().map(|r| 2f64.powi(-(*r as i32))).sum();
        let raw = alpha * m * m / sum;
        let zeros = self.reg.iter().filter(|r| **r == 0).count();
        if raw <= 2.5 * m && zeros > 0 {
            m * (m / zeros as f64).ln() // linear counting at small cardinalities
        } else {
            raw
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdb_common::hash::hash_u64;

    #[test]
    fn accuracy_and_merge() {
        for n in [0u64, 1, 10, 100, 1000, 10_000, 100_000, 1_000_000] {
            let mut h = Hll::new();
            for i in 0..n {
                h.add_hash(hash_u64(i));
                h.add_hash(hash_u64(i)); // repeats have no effect
            }
            let est = h.estimate();
            let err = if n == 0 { est } else { (est - n as f64).abs() / n as f64 };
            assert!(err < 0.05, "n={n} est={est}");
        }
        // merge = set union, independent of the partitioning
        let (mut a, mut b, mut all) = (Hll::new(), Hll::new(), Hll::new());
        for i in 0..50_000u64 {
            if i % 3 == 0 {
                a.add_hash(hash_u64(i))
            } else {
                b.add_hash(hash_u64(i))
            }
            all.add_hash(hash_u64(i));
        }
        a.merge(&b);
        assert_eq!(a, all);
    }
}
