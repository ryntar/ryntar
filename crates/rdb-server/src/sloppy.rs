//! Lucene's `SloppyMath.haversinMeters`: the great-circle distance Elasticsearch reports for geo points
//! (ES|QL `ST_DISTANCE`), with Lucene's table-based `cos` and `asin`. The tables are built as Lucene builds
//! them, with fdlibm (`StrictMath` in Java, the `libm` crate here), so every value is bit-identical.

use rdb_common::sync::OnceLock;

const TO_METERS: f64 = 6_371_008.771_4;
const ONE_DIV_F2: f64 = 1.0 / 2.0;
const ONE_DIV_F3: f64 = 1.0 / 6.0;
const ONE_DIV_F4: f64 = 1.0 / 24.0;
const SIN_COS_TABS_SIZE: usize = (1 << 11) + 1;
const ASIN_TABS_SIZE: usize = (1 << 13) + 1;

/// Entries where fdlibm's `sin` / `cos` in the `libm` crate differ by one ulp from Java's `StrictMath`:
/// (0 = sin, 1 = cos; index; Lucene's value). Taken from Lucene 10.5.2; the test checks every table.
const SIN_COS_FIXES: &[(u8, usize, u64)] = &[
    (0, 300, 0x3fe9777ef4c7d742),
    (0, 305, 0x3fe9c2d110f075c2),
    (0, 386, 0x3feda383a9668988),
    (0, 560, 0x3fefa7557f08a516),
    (0, 594, 0x3feefe220c0b95ec),
    (0, 699, 0x3feae068f345ecf0),
    (0, 715, 0x3fe9fdf4f13149de),
    (0, 743, 0x3fe84b7111af83fa),
    (0, 765, 0x3fe6d5afef4aafce),
    (0, 1405, 0xbfed733f508c0e00),
    (0, 1589, 0xbfef93f14f85ac08),
    (0, 1602, 0xbfef58a2b1789e84),
    (0, 1611, 0xbfef2817fc4609ce),
    (0, 1636, 0xbfee817bab4cd10c),
    (0, 1682, 0xbfecd7d9898b32f6),
    (0, 1767, 0xbfe84b7111af83fc),
    (0, 1777, 0xbfe7a4f707bf97d0),
    (0, 1778, 0xbfe79400574f55e6),
    (1, 237, 0x3fe7e83f87b03686),
    (1, 242, 0x3fe79400574f55e4),
    (1, 688, 0xbfe073879922ffec),
    (1, 775, 0xbfe71bac960e41be),
    (1, 797, 0xbfe88c66e7481ba0),
    (1, 934, 0xbfeec9b2d3c3bf84),
    (1, 943, 0xbfef045a14cf738c),
    (1, 954, 0xbfef43d085ff92dc),
    (1, 964, 0xbfef7599a3a12078),
    (1, 972, 0xbfef97f924c9099a),
    (1, 1149, 0xbfedacf42ce68aba),
    (1, 1204, 0xbfeb3e4d3ef55710),
    (1, 1228, 0xbfe9ef43ef29af94),
    (1, 1824, 0x3fe8bc806b151742),
    (1, 1826, 0x3fe8dc45331698cc),
    (1, 1910, 0x3fed2cb220e0ef9e),
    (1, 1911, 0x3fed36fc7bcbfbdc),
    (1, 1951, 0x3fee97ec36016b32),
];

pub struct Tabs {
    delta_hi: f64,
    delta_lo: f64,
    indexer: f64,
    max_for_modulo: f64,
    // (of this length, not vectors: a masked index needs no check)
    sin: [f64; SIN_COS_TABS_SIZE],
    cos: [f64; SIN_COS_TABS_SIZE],
    asin_max: f64,
    asin_delta: f64,
    asin_indexer: f64,
    asin: [Vec<f64>; 5],
}

/// The tables: who takes many cosines asks for them once.
pub fn tabs() -> &'static Tabs {
    static T: OnceLock<Tabs> = OnceLock::new();
    T.get_or_init(|| {
        let pio2_hi = f64::from_bits(0x3ff921fb54400000);
        let pio2_lo = f64::from_bits(0x3dd0b4611a626331);
        let (twopi_hi, twopi_lo) = (4.0 * pio2_hi, 4.0 * pio2_lo);
        let delta_hi = twopi_hi / 2048.0;
        let delta_lo = twopi_lo / 2048.0;
        let indexer = 1.0 / (delta_hi + delta_lo);
        let mut sin = [0.0; SIN_COS_TABS_SIZE];
        let mut cos = [0.0; SIN_COS_TABS_SIZE];
        for i in 0..SIN_COS_TABS_SIZE {
            let angle = i as f64 * delta_hi + i as f64 * delta_lo;
            let mut s = libm::sin(angle);
            let mut c = libm::cos(angle);
            match i {
                1024 | 2048 => s = 0.0,
                512 | 1536 => c = 0.0,
                _ => {}
            }
            sin[i] = s;
            cos[i] = c;
        }
        for &(table, i, bits) in SIN_COS_FIXES {
            let tab = if table == 0 { &mut sin } else { &mut cos };
            tab[i] = f64::from_bits(bits);
        }
        let asin_max = libm::sin(73.0f64.to_radians());
        let asin_delta = asin_max / 8192.0;
        let mut t: [Vec<f64>; 5] = std::array::from_fn(|_| vec![0.0; ASIN_TABS_SIZE]);
        for i in 0..ASIN_TABS_SIZE {
            let x = i as f64 * asin_delta;
            t[0][i] = libm::asin(x);
            let inv = 1.0 / (1.0 - x * x);
            let inv05 = libm::sqrt(inv);
            let inv15 = inv05 * inv;
            let inv25 = inv15 * inv;
            let inv35 = inv25 * inv;
            t[1][i] = inv05;
            t[2][i] = x * inv15 * 0.5;
            t[3][i] = (1.0 + 2.0 * x * x) * inv25 * ONE_DIV_F3;
            t[4][i] = (5.0 + 2.0 * x * (2.0 + x * (5.0 - 2.0 * x))) * inv35 * ONE_DIV_F4;
        }
        Tabs {
            delta_hi,
            delta_lo,
            indexer,
            max_for_modulo: (4194303.0 / indexer) * 0.99,
            sin,
            cos,
            asin_max,
            asin_delta,
            asin_indexer: 1.0 / asin_delta,
            asin: t,
        }
    })
}

impl Tabs {
    /// Lucene's `SloppyMath.cos`.
    #[inline]
    pub fn cos(&self, a: f64) -> f64 {
        let a = a.abs();
        if a > self.max_for_modulo {
            return libm::cos(a);
        }
        let mut index = (a * self.indexer + 0.5) as i32;
        let delta = (a - index as f64 * self.delta_hi) - index as f64 * self.delta_lo;
        index &= (SIN_COS_TABS_SIZE - 2) as i32;
        let (c, s) = (self.cos[index as usize], self.sin[index as usize]);
        c + delta * (-s + delta * (-c * ONE_DIV_F2 + delta * (s * ONE_DIV_F3 + delta * c * ONE_DIV_F4)))
    }
}

/// Lucene's `SloppyMath.asin`.
pub fn asin(a: f64) -> f64 {
    const PS: [f64; 6] = [
        f64::from_bits(0x3fc5555555555555),
        f64::from_bits(0xbfd4d61203eb6f7d),
        f64::from_bits(0x3fc9c1550e884455),
        f64::from_bits(0xbfa48228b5688f3b),
        f64::from_bits(0x3f49efe07501b288),
        f64::from_bits(0x3f023de10dfdf709),
    ];
    const QS: [f64; 4] = [
        f64::from_bits(0xc0033a271c8a2d4b),
        f64::from_bits(0x40002ae59c598ac8),
        f64::from_bits(0xbfe6066c1b8d0159),
        f64::from_bits(0x3fb3b8c5b12e9282),
    ];
    let pio2_hi = f64::from_bits(0x3ff921fb54442d18);
    let pio2_lo = f64::from_bits(0x3c91a62633145c07);
    let t = tabs();
    let (a, negate) = if a < 0.0 { (-a, true) } else { (a, false) };
    let r = if a <= t.asin_max {
        let index = (a * t.asin_indexer + 0.5) as usize;
        let delta = a - index as f64 * t.asin_delta;
        let x = &t.asin;
        x[0][index] + delta * (x[1][index] + delta * (x[2][index] + delta * (x[3][index] + delta * x[4][index])))
    } else if a < 1.0 {
        let w = (1.0 - a) * 0.5;
        let p = w * (PS[0] + w * (PS[1] + w * (PS[2] + w * (PS[3] + w * (PS[4] + w * PS[5])))));
        let q = 1.0 + w * (QS[0] + w * (QS[1] + w * (QS[2] + w * QS[3])));
        let s = libm::sqrt(w);
        let z = s + s * (p / q);
        pio2_hi - ((z + z) - pio2_lo)
    } else if a == 1.0 {
        std::f64::consts::FRAC_PI_2
    } else {
        f64::NAN
    };
    if negate {
        -r
    } else {
        r
    }
}

/// Lucene's `SloppyMath.haversinSortKey`.
pub fn haversin_sort_key(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let t = tabs();
    let x1 = lat1.to_radians();
    let x2 = lat2.to_radians();
    let h1 = 1.0 - t.cos(x1 - x2);
    let h2 = 1.0 - t.cos((lon1 - lon2).to_radians());
    let h = h1 + t.cos(x1) * t.cos(x2) * h2;
    f64::from_bits(h.to_bits() & 0xFFFF_FFFF_FFFF_FFF8)
}

/// Lucene's `SloppyMath.haversinMeters`.
pub fn haversin_meters(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let key = haversin_sort_key(lat1, lon1, lat2, lon2);
    TO_METERS * 2.0 * asin(libm::sqrt(key * 0.5).min(1.0))
}

#[cfg(test)]
mod tests {
    const CHECK: u64 = 0x5a72e484399eb8aa;

    #[test]
    fn matches_lucene() {
        // (lat1, lon1, lat2, lon2, meters) as raw bits, from Lucene 10.5.2
        for line in include_str!("sloppy_cases.txt").lines() {
            let v: Vec<f64> = line
                .split(' ')
                .map(|x| f64::from_bits(x.parse::<i64>().unwrap() as u64))
                .collect();
            let got = super::haversin_meters(v[0], v[1], v[2], v[3]);
            assert_eq!(got.to_bits(), v[4].to_bits(), "{line}: {got} vs {}", v[4]);
        }
    }

    #[test]
    fn tables_match_lucene() {
        // 31-polynomial over the bits of sinTab, cosTab, asinTab and the four derivative tables, in that order
        let t = super::tabs();
        let mut h: u64 = 0;
        let asin = t.asin.iter().map(Vec::as_slice);
        for tab in [&t.sin[..], &t.cos[..]].into_iter().chain(asin) {
            for v in tab.iter() {
                h = h.wrapping_mul(31).wrapping_add(v.to_bits());
            }
        }
        assert_eq!(h, CHECK);
    }
}
