//! The smaller and the larger of two doubles when one is `-0.0` and the other `0.0`: they are equal to `<`, and which of
//! the two `f64::min` gives is left to the processor. Elasticsearch has `-0.0` below `0.0` (`Math.min`, `Math.max`), and
//! so has every minimum and maximum that an answer shows.

/// The smaller one; the other one if one is NaN.
#[inline(always)]
pub fn lower(a: f64, b: f64) -> f64 {
    if a == b {
        // (equal numbers have equal bits, but for the sign of a zero)
        f64::from_bits(a.to_bits() | b.to_bits())
    } else {
        a.min(b)
    }
}

/// The larger one; the other one if one is NaN.
#[inline(always)]
pub fn higher(a: f64, b: f64) -> f64 {
    if a == b {
        f64::from_bits(a.to_bits() & b.to_bits())
    } else {
        a.max(b)
    }
}

/// `(lo, hi)` are the smallest and largest of `v` as `<` finds them: the zeros among them as [`lower`] and [`higher`]
/// have them. (Looked for afterwards, so that the loop before stays the fastest one.)
#[inline(always)]
pub fn with_zeros(lo: f64, hi: f64, v: &[f64]) -> (f64, f64) {
    let has = |bits: u64| v.iter().fold(false, |f, x| f | (x.to_bits() == bits));
    let (below, above) = ((-0.0f64).to_bits(), 0.0f64.to_bits());
    let zero = |negative| if negative { -0.0 } else { 0.0 };
    (
        if lo == 0.0 { zero(has(below)) } else { lo },
        if hi == 0.0 { zero(!has(above)) } else { hi },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zeros_have_an_order() {
        let is = |a: f64, b: f64| assert_eq!(a.to_bits(), b.to_bits(), "{a:?} {b:?}");
        for (a, b, lo, hi) in [
            (0.0, -0.0, -0.0, 0.0),
            (0.0, 0.0, 0.0, 0.0),
            (-0.0, -0.0, -0.0, -0.0),
            (1.5, -2.5, -2.5, 1.5),
            (1.5, 1.5, 1.5, 1.5),
            (f64::NAN, 3.0, 3.0, 3.0),
            (f64::NAN, -0.0, -0.0, -0.0),
            (f64::INFINITY, f64::INFINITY, f64::INFINITY, f64::INFINITY),
            (f64::NEG_INFINITY, 0.0, f64::NEG_INFINITY, 0.0),
        ] {
            for (a, b) in [(a, b), (b, a)] {
                let (a, b) = (std::hint::black_box(a), std::hint::black_box(b));
                is(lower(a, b), lo);
                is(higher(a, b), hi);
            }
        }
        let of = |v: &[f64]| {
            let (lo, hi) = with_zeros(0.0, 0.0, v);
            (lo.is_sign_negative(), hi.is_sign_negative())
        };
        assert_eq!(of(&[0.0, -0.0, 0.0]), (true, false));
        assert_eq!(of(&[-0.0, -0.0]), (true, true));
        assert_eq!(of(&[0.0]), (false, false));
        assert_eq!(with_zeros(-1.0, 2.0, &[-1.0, -0.0, 2.0]), (-1.0, 2.0));
    }
}
