//! Integer codecs: const, frame-of-reference + bit-packing, delta, RLE. Chosen by vector statistics.
//!
//! The vector is self-delimiting given the known number of values `n`:
//! * `0 CONST`  value:i64
//! * `1 FOR`    min:i64 width:u8 packed[n]
//! * `2 DELTA`  first:i64 min_delta:i64 width:u8 packed[n-1]
//! * `3 RLE`    runs:u32 values:vector[runs] lengths:vector[runs]
use crate::bitpack::{self, packed_len, width_of};
use crate::Rd;
use rdb_common::{Error, Result};

pub const T_CONST: u8 = 0;
pub const T_FOR: u8 = 1;
pub const T_DELTA: u8 = 2;
pub const T_RLE: u8 = 3;

/// Forced scheme choice (for benchmarks and tests).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntScheme {
    Auto,
    For,
    Delta,
    Rle,
}

pub fn encode(values: &[i64], out: &mut Vec<u8>) {
    encode_with(values, IntScheme::Auto, out)
}

pub fn encode_with(values: &[i64], scheme: IntScheme, out: &mut Vec<u8>) {
    let n = values.len();
    if n == 0 {
        out.push(T_CONST);
        out.extend_from_slice(&0i64.to_le_bytes());
        return;
    }
    let (mut min, mut max) = (values[0], values[0]);
    let (mut dmin, mut dmax) = (i64::MAX, i64::MIN);
    let mut runs = 1usize;
    let mut max_run = 1usize;
    let mut cur_run = 1usize;
    for w in values.windows(2) {
        let (a, b) = (w[0], w[1]);
        min = min.min(b);
        max = max.max(b);
        let d = b.wrapping_sub(a);
        dmin = dmin.min(d);
        dmax = dmax.max(d);
        if a == b {
            cur_run += 1;
        } else {
            runs += 1;
            max_run = max_run.max(cur_run);
            cur_run = 1;
        }
    }
    max_run = max_run.max(cur_run);
    if min == max && scheme == IntScheme::Auto {
        out.push(T_CONST);
        out.extend_from_slice(&min.to_le_bytes());
        return;
    }
    let w_for = width_of(max.wrapping_sub(min) as u64);
    let for_size = 9 + packed_len(n, w_for);
    // delta width: if the difference overflows, compute honestly from the values
    let w_delta = if n >= 2 {
        let mut m = 0u64;
        if dmax.checked_sub(dmin).is_some() {
            m = dmax.wrapping_sub(dmin) as u64;
        } else {
            for w in values.windows(2) {
                m = m.max(w[1].wrapping_sub(w[0]).wrapping_sub(dmin) as u64);
            }
        }
        width_of(m)
    } else {
        0
    };
    let delta_size = 17 + packed_len(n.saturating_sub(1), w_delta);
    let rle_size = 4 + 9 + packed_len(runs, w_for) + 9 + packed_len(runs, width_of(max_run as u64));
    let pick = match scheme {
        IntScheme::For => T_FOR,
        IntScheme::Delta => T_DELTA,
        IntScheme::Rle => T_RLE,
        // FOR allows random access, so the alternative must be noticeably smaller
        IntScheme::Auto => {
            if runs * 4 <= n && rle_size * 10 < for_size * 8 && rle_size <= delta_size {
                T_RLE
            } else if delta_size * 10 < for_size * 8 {
                T_DELTA
            } else {
                T_FOR
            }
        }
    };
    out.push(pick);
    match pick {
        T_FOR => {
            out.extend_from_slice(&min.to_le_bytes());
            out.push(w_for as u8);
            let tmp: Vec<u64> = values.iter().map(|v| v.wrapping_sub(min) as u64).collect();
            bitpack::pack(&tmp, w_for, out);
        }
        T_DELTA => {
            out.extend_from_slice(&values[0].to_le_bytes());
            let dmin = if n >= 2 { dmin } else { 0 };
            out.extend_from_slice(&dmin.to_le_bytes());
            out.push(w_delta as u8);
            let tmp: Vec<u64> = values
                .windows(2)
                .map(|w| w[1].wrapping_sub(w[0]).wrapping_sub(dmin) as u64)
                .collect();
            bitpack::pack(&tmp, w_delta, out);
        }
        _ => {
            let mut vals = Vec::with_capacity(runs);
            let mut lens = Vec::with_capacity(runs);
            let mut cur = values[0];
            let mut len = 0i64;
            for &v in values {
                if v == cur {
                    len += 1;
                } else {
                    vals.push(cur);
                    lens.push(len);
                    cur = v;
                    len = 1;
                }
            }
            vals.push(cur);
            lens.push(len);
            out.extend_from_slice(&(vals.len() as u32).to_le_bytes());
            encode_with(&vals, IntScheme::For, out);
            encode_with(&lens, IntScheme::For, out);
        }
    }
}

/// Parsed vector: random access for CONST/FOR, full unpacking for the rest.
#[derive(Debug)]
pub enum IntView<'a> {
    Const(i64),
    For {
        min: i64,
        width: u32,
        data: &'a [u8],
    },
    Delta {
        first: i64,
        min_delta: i64,
        width: u32,
        data: &'a [u8],
    },
    Rle {
        values: Vec<i64>,
        lengths: Vec<i64>,
    },
}

impl<'a> IntView<'a> {
    /// Parse a vector of `n` values; returns the kind and the number of bytes consumed.
    pub fn parse(buf: &'a [u8], n: usize) -> Result<(Self, usize)> {
        Self::parse_depth(buf, n, 0)
    }

    fn parse_depth(buf: &'a [u8], n: usize, depth: u8) -> Result<(Self, usize)> {
        let mut r = Rd::new(buf);
        let view = match r.u8()? {
            T_CONST => IntView::Const(r.i64()?),
            T_FOR => {
                let min = r.i64()?;
                let width = r.u8()? as u32;
                if width > 64 {
                    return Err(Error::corrupt("FOR width > 64"));
                }
                let data = r.take(packed_len(n, width))?;
                IntView::For { min, width, data }
            }
            T_DELTA => {
                let first = r.i64()?;
                let min_delta = r.i64()?;
                let width = r.u8()? as u32;
                if width > 64 {
                    return Err(Error::corrupt("DELTA width > 64"));
                }
                let data = r.take(packed_len(n.saturating_sub(1), width))?;
                IntView::Delta {
                    first,
                    min_delta,
                    width,
                    data,
                }
            }
            T_RLE => {
                if depth > 0 {
                    return Err(Error::corrupt("nested RLE"));
                }
                let runs = r.u32()? as usize;
                if runs == 0 || runs > n {
                    return Err(Error::corrupt(format!("RLE run count {runs} invalid for {n} values")));
                }
                let (vv, used) = Self::parse_depth(r.rest(), runs, 1)?;
                r.take(used)?;
                let mut values = Vec::new();
                vv.decode(runs, &mut values)?;
                let (lv, used) = Self::parse_depth(r.rest(), runs, 1)?;
                r.take(used)?;
                let mut lengths = Vec::new();
                lv.decode(runs, &mut lengths)?;
                let mut total = 0u64;
                for &l in &lengths {
                    if l <= 0 {
                        return Err(Error::corrupt("RLE run length <= 0"));
                    }
                    total += l as u64;
                    if total > n as u64 {
                        return Err(Error::corrupt("RLE runs exceed value count"));
                    }
                }
                if total != n as u64 {
                    return Err(Error::corrupt("RLE runs do not cover all values"));
                }
                IntView::Rle { values, lengths }
            }
            t => return Err(Error::corrupt(format!("unknown int encoding tag {t}"))),
        };
        Ok((view, r.pos))
    }

    /// Random access; `None` if the scheme requires full unpacking.
    #[inline]
    pub fn get(&self, i: usize) -> Option<i64> {
        match self {
            IntView::Const(v) => Some(*v),
            IntView::For { min, width, data } => Some((bitpack::get(data, *width, i) as i64).wrapping_add(*min)),
            _ => None,
        }
    }

    pub fn is_const(&self) -> Option<i64> {
        match self {
            IntView::Const(v) => Some(*v),
            _ => None,
        }
    }

    /// Runs (value, length) if the vector is RLE-encoded — for computing without unpacking.
    pub fn runs(&self) -> Option<(&[i64], &[i64])> {
        match self {
            IntView::Rle { values, lengths } => Some((values, lengths)),
            _ => None,
        }
    }

    /// Unpack with on-the-fly conversion (one pass for CONST/FOR): `out[i] = f(value)`.
    /// Used for ALP (`i64 → f64 / 10^e`), dictionary codes (`→ u32`) and converting long to double.
    pub fn decode_map<T: Copy + Default>(&self, n: usize, out: &mut Vec<T>, f: impl Fn(i64) -> T + Copy) -> Result<()> {
        match self {
            IntView::Const(v) => {
                out.clear();
                out.resize(n, f(*v));
            }
            IntView::For { min, width, data } => {
                out.clear();
                out.resize(n, T::default());
                let min = *min;
                bitpack::unpack_map(data, *width, out, move |x| f((x as i64).wrapping_add(min)))?;
            }
            IntView::Rle { values, lengths } => {
                // runs are written directly into the output type, without an intermediate i64 vector
                out.clear();
                out.reserve(n);
                for (v, l) in values.iter().zip(lengths) {
                    let x = f(*v);
                    out.extend(std::iter::repeat_n(x, *l as usize)); // sum of lengths checked in parse
                }
            }
            IntView::Delta {
                first,
                min_delta,
                width,
                data,
            } => {
                out.clear();
                if n > 0 {
                    out.resize(n, T::default());
                    // deltas are unpacked into a temporary stack buffer in portions and summed immediately
                    let (mut acc, md) = (*first, *min_delta);
                    out[0] = f(acc);
                    let mut tmp = [0i64; 256];
                    let mut done = 1usize;
                    let w = *width as usize;
                    bitpack::validate(data, n - 1, *width)?;
                    while done < n {
                        let k = (n - done).min(256);
                        let bit = (done - 1) * w;
                        if bit.is_multiple_of(8) {
                            bitpack::unpack_map(&data[bit / 8..], *width, &mut tmp[..k], move |x| {
                                (x as i64).wrapping_add(md)
                            })?;
                        } else {
                            for (j, t) in tmp[..k].iter_mut().enumerate() {
                                *t = (bitpack::get(data, *width, done - 1 + j) as i64).wrapping_add(md);
                            }
                        }
                        for (o, d) in out[done..done + k].iter_mut().zip(&tmp[..k]) {
                            acc = acc.wrapping_add(*d);
                            *o = f(acc);
                        }
                        done += k;
                    }
                }
            }
        }
        Ok(())
    }

    /// Unpack all `n` values into `out` (cleared).
    pub fn decode(&self, n: usize, out: &mut Vec<i64>) -> Result<()> {
        out.clear();
        out.resize(n, 0);
        match self {
            IntView::Const(v) => out.fill(*v),
            IntView::For { min, width, data } => {
                // SAFETY-free: i64 and u64 have the same size, we work through a separate buffer without transmute
                unpack_i64(data, *width, *min, out)?;
            }
            IntView::Delta {
                first,
                min_delta,
                width,
                data,
            } => {
                if n > 0 {
                    unpack_i64(data, *width, *min_delta, &mut out[1..])?;
                    out[0] = *first;
                    let mut acc = *first;
                    for v in &mut out[1..] {
                        acc = acc.wrapping_add(*v);
                        *v = acc;
                    }
                }
            }
            IntView::Rle { values, lengths } => {
                let mut pos = 0usize;
                for (v, l) in values.iter().zip(lengths) {
                    let end = pos + *l as usize; // sum of lengths checked in parse
                    out[pos..end].fill(*v);
                    pos = end;
                }
            }
        }
        Ok(())
    }
}

fn unpack_i64(data: &[u8], width: u32, base: i64, out: &mut [i64]) -> Result<()> {
    bitpack::unpack_map(data, width, out, move |x| (x as i64).wrapping_add(base))
}

/// Unpack the whole vector; returns the number of bytes consumed.
pub fn decode(buf: &[u8], n: usize, out: &mut Vec<i64>) -> Result<usize> {
    let (v, used) = IntView::parse(buf, n)?;
    v.decode(n, out)?;
    Ok(used)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn rt(values: &[i64], scheme: IntScheme) -> u8 {
        let mut buf = Vec::new();
        encode_with(values, scheme, &mut buf);
        buf.extend_from_slice(&[0xAA; 3]); // the tail must not interfere
        let mut out = Vec::new();
        let used = decode(&buf, values.len(), &mut out).unwrap();
        assert_eq!(used, buf.len() - 3);
        assert_eq!(out, values);
        let (view, _) = IntView::parse(&buf, values.len()).unwrap();
        for (i, v) in values.iter().enumerate() {
            if let Some(g) = view.get(i) {
                assert_eq!(g, *v);
            }
        }
        buf[0]
    }

    #[test]
    fn scheme_selection() {
        assert_eq!(rt(&[7; 1000], IntScheme::Auto), T_CONST);
        assert_eq!(rt(&[], IntScheme::Auto), T_CONST);
        let sorted: Vec<i64> = (0..5000).map(|i| 1_700_000_000_000 + i * 1000).collect();
        assert_eq!(rt(&sorted, IntScheme::Auto), T_DELTA);
        let runs: Vec<i64> = (0..5000).map(|i| (i / 500) * 1_000_003).collect();
        assert_eq!(rt(&runs, IntScheme::Auto), T_RLE);
        let small: Vec<i64> = (0..5000u64)
            .map(|i| (rdb_common::hash::hash_u64(i) % 1000) as i64 - 500)
            .collect();
        assert_eq!(rt(&small, IntScheme::Auto), T_FOR);
        rt(&[i64::MIN, i64::MAX, 0, -1, 1, i64::MIN, i64::MAX], IntScheme::Auto);
        for s in [IntScheme::For, IntScheme::Delta, IntScheme::Rle] {
            rt(&[i64::MIN, i64::MAX, 0, -1, 1, i64::MAX, i64::MAX], s);
            rt(&[5], s);
            rt(&small, s);
        }
    }

    #[test]
    fn corrupt_inputs_error() {
        let mut out = Vec::new();
        assert!(decode(&[], 10, &mut out).is_err());
        assert!(decode(&[9, 0, 0], 10, &mut out).is_err());
        assert!(decode(&[T_FOR, 0, 0, 0, 0, 0, 0, 0, 0, 65], 10, &mut out).is_err());
        assert!(decode(&[T_FOR, 0, 0, 0, 0, 0, 0, 0, 0, 8, 1, 2], 10, &mut out).is_err());
        // RLE: runs do not cover n
        let mut buf = Vec::new();
        encode_with(&[1, 1, 2, 2, 2], IntScheme::Rle, &mut buf);
        assert!(decode(&buf, 6, &mut out).is_err());
        assert!(decode(&buf, 4, &mut out).is_err());
        // nested RLE is forbidden
        let mut nested = vec![T_RLE, 1, 0, 0, 0];
        nested.extend_from_slice(&buf);
        assert!(decode(&nested, 5, &mut out).is_err());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(300))]
        #[test]
        fn roundtrip_any(v in proptest::collection::vec(any::<i64>(), 0..600)) {
            for s in [IntScheme::Auto, IntScheme::For, IntScheme::Delta, IntScheme::Rle] { rt(&v, s); }
        }
        #[test]
        fn roundtrip_small_range(base in any::<i64>(), v in proptest::collection::vec(0i64..40, 1..2000)) {
            let v: Vec<i64> = v.iter().map(|x| base.wrapping_add(*x)).collect();
            rt(&v, IntScheme::Auto);
        }
        #[test]
        fn roundtrip_runs(v in proptest::collection::vec((any::<i32>(), 1usize..50), 1..60)) {
            let v: Vec<i64> = v.iter().flat_map(|(x, n)| std::iter::repeat_n(*x as i64, *n)).collect();
            for s in [IntScheme::Auto, IntScheme::Rle, IntScheme::Delta] { rt(&v, s); }
        }
        #[test]
        fn garbage_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..200), n in 0usize..5000) {
            let mut out = Vec::new();
            let _ = decode(&bytes, n, &mut out);
        }
        /// With a header that is one: bytes by chance hardly ever get beyond it.
        #[test]
        fn garbage_behind_a_header_never_panics(
            bytes in proptest::collection::vec(any::<u8>(), 0..200),
            first in any::<i64>(),
            (n, runs) in (1usize..300).prop_flat_map(|n| (Just(n), 0..=n + 1)),
            width in 0u8..66,
        ) {
            let inner = |tag: u8, width: u8| {
                let mut b = vec![tag];
                b.extend(first.to_le_bytes());
                if tag == T_DELTA { b.extend(7i64.to_le_bytes()); }
                if tag != T_CONST { b.push(width); }
                b
            };
            let mut all = vec![inner(T_CONST, 0), inner(T_FOR, width), inner(T_DELTA, width)];
            let mut rle = vec![T_RLE];
            rle.extend((runs as u32).to_le_bytes());
            rle.extend(inner(T_CONST, 0));
            for lengths in [T_CONST, T_FOR, T_DELTA] {
                all.push([&rle[..], &inner(lengths, width % 4)].concat());
            }
            for mut b in all {
                b.extend(&bytes);
                let _ = decode(&b, n, &mut Vec::new());
            }
        }
        #[test]
        fn a_damaged_vector_never_panics(
            v in proptest::collection::vec((any::<i16>(), 1usize..9), 1..60),
            at in any::<usize>(),
            to in any::<u8>(),
        ) {
            let v: Vec<i64> = v.iter().flat_map(|(x, n)| std::iter::repeat_n(*x as i64, *n)).collect();
            for s in [IntScheme::For, IntScheme::Delta, IntScheme::Rle] {
                let mut b = Vec::new();
                encode_with(&v, s, &mut b);
                let i = at % b.len();
                b[i] = to;
                let _ = decode(&b, v.len(), &mut Vec::new());
            }
        }
    }
}
