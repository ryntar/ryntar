//! Double codecs.
//!
//! * `10 ALP`     — "ALP-lite": v = i / 10^e, the integers `i` are encoded with the integer codec (FOR/delta/RLE),
//!   values that do not restore bit-for-bit are stored as exceptions;
//! * `11 BSS`     — byte-stream-split (8 byte streams), designed for common compression on top;
//! * `12 XOR`     — XOR with the previous value, byte-wise storage of the significant part (a Gorilla/Chimp variant);
//! * `13 RAW`     — as is;
//! * `14 INTBITS` — bit representation via the integer codec (constants, runs of repeats).
use crate::compress::{self, Compression};
use crate::int::{self, IntView};
use crate::Rd;
use rdb_common::{Error, Result};
use std::cell::RefCell;

pub const T_ALP: u8 = 10;
pub const T_BSS: u8 = 11;
pub const T_XOR: u8 = 12;
pub const T_RAW: u8 = 13;
pub const T_INTBITS: u8 = 14;

const POW10: [f64; 19] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
];
const ALP_LIMIT: f64 = (1u64 << 51) as f64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum F64Scheme {
    Auto,
    Alp,
    Bss,
    Xor,
    Raw,
    IntBits,
}

thread_local! {
    static SCRATCH: RefCell<Vec<i64>> = const { RefCell::new(Vec::new()) };
}

#[inline]
fn alp_try(v: f64, p: f64) -> Option<i64> {
    let d = (v * p).round();
    if d.abs() < ALP_LIMIT {
        let i = d as i64;
        if ((i as f64) / p).to_bits() == v.to_bits() {
            return Some(i);
        }
    }
    None
}

/// Pick the power-of-ten exponent from a sample; None if ALP does not fit.
fn alp_exponent(values: &[f64]) -> Option<usize> {
    let step = (values.len() / 64).max(1);
    let sample: Vec<f64> = values.iter().step_by(step).copied().collect();
    let mut best = (0usize, 0usize);
    for (e, p) in POW10.iter().enumerate() {
        let ok = sample.iter().filter(|v| alp_try(**v, *p).is_some()).count();
        if ok > best.1 {
            best = (e, ok);
        }
        if ok == sample.len() {
            break;
        }
    }
    (best.1 * 2 > sample.len()).then_some(best.0)
}

fn encode_alp(values: &[f64], e: usize, out: &mut Vec<u8>) -> usize {
    let p = POW10[e];
    let mut ints = Vec::with_capacity(values.len());
    let mut exc: Vec<(u32, u64)> = Vec::new();
    let mut filler = values.iter().find_map(|v| alp_try(*v, p)).unwrap_or(0);
    for (i, v) in values.iter().enumerate() {
        match alp_try(*v, p) {
            Some(x) => {
                filler = x;
                ints.push(x);
            }
            None => {
                exc.push((i as u32, v.to_bits()));
                ints.push(filler);
            }
        }
    }
    out.push(T_ALP);
    out.push(e as u8);
    out.extend_from_slice(&(exc.len() as u32).to_le_bytes());
    for (pos, _) in &exc {
        out.extend_from_slice(&pos.to_le_bytes());
    }
    for (_, bits) in &exc {
        out.extend_from_slice(&bits.to_le_bytes());
    }
    int::encode(&ints, out);
    exc.len()
}

fn encode_bss(values: &[f64], out: &mut Vec<u8>) {
    out.push(T_BSS);
    let n = values.len();
    let start = out.len();
    out.resize(start + n * 8, 0);
    let dst = &mut out[start..];
    for (i, v) in values.iter().enumerate() {
        for (b, byte) in v.to_bits().to_le_bytes().iter().enumerate() {
            dst[b * n + i] = *byte;
        }
    }
}

fn encode_xor(values: &[f64], out: &mut Vec<u8>) {
    out.push(T_XOR);
    let mut prev = 0u64;
    for v in values {
        let bits = v.to_bits();
        let x = bits ^ prev;
        prev = bits;
        if x == 0 {
            out.push(0x80);
            continue;
        }
        let lz = (x.leading_zeros() / 8) as usize;
        let tz = (x.trailing_zeros() / 8) as usize;
        out.push(((lz as u8) << 4) | tz as u8);
        let bytes = x.to_le_bytes();
        out.extend_from_slice(&bytes[tz..8 - lz]);
    }
}

fn encode_raw(values: &[f64], out: &mut Vec<u8>) {
    out.push(T_RAW);
    for v in values {
        out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
}

fn encode_intbits(values: &[f64], out: &mut Vec<u8>) {
    out.push(T_INTBITS);
    let bits: Vec<i64> = values.iter().map(|v| v.to_bits() as i64).collect();
    int::encode(&bits, out);
}

/// Encode a vector. `comp` — the common compression that will be applied on top: whether
/// byte-stream-split is worthwhile depends on it.
pub fn encode(values: &[f64], scheme: F64Scheme, comp: Compression, out: &mut Vec<u8>) {
    match scheme {
        F64Scheme::Alp => {
            encode_alp(values, alp_exponent(values).unwrap_or(0), out);
        }
        F64Scheme::Bss => encode_bss(values, out),
        F64Scheme::Xor => encode_xor(values, out),
        F64Scheme::Raw => encode_raw(values, out),
        F64Scheme::IntBits => encode_intbits(values, out),
        F64Scheme::Auto => {
            let n = values.len();
            let runs = 1 + values.windows(2).filter(|w| w[0].to_bits() != w[1].to_bits()).count();
            let mut best: Option<Vec<u8>> = None;
            let consider = |cand: Vec<u8>, best: &mut Option<Vec<u8>>| {
                if best.as_ref().is_none_or(|b| cand.len() < b.len()) {
                    *best = Some(cand);
                }
            };
            if let Some(e) = alp_exponent(values) {
                let mut c = Vec::with_capacity(n * 3);
                let exc = encode_alp(values, e, &mut c);
                if exc * 8 <= n {
                    consider(c, &mut best);
                }
            }
            if runs * 8 <= n || n == 0 {
                let mut c = Vec::new();
                encode_intbits(values, &mut c);
                consider(c, &mut best);
            }
            if best.is_none() {
                // "real" doubles: XOR vs BSS (+ common compression) vs RAW — by actual size
                let mut x = Vec::with_capacity(n * 9);
                encode_xor(values, &mut x);
                let mut pick = x;
                if runs * 2 <= n {
                    let mut c = Vec::new();
                    encode_intbits(values, &mut c);
                    if c.len() < pick.len() {
                        pick = c;
                    }
                }
                if comp != Compression::None {
                    let mut b = Vec::with_capacity(n * 8 + 1);
                    encode_bss(values, &mut b);
                    let (mut cb, mut cp) = (Vec::new(), Vec::new());
                    compress::wrap(comp, &b, &mut cb);
                    compress::wrap(comp, &pick, &mut cp);
                    if cb.len() < cp.len() {
                        pick = b;
                    }
                }
                if pick.len() > n * 8 + 1 {
                    pick.clear();
                    encode_raw(values, &mut pick);
                }
                best = Some(pick);
            }
            out.extend_from_slice(&best.unwrap_or_default());
        }
    }
}

#[derive(Debug)]
pub enum F64View<'a> {
    Alp {
        pow: f64,
        ints: IntView<'a>,
        exc_pos: Vec<u32>,
        exc_bits: Vec<u64>,
    },
    Bss(&'a [u8]),
    Xor(&'a [u8]),
    Raw(&'a [u8]),
    Bits(IntView<'a>),
}

impl<'a> F64View<'a> {
    pub fn parse(buf: &'a [u8], n: usize) -> Result<(Self, usize)> {
        let mut r = Rd::new(buf);
        let view = match r.u8()? {
            T_ALP => {
                let e = r.u8()? as usize;
                let pow = *POW10
                    .get(e)
                    .ok_or_else(|| Error::corrupt("ALP exponent out of range"))?;
                let cnt = r.u32()? as usize;
                if cnt > n {
                    return Err(Error::corrupt("ALP exception count exceeds value count"));
                }
                let mut exc_pos = Vec::with_capacity(cnt);
                for _ in 0..cnt {
                    let p = r.u32()?;
                    if p as usize >= n || exc_pos.last().is_some_and(|l| *l >= p) {
                        return Err(Error::corrupt("ALP exception positions invalid"));
                    }
                    exc_pos.push(p);
                }
                let mut exc_bits = Vec::with_capacity(cnt);
                for _ in 0..cnt {
                    exc_bits.push(r.u64()?);
                }
                let (ints, used) = IntView::parse(r.rest(), n)?;
                r.take(used)?;
                F64View::Alp {
                    pow,
                    ints,
                    exc_pos,
                    exc_bits,
                }
            }
            T_BSS => F64View::Bss(r.take(n.checked_mul(8).ok_or_else(|| Error::corrupt("overflow"))?)?),
            T_RAW => F64View::Raw(r.take(n.checked_mul(8).ok_or_else(|| Error::corrupt("overflow"))?)?),
            T_XOR => {
                // length is not known in advance: walk the control bytes
                let start = r.pos;
                for _ in 0..n {
                    let c = r.u8()?;
                    if c != 0x80 {
                        let (lz, tz) = ((c >> 4) as usize, (c & 15) as usize);
                        if lz + tz >= 8 {
                            return Err(Error::corrupt("XOR control byte invalid"));
                        }
                        r.take(8 - lz - tz)?;
                    }
                }
                F64View::Xor(&buf[start..r.pos])
            }
            T_INTBITS => {
                let (v, used) = IntView::parse(r.rest(), n)?;
                r.take(used)?;
                F64View::Bits(v)
            }
            t => return Err(Error::corrupt(format!("unknown double encoding tag {t}"))),
        };
        Ok((view, r.pos))
    }

    /// Random access; `None` if full unpacking is needed.
    #[inline]
    pub fn get(&self, i: usize, n: usize) -> Option<f64> {
        match self {
            F64View::Alp {
                pow,
                ints,
                exc_pos,
                exc_bits,
            } => {
                if !exc_pos.is_empty() {
                    if let Ok(k) = exc_pos.binary_search(&(i as u32)) {
                        return Some(f64::from_bits(exc_bits[k]));
                    }
                }
                ints.get(i).map(|x| x as f64 / pow)
            }
            F64View::Raw(b) => b
                .get(i * 8..i * 8 + 8)
                .map(|s| f64::from_bits(u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]))),
            F64View::Bss(b) => {
                let mut t = [0u8; 8];
                for (k, x) in t.iter_mut().enumerate() {
                    *x = *b.get(k * n + i)?;
                }
                Some(f64::from_bits(u64::from_le_bytes(t)))
            }
            F64View::Bits(v) => v.get(i).map(|x| f64::from_bits(x as u64)),
            F64View::Xor(_) => None,
        }
    }

    pub fn decode(&self, n: usize, out: &mut Vec<f64>) -> Result<()> {
        out.clear();
        out.resize(n, 0.0);
        match self {
            F64View::Alp {
                pow,
                ints,
                exc_pos,
                exc_bits,
            } => {
                // one pass: bit unpacking + FOR offset + i64 → f64 + division by 10^e
                let p = *pow;
                ints.decode_map(n, out, move |i| i as f64 / p)?;
                for (p, b) in exc_pos.iter().zip(exc_bits) {
                    out[*p as usize] = f64::from_bits(*b); // positions checked in parse
                }
            }
            F64View::Raw(b) => {
                for (o, c) in out.iter_mut().zip(b.chunks_exact(8)) {
                    *o = f64::from_bits(u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]));
                }
            }
            F64View::Bss(b) => {
                let (s0, rest) = b.split_at(n);
                let (s1, rest) = rest.split_at(n);
                let (s2, rest) = rest.split_at(n);
                let (s3, rest) = rest.split_at(n);
                let (s4, rest) = rest.split_at(n);
                let (s5, rest) = rest.split_at(n);
                let (s6, s7) = rest.split_at(n);
                for i in 0..n {
                    out[i] = f64::from_bits(u64::from_le_bytes([
                        s0[i], s1[i], s2[i], s3[i], s4[i], s5[i], s6[i], s7[i],
                    ]));
                }
            }
            F64View::Xor(b) => {
                let mut pos = 0usize;
                let mut prev = 0u64;
                for o in out.iter_mut() {
                    let c = b[pos]; // structure checked in parse
                    pos += 1;
                    if c != 0x80 {
                        let (lz, tz) = ((c >> 4) as usize, (c & 15) as usize);
                        let len = 8 - lz - tz;
                        let mut t = [0u8; 8];
                        t[tz..tz + len].copy_from_slice(&b[pos..pos + len]);
                        pos += len;
                        prev ^= u64::from_le_bytes(t);
                    }
                    *o = f64::from_bits(prev);
                }
            }
            F64View::Bits(v) => {
                SCRATCH.with(|s| -> Result<()> {
                    let mut tmp = s.try_borrow_mut().map_err(|_| Error::corrupt("scratch busy"))?;
                    v.decode(n, &mut tmp)?;
                    for (o, i) in out.iter_mut().zip(tmp.iter()) {
                        *o = f64::from_bits(*i as u64);
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    }
}

pub fn decode(buf: &[u8], n: usize, out: &mut Vec<f64>) -> Result<usize> {
    let (v, used) = F64View::parse(buf, n)?;
    v.decode(n, out)?;
    Ok(used)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const ALL: [F64Scheme; 6] = [
        F64Scheme::Auto,
        F64Scheme::Alp,
        F64Scheme::Bss,
        F64Scheme::Xor,
        F64Scheme::Raw,
        F64Scheme::IntBits,
    ];

    fn rt(values: &[f64], scheme: F64Scheme) -> u8 {
        let mut buf = Vec::new();
        encode(values, scheme, Compression::Lz4, &mut buf);
        buf.extend_from_slice(&[0x55; 2]);
        let mut out = Vec::new();
        let used = decode(&buf, values.len(), &mut out).unwrap();
        assert_eq!(used, buf.len() - 2, "{scheme:?}");
        assert_eq!(out.len(), values.len());
        for (a, b) in out.iter().zip(values) {
            assert_eq!(a.to_bits(), b.to_bits(), "{scheme:?}");
        }
        let (view, _) = F64View::parse(&buf, values.len()).unwrap();
        for (i, v) in values.iter().enumerate() {
            if let Some(g) = view.get(i, values.len()) {
                assert_eq!(g.to_bits(), v.to_bits(), "{scheme:?} get({i})");
            }
        }
        buf[0]
    }

    #[test]
    fn auto_picks_expected() {
        // (Miri is a thousand times as slow)
        let n = if cfg!(miri) { 300 } else { 4000 };
        let decimals: Vec<f64> = (0..n)
            .map(|i| (rdb_common::hash::hash_u64(i) % 1_000_000) as f64 / 100.0)
            .collect();
        assert_eq!(rt(&decimals, F64Scheme::Auto), T_ALP);
        let consts = vec![3.25; 1000];
        let t = rt(&consts, F64Scheme::Auto);
        assert!(t == T_ALP || t == T_INTBITS);
        let noise: Vec<f64> = (0..n)
            .map(|i| f64::from_bits(rdb_common::hash::hash_u64(i) >> 2))
            .collect();
        let t = rt(&noise, F64Scheme::Auto);
        assert!(t == T_RAW || t == T_BSS || t == T_XOR, "{t}");
        let special = [
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            5e-324,
            f64::MAX,
            1e300,
            -1e300,
            0.1,
            1.0 / 3.0,
        ];
        for s in ALL {
            rt(&special, s);
            rt(&decimals, s);
            rt(&[], s);
            rt(&[1.5], s);
        }
        // ALP with exceptions
        let mut mixed = decimals.clone();
        mixed[7] = f64::NAN;
        mixed[100] = 1.0 / 3.0;
        mixed[n as usize - 1] = -0.0;
        assert_eq!(rt(&mixed, F64Scheme::Auto), T_ALP);
    }

    #[test]
    fn alp_is_compact() {
        let decimals: Vec<f64> = (0..65536u64)
            .map(|i| (rdb_common::hash::hash_u64(i) % 100_000) as f64 / 100.0)
            .collect();
        let mut buf = Vec::new();
        encode(&decimals, F64Scheme::Auto, Compression::None, &mut buf);
        assert!(
            buf.len() < 65536 * 17 / 8 + 64,
            "expected ~17 bits per value, got {} bytes",
            buf.len()
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]
        #[test]
        fn roundtrip_any_bits(v in proptest::collection::vec(any::<u64>(), 0..400)) {
            let v: Vec<f64> = v.into_iter().map(f64::from_bits).collect();
            for s in ALL { rt(&v, s); }
        }
        #[test]
        fn roundtrip_decimals(v in proptest::collection::vec((-1_000_000i64..1_000_000, 0u32..6), 1..800)) {
            let v: Vec<f64> = v.into_iter().map(|(m, e)| m as f64 / 10f64.powi(e as i32)).collect();
            for s in ALL { rt(&v, s); }
        }
        #[test]
        fn garbage_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..300), n in 0usize..3000) {
            let mut out = Vec::new();
            let _ = decode(&bytes, n, &mut out);
            // (bytes by chance hardly ever begin with a tag)
            for tag in 10..=14 {
                let _ = decode(&[&[tag], &bytes[..]].concat(), n % 40, &mut out);
            }
        }
        #[test]
        fn a_damaged_vector_never_panics(
            v in proptest::collection::vec((-9000i64..9000, 0u8..20), 1..200),
            at in any::<usize>(),
            to in any::<u8>(),
        ) {
            let of = |(x, odd): &(i64, u8)| if *odd == 0 { f64::from_bits(*x as u64) } else { *x as f64 / 100.0 };
            let v: Vec<f64> = v.iter().map(of).collect();
            for s in ALL {
                let mut b = Vec::new();
                encode(&v, s, Compression::None, &mut b);
                let i = at % b.len();
                b[i] = to;
                let _ = decode(&b, v.len(), &mut Vec::new());
            }
        }
    }
}
