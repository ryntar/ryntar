//! Dense packing of fixed-width integers (0..=64 bits), least significant bits first.
//! After the data, 8 bytes of padding are written so that unpacking can read 8 bytes at a time without branches.
use cdb_common::{Error, Result};

pub const PAD: usize = 8;

#[inline]
pub fn width_of(max: u64) -> u32 {
    64 - max.leading_zeros()
}

/// Size of the packed data including padding.
#[inline]
pub fn packed_len(n: usize, width: u32) -> usize {
    if width == 0 {
        0
    } else {
        (n * width as usize).div_ceil(8) + PAD
    }
}

pub fn pack(values: &[u64], width: u32, out: &mut Vec<u8>) {
    if width == 0 {
        return;
    }
    let start = out.len();
    out.resize(start + packed_len(values.len(), width), 0);
    let buf = &mut out[start..];
    let mut bit = 0usize;
    for &v in values {
        debug_assert!(width >= 64 || v >> width == 0, "value wider than pack width");
        let o = bit >> 3;
        let s = (bit & 7) as u32;
        let cur = u64::from_le_bytes([
            buf[o],
            buf[o + 1],
            buf[o + 2],
            buf[o + 3],
            buf[o + 4],
            buf[o + 5],
            buf[o + 6],
            buf[o + 7],
        ]);
        buf[o..o + 8].copy_from_slice(&(cur | (v << s)).to_le_bytes());
        if s + width > 64 {
            buf[o + 8] |= (v >> (64 - s)) as u8;
        }
        bit += width as usize;
    }
}

#[inline(always)]
fn rd(buf: &[u8], o: usize) -> u64 {
    match buf.get(o..o + 8) {
        Some(s) => u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]),
        None => 0,
    }
}

fn check(buf: &[u8], n: usize, width: u32) -> Result<()> {
    if width > 64 {
        return Err(Error::corrupt(format!("bit width {width} > 64")));
    }
    let need = packed_len(n, width);
    if buf.len() < need {
        return Err(Error::corrupt(format!(
            "bit-packed data too short: {} < {need}",
            buf.len()
        )));
    }
    Ok(())
}

/// Unpack `out.len()` values, adding `base` (frame of reference) on the fly.
pub fn unpack_add(buf: &[u8], width: u32, base: u64, out: &mut [u64]) -> Result<()> {
    check(buf, out.len(), width)?;
    if width == 0 {
        out.fill(base);
        return Ok(());
    }
    let w = width as usize;
    if width <= 56 {
        let mask = (1u64 << width) - 1;
        let mut bit = 0usize;
        for v in out.iter_mut() {
            *v = ((rd(buf, bit >> 3) >> (bit & 7)) & mask).wrapping_add(base);
            bit += w;
        }
    } else {
        let mask = if width == 64 { !0 } else { (1u64 << width) - 1 };
        let mut bit = 0usize;
        for v in out.iter_mut() {
            let (o, s) = (bit >> 3, (bit & 7) as u32);
            let mut x = rd(buf, o) >> s;
            if s + width > 64 {
                x |= (*buf.get(o + 8).unwrap_or(&0) as u64) << (64 - s);
            }
            *v = (x & mask).wrapping_add(base);
            bit += w;
        }
    }
    Ok(())
}

/// Unpacking with a width `W` known at compile time (1..=56): 8 values occupy exactly `W` bytes,
/// offsets and shifts within a group of eight are constants, so the loop unrolls into straight-line code
/// without branches or bounds checks per value. `f` is applied to the value immediately (one pass:
/// unpack + FOR offset + type conversion).
#[inline(always)]
fn unpack_const<const W: usize, T: Copy>(buf: &[u8], out: &mut [T], f: impl Fn(u64) -> T) {
    let mask = (1u64 << W) - 1;
    let groups = out.len() / 8;
    for (g, o) in out.chunks_exact_mut(8).enumerate() {
        let c = &buf[g * W..][..W + 8];
        for i in 0..8 {
            let bit = i * W;
            let b = bit >> 3;
            let x = u64::from_le_bytes([
                c[b],
                c[b + 1],
                c[b + 2],
                c[b + 3],
                c[b + 4],
                c[b + 5],
                c[b + 6],
                c[b + 7],
            ]);
            o[i] = f((x >> (bit & 7)) & mask);
        }
    }
    for i in groups * 8..out.len() {
        out[i] = f(get(buf, W as u32, i));
    }
}

/// Unpack `out.len()` values of width `width`, applying `f` to each (offset, type conversion,
/// division by a power of ten, etc.). The buffer length is checked once.
pub fn unpack_map<T: Copy>(buf: &[u8], width: u32, out: &mut [T], f: impl Fn(u64) -> T + Copy) -> Result<()> {
    check(buf, out.len(), width)?;
    match width {
        0 => out.fill(f(0)),
        1 => unpack_const::<1, T>(buf, out, f),
        2 => unpack_const::<2, T>(buf, out, f),
        3 => unpack_const::<3, T>(buf, out, f),
        4 => unpack_const::<4, T>(buf, out, f),
        5 => unpack_const::<5, T>(buf, out, f),
        6 => unpack_const::<6, T>(buf, out, f),
        7 => unpack_const::<7, T>(buf, out, f),
        8 => unpack_const::<8, T>(buf, out, f),
        9 => unpack_const::<9, T>(buf, out, f),
        10 => unpack_const::<10, T>(buf, out, f),
        11 => unpack_const::<11, T>(buf, out, f),
        12 => unpack_const::<12, T>(buf, out, f),
        13 => unpack_const::<13, T>(buf, out, f),
        14 => unpack_const::<14, T>(buf, out, f),
        15 => unpack_const::<15, T>(buf, out, f),
        16 => unpack_const::<16, T>(buf, out, f),
        17 => unpack_const::<17, T>(buf, out, f),
        18 => unpack_const::<18, T>(buf, out, f),
        19 => unpack_const::<19, T>(buf, out, f),
        20 => unpack_const::<20, T>(buf, out, f),
        21 => unpack_const::<21, T>(buf, out, f),
        22 => unpack_const::<22, T>(buf, out, f),
        23 => unpack_const::<23, T>(buf, out, f),
        24 => unpack_const::<24, T>(buf, out, f),
        25 => unpack_const::<25, T>(buf, out, f),
        26 => unpack_const::<26, T>(buf, out, f),
        27 => unpack_const::<27, T>(buf, out, f),
        28 => unpack_const::<28, T>(buf, out, f),
        29 => unpack_const::<29, T>(buf, out, f),
        30 => unpack_const::<30, T>(buf, out, f),
        31 => unpack_const::<31, T>(buf, out, f),
        32 => unpack_const::<32, T>(buf, out, f),
        33 => unpack_const::<33, T>(buf, out, f),
        34 => unpack_const::<34, T>(buf, out, f),
        35 => unpack_const::<35, T>(buf, out, f),
        36 => unpack_const::<36, T>(buf, out, f),
        37 => unpack_const::<37, T>(buf, out, f),
        38 => unpack_const::<38, T>(buf, out, f),
        39 => unpack_const::<39, T>(buf, out, f),
        40 => unpack_const::<40, T>(buf, out, f),
        41 => unpack_const::<41, T>(buf, out, f),
        42 => unpack_const::<42, T>(buf, out, f),
        43 => unpack_const::<43, T>(buf, out, f),
        44 => unpack_const::<44, T>(buf, out, f),
        45 => unpack_const::<45, T>(buf, out, f),
        46 => unpack_const::<46, T>(buf, out, f),
        47 => unpack_const::<47, T>(buf, out, f),
        48 => unpack_const::<48, T>(buf, out, f),
        49 => unpack_const::<49, T>(buf, out, f),
        50 => unpack_const::<50, T>(buf, out, f),
        51 => unpack_const::<51, T>(buf, out, f),
        52 => unpack_const::<52, T>(buf, out, f),
        53 => unpack_const::<53, T>(buf, out, f),
        54 => unpack_const::<54, T>(buf, out, f),
        55 => unpack_const::<55, T>(buf, out, f),
        56 => unpack_const::<56, T>(buf, out, f),
        _ => {
            for (i, o) in out.iter_mut().enumerate() {
                *o = f(get(buf, width, i));
            }
        }
    }
    Ok(())
}

/// Random access to the i-th value without unpacking the block. The caller has checked the length via [`validate`].
#[inline]
pub fn get(buf: &[u8], width: u32, i: usize) -> u64 {
    if width == 0 {
        return 0;
    }
    let bit = i * width as usize;
    let (o, s) = (bit >> 3, (bit & 7) as u32);
    let mut x = rd(buf, o) >> s;
    if s + width > 64 {
        x |= (*buf.get(o + 8).unwrap_or(&0) as u64) << (64 - s);
    }
    if width == 64 {
        x
    } else {
        x & ((1u64 << width) - 1)
    }
}

pub fn validate(buf: &[u8], n: usize, width: u32) -> Result<()> {
    check(buf, n, width)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn all_widths_roundtrip() {
        for width in 0..=64u32 {
            let mask = if width == 64 { !0u64 } else { (1u64 << width) - 1 };
            let vals: Vec<u64> = (0..300u64)
                .map(|i| cdb_common::hash::hash_u64(i * 31 + width as u64) & mask)
                .collect();
            let mut buf = Vec::new();
            pack(&vals, width, &mut buf);
            assert_eq!(buf.len(), packed_len(vals.len(), width));
            let mut out = vec![0u64; vals.len()];
            unpack_add(&buf, width, 0, &mut out).unwrap();
            assert_eq!(out, vals, "width {width}");
            for (i, v) in vals.iter().enumerate() {
                assert_eq!(get(&buf, width, i), *v, "width {width} i {i}");
            }
            // specialized unpacking: all tail lengths 0..=17 and on-the-fly conversion
            for n in (0..=17).chain([64, 299, 300]) {
                let mut m = vec![0i64; n];
                unpack_map(&buf, width, &mut m, |x| (x as i64).wrapping_add(7)).unwrap();
                let want: Vec<i64> = vals[..n].iter().map(|v| (*v as i64).wrapping_add(7)).collect();
                assert_eq!(m, want, "unpack_map width {width} n {n}");
            }
            assert!(
                unpack_map(&buf[..buf.len().saturating_sub(1)], width, &mut vec![0u64; 300], |x| x).is_err()
                    || width == 0
            );
            if width > 0 {
                assert!(unpack_add(&buf[..buf.len() - 1], width, 0, &mut out).is_err());
            }
        }
        assert!(unpack_add(&[], 65, 0, &mut [0u64; 1]).is_err());
    }
}
