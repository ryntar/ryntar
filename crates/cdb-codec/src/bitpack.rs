//! Плотная упаковка целых фиксированной ширины (0..=64 бит), младшие биты первыми.
//! После данных пишется 8 байт заполнения, чтобы распаковка читала по 8 байт без ветвлений.
use cdb_common::{Error, Result};

pub const PAD: usize = 8;

#[inline]
pub fn width_of(max: u64) -> u32 {
    64 - max.leading_zeros()
}

/// Размер упакованных данных вместе с заполнением.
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

/// Распаковать `out.len()` значений, прибавляя `base` (frame of reference) на лету.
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

/// Точечный доступ к i-му значению без распаковки блока. Вызывающий проверил длину через [`validate`].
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
            if width > 0 {
                assert!(unpack_add(&buf[..buf.len() - 1], width, 0, &mut out).is_err());
            }
        }
        assert!(unpack_add(&[], 65, 0, &mut [0u64; 1]).is_err());
    }
}
