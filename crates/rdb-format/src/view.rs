//! Bounds-checked little-endian readers over a byte slice (typically `Storage::map` bytes).
//! Every reader returns `Error::Corrupt` instead of panicking, including when `off + len` overflows.
use cdb_common::{Error, Result};

/// `buf[off..off + len]`, or a corruption error if the range does not lie within `buf`.
#[inline]
pub fn slice(buf: &[u8], off: usize, len: usize) -> Result<&[u8]> {
    off.checked_add(len)
        .and_then(|end| buf.get(off..end))
        .ok_or_else(|| Error::corrupt(format!("read past end ({off}+{len} > {})", buf.len())))
}

#[inline]
fn array<const N: usize>(buf: &[u8], off: usize) -> Result<[u8; N]> {
    let s = slice(buf, off, N)?;
    let mut a = [0u8; N];
    a.copy_from_slice(s);
    Ok(a)
}

#[inline]
pub fn u8_at(buf: &[u8], off: usize) -> Result<u8> {
    Ok(array::<1>(buf, off)?[0])
}
#[inline]
pub fn u16_at(buf: &[u8], off: usize) -> Result<u16> {
    array(buf, off).map(u16::from_le_bytes)
}
#[inline]
pub fn u32_at(buf: &[u8], off: usize) -> Result<u32> {
    array(buf, off).map(u32::from_le_bytes)
}
#[inline]
pub fn u64_at(buf: &[u8], off: usize) -> Result<u64> {
    array(buf, off).map(u64::from_le_bytes)
}
#[inline]
pub fn i64_at(buf: &[u8], off: usize) -> Result<i64> {
    array(buf, off).map(i64::from_le_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readers_at_boundaries() {
        let b: Vec<u8> = (1..=16).collect();
        assert_eq!(u8_at(&b, 0).unwrap(), 1);
        assert_eq!(u8_at(&b, 15).unwrap(), 16);
        assert_eq!(u16_at(&b, 14).unwrap(), u16::from_le_bytes([15, 16]));
        assert_eq!(u32_at(&b, 12).unwrap(), u32::from_le_bytes([13, 14, 15, 16]));
        assert_eq!(
            u64_at(&b, 8).unwrap(),
            u64::from_le_bytes([9, 10, 11, 12, 13, 14, 15, 16])
        );
        assert_eq!(i64_at(&[0xff; 8], 0).unwrap(), -1);
        assert_eq!(slice(&b, 16, 0).unwrap(), b"");
        assert_eq!(slice(&b, 0, 16).unwrap(), &b[..]);
        assert_eq!(slice(&b, 3, 2).unwrap(), &[4, 5]);
    }

    #[test]
    fn out_of_range_is_corrupt() {
        let b = [0u8; 16];
        let bad = |r: Result<()>| assert!(matches!(r, Err(Error::Corrupt(_))));
        bad(u8_at(&b, 16).map(drop));
        bad(u16_at(&b, 15).map(drop));
        bad(u32_at(&b, 13).map(drop));
        bad(u64_at(&b, 9).map(drop));
        bad(i64_at(&b, 9).map(drop));
        bad(slice(&b, 17, 0).map(drop));
        bad(slice(&b, 0, 17).map(drop));
        bad(u32_at(&[], 0).map(drop));
        // offset overflow
        bad(u64_at(&b, usize::MAX).map(drop));
        bad(u32_at(&b, usize::MAX - 2).map(drop));
        bad(slice(&b, usize::MAX, 2).map(drop));
        bad(slice(&b, 1, usize::MAX).map(drop));
    }
}
