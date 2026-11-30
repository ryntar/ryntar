//! Кодеки колонок: bit-packing, целые, double, битовые карты, блоки с пропусками, SIMD-ядра.
pub mod bitmap;
pub mod bitpack;
pub mod block;
pub mod compress;
pub mod double;
pub mod int;
pub mod simd;

pub use bitmap::Bitmap;
pub use block::{encode_block_f64, encode_block_i64, BlockStats, EncodedBlock, Kind};

use cdb_common::{Error, Result};

/// Курсор по байтам с проверкой границ: любая нехватка данных → `Error::Corrupt`, не panic.
pub struct Rd<'a> {
    pub buf: &'a [u8],
    pub pos: usize,
}
impl<'a> Rd<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Rd { buf, pos: 0 }
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).filter(|e| *e <= self.buf.len());
        match end {
            Some(e) => {
                let s = &self.buf[self.pos..e];
                self.pos = e;
                Ok(s)
            }
            None => Err(Error::corrupt(format!(
                "unexpected end of data: need {n} bytes at {} of {}",
                self.pos,
                self.buf.len()
            ))),
        }
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u32(&mut self) -> Result<u32> {
        let s = self.take(4)?;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }
    pub fn u64(&mut self) -> Result<u64> {
        let s = self.take(8)?;
        Ok(u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]))
    }
    pub fn i64(&mut self) -> Result<i64> {
        Ok(self.u64()? as i64)
    }
    pub fn rest(&self) -> &'a [u8] {
        &self.buf[self.pos.min(self.buf.len())..]
    }
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }
}
