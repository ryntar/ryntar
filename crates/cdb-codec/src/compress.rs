//! Общее сжатие поверх кодеков: none / lz4 / zstd.
pub use cdb_common::config::Compression;
use cdb_common::{Error, Result};

/// Максимальный размер распакованного блока (защита от «бомб» в повреждённых файлах).
pub const MAX_RAW: usize = 256 << 20;

/// Обернуть `raw`: `[codec u8][raw_len u32, если сжато][данные]`. Сжатие применяется, только если даёт ≥ 5%.
pub fn wrap(codec: Compression, raw: &[u8], out: &mut Vec<u8>) {
    let compressed: Option<Vec<u8>> = match codec {
        Compression::None => None,
        Compression::Lz4 => Some(lz4_flex::block::compress(raw)),
        Compression::Zstd => zstd::bulk::compress(raw, 3).ok(),
    };
    match compressed {
        Some(c) if c.len() + 5 < raw.len() - raw.len() / 20 => {
            out.push(codec as u8);
            out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            out.extend_from_slice(&c);
        }
        _ => {
            out.push(0);
            out.extend_from_slice(raw);
        }
    }
}

/// Развернуть; для несжатых данных возвращает срез без копирования.
pub fn unwrap(stored: &[u8]) -> Result<std::borrow::Cow<'_, [u8]>> {
    unwrap_bounded(stored, MAX_RAW)
}

/// То же с явным пределом распакованного размера: вызывающий знает, сколько данных может быть в блоке,
/// и повреждённый заголовок не заставит выделить сотни мегабайт.
pub fn unwrap_bounded(stored: &[u8], max_raw: usize) -> Result<std::borrow::Cow<'_, [u8]>> {
    let (&tag, rest) = stored.split_first().ok_or_else(|| Error::corrupt("empty block"))?;
    if tag == 0 {
        return Ok(std::borrow::Cow::Borrowed(rest));
    }
    if rest.len() < 4 {
        return Err(Error::corrupt("compressed block header truncated"));
    }
    let raw_len = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
    if raw_len > max_raw {
        return Err(Error::corrupt(format!("declared raw block size {raw_len} too large")));
    }
    let data = &rest[4..];
    let out = match tag {
        1 => lz4_flex::block::decompress(data, raw_len).map_err(|e| Error::corrupt(format!("lz4: {e}")))?,
        2 => zstd::bulk::decompress(data, raw_len).map_err(|e| Error::corrupt(format!("zstd: {e}")))?,
        t => return Err(Error::corrupt(format!("unknown compression tag {t}"))),
    };
    if out.len() != raw_len {
        return Err(Error::corrupt("decompressed size mismatch"));
    }
    Ok(std::borrow::Cow::Owned(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip_and_garbage() {
        let raw: Vec<u8> = (0..10_000u32).flat_map(|i| ((i / 7) as u16).to_le_bytes()).collect();
        for c in [Compression::None, Compression::Lz4, Compression::Zstd] {
            let mut out = Vec::new();
            wrap(c, &raw, &mut out);
            assert_eq!(&*unwrap(&out).unwrap(), &raw[..]);
            if c != Compression::None {
                assert!(out.len() < raw.len() / 2);
                assert!(unwrap(&out[..out.len() / 2]).is_err());
            }
        }
        let mut out = Vec::new();
        wrap(Compression::Lz4, &[1, 2, 3], &mut out); // не сжимается → хранится как есть
        assert_eq!(out, vec![0, 1, 2, 3]);
        assert!(unwrap(&[]).is_err());
        assert!(unwrap(&[9, 0, 0, 0, 0]).is_err());
        assert!(unwrap(&[1, 0xff, 0xff, 0xff, 0xff, 0]).is_err());
    }
}
