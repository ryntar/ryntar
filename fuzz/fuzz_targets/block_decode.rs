#![no_main]
use cdb_codec::{EncodedBlock, Kind};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() < 3 {
        return;
    }
    let rows = u16::from_le_bytes([data[0], data[1]]) as usize;
    let kind = if data[2] & 1 == 0 { Kind::F64 } else { Kind::I64 };
    if let Ok(b) = EncodedBlock::parse(kind, rows, &data[3..]) {
        let mut out = Vec::new();
        let _ = b.decode_f64(&mut out);
        let _ = b.validity();
        for r in [0, rows / 2, rows.saturating_sub(1)] {
            let _ = b.get_f64(r);
        }
    }
});
