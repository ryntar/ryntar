#![no_main]
use rdb_codec::{EncodedBlock, Kind};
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
        let mut valid = vec![0u64; rows.div_ceil(64)];
        let some: Vec<u32> = (0..rows as u32).step_by(data[2] as usize / 2 + 1).collect();
        let _ = b.gather_f64(&some, &mut vec![0.0; rows], &mut valid);
        let _ = b.gather_int(&some, &mut vec![0i64; rows], &mut valid, |v| v);
        let _ = b.gather_f64_dense(&some, &mut Vec::new());
        let _ = b.decode_u32(&mut Vec::new());
        for r in [0, rows / 2, rows.saturating_sub(1)] {
            let _ = b.get_f64(r);
        }
    }
});
