#![no_main]
//! Integer and double codecs on arbitrary bytes: an error is acceptable; a panic or out-of-bounds access is not.
use cdb_codec::{double, int};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() < 2 {
        return;
    }
    let n = u16::from_le_bytes([data[0], data[1]]) as usize % 9000;
    let body = &data[2..];
    let mut i = Vec::new();
    let _ = int::decode(body, n, &mut i);
    if let Ok((view, _)) = int::IntView::parse(body, n) {
        let mut f = Vec::<f64>::new();
        let _ = view.decode_map(n, &mut f, |v| v as f64);
        let mut u = Vec::<u32>::new();
        let _ = view.decode_map(n, &mut u, |v| v as u32);
    }
    let mut f = Vec::new();
    let _ = double::decode(body, n, &mut f);
});
