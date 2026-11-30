#![no_main]
use cdb_format::storage::{MemStorage, Storage};
use cdb_format::{BlockCache, SegmentReader};
use libfuzzer_sys::fuzz_target;
use std::sync::Arc;

fuzz_target!(|data: &[u8]| {
    let st = Arc::new(MemStorage::new());
    if st.put("seg", data).is_err() {
        return;
    }
    let Ok(seg) = SegmentReader::open(st, "seg", BlockCache::unbounded(0)) else { return };
    let ids: Vec<u32> = seg.column_ids().take(64).collect();
    let mut out = Vec::new();
    for id in ids {
        let Ok(Some(m)) = seg.column(id) else { continue };
        for b in 0..m.blocks.len().min(4) {
            if let Ok(blk) = seg.block(&m, b) {
                let _ = blk.decode_f64(&mut out);
                let _ = blk.get_f64(0);
            }
        }
        if let Some(kw) = m.kw {
            let _ = seg.dict_get(&m, kw.dict_count / 2);
            let _ = seg.postings(&m, 0);
            let _ = seg.dict_lookup(&m, b"x");
        }
    }
});
