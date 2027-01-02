#![no_main]
use libfuzzer_sys::fuzz_target;
use rdb_codec::Bitmap;
use rdb_format::segment::{merge_dicts, DictInput, KeywordOpts, SortedKeys};
use rdb_format::storage::{MemStorage, Storage};
use rdb_format::{BlockCache, SegmentReader, SegmentWriter, StrVec, WriteOpts};
use std::sync::{Arc, LazyLock};

#[path = "../../crates/rdb-format/tests/sealed/mod.rs"]
mod sealed;

/// A good segment: numbers with and without nulls, and keywords with postings.
static WHOLE: LazyLock<(Vec<u8>, Arc<SegmentReader>)> = LazyLock::new(|| {
    let n = 700;
    let st = Arc::new(MemStorage::new());
    let opts = WriteOpts {
        block_rows: 256,
        ..WriteOpts::default()
    };
    let some = Bitmap::from_fn(n, |i| i % 5 != 1);
    let words: Vec<String> = (0..n).map(|i| format!("{}-clinic", i * 7919 % 300)).collect();
    let words = StrVec::from_iter(words.iter().map(|s| s.as_bytes()));
    let floats: Vec<f64> = (0..n).map(|i| (i * 31 % 977) as f64 / 10.0).collect();
    let ints: Vec<i64> = (0..n as i64).map(|i| i / 9).collect();
    let keywords = KeywordOpts {
        inverted: Some(true),
        bloom: true,
    };
    let mut w = SegmentWriter::create(&*st, "seg", opts).unwrap();
    w.write_f64(1, &floats, Some(&some)).unwrap();
    w.write_i64(2, &ints, None).unwrap();
    w.write_keyword(3, &words, Some(&some), keywords).unwrap();
    w.finish().unwrap();
    let bytes = st.read_all("seg").unwrap();
    let seg = SegmentReader::open(st, "seg", BlockCache::unbounded(1 << 20)).unwrap();
    for id in seg.column_ids() {
        let m = seg.column(id).unwrap().unwrap();
        (0..m.blocks.len()).for_each(|b| drop(seg.block(&m, b).unwrap()));
    }
    (bytes, seg)
});

// Bytes that are any, or a good segment with one of its parts changed and the checksums made right again: without them
// nothing but the checksums would be tried.
fuzz_target!(|data: &[u8]| {
    let (good, whole) = &*WHOLE;
    let st = Arc::new(MemStorage::new());
    let bytes = match data.split_first() {
        Some((what @ 0..=6, rest)) => {
            let mut b = good.clone();
            let two = |k: u64| {
                (0..2).fold(0, |v, i| {
                    v << 8 | rest.get(k as usize * 2 + i).copied().unwrap_or(0) as usize
                })
            };
            sealed::change(&mut b, *what as u64, |k, n| two(k) % n);
            b
        }
        _ => data.to_vec(),
    };
    if st.put("seg", &bytes).is_err() {
        return;
    }
    let Ok(seg) = SegmentReader::open(st, "seg", BlockCache::unbounded(0)) else {
        return;
    };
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
        if let Some(kw) = &m.kw {
            let _ = seg.dict_all(&m);
            let _ = seg.dict_get(&m, kw.dict_count / 2);
            let _ = seg.postings(&m, 0);
            let _ = seg.dict_lookup(&m, b"x");
            let keys: [&[u8]; 3] = [b"", b"101-clinic", b"x"];
            let _ = seg.dict_lookup_sorted(&m, &keys);
            let _ = seg.dict_lookup_keys(&m, &SortedKeys::new(keys));
            let Ok(Some(other)) = whole.column(3) else { continue };
            if kw.dict_count < 1 << 16 {
                let all = |n: u32| Bitmap::from_fn(n as usize, |_| true);
                let used = [all(kw.dict_count), all(other.kw.as_ref().map_or(0, |k| k.dict_count))];
                let inputs = [
                    DictInput {
                        reader: &seg,
                        meta: &m,
                        used: &used[0],
                    },
                    DictInput {
                        reader: whole,
                        meta: &other,
                        used: &used[1],
                    },
                ];
                let _ = merge_dicts(&WriteOpts::default(), &inputs);
            }
        }
    }
});
