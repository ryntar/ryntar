use cdb_codec::compress::Compression;
use cdb_common::hash::hash_u64;
use cdb_format::segment::{KeywordOpts, SegmentReader, SegmentWriter, WriteOpts};
use cdb_format::storage::{LocalFs, MemStorage, Storage};
use cdb_format::{BlockCache, StrVec};
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use std::sync::Arc;
use std::time::Duration;

fn col(n: usize, c: u64) -> Vec<f64> {
    (0..n as u64)
        .map(|i| (hash_u64(i ^ (c << 32)) % 1_000_000) as f64 / 100.0)
        .collect()
}

fn write_wide(st: &dyn Storage, path: &str, rows: usize, cols: u32) -> u64 {
    let mut w = SegmentWriter::create(st, path, WriteOpts::default()).unwrap();
    for c in 0..cols {
        w.write_f64(c, &col(rows, c as u64), None).unwrap();
    }
    w.finish().unwrap().bytes
}

fn bench(c: &mut Criterion) {
    // запись
    let rows = 262_144;
    let cols: Vec<Vec<f64>> = (0..8).map(|i| col(rows, i)).collect();
    let dims = StrVec::from_iter((0..rows).map(|i| ["alpha", "beta", "gamma", "delta"][i % 4].as_bytes()));
    let mut g = c.benchmark_group("segment_write");
    g.throughput(Throughput::Elements((rows * 9) as u64));
    g.sample_size(10);
    for comp in [Compression::None, Compression::Lz4, Compression::Zstd] {
        g.bench_function(format!("8f64+1kw_262k_rows/{}", comp.as_str()), |b| {
            b.iter(|| {
                let st = MemStorage::new();
                let mut w = SegmentWriter::create(
                    &st,
                    "s",
                    WriteOpts {
                        block_rows: 65536,
                        compression: comp,
                    },
                )
                .unwrap();
                for (i, v) in cols.iter().enumerate() {
                    w.write_f64(i as u32, v, None).unwrap();
                }
                w.write_keyword(8, &dims, None, KeywordOpts::default()).unwrap();
                black_box(w.finish().unwrap().bytes)
            })
        });
    }
    g.finish();

    // открытие широкого сегмента и доступ к одной колонке из 2000
    let dir = std::env::temp_dir().join(format!("cdb-bench-seg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for (label, mmap) in [("pread", false), ("mmap", true)] {
        let fs = Arc::new(LocalFs::with_options(&dir, mmap, false).unwrap());
        if !fs.exists("wide.seg").unwrap() {
            let bytes = write_wide(&*fs, "wide.seg", 65536, 2000);
            eprintln!(
                "wide.seg: 65536 строк × 2000 колонок = {:.1} МБ ({:.2} байт/значение)",
                bytes as f64 / 1e6,
                bytes as f64 / (65536.0 * 2000.0)
            );
        }
        let mut g = c.benchmark_group(format!("segment_read_{label}"));
        g.bench_function("open_2000_cols", |b| {
            b.iter(|| {
                black_box(
                    SegmentReader::open(fs.clone(), "wide.seg", BlockCache::unbounded(0))
                        .unwrap()
                        .num_rows(),
                )
            })
        });
        g.bench_function("open+one_column_block_cold_cache", |b| {
            let mut i = 0u32;
            b.iter(|| {
                i = (i + 37) % 2000;
                let seg = SegmentReader::open(fs.clone(), "wide.seg", BlockCache::unbounded(0)).unwrap();
                let m = seg.column(i).unwrap().unwrap();
                black_box(seg.block(&m, 0).unwrap().get_f64(100).unwrap())
            })
        });
        let seg_nocache = SegmentReader::open(fs.clone(), "wide.seg", BlockCache::unbounded(0)).unwrap();
        let meta = seg_nocache.column(5).unwrap().unwrap();
        g.bench_function("block_read_no_cache", |b| {
            b.iter(|| black_box(seg_nocache.block(&meta, 0).unwrap().rows()))
        });
        let seg = SegmentReader::open(fs.clone(), "wide.seg", BlockCache::unbounded(256 << 20)).unwrap();
        let meta = seg.column(5).unwrap().unwrap();
        seg.block(&meta, 0).unwrap();
        g.bench_function("block_cache_hit", |b| {
            b.iter(|| black_box(seg.block(&meta, 0).unwrap().rows()))
        });
        let mut out = Vec::new();
        g.bench_function("block_cache_hit+decode_64k", |b| {
            b.iter(|| {
                seg.block(&meta, 0).unwrap().decode_f64(&mut out).unwrap();
                black_box(out[3])
            })
        });
        g.finish();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

criterion_group! {name = benches; config = Criterion::default().warm_up_time(Duration::from_millis(300)).measurement_time(Duration::from_millis(1200)).sample_size(20); targets = bench}
criterion_main!(benches);
