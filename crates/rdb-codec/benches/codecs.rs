use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use rdb_codec::compress::{self, Compression};
use rdb_codec::double::{self, F64Scheme};
use rdb_codec::int::{self, IntScheme};
use rdb_codec::{bitpack, encode_block_f64, simd, EncodedBlock, Kind};
use rdb_common::hash::hash_u64;
use std::time::Duration;

const N: usize = 65536;

fn datasets() -> Vec<(&'static str, Vec<f64>)> {
    vec![
        (
            "decimal2",
            (0..N as u64)
                .map(|i| (hash_u64(i) % 1_000_000) as f64 / 100.0)
                .collect(),
        ),
        (
            "rate4",
            (0..N as u64)
                .map(|i| (hash_u64(i) % 10_001) as f64 / 10_000.0)
                .collect(),
        ),
        (
            "int_as_f64",
            (0..N as u64).map(|i| (hash_u64(i) % 5000) as f64).collect(),
        ),
        (
            "ratio_noise",
            (0..N as u64)
                .map(|i| (hash_u64(i) % 1000) as f64 / ((hash_u64(i + 7) % 997) + 1) as f64)
                .collect(),
        ),
        ("runs", (0..N as u64).map(|i| ((i / 300) % 50) as f64 * 1.5).collect()),
    ]
}

fn size_table() {
    eprintln!("\n== bytes per value (block of {N} values) ==");
    eprintln!(
        "{:<12} {:>7} {:>7} {:>8} {:>9} {:>7} {:>8} {:>9} {:>7}",
        "dataset", "auto", "ALP", "BSS+lz4", "BSS+zstd", "XOR", "XOR+lz4", "raw+zstd", "raw"
    );
    for (name, v) in datasets() {
        let sz = |s: F64Scheme, c: Compression| {
            let (mut raw, mut out) = (Vec::new(), Vec::new());
            double::encode(&v, s, c, &mut raw);
            compress::wrap(c, &raw, &mut out);
            out.len() as f64 / N as f64
        };
        eprintln!(
            "{:<12} {:>7.2} {:>7.2} {:>8.2} {:>9.2} {:>7.2} {:>8.2} {:>9.2} {:>7.2}",
            name,
            sz(F64Scheme::Auto, Compression::Lz4),
            sz(F64Scheme::Alp, Compression::None),
            sz(F64Scheme::Bss, Compression::Lz4),
            sz(F64Scheme::Bss, Compression::Zstd),
            sz(F64Scheme::Xor, Compression::None),
            sz(F64Scheme::Xor, Compression::Lz4),
            sz(F64Scheme::Raw, Compression::Zstd),
            sz(F64Scheme::Raw, Compression::None)
        );
    }
    eprintln!("SIMD level: {}\n", simd::level());
}

fn bench(c: &mut Criterion) {
    size_table();
    let mut g = c.benchmark_group("f64");
    g.throughput(Throughput::Elements(N as u64));
    for (name, v) in datasets()
        .into_iter()
        .filter(|(n, _)| ["decimal2", "ratio_noise"].contains(n))
    {
        for (sname, s, comp) in [
            ("alp", F64Scheme::Alp, Compression::None),
            ("bss_lz4", F64Scheme::Bss, Compression::Lz4),
            ("bss_zstd", F64Scheme::Bss, Compression::Zstd),
            ("xor", F64Scheme::Xor, Compression::None),
            ("raw", F64Scheme::Raw, Compression::None),
        ] {
            let enc = |out: &mut Vec<u8>| {
                let mut raw = Vec::new();
                double::encode(&v, s, comp, &mut raw);
                compress::wrap(comp, &raw, out);
            };
            let mut stored = Vec::new();
            enc(&mut stored);
            g.bench_function(format!("encode/{name}/{sname}"), |b| {
                b.iter(|| {
                    let mut o = Vec::new();
                    enc(&mut o);
                    black_box(o.len())
                })
            });
            let mut out = Vec::new();
            g.bench_function(format!("decode/{name}/{sname}"), |b| {
                b.iter(|| {
                    let raw = compress::unwrap(&stored).unwrap();
                    double::decode(&raw, N, &mut out).unwrap();
                    black_box(out[N / 2])
                })
            });
        }
    }
    g.finish();

    let mut g = c.benchmark_group("block");
    g.throughput(Throughput::Elements(N as u64));
    let v = &datasets()[0].1;
    g.bench_function("encode_auto/decimal2", |b| {
        b.iter(|| {
            let mut o = Vec::new();
            encode_block_f64(v, None, Compression::Lz4, &mut o);
            black_box(o.len())
        })
    });
    let mut stored = Vec::new();
    encode_block_f64(v, None, Compression::Lz4, &mut stored);
    g.bench_function("parse/decimal2", |b| {
        b.iter(|| black_box(EncodedBlock::parse(Kind::F64, N, &stored).unwrap().rows()))
    });
    let blk = EncodedBlock::parse(Kind::F64, N, &stored).unwrap();
    let mut out = Vec::new();
    g.bench_function("decode/decimal2", |b| {
        b.iter(|| {
            blk.decode_f64(&mut out).unwrap();
            black_box(out[1])
        })
    });
    g.throughput(Throughput::Elements(1024));
    g.bench_function("point_get_x1024/decimal2", |b| {
        b.iter(|| {
            let mut s = 0.0;
            for i in 0..1024usize {
                s += blk.get_f64((i * 61) & (N - 1)).unwrap().unwrap_or(0.0);
            }
            black_box(s)
        })
    });
    g.finish();

    let mut g = c.benchmark_group("int");
    g.throughput(Throughput::Elements(N as u64));
    let sets: Vec<(&str, Vec<i64>)> = vec![
        (
            "small_range",
            (0..N as u64).map(|i| (hash_u64(i) % 1000) as i64).collect(),
        ),
        (
            "sorted_ts",
            (0..N as i64).map(|i| 1_700_000_000_000 + i * 1000 + (i % 7)).collect(),
        ),
        ("runs", (0..N as i64).map(|i| i / 500).collect()),
    ];
    for (name, v) in &sets {
        let mut buf = Vec::new();
        int::encode(v, &mut buf);
        eprintln!(
            "int/{name}: {:.3} bytes/value (tag {})",
            buf.len() as f64 / N as f64,
            buf[0]
        );
        g.bench_function(format!("encode/{name}"), |b| {
            b.iter(|| {
                let mut o = Vec::new();
                int::encode(v, &mut o);
                black_box(o.len())
            })
        });
        let mut out = Vec::new();
        g.bench_function(format!("decode/{name}"), |b| {
            b.iter(|| {
                int::decode(&buf, N, &mut out).unwrap();
                black_box(out[5])
            })
        });
    }
    let mut buf = Vec::new();
    int::encode_with(&sets[0].1, IntScheme::Delta, &mut buf);
    let mut out = Vec::new();
    g.bench_function("decode/small_range_forced_delta", |b| {
        b.iter(|| {
            int::decode(&buf, N, &mut out).unwrap();
            black_box(out[5])
        })
    });
    let vals: Vec<u64> = (0..N as u64).map(|i| hash_u64(i) & 0x1fff).collect();
    let mut packed = Vec::new();
    bitpack::pack(&vals, 13, &mut packed);
    let mut o64 = vec![0u64; N];
    g.bench_function("bitunpack/w13", |b| {
        b.iter(|| {
            bitpack::unpack_map(&packed, 13, &mut o64, |v| v).unwrap();
            black_box(o64[9])
        })
    });
    g.finish();

    let mut g = c.benchmark_group("kernel");
    g.throughput(Throughput::Elements(N as u64));
    let v = &datasets()[0].1;
    g.bench_function("sum_f64", |b| b.iter(|| black_box(simd::sum_f64(v, None))));
    g.bench_function("sum_f64_naive", |b| b.iter(|| black_box(v.iter().sum::<f64>())));
    g.bench_function("min_max_f64", |b| b.iter(|| black_box(simd::min_max_f64(v, None))));
    g.bench_function("range_f64", |b| {
        b.iter(|| black_box(simd::range_f64(v, 100.0, 5000.0).count_ones()))
    });
    g.finish();
}

criterion_group! {name = benches; config = Criterion::default().warm_up_time(Duration::from_millis(300)).measurement_time(Duration::from_millis(900)).sample_size(20); targets = bench}
criterion_main!(benches);
