//! Allocator choice: system (macOS libmalloc / glibc) vs mimalloc on patterns typical for the engine.
use criterion::{black_box, criterion_group, criterion_main, Criterion};
use std::alloc::{GlobalAlloc, Layout, System};
use std::time::Duration;

fn pattern(a: &(dyn GlobalAlloc + Sync), small: usize, big: usize) -> usize {
    // query: a few large buffers (block vector) and many small objects (group keys, candidates)
    let lb = Layout::from_size_align(big, 8).unwrap();
    let ls = Layout::from_size_align(64, 8).unwrap();
    let mut acc = 0usize;
    // SAFETY: every pointer comes from the same allocator with the same Layout and is freed exactly once;
    // writes stay within the allocated size.
    unsafe {
        let bufs: Vec<*mut u8> = (0..4).map(|_| a.alloc(lb)).collect();
        for b in &bufs {
            b.write_bytes(1, big); // (every page of it: a page that is not touched costs nothing)
            acc += **b as usize;
        }
        let smalls: Vec<*mut u8> = (0..small).map(|_| a.alloc(ls)).collect();
        for s in &smalls {
            s.write(7);
            acc += **s as usize;
        }
        for s in smalls {
            a.dealloc(s, ls);
        }
        for b in bufs {
            a.dealloc(b, lb);
        }
    }
    acc
}

fn bench(c: &mut Criterion) {
    let allocs: [(&str, &(dyn GlobalAlloc + Sync)); 2] = [("system", &System), ("mimalloc", &mimalloc::MiMalloc)];
    for (name, a) in allocs {
        c.bench_function(&format!("alloc/{name}/4x64KiB+1000x64B/1_thread"), |b| {
            b.iter(|| black_box(pattern(a, 1000, 64 << 10)))
        });
        c.bench_function(&format!("alloc/{name}/4x512KiB+1000x64B/1_thread"), |b| {
            b.iter(|| black_box(pattern(a, 1000, 512 << 10)))
        });
        c.bench_function(&format!("alloc/{name}/4x64KiB+1000x64B/8_threads"), |b| {
            b.iter(|| {
                cdb_common::thread::scope(|s| {
                    for _ in 0..8 {
                        s.spawn(|| {
                            for _ in 0..20 {
                                black_box(pattern(a, 1000, 64 << 10));
                            }
                        });
                    }
                })
            })
        });
    }
}
criterion_group! {name = benches; config = Criterion::default().warm_up_time(Duration::from_millis(300)).measurement_time(Duration::from_millis(1200)).sample_size(20); targets = bench}
criterion_main!(benches);
