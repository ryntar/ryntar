use cdb_common::log::{self, Level, Module};
use cdb_common::mem::{MemoryBudget, Pool};
use cdb_common::metrics::Histogram;
use criterion::{black_box, criterion_group, criterion_main, Criterion};
use std::time::Duration;

struct Null;
impl std::io::Write for Null {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn bench(c: &mut Criterion) {
    log::set_sink(Some(Box::new(Null)));
    log::set_level(Module::Exec, Level::Info);
    c.bench_function("log/disabled", |b| {
        b.iter(|| cdb_common::log!(Module::Exec, Level::Debug, "x"; rows = black_box(1u64)))
    });
    log::set_format(log::Format::Json);
    c.bench_function("log/enabled_json_3_fields", |b| {
        b.iter(
            || cdb_common::log!(Module::Exec, Level::Info, "query done"; rows = black_box(1u64), table = "t", ms = 1.5),
        )
    });
    let h = Histogram::new();
    c.bench_function("metrics/histogram_observe", |b| {
        b.iter(|| h.observe(black_box(Duration::from_micros(137))))
    });
    let m = MemoryBudget::new(1 << 30, 1 << 30, 1 << 30, 1 << 30);
    c.bench_function("mem/reserve_release", |b| {
        b.iter(|| drop(black_box(m.reserve(Pool::Query, 4096))))
    });
    c.bench_function("hash/bytes_16", |b| {
        b.iter(|| cdb_common::hash::hash_bytes(black_box(b"doc-0000000012345")))
    });
}
criterion_group! {name = benches; config = Criterion::default().warm_up_time(Duration::from_millis(300)).measurement_time(Duration::from_millis(800)).sample_size(30); targets = bench}
criterion_main!(benches);
