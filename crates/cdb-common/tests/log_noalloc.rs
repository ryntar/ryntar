//! Logging does not allocate on the hot path: we count allocations with a global allocator.
use cdb_common::log::{self, Level, Module};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
thread_local!(static TRACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

// SAFETY: we delegate to System unchanged, only counting calls.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if TRACK.try_with(|t| t.get()).unwrap_or(false) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        System.alloc(l)
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        System.dealloc(p, l)
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if TRACK.try_with(|t| t.get()).unwrap_or(false) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        System.realloc(p, l, n)
    }
}
#[global_allocator]
static A: Counting = Counting;

struct Null;
impl std::io::Write for Null {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn hot_path_does_not_allocate() {
    log::set_sink(Some(Box::new(Null)));
    for fmt in [log::Format::Json, log::Format::Text] {
        log::set_format(fmt);
        log::set_level(Module::Exec, Level::Info);
        let name = String::from("table-with-a-long-name");
        // warm-up: the thread-local buffer is created once
        cdb_common::log!(Module::Exec, Level::Info, "warmup"; table = &name, rows = 1u64);
        TRACK.with(|t| t.set(true));
        let before = ALLOCS.load(Ordering::Relaxed);
        for i in 0..1000u64 {
            cdb_common::log!(Module::Exec, Level::Info, "query done"; table = &name, rows = i, ms = 1.5, ok = true);
            cdb_common::log!(Module::Exec, Level::Trace, "disabled"; rows = i);
        }
        let after = ALLOCS.load(Ordering::Relaxed);
        TRACK.with(|t| t.set(false));
        assert_eq!(after - before, 0, "logging allocated memory ({fmt:?})");
    }
    log::set_sink(None);
}
