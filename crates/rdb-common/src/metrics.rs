//! Atomic-based metrics and export in the Prometheus text format.
use std::fmt::Write;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

const STRIPES: usize = 16;

#[repr(align(128))]
struct Padded(AtomicU64);

thread_local! {
    /// Thread lane number: threads write to different cache lines, so the counter on the hot path does not become
    /// a point of false (and true) cache-line sharing between cores.
    static STRIPE: usize = {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        (NEXT.fetch_add(1, Ordering::Relaxed) as usize) % STRIPES
    };
}

/// Counter of 16 cache-line-aligned lanes; `get` sums the lanes.
pub struct Counter([Padded; STRIPES]);
impl Default for Counter {
    fn default() -> Self {
        Self::new()
    }
}
impl Counter {
    pub const fn new() -> Self {
        const Z: Padded = Padded(AtomicU64::new(0));
        Counter([Z; STRIPES])
    }
    #[inline]
    pub fn inc(&self) {
        self.add(1);
    }
    #[inline]
    pub fn add(&self, n: u64) {
        let i = STRIPE.try_with(|s| *s).unwrap_or(0);
        self.0[i].0.fetch_add(n, Ordering::Relaxed);
    }
    pub fn get(&self) -> u64 {
        self.0.iter().map(|p| p.0.load(Ordering::Relaxed)).sum()
    }
}

#[derive(Default)]
pub struct Gauge(AtomicI64);
impl Gauge {
    pub const fn new() -> Self {
        Gauge(AtomicI64::new(0))
    }
    pub fn set(&self, v: i64) {
        self.0.store(v, Ordering::Relaxed);
    }
    pub fn add(&self, v: i64) {
        self.0.fetch_add(v, Ordering::Relaxed);
    }
    pub fn get(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }
}

const NB: usize = 28; // bounds of 2^i microseconds: 1 us … ~134 s

/// Latency histogram with exponential buckets.
pub struct Histogram {
    buckets: [AtomicU64; NB],
    sum_ns: AtomicU64,
    count: AtomicU64,
}
impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}
impl Histogram {
    pub const fn new() -> Self {
        const Z: AtomicU64 = AtomicU64::new(0);
        Histogram {
            buckets: [Z; NB],
            sum_ns: Z,
            count: Z,
        }
    }
    #[inline]
    pub fn observe(&self, d: Duration) {
        let ns = d.as_nanos() as u64;
        // (a time that is just a bound belongs to the bucket of that bound)
        let us = ns.div_ceil(1000).max(1) - 1;
        let idx = 64 - us.leading_zeros() as usize;
        // (what is longer than the last bound is in the count alone)
        if let Some(b) = self.buckets.get(idx) {
            b.fetch_add(1, Ordering::Relaxed);
        }
        self.sum_ns.fetch_add(ns, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
    /// Buckets (not cumulative), sum in seconds, number of observations.
    pub fn snapshot(&self) -> ([u64; NB], f64, u64) {
        let mut b = [0u64; NB];
        for (i, x) in self.buckets.iter().enumerate() {
            b[i] = x.load(Ordering::Relaxed);
        }
        // (never less than the buckets hold: an observation may be between the two)
        let count = self.count().max(b.iter().sum());
        (b, self.sum_ns.load(Ordering::Relaxed) as f64 / 1e9, count)
    }
    /// Quantile estimate by the bucket's upper bound, seconds.
    pub fn quantile(&self, q: f64) -> f64 {
        let total = self.count();
        if total == 0 {
            return 0.0;
        }
        let target = (q * total as f64).ceil() as u64;
        let mut acc = 0;
        for (i, b) in self.buckets.iter().enumerate() {
            acc += b.load(Ordering::Relaxed);
            if acc >= target {
                return (1u64 << i) as f64 / 1e6;
            }
        }
        (1u64 << (NB - 1)) as f64 / 1e6
    }
    fn render(&self, name: &str, help: &str, out: &mut String) {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} histogram");
        let (buckets, sum, count) = self.snapshot();
        let mut acc = 0;
        for (i, b) in buckets.iter().enumerate() {
            acc += b;
            let _ = writeln!(out, "{name}_bucket{{le=\"{}\"}} {acc}", (1u64 << i) as f64 / 1e6);
        }
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "{name}_sum {sum}");
        let _ = writeln!(out, "{name}_count {count}");
    }
}

macro_rules! metrics {
    ($(#[$doc:meta])* $all:ident $of:ident { $( $kind:ident $name:ident $help:literal ),* $(,)? }) => {
        $(#[$doc])*
        pub struct $of { $(pub $name: $kind),* }
        pub static $all: $of = $of { $($name: $kind::new()),* };
        impl $of {
            pub fn render_prometheus(&self, out: &mut String) {
                $( metrics!(@render $kind, self.$name, concat!("ryntar_", stringify!($name)), $help, out); )*
            }
        }
    };
    (@render Counter, $m:expr, $n:expr, $h:expr, $out:expr) => {
        let _ = writeln!($out, "# HELP {} {}\n# TYPE {} counter\n{} {}", $n, $h, $n, $n, $m.get());
    };
    (@render Gauge, $m:expr, $n:expr, $h:expr, $out:expr) => {
        let _ = writeln!($out, "# HELP {} {}\n# TYPE {} gauge\n{} {}", $n, $h, $n, $n, $m.get());
    };
    (@render Histogram, $m:expr, $n:expr, $h:expr, $out:expr) => { $m.render($n, $h, $out); };
}

metrics! {
    /// The metrics of a process. Static → updates without locks or allocations.
    METRICS Metrics {
        Counter queries_total "Queries executed",
        Counter queries_failed_total "Queries failed",
        Counter queries_rejected_memory_total "Queries rejected by memory budget",
        Counter slow_queries_total "Queries slower than the slow-log threshold",
        Histogram query_seconds "Query latency",
        Counter rows_scanned_total "Rows selected by filters",
        Counter blocks_read_total "Blocks read from storage",
        Counter blocks_pruned_total "Blocks skipped by min/max or index",
        Counter bytes_read_total "Bytes read from storage",
        Counter bytes_written_total "Bytes written to storage",
        Counter cache_hits_total "Block cache hits",
        Counter cache_misses_total "Block cache misses",
        Counter cache_evictions_total "Block cache evictions",
        Gauge cache_bytes "Bytes held by the block cache",
        Gauge cache_owed_bytes "Bytes of segment metadata the memory budget has no room for",
        Gauge memory_used_bytes "Tracked memory in use",
        Gauge memory_limit_bytes "Configured memory limit",
        Counter segments_written_total "Segments written",
        Counter documents_written_total "Documents written or deleted on primary shards",
        Counter http_rejected_total "Requests refused because the queue was full",
        Gauge http_running "Requests being executed",
        Gauge http_waiting "Requests waiting for their turn",
        Counter checksum_failures_total "Checksum mismatches detected",
    }
}

metrics! {
    /// The metrics of the tables of `rdb-engine`, which the server does not have: it would export zeros that look as if
    /// nothing was ever written.
    TABLES TableMetrics {
        Counter ingest_rows_total "Rows ingested",
        Counter ingest_batches_total "Batches committed",
        Histogram ingest_commit_seconds "Batch commit latency",
        Counter merges_total "Segment merges completed",
        Counter replication_files_total "Files copied by replication",
        Counter replication_bytes_total "Bytes copied by replication",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prometheus_text() {
        let h = Histogram::new();
        h.observe(Duration::from_micros(3));
        h.observe(Duration::from_millis(2));
        h.observe(Duration::from_secs(1000));
        assert_eq!(h.count(), 3);
        assert!(h.quantile(0.5) >= 0.002 && h.quantile(0.5) <= 0.0041);
        let mut s = String::new();
        h.render("x_seconds", "help", &mut s);
        assert!(s.contains("x_seconds_bucket{le=\"0.000004\"} 1"));
        assert!(s.contains("x_seconds_bucket{le=\"+Inf\"} 3"));
        assert!(s.contains("x_seconds_count 3"));
        METRICS.queries_total.inc();
        METRICS.cache_bytes.set(42);
        let mut out = String::new();
        METRICS.render_prometheus(&mut out);
        assert!(out.contains("# TYPE ryntar_queries_total counter"));
        assert!(out.contains("ryntar_cache_bytes 42"));
        assert!(out.contains("# TYPE ryntar_query_seconds histogram"));
        for line in out.lines().filter(|l| !l.starts_with('#')) {
            let (_, v) = line.rsplit_once(' ').unwrap();
            assert!(v.parse::<f64>().is_ok(), "{line}");
        }
    }
}
