# ADR-0007. Allocator: mimalloc

Measured (`cargo bench -p cdb-engine --bench alloc`, query pattern: 4 large buffers + 1000 objects of 64 bytes):

| | system (macOS) | mimalloc |
|---|---|---|
| 4 × 64 KiB + 1000 × 64 B, 1 thread | 14.0 µs | **4.9 µs** |
| 4 × 512 KiB + 1000 × 64 B, 1 thread | 14.2 µs | **6.2 µs** |
| same, 8 threads × 20 repeats | 1.17 ms | **0.26 ms** |

End-to-end measurement on 10M rows (filter + sort + page): warm p50 0.89 vs 1.17 ms, cold p99
13.0 vs 30.0 ms. mimalloc is enabled in the binary by default (feature `mimalloc`); the library does not impose an allocator.
jemalloc was not measured (long build, gives less on macOS); on Linux/glibc the comparison should be repeated.

The hot path hardly allocates at all: expression registers and unpacking buffers are reused between blocks,
and the logger does not allocate at all (test `log_noalloc`).
