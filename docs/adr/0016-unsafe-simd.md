# ADR-0016. unsafe and SIMD

**SIMD.** The kernels (sum, min/max, range filter, masked variants) are written so that the compiler vectorizes them;
the implementation is chosen at startup: on x86-64 — the same code built with `target_feature(avx2)` (after
`is_x86_feature_detected!`), on ARM64 NEON is part of the baseline. Measured on Apple Silicon: a sum of 64K doubles —
5.8 µs vs 32.0 µs for a naive loop (8 independent accumulators). **The AVX2 branch was not executed on this machine** —
it is checked by CI on x86-64.

**unsafe — the list at the time of this decision (every block has a SAFETY comment;
`grep -rn 'unsafe ' crates` shows where it is today):**

| where | why | test |
|---|---|---|
| `rdb-codec/simd.rs` (x86-64 only) | calling functions with `target_feature(avx2)` | property test `matches_scalar` (on x86 — in CI) |
| `rdb-format/storage.rs` (3 blocks) | mmap / munmap / a slice over the mapping | `all_backends` (mmap mode) |
| `rdb-common/sysinfo.rs` (macOS) | `sysctlbyname("hw.memsize")` | `sysinfo::sane` |
| `rdb-engine/query.rs` (Linux) | `sched_setaffinity` | `pinned_thread_pool_executes_queries` (in CI on Linux) |
| test `log_noalloc`, benchmark `alloc` | a counting allocator, direct `GlobalAlloc` calls | — |

The rule "unsafe only with a measured gain" was met as follows: mmap gives 13% on a cold read (ADR-0006) and stays an
option; in the codecs and bit-packing `unsafe` was not needed (0.39 ns/value in safe code); sysctl and affinity are
FFI with no safe alternative, not an optimization. miri was not run locally (no nightly); it is set up in CI.
