# ADR-0008. Threads and I/O: rayon + positional reads; io_uring deferred

**Decision.** A single rayon pool of size `threads` (by default — the cores, respecting cgroups). A query is split into small tasks
(segment → batch of blocks), so a heavy query does not monopolize the pool: tasks of different queries interleave thanks to
work-stealing. I/O is blocking pread from pool tasks. Pinning threads to cores is the `pin_threads` option (Linux).

**Why not async + io_uring now.** Segments are immutable and are read with short positional reads; the measured
cost of a cold block read is 12 µs, and the p50 < 5 ms target is reached without asynchrony. `Storage` is a synchronous trait with
range reads: an implementation on io_uring / O_DIRECT (Linux) or on object storage is added behind it without touching the
engine. The departure from the assignment's "asynchronous I/O" item is deliberate and recorded as not done in the report.

**Limitations.** No priorities or CPU quotas between queries, no NUMA-aware placement (only thread
pinning). Measured on a 10-core machine; scaling to 32+ cores was not verified.
