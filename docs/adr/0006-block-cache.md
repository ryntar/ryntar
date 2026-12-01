# ADR-0006. Block cache vs mmap; what lives in the cache

**Decision.** A custom cache (CLOCK, 16 shards, bytes accounted in a shared memory budget). The cache holds **encoded**
blocks (general compression removed), dictionary chunks, column metadata, bloom filters and inverted-index bitmaps.
Decompressed vectors are not cached: unpacking at 0.5–0.7 ns/value is cheaper than the memory (8 bytes vs ~2.5 per value).

**Measurements** (`cargo bench -p cdb-format`): a cache hit — 21 ns; a block read bypassing the cache: pread 12.3 µs,
mmap 10.7 µs; segment open: 21.6 vs 20.9 µs. mmap gives ~13% on a cold read, but page-cache memory
is not subject to the process budget, and I/O errors turn into SIGBUS. Therefore pread is the default and mmap is an
option, `io_mode = "mmap"`.

**Block size.** 8192 rows by default (rather than the 64K of the starting point) — by measurement on 10M rows:
cold p50 of "filter + sort + page" is 6.3 ms at 65,536, 4.0 ms at 16,384, 3.4 ms at 8192 (a point read
pulls 20 KB from disk instead of 165 KB); scans and aggregations did not slow down, and the on-disk size is the same.

**Not done.** Reading part of a block (only the needed bytes of bit-packed data) is the next step for cold queries without
a filter; it will require sub-block checksums.

**Update (the "hardening" stage).** Column metadata and the dictionary index no longer sit in the cache under a mutex: they
live in `SegmentReader` (ADR-0017). A block's weight in the cache is estimated from above (including the decompressed vector for encodings without
point access). The key hash is without SipHash. Entries of deleted segments are purged right after the file is deleted.
