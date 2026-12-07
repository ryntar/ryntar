# ADR-0031. Text indexes are built at merge time and stored on disk

**Status (2026-12-07): superseded in part by ADR-0036.** Still valid: the index is a file next to the segment and
is deleted with it. Superseded: the bincode format and the file name (now `{segment}.tx{column}c`, magic
`RTXD0003`, mapped); building only at `_forcemerge` or on the first query (now at every flush); rebuilding at merge
(a merge that keeps row order copies postings). The sizes and times below describe the old format.

**Before.** A segment field's full-text index was built on the first query to the field from `_source` (parsing the JSON
of every document). On large, the first full-text query after a restart took 4.9 s; after eviction from the cache
the build was repeated.

**Now.** The index is saved next to the segment (`{segment}.tx{column}`, bincode) and read from disk on a
cache miss. On `_forcemerge` the indexes of all text fields of the merged segment are built immediately, in parallel across fields —
this work counts toward load time, like indexing in ES. The files are deleted together with the segment.

**Measurement (small, native):** first full-text query after a restart 7.9 ms (on large it was 4,854 ms);
test bench load 67 → 81 s; disk 1.0 → 1.5 GB (ES on the same data — 1.88 GB). compare 462/498.
