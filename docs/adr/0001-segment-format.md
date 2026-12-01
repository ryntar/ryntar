# ADR-0001. A custom columnar segment format instead of Parquet

**Context.** Tables with 2000+ numeric columns; a query touches 2–10 of them and must finish in milliseconds on
cold data. The starting point of the assignment: "Parquet metadata scales poorly to thousands of columns — verify".

**Verification (measured, `tools/parquet-check`, crate `parquet` 55, 65,536 rows × 4 row groups):**

| | 30 columns | 2000 columns |
|---|---|---|
| Parquet: footer (Thrift) | 15 KB | 1,030 KB |
| Parquet: open file and parse metadata | 70 µs | **3,857 µs** |
| Parquet: open + one column of one row group | 139 µs | 3,959 µs |
| our segment: open (footer + 2000-column catalog) | — | **21.6 µs** |
| our segment: open + one column's metadata + its block | — | **37.1 µs** |

The Parquet footer is parsed in full and grows as "columns × row groups": at 10M rows and 8192-row blocks that is
~1200 groups, i.e. hundreds of milliseconds for metadata alone.

**Decision.** A custom format (`cdb-format/src/segment.rs`): data → column metadata blobs → a catalog of
fixed 24-byte records → a 48-byte footer. Opening = one read of the file tail; a column = direct hit by
id (or binary search) + one read of its metadata; the other columns are not parsed. CRC32 on every block, metadata
blob, catalog and footer; the CRC of the whole file is in the manifest (for replication). The format version is in the footer, dispatch by
version on open, and a golden v1 file in `tests/data/` guarantees that old versions stay readable.

**Alternatives.** Parquet (rejected by the measurement above; also no point access inside a page); Lance/Nimble
(closer in spirit, but pull in dependencies and give no control over codecs and indexes); Arrow IPC (no compression, no indexes).

**Cost.** A custom format has to be maintained; export/import to Parquet is a separate task (not done).

**Update (the "hardening" stage).** The format was raised to version 2: the block record gained a value sum and a NaN
flag (ADR-0018), and the presence kind `P_COMPACT` was added (ADR-0019). Version 1 was never released and is not read; the golden file is
`tests/data/golden_v2.seg`. Opening a 2000-column segment now takes 33 µs (own file handle).
