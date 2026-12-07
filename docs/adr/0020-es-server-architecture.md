# ADR-0020. ES-compatible server: a custom index layer on top of the core format

**Status (2026-12-07): superseded in part.** Still valid: the index → shards → segments layer on core parts, the
atomic snapshot swap at refresh, ES routing and BM25. Superseded: `_source` in LZ4 blocks of 128 documents through
the block cache (now zstd blocks in a mapped file, ADR-0039); the text index built lazily on the first query (now
written at flush, ADR-0036); queries and sorts reading whole decoded columns (value index and clause executor,
ADR-0034, ADR-0035; decoded columns remain for the paths listed there); flush and refresh details (ADR-0040). The
two consequences at the end were lifted earlier by ADR-0027 and ADR-0033.

**Context.** We need a server that, for a Go application using the official client, is indistinguishable from Elasticsearch 9.5.7
(test bench: 498 requests, reference responses). The core table (`cdb-engine::Table`) stores columns, but ES semantics also require
per segment: a stored `_source` in the original bytes, `_id` → row, a full-text index with positions
and Lucene norms, `_ignored`, geo_shape, document versions/seq_no, visibility by refresh.

**Decision.** The `cdb-server` crate builds its own "index → shards → segments" layer from core parts:
`SegmentWriter/SegmentReader` (doc-value columns), `BlockCache` and `Storage` (`cdb-format`), the `Pred` filters
and `SegmentView` (`cdb-engine`), the memory budget, configuration, logs and metrics (`cdb-common`). On top is its own:
* a shard = an indexing buffer + unpublished segments + a published snapshot `Arc<ShardSnapshot>`;
  refresh atomically swaps the snapshot (search sees either the old or the new state in full);
* `_source` is a separate segment file, in blocks of 128 documents, lz4, through the block cache;
* the text index is built lazily on the first query to a field (values are read from `_source`), and only the
  index itself is kept in memory; doc values are decoded lazily and cached per column;
* the shard buffer is bounded (48 MB): on overflow it is flushed into a segment visible only after refresh
  (like flush and refresh in Lucene) — peak load memory of the test bench 8.0 → 3.0 GB;
* routing `_id` → shard, shard order in reduction, and BM25 are as in ES (ADR-0021).

**Rejected.** (1) Keeping everything in the core `Table` with "virtual" `_source`/text columns: the table does not provide
postings and positions, and a table snapshot does not coincide in boundaries with an ES refresh. (2) Holding text values
in memory until the index is built: on the test bench that is hundreds of MB of strings across 12 multilingual fields.

**Consequences.** Server data does not survive a restart (the test bench loads data anew; see assumptions).
Arrays of several values in doc-valued fields are not supported (an error in the ES format).
