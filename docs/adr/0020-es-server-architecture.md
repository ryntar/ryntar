# ADR-0020. ES-compatible server: a custom index layer on top of the core format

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
