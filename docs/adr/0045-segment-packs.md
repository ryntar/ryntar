# ADR-0045: The part files of a segment in one pack file

**Status.** Accepted, 2026-12-20.

**Context.** A segment keeps one file per structure and field: value indexes `.vxN`, text indexes `.txNc`,
geo indexes `.gxN`, multi-valued columns, ids, vectors, next to the core `.seg`, `.src` and `.meta`. geonames
after its load held 2852 files for 2.3 GB (92 segments, about 30 files each), which costs directory entries,
open mappings and fsyncs, and makes snapshots and copies slower than the bytes need.

**Decision.** Before the meta file of a new segment (flush or merge) is written, its part files are copied into
`{base}.pack` and deleted (`index::pack_parts`, `cdb_format::pack::write_pack`). A pack is
`members | directory | directory offset | magic`, each member at a 4096-aligned offset so that a reader casting
mapped bytes sees the alignment of a file of its own. The server's storage is wrapped in `PackFs`: a path
`{base}.{suffix}` with no file of its own is served (map, read, size, exists) from the pack of `{base}`. Parts
open their files by the old names and did not change. A file of its own wins over a member of the same name;
files written after the pack (a text index built on first use) stay files of their own. Deleting a member alone
is a no-op; the pack goes with the segment. `.seg`, `.src` and `.meta` stay separate.

**Consequences.**
* geonames: 356 files instead of 2852 (−88%), 0.06% more bytes; load speed unchanged. After a force-merge of
  one load by each side: 28 files instead of 178, every response of the 27 search operations byte-identical,
  p50 −3.4% in the median over operations (short requests −11 to −25%, the rest within ±3%; stand 2,
  2026-12-20, results `s2/results/pack-same`).
* Old data directories are read as before; their segments are packed when merged.
* A server older than this change cannot read packed segments: no downgrade after packed segments exist.
* Cluster publication and snapshots list files by suffix and read them through the storage, so they read the
  members; a replica writes them as files of its own and packs them when it merges.
