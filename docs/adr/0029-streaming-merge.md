# ADR-0029. Streaming segment merge

**Before.** `_forcemerge` re-read the `_source` of all live documents of a shard, parsed the JSON and built a new
segment from documents in memory. Peak memory grew with shard size: small — 3.2 GB; on the large profile
(≈3M docs) the server in a container with a 4 GB limit was killed by the kernel (OOM, code 137), while ES in the same 4 GB was not.

**Now.** The merge carries over columns from the source segments' doc values one at a time (memory — one column),
`_source` is copied in blocks, `_id`/versions/`_ignored`/shapes come from segment metadata. The row order is the same:
concatenation of segments and a stable sort by `index.sort`, so results match bit for bit.

**Measurement (small, native):** peak memory 3.2 → 1.5 GB; full test bench load 1 min 29 s → 1 min 7 s;
compare 462/498 unchanged.
