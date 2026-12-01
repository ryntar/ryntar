# ADR-0015. Writes: idempotency, deletions, merges, recovery

* **Loading.** `Txn::stage(batch)` (can be called from several threads): UTF-8 / NFC check → within a batch the last
  row with a given key wins → routing to shards → sorting by the sort key → writing segments to disk.
  Only the current batch is held in memory (a reservation from the `ingest` pool; on shortage — a `MemoryExceeded` error), so
  the "flush to disk" is built into the write path itself. `commit` publishes all segments of the transaction as one version.
* **Idempotency.** At commit, the keys of the new segment are looked up in the shard's old segments (bloom → dictionary);
  rows found are marked deleted. Re-loading a batch does not duplicate rows; loading with changed
  values is an update.
* **Deletions** — a Roaring bitmap per segment, a new file for each version; a segment with no live rows leaves the manifest.
* **Merge** — one column at a time (one column in memory), rows are re-sorted by the sort key, deleted rows are
  dropped; deletions and updates that arrived during the merge are carried over to the new segment at publication.
  Limits: one thread (CPU) and `merge_max_bytes_per_sec` (I/O). Policy: more than `max_segments_per_shard`
  segments → merge the smaller half.
* **Recovery.** Everything written before the `CURRENT` replacement is invisible to readers; when a table is opened, everything
  not referenced by the current version is deleted. Test: 120 interruptions at a random point of loading, deletion and merging.

**Measured.** Loading 10M rows × 44 columns: 16.9–20.1 s (500–590K rows/s, 22–26M values/s, 2 loading
threads, with fsync); 200K × 2014 columns: 5.0 s (81M values/s). Merging 20 segments (10M rows): 20 s.

**Weak spots.** Looking up updatable keys in a segment with no bloom matches is free, but on matches it is a pass
over the segment's key codes (O(segment rows)). Frequent small updates will not survive this path — by the task's conditions they are rare.
There is no log (WAL): the unit of durability is a committed batch.
