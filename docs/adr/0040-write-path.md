# ADR-0040. Write path: batches built off the lock, bounded builds, refresh under a steady stream, merges side by side

**Context.** ADR-0020 describes a shard buffer (48 MB) flushed into an unpublished segment and a refresh that
swaps the snapshot. With value, text, geo and vector indexes written at flush (ADR-0034, 0036–0038) a segment
build became the main cost of indexing. Building under the shard lock stalled writers; unbounded parallel builds
held too much memory, each with the term maps of its text fields; one background merge at a time fell behind a
bulk load and left its work to the final force-merge; and under a steady bulk stream a refresh never published,
because it waited for a moment with no batch in flight.

**Decision** (`index.rs`, `merge_policy.rs`, `main.rs`).
* **Bulk.** Write targets are resolved once per request; items are grouped by shard and the shards whose lock is
  free are taken first (`try_lock`), the others waited for after. A document whose keys are all mapped fields,
  objects or plain `nested` fields (no `copy_to`, alias, range, vector or flattened field) is parsed by
  `parse_known` under one read of the mapping; anything else is parsed again by the general path.
* **Batches off the lock.** A buffer over its budget is taken as a batch and built into a segment without the
  shard lock while writers go on: at most 4 batches per shard, node-wide at most one per pool thread (at least 4),
  and batches in flight hold at most twice the node's indexing-buffer budget.
* **Build pools and slots.** Each segment build runs in a small thread pool of its own (3 threads,
  `RYNTAR_BUILD_THREADS`; idle pools are reused). In one shared pool a worker waiting for a part of its build
  picked up parts of later builds, and the first build stayed unfinished until the stream paused. At most
  `ceil(3/5 · cores)` builds, at least 2, run at once (`RYNTAR_BUILD_SLOTS`), because each holds the term maps of
  its text fields. Inside a build the registered segment parts (value, text and geo indexes among them) run side
  by side and `_source` blocks are compressed in parallel.
* **Refresh.** `refresh_shard` publishes everything acknowledged before the call: the buffer is taken as a batch,
  the batches taken up to then are waited for, later ones are left to the next refresh. Neither the segment of a
  small buffer nor the manifest is written under the lock (both were, up to 1.6): a GET by `_id` and a write take
  that lock, and would wait for the disk. While a manifest is written the lists of what is unpublished only grow;
  merges, recoveries and other refreshes of the shard wait for it, and the journal is let go only up to the operation
  the manifest was made at. Deletes of rows whose new version is still buffered or in flight are
  kept back, so no document disappears between two refreshes. Shards refresh side by side.
* **Search-idle.** An index with the default `refresh_interval` that no search has read for 30 s is not cut by the
  1 s timer: the timer only publishes the segments its shards wrote out by themselves, a full refresh still runs
  once per 30 s, and the next search refreshes first (as `index.search.idle.after` in ES).
* **Merges.** The tiered policy sizes segments in live rows (10 per tier, factor 10, at most 10M live rows per
  merged segment); the plan's byte sizes and 5 GB cap were not adopted. The merger thread collects the shards over
  budget; two shards merge side by side with two disjoint merges each, a single shard runs four. A merge reads a
  snapshot and takes the shard write lock only to publish; it encodes four columns at a time. A forced and a
  background merge of one shard exclude each other, `_forcemerge` waits for background merges, and without
  `max_num_segments` it merges three shards at once.

**Consequences and limits.**
* Refresh no longer means "nothing is buffered": documents acknowledged during a refresh become visible at the
  next one.
* Cluster mode still refreshes through the settled path (`refresh_shard_id` → `refresh_shard_settled`), which
  waits for no batch in flight, because a manifest publication needs every operation up to `published_seq` in
  segments. Under a steady stream it has the old behaviour; this was not verified in a cluster. The merger loop
  described here runs only when the process is not a cluster node; a cluster node merges its primary copies from
  its own loop with two merges per shard (`merge_once`).
* A write-only index shows new documents to non-search readers up to 30 s late.
* Build slots trade load time for memory: text builds are mostly sequential per field, and pmc total load is 221 s
  against 178 s for ES. This is open.
* `parse_known` still receives a parsed JSON map; the plan's single pass over the bytes was not done.
* The thresholds (4 batches, 3 threads, 3/5 of the cores, 30 s) are constants tuned on one 10-core machine.

**Measurement** (opbench on the Mac mini, quiet machine unless noted, not the final Rally run): `index-append` pmc
340.9 → 136.7 s (ES 178), nested 84.5 → 26.5 s (ES 52.8), geonames 43.2 → 33.9 s (ES 43.3); geopoint load 40 s
(ES 72). After slots, search-idle refresh and side-by-side merges: http_logs peak footprint 7378 → 4968 MB,
nyc_taxis total load 479–492 → 430 s (ES 463).
