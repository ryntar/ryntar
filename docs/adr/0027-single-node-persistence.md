# ADR-0027. Single-node data survives a restart

**Before.** The data directory was wiped at startup; after a restart the indexes had to be loaded again.
This made a fair "cold" measurement impossible (ES opens its files after a restart) and was a production risk.

**Now.** Each shard writes `{uuid}/{shard}/manifest.json` (segment list, deletions, seq_no) atomically
(temp file + rename) **before** the snapshot is swapped — the files of old segments are deleted only after the manifest
no longer references them. The catalog (settings, mapping with columns, aliases) is saved every 0.5 s when changed
and on SIGTERM; on SIGTERM the buffers are flushed into segments. At startup the catalog and segments are reopened.

**Verified.** small: SIGTERM → start in 1 s (catalog 272 ms) → compare 462/498; `kill -9` → the same.

**Limitation.** There is no operation log (translog): documents that were accepted but did not reach a refresh are
lost on `kill -9` (in ES the translog saves them). In a cluster they are preserved by the replicas (the replicas' operation log, ADR-0024).

**Since 2026-12-25** a single node has a journal: ADR-0046.
