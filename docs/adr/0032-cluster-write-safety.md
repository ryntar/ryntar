# ADR-0032: safety of acknowledged writes in a cluster

Status: accepted (2026-12-01)

## Context

The `make prod-test` scenarios (kill_data, drain_data) found `_bulk` requests acknowledged to the client that are missing after
the cluster recovered. The causes found:

1. A pod with the same name after a restart was considered the same node and "owned" copies it no longer had.
2. An empty or lagging primary copy published a manifest over the data; `next_seq` overflowed.
3. Segment files were deleted while another `Seg` object was still using them (copy reuse).
4. A replica flushed the log buffer into local segments by size; installing the next manifest kept
   only the buffer newer than the manifest and dropped the flushed rows — when such a replica was promoted, writes were lost.
5. A replica that did not accept the log was removed asynchronously, while the client received the acknowledgment immediately.
6. A recovering replica asked the primary to publish a manifest when the latter had not yet applied the state including
   that replica: subsequent `_bulk` requests did not send it the log.
7. On handing over the primary role (drain, rolling upgrade) the former primary with a lagging state still accepted
   writes and published a manifest of an old term; the new primary saw a "foreign" latest manifest, fenced
   itself, and an empty copy came up from storage without its unpublished writes (rolling_upgrade: 135 losses).
8. Snapshot and restore read a segment file entirely into memory: the coordinator (512 MB limit) crashed with OOM.

## Decision

1. Node incarnation (process uuid): joining with a new incarnation removes all of the node's copies.
2. Only a running primary copy publishes; local data must derive from the latest manifest
   (`base` == name of the latest manifest, term no lower) — otherwise the copy is removed and rebuilt; the
   `published` flag in routing forbids starting an empty copy of a published shard.
3. A counter of open segments: files are deleted when the last `Seg` is closed.
4. When a manifest is installed, live rows of local segments (the flushed buffer and snapshot segments outside the manifest)
   with `seq_no` newer than the manifest are returned to the buffer; deletions newer than the manifest are kept.
5. A failed replica is removed through the master (Raft commit) before replying to the client; if it cannot be removed, the client
   gets a 503 `replication_failed_exception` and retries the request (writing by `_id` is idempotent).
6. The publication request during recovery carries the state version; the primary copy waits for it to be applied.
7. A term in the log and manifests: a replica rejects operations and manifests of a term lower than its own
   (`stale_primary_term_exception`); a former primary receiving such a rejection does not acknowledge the write (503, the client
   retries on the new primary) and removes no one; `shard_failed` with a stale term is ignored by the master.
   Publication fencing triggers only on a manifest of the same or a higher term.
8. Copying objects (snapshot, restore, uploading segments to a node) — as a stream with crc32 computed on the fly.

## Consequences

An acknowledged write means: the operation is on the primary copy and on every replica in routing, or the
replica was removed by a Raft commit before the reply. The cost is a request to the master when a replica fails (rare).
