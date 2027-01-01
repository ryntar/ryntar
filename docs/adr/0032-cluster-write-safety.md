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
9. `set_routing` replaced the whole routing with a value the leader had computed from an older state. A
   `shard_failed` / `shard_started` committed in between was lost: a replica removed because it missed operations
   could come back as started (and later be promoted); terms could go backwards (drain_data: 121 lost writes, all
   acknowledged during the 0.7 s an empty copy acted as primary).
10. A node that applied the state in a jump (missed "copy removed", saw "copy assigned again") kept its old local copy
    and reported it as started.
11. The allocator removed the copy it had just added for rebalancing (the excess-replica rule ran before the copy
    started) and re-added it on the next tick: endless recoveries (thousands of routing changes per minute).
12. Objects of replaced segments and of deleted indices were never removed from the object store (7.1 GB for a
    1.5 GB data set); together with build-context bloat this filled the host disk and the Docker VM died.

13. With no local translog, an operation acknowledged while no started replica held it (replica failed and removed,
    or not started yet) lived only in the primary's memory until the next publish; killing that primary lost it
    (kill_data: 200). Losing both copies of a shard at once (kill_two_nodes) lost up to a refresh interval of
    acknowledged writes on every such shard (3588).
14. Data pods were OOM-killed under write load at a 2 GiB limit: per-shard indexing buffers (48 MiB each) and the
    structure cache (45% of the server limit) were not bounded together, and every publish re-read all segment files
    of the shard into memory to compute checksums.
15. With `podManagementPolicy: Parallel`, a rolling update replaced not-ready data pods without waiting; while copies
    were recovering (or the cluster red) all data pods were deleted at once.
16. Removing a copy cleared the shard by installing an empty segment list with `upto = u64::MAX`, which also set the
    sequence counter to u64::MAX. When the copy was assigned to the same node again (e.g. as an empty primary with a
    new allocation id), new operations got seq_no u64::MAX, 0, 1, … — below everything already published — and were
    lost on the next manifest / journal GC (kill_data 69, partition_node 70 lost writes, all with seq_no 0…67).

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
9. Compare-and-set routing updates: `set_routing` carries the routing it was computed from (`expect`) and is applied
   only if the current routing is still equal to it and the term does not decrease.
10. Allocation ids: every assigned copy gets a new id in the routing; `shard_started` must carry the matching id; a
    node drops and recreates a local copy whose id changed.
11. One in-flight extra copy is allowed (trimmed by the victim rule after it starts); rebalancing moves a copy from
    the most loaded node of a shard, a replica rather than the primary where both are equal. Up to 1.6 it moved only
    replicas, and a shard without any stayed for ever where it was first put. A primary goes as from a node that is
    drained: a new copy starts, gets the role with a new term, and the old one is removed. The copies that are to go do
    not count as load. The role alone is not moved between copies that stay: a former primary may have operations that
    nobody acknowledged, and would have to be recovered, with one copy less meanwhile. Unit tests check that the
    allocator reaches a fixed point.
12. Object-store GC (at most once a minute per shard, from the primary after a publish): delete segment objects not
    referenced by the retained manifests or the primary's snapshot; delete all objects of a deleted index.

13. Write-ahead journal in the object store (`RYNTAR_WAL=store`, default): before acknowledging, the primary writes
    the shard bulk's operations as one object `idx/<uuid>/<shard>/wal/<term>-<lo>-<hi>-<id>.bin`. An empty primary
    recovering from storage installs the latest manifest and replays the journals with operations newer than it, in
    (term, seq) order. GC deletes journals covered by the oldest retained manifest. With `RYNTAR_WAL=off`, a primary
    without a started replica holding the operations publishes synchronously before acknowledging (survives losing
    the primary, not losing every copy at once).
    The first operations a primary acknowledges in a term above the first one are published with a manifest of that
    term: a former primary that is cut off from the masters may still publish what it could not replicate, under
    numbers this term gives to other operations, and a recovery would take that manifest for all of them.
    The `seq` of a manifest is the highest number given out; a shard that had no operation yet writes 0 too. What a
    manifest covers is therefore counted from below (`Manifest::below`): nothing if it has the number 0 and no segments.
14. Node-wide indexing-buffer budget (10% of the server limit; a shard over the budget flushes at ≥ 4 MiB); structure
    cache 30% of the limit in cluster mode (45% single-node); segment upload as a stream with the checksum computed
    on the way and cached per segment.
    A publication is complete only if its node was still the primary, in that term, once the replicas had the manifest.
    Else a `_refresh` is asked of the primary there is by then, and the replaced one does not answer for it.
15. Data pods use `podManagementPolicy: OrderedReady` (one pod at a time, next only after Ready = copies recovered).
16. `Index::reset_shard` clears a removed copy completely (segments, buffer, ids) and restarts the sequence counters
    from zero; a regression test checks that the next operation gets seq_no 0.

## Consequences

An acknowledged write means: the operation is on the primary copy and on every replica in routing (or the replica
was removed by a Raft commit before the reply) and, with the default journal, in the object store — so it survives the
loss of every copy of the shard, like Elasticsearch's translog survives a node restart. Costs: one object PUT per
shard bulk (latency of the store is added to bulk latency: ~ms locally, tens of ms on GCS), a request to the master
when a replica fails (rare), slower start of a data StatefulSet (pods start one after another).
