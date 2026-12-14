# ADR-0043. Snapshots: one protocol for a single node, a cluster and shared repositories

**Before.** Snapshots existed in cluster mode only: they copied objects from the node's object store. Blob names were
derived from the index and the segment, so two creators could write the same name; deleting a snapshot while
another one was made could remove a file the new one had just decided to use again; nothing cleaned up after a
crash.

**Decision.**

*A moment of the shard.* A snapshot first captures every shard: its immutable segments with their deletes at one
moment. Operations acknowledged before the request are in it; of the later ones exactly those before that moment.
On a single node the segments are held by reference, which keeps the files on disk whatever merges and index
deletions do, and nothing becomes visible to searches. In a cluster the shard is published, and its manifest is
copied into a pin that the collector of the object store respects.

*Blobs are written once, by one creator.* A blob name contains the uuid of the snapshot that uploaded it. Only blobs
named by finished snapshots are used again, recognised by segment, size and CRC-32; what a dead creator left is garbage
for good. So no repair of half-written blobs is needed, and a blob is never replaced under a reader.

*One atomic write makes a snapshot.* The description (`snap-<name>.json`) replaces the creator's marker after all
blobs are durable. A deletion removes the description first and the blobs no remaining description names after it, under
`gc.lock`. The order of both sides (marker, wait for the lock, read descriptions; lock, delete, list blobs, read
descriptions) is such that one of them always sees the other. The protocol is written down at the top of
`snaprepo.rs`.

*Dead servers.* Markers and the lock have a heartbeat every 10 s. After 15 minutes without one they are taken over; a
holder that could not write its heartbeat for 5 minutes gives up by itself. A server that restarts removes
its own leftovers within a minute (it first watches for three heartbeats, so that a copy of its data directory cannot
remove the marker of the living original).

*A restore writes new files only.* Files go under the uuid of a new index, checked by size and CRC-32. The index enters the
catalog (single node) or the cluster state in one step after that. Leftovers of a restore that died are found by a note
written before the first file.

**What it needs.** The store must have create-if-absent and read-after-write consistency: `fs` (links), GCS
(generation match) and S3 (`If-None-Match`) do; the verification of a repository tests it. Clocks must agree to within
minutes. A server frozen for over 15 minutes in the instant between its last check and the write after it could finish a
snapshot that was taken over; it checks again afterwards and reports a failure.

**Version 1.0.0 in the same repository.** It names blobs by the same rule, so its collector keeps what our
descriptions name; it skips the collection when it meets a marker, a state or a file it does not know, and both use
`gc.lock`. So nothing has to keep it out. One weakness is its own: it refreshes the marker of a snapshot only between
two files, so one that copies a single file for more than 15 minutes looks dead. This version gives its markers a day; another
1.0.0 does not.

**Alternatives.** Elasticsearch's format would let both read one repository, but its files are Lucene's. One
global index of the repository (as `index-N` there) makes listing one request, but needs a single writer per
repository; here listing reads one object per snapshot.

**Tests.** `snaptests.rs`: a kill at every operation of a create, a delete and a restore; captures under writes,
merges and deletes against the known sequence of operations; damaged files; two servers in one repository; a
description as version 1.0.0 wrote it; fake S3 and GCS services that throttle, break connections and lose answers (the S3
one checks signatures).
