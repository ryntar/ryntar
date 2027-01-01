# ADR-0014. File-based replication; metadata consensus (Raft) — a design

**Status (2027-01-01): superseded in part.** The server agrees on its metadata with a Raft of its own
(`crates/rdb-server/src/raft.rs`, `cluster.rs`), with other log entries than the ones below; what an acknowledged write
of a cluster is worth is ADR-0032. Still valid: only metadata goes through Raft, segments travel as files. The
interfaces of `rdb-engine` below are of the engine alone.

**Done.** A shard replica = a copy of its files. `replicate_shards`: read the source's published version,
fetch the missing segments and deletion maps (into a temp file, check size and CRC32, rename), write the
manifests, and as the last step atomically switch the replica's `CURRENT`. A break or corruption during transfer leaves the replica
entirely on its previous version. The interfaces `ClusterCatalog`, `PlacementStrategy`, `FailureDetector` and single-process
implementations; `InProcessCluster` — nodes with their own storage and some of the shards, reading from the first live replica whose
version matches the one published in the catalog.

**Metadata consensus design (not implemented).**
* Only metadata is agreed on: node membership, shard placement, the table's published version and its manifest.
  Data (segments) does not go through Raft — it is immutable and delivered as files.
* A Raft group of 3–5 controller nodes. Log entries: `RegisterNode`, `SetPlacement(table, shard → [nodes])`,
  `ProposeVersion(table, V, manifest)`, `ReplicaReady(table, V, shard, node)`, `PublishVersion(table, V)`.
* Publication is two-phase on top of the log: the loader writes segments to the shards' primary nodes and proposes a version;
  replicas fetch the files and confirm with `ReplicaReady`; when every shard has a quorum of copies ready (configurable: 1,
  majority, all), the leader commits `PublishVersion` — this is the atomic switch for the whole cluster.
  Nodes keep the files of several recent versions, so a reader on version V−1 finishes calmly.
* Node failure: a detector (heartbeat with a lease) → `SetPlacement` without the node → reads go to the remaining replicas immediately, and a new
  copy of the shard is rebuilt by file replication. Fencing: the loader acts within the leader's term, and a stale
  `ProposeVersion` is rejected by version number.
* Library: openraft (or a built-in equivalent); the state machine's state is the same table manifest.
