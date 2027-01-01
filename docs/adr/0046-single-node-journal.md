# ADR-0046: A journal for the writes of a single node

**Status.** Accepted, 2026-12-25. Ends the limitation of ADR-0027.

**Context.** A single node acknowledged a write once it was in the memory. It reached the disk with the next refresh: after
a second, or after up to 30 for an index nobody searches. A crash lost those writes. Elasticsearch has them in its translog.

**Decision.** Each index has a journal, `{uuid}/journal-{generation}.log` (`journal.rs`).

* *Writing.* An operation (shard, number, version, id, routing, source) is put into the queue of the journal under the lock
  of its shard, so the operations of a shard are in the order of their numbers. Before the answer of the request goes out
  the queue is written as a batch with one checksum and synced. Requests that come during a sync wait for the next one,
  which is for all of them. A request syncs once per index, whatever number of operations it has. One journal per index, not
  per shard: a bulk over five shards needs one sync.
* *The mapping goes first.* Documents may have brought new fields. The mapping is written before the operations: done again in
  another order they could give a field another type, and be refused by it.
* *The catalog.* A write that makes an index or a data stream saves the catalog before its answer.
* *Reading.* The manifest of a shard says up to which number all operations are in its segments (`next`). At the start the
  operations from there on are done again with their numbers and versions, the way a replica does them: a document that is
  there in a later version stays. Then everything is written into segments and the files go.
* *Trimming.* A file goes as a whole, the oldest first, once each of its operations is in a segment named by a manifest. At
  4 MB a new file is begun; at `index.translog.flush_threshold_size` the buffers are written out.
* *A torn end* is what a crash leaves of a batch that was being written; it was not acknowledged and is left out. A batch says
  how far its file was synced before it, and a file how far the one before it was. So damage in front of that point is told
  from a torn end: the index is unavailable (503), nothing is deleted, the other indices open. Damage to the last batch of
  all looks like a torn end, and is logged.
* *A failed write or sync* (a full disk): the requests get an error, the index takes no writes (429), and the file is not
  written to again. Once its buffers could be written into segments it goes on with a new file.
* *Versions.* One without a journal ignores the files and writes manifests without `next`. When such a manifest is found
  beside a journal, the journal is older than the segments and is set aside as `*.stale` (`*.1.stale` and so on
  where there is one already). The server never reads these files again and does not delete them: that is for who runs it.

`async` hands the operations to the system before the answer and syncs every `sync_interval`: only a crash of the machine
loses something.

**Consequences.** What a client is told is written outlives a crash. Writes of single documents wait for the disk, as they do
in Elasticsearch; see `scripts/journal/speed.py`. `scripts/journal/kill.py` kills a server under load and compares every
acknowledged document. In cluster mode nothing changes.

**The start.** What is done again is what no manifest names. Under a load without refreshes that was everything since the
last one (2.7M documents, 27 to 47 s in which the server did not answer; now 0.7 s), so once the journal has 32 MB a buffer that was
written out gets into the manifest at once, unpublished, as a flush does in Elasticsearch. A merge writes it down again.
In the manifest a document has one row at most, whatever order the batches end in: the replay looks for the newest one only.

**Measured** 2026-12-25 on `hp` (4 cores of 2012, a SATA SSD), documents of geonames, medians, `speed.py`:

| Documents a second | without a journal (1.3.2) | journal | Elasticsearch 9.5.7 |
|---|---|---|---|
| one document, 1 client | 4763 | 722 | 168 |
| one document, 16 clients | 5561 | 3567 | 1232 |
| bulk of 100, 4 clients | 86177 | 32108 | 22148 |
| bulk of 5000, 4 clients | 87938 | 82537 | 51704 |

The first two columns are from one run in turns, 3 rounds; Elasticsearch ran in turns with the journal in another one, 4
rounds, where the journal had 681, 2301, 30626 and 93720. The disk is the limit here, and it varies: the same binary had 30
to 55 thousand documents a second in bulks of 100 from run to run. Without the compression of the batches (lz4) the
journal was slower in each of the four loads.
