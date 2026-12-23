# ADR-0044. Small memory: sizes that follow the limit, and a governor that measures the process

**Context.** In containers of 128 to 640 MB the server was killed by the kernel in a plain load of 500,000 documents,
and in larger ones when the data was several times the memory. `--memory-limit` bounds what the memory budget counts:
the caches (ADR-0030) and part of what a search holds (ADR-0042). What was found between it and the resident size:

* Huge pages. The allocator asks for them, and the kernel charges a huge page to the container whole while any part of
  it is in use: 90 to 170 MB of a 512 MB container that show in neither the resident size nor the heap.
* Freed memory the allocator keeps for a second before it returns it, and fragmentation.
* Buffered documents (their parsed form is a multiple of the estimate the indexing buffers are counted by), the term
  maps and the sorters of a segment build, request bodies and their parsed JSON.
* Merges: the keyword columns of all sources decoded, a string per value, and the gathered column again. Of 1156 MB
  held while 6.9 million documents were merged, about 800 MB were these.
* The state of aggregations, which no reservation covers, and its serialized copy made for the request cache.

Anonymous memory was what filled the containers: the page cache had been reclaimed, and whether the data lay on a
volume or on the container's own layer made no difference.

**Decision.**
1. *Merge keyword columns by codes* (`merge_keyword`, `segment::merge_dicts`). The sorted dictionaries of the sources are
   merged a chunk at a time into the new one; a row's value is its old code through a table of new codes. Numbers are
   encoded a block at a time from the sources. The files are, byte for byte, those of the old way, which stays for
   a source that stores the column as another type.
2. *Sizes follow the limit* (`memgov::Sizes`): the size at which a shard writes its buffer out, sorters, postings runs,
   builds, merges and columns side by side. From a limit of 1400 MB on they are what they were before.
3. *A merge is as large as memory allows.* Its need is estimated per row. Background merges stay below it; a
   `_forcemerge` that would exceed it merges as many small segments at a time as fit, may therefore leave more than
   `max_num_segments` segments, and says so in the log.
4. *A governor* (`memgov::Governor`) compares the memory the process really uses, every 10 to 50 ms, with a ceiling of the
   container's memory less a tenth. Over 70% freed memory is returned, over 76% caches shrink and buffers are written
   out, over 82% writes wait, up to 30 s, and then get 429 `es_rejected_execution_exception`, over 92% a search that
   goes on collecting gets 429 `circuit_breaking_exception` of the `[parent]` breaker. Request bodies of 256 KB or more
   are admitted before they are read; chunked bodies and what a compressed body expands to are not counted.
   Below the full sizes a bulk request is parsed and applied in parts of about 1 MB of documents: parsed documents
   take several times the memory of their JSON, and a 10 MB request killed a 256 MB container.
5. `ryntar-server` turns huge pages off for the process; below 2 GB it returns freed memory after 50 ms. A program
   that embeds the library decides about both itself and gives `Config::release_memory`; sizes and governor are the
   same there, and the memory of the whole process counts.

**Why a write is refused as a whole.** The wait is before the request is parsed, so a refused bulk has written nothing
and a client repeats it unchanged.

**Consequences and limits.**
* The governor samples. An allocation larger than the room left between two samples is not caught, except for decoded
  columns and vectors, which are checked before they are read.
* On systems without `/proc` nothing is measured; only the sizes apply.
* Small containers make smaller segments and merge more.
* Below 256 MB the server starts with a warning and promises nothing.

Measured minimum memory per scenario: `docs/memory.md`. Tests: `memgov.rs`, `merge_policy.rs`,
`merged_keyword_columns_equal_those_of_the_strings`, `merged_columns_have_the_bytes_of_the_gathered_values`.
