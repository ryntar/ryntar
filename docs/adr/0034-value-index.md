# ADR-0034. Value index: one sorted (value, row) file per column

**Context.** `term`, `terms` and `range` on numeric, date and high-cardinality keyword fields scanned the column of
every segment; a sort decoded the whole column into memory (8 bytes per row, more than the cache quota on
http_logs) and ranked every match; the further values of multi-valued rows were scanned linearly per request.
The core format has block min/max and a keyword inverted index for low-cardinality columns, nothing else.

**Decision.** Every covered column of a segment gets a file `{base}.vx{col}` (`vix.rs`, magic `RVIX0001`), read in
place through `Storage::map`:
* entries are all (key, row) pairs sorted by key, then row. Keys are `i64`: integers, dates and booleans as they
  are, doubles through an order-preserving transform (`-0.0` and `+0.0` distinct, NaN greatest), keyword, ip and
  version as the code of the segment's sorted dictionary. Every value of a multi-valued row is an entry, null rows
  have none, a repeated (key, row) pair is stored once;
* leaves of 512 entries with bit-packed key and row deltas; a key with 4096 entries or more is a block of its own
  holding only its rows in the Roaring portable format. A directory (min key, max key, entries before, offset per
  block) and a 64-byte trailer with the totals and a CRC-32 end the file; the trailer is last because the writer
  streams. Open checks the directory and the container tables of the runs, nothing proportional to entries;
* covered (`vixpart.rs`): numeric, date, boolean, keyword, ip, version and range-bound columns, in documents and in
  nested tables; not geo, vector or text fields, and not fields with both `index: false` and `doc_values: false`;
* flush sorts the batch's pairs per column in parallel (32 MB per sorter, then spilled runs); a merge is a k-way
  merge of the sources' indexes with rows renumbered and dictionary codes remapped by walking the sorted
  dictionaries. With an index sort the rows of each key are gathered and sorted (a bitmap past 65 536 rows);
* users: `term`/`terms`/`range` clauses take rows and exact counts from it (ADR-0035; a single-valued `range`
  still chooses the core block scan when the partly overlapping blocks hold fewer rows than the index range),
  sorted top-k walks it in key order in either direction and seeks for `search_after`, a histogram without
  sub-aggregations takes bucket counts from it, the spatial index reuses the format (ADR-0037).

**Differs from the plan.** The core keyword inverted index is not switched off: it is still written for
low-cardinality columns and the legacy evaluator reads it. `MultiCol::matching` still exists for segments
without an index and for the legacy path. `terms`/`min`/`max`/`cardinality` aggregations are not answered from the
index.

**Consequences.**
* One more file per column and segment, written at every flush and merge. The first version slowed the geonames
  load by 52% (segment built under the shard lock, a directory fsync per file); after the fix the files are renamed
  without a directory sync of their own and become durable with the shard manifest.
* A segment written before this ADR has no index and is not given one at open (nothing is written into a
  published segment); its queries use the column scan until it is merged.
* Counts are of distinct (key, row) pairs: value counts and sums over a row that repeats a value must still come
  from the column and the `.mv` file.
* A corrupted payload gives wrong answers, not a panic; only the directory and trailer are under the CRC.

**Measurement** (module benches and opbench on the Mac mini during development, not the final Rally run): 10M
entries take 1.8–5.5 bytes per entry, a count 20–206 ns, the rows of half the keys 2.7–4.5 ms. On 2M documents
against the legacy evaluation: high-cardinality term 968×, integer term 178×, unclustered range 54× (1% of rows)
and 8× (50%), clustered range and `exists` 1.0×. http_logs `hourly_agg` 610 → 13.2 ms p50 (ES 858).
