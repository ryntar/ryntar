# ADR-0039. Id table v2, no `_id` column, `_source` in zstd blocks, generated ids with a shared prefix

**Context.** `_id` was stored twice: in the id file (version 1: 16 bytes of version and seq_no, an 8-byte offset
and a 12-byte lookup entry per row plus the id, read with a `pread` per lookup) and as keyword column 0 with a
dictionary entry per row. `_source` was in LZ4 blocks whose directory sat in the segment meta file. The store was
larger than that of ES, and a scroll page spent 63% of its fetch in two reads per `_id`.

**Decision.**
* **Id table v2** (`idtable.rs`, `{base}.ids`, magic `RIDS0002`), mapped and read without syscalls:
  ids in row order in blocks of 64, each front-coded against the previous id of its block; versions and seq_nos
  bit-packed in blocks of 1024 as `value − min` (a constant block takes no bytes); a hash table with open
  addressing and linear probing at a load factor of at most 0.6, slots of `u32` holding `row + 1` and a fingerprint
  of the hash, so that id bytes are compared only when the fingerprint agrees. Version 1 files are still read; a
  merge reads either and writes version 2.
* **No `_id` column.** New segments do not write keyword column 0; `_id` queries and fetches use the id
  table. Older segments keep an unread column 0 until merged. Column ids of the mapping are not renumbered.
* **`_source`** (`index.rs`, `.src`): a block closes at 128 documents or 64 KB; blocks are compressed with zstd
  (the codec is in each block's header, so older LZ4 blocks stay readable); the block directory (offsets and first
  rows) is the tail of the file, ending in the magic `RSRC0002`; the file is mapped. A merge copies a block as it
  is stored when all its rows come over together and in order, and reads ahead 8 MB of a source; other blocks are
  rewritten. The plan kept LZ4; zstd was chosen on the measured ratio below.
* **Generated ids** (`util.rs::new_id`): 20 base64url characters from 15 bytes — five bytes drawn once per
  process, six bytes of the time in milliseconds, a four-byte counter. Ids generated one after another differ in
  their last characters, so front-coding stores a few bytes for each; the earlier ids put a hash of every id in
  that place, which cost five incompressible bytes per document.

**Not done.** Plan task 7.4 (nested objects stored once, a mapped join file) was dropped: the nested store was
already below ES after the write-path stage.

**Consequences.**
* A lookup by `_id` in a v2 segment is a probe of mapped memory; the fingerprint has the bits a slot does not need
  for the row, so false id comparisons grow with the segment's row count.
* Generated ids are ordered by time and are unique per process only through the five process bytes; they are not
  the ES time-based id layout.
* Front-coding helps only ids that share prefixes in row order: random client ids are stored nearly whole, and an
  index sort that reorders rows loses the benefit for generated ids.
* zstd costs more CPU than LZ4 on write and on the first read of a block.
* Data directories written before this ADR keep working; they shrink only as segments are merged.

**Measurement** (opbench on the Mac mini, not the final Rally run): geonames store 6.30 → 4.64 GB (before text
v3), scroll 63 → 47 ms; `_source` 0.117 of raw with zstd against 0.18 with LZ4; http_logs store 17.71 → 16.26 GB
with the new generated ids (ES 17.42); nested store 4.06 GB at this stage, 3.03 GB after the write-path stage
(ES 3.28).
