# ADR-0036. Text index v3: mapped file, block postings with skip data, built at flush

**Context.** The text index of ADR-0031 was a bincode file: a term's postings were plain `Vec<u32>` arrays
deserialized whole, positions included, every dictionary lookup was a `pread`, and the file was written only by a
merge or by the first query (from `_source`). On pmc and geonames `term` and `phrase` were slower than ES and the
pmc store was larger.

**Decision.** File `{base}.tx{col}c`, magic `RTXD0003` (`textfmt.rs`), read through a file mapping. Sections,
located by a fixed trailer:
* norms, one byte per row (Lucene `SmallFloat`), and the bitmap of rows that have a value (for `exists`);
* postings per term in dictionary order. `df < 128`: one vint block of doc deltas with the frequency folded in.
  Otherwise a skip table with 24 bytes per block of 128 documents (last doc, block offset, positions offset,
  maximum frequency, minimum norm) and the blocks: doc deltas and frequencies − 1 bit-packed, the frequency width 0
  when all are 1;
* positions in a stream of their own, per document as vints, so that a term or a conjunction never reads them;
* dictionary in front-coded blocks of 32 terms with `df`, `ttf` and the two offsets, and a block index that is
  binary-searched in place.
A `PostingsCursor` gives `next`, `advance` and the block maxima. On top of it (`exec/leaf_text.rs`,
`exec/leaf_phrase.rs`): the unscored term clause, the BM25 term scorer with block skipping, and the phrase scorer,
which is two-phase — a conjunction of the terms' cursors led by the rarest term, then positions decoded only for
documents that hold every term and matched by the legacy matcher (exact for slop 0, the sloppy matcher otherwise).
BM25 arithmetic is unchanged (ADR-0021).

Build and merge (`text.rs`): at flush the text indexes of the new segment are written with the other segment
parts; the fields run side by side, a field analyses windows of rows in parallel into term maps split into 16
partitions by term hash, and the partitions are joined and spilled in sorted runs. A merge that keeps row order
merges the sources' dictionaries k-way and copies postings with rows renumbered, positions bytewise; statistics
are recomputed.

**Differs from the plan.**
* Text values are not captured at parse time: the flush parses the `_source` of each document of the batch once
  more for all text fields.
* A merge under an index sort, or with a source whose file is missing or in the older format, rebuilds the field
  from `_source`. A missing or older file is also still built on the first query (`Seg::text_field`).
* Spans, intervals, highlighting and suggesters work on whole decoded postings lists (`materialize`); those lists
  are kept per index object and counted in the structure cache. `match_phrase_prefix` did too at first; it now reads
  the postings through cursors, as `match_phrase` does (`exec/leaf_phrase.rs`).
* Plan task 6.7 was not done in this stage; `_terms_enum` was later answered from the sorted keyword dictionaries
  of the segments.

**Consequences.**
* Text indexing cost moved from the first query and the force-merge to every flush. The joining of a window's
  parts into one term map is sequential per field, and each running build holds its term maps in memory; builds
  are bounded by slots for that reason (ADR-0040). pmc total load is 221 s against 178 s for ES and is open.
* Segments of the previous format are converted on use or merge, never in place at open.
* The reader checks section bounds and reads bit-packed values eight bytes at a time behind one check per block;
  there is no checksum over the file.

**Measurement** (opbench on the Mac mini, not the final Rally run): geonames `phrase` 1.08 → 0.40 ms (ES 1.51);
pmc `term`, `phrase`, `default` not worse than ES; store after the write-path stage: pmc 15.36 GB (ES 19.6),
geonames 2.32 GB (ES 2.77); pmc `index-append` 340.9 → 136.7 s (ES 178) on a quiet machine.

## Addition, 1.4.0: exact bounds of blocks

The maximum frequency and the minimum norm of a block come from different documents. For a common word, whose scores
all lie within a few percent of each other, the bound made of them is above every threshold, and nothing was skipped.

After the last block of a term now come the mean document length the writer reckoned with, and per block the frequency
and the norm of the one document that scores best with that mean, then the same for every 32 blocks. In BM25 frequency
and norm act through one number, `freq / (1 - b + b * length / mean)`. With another mean that number grows by at most
the ratio of the means, so the stored document bounds its block for every mean (`Bm25::bound`), and exactly for the
mean it was chosen with. A flag in the unused bytes of the skip entries says that the bounds are there: files without
them are read as before, and older versions, which do not look behind the last block, read the new ones.

What uses them (`exec/wand.rs`): one term passes over blocks and groups; a conjunction over ranges in which the bounds
of its parts together do not beat the threshold; a disjunction does the same, takes the ranges from the words without
which no row can be good enough, and scores these words for a window of 2048 rows at a stretch; an exact phrase is
bounded by its word that allows least, and its positions are read, those of the rarest word first, only where every word
is frequent enough. The answers are those of scoring every match
(`exec::wand::tests::rows_are_passed_over_only_below_the_best`).
