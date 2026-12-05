# ADR-0021. Exact reproduction of ES internal rules derived from the reference

**Context.** The comparison is strict: numbers must match to the last bit (except `_score`, tolerance 1e-5).
The ES documentation does not describe many details on which the responses depend.

**Decision.** Each rule is derived from observations of the test bench's live ES 9.5.7 (requests with
`preference=_shards:N`, `explain`, `_analyze`, `include_defaults`) and pinned by a test:
* `index.number_of_routing_shards` defaults to `number_of_shards` (not a 2^k multiple as in 7.x/8.x):
  shard = murmur3(UTF-16LE `_id`) mod N; the test is the actual placement of `qo24-*` in ES;
* BM25: the weight contains a multiplier (k1 + 1) = 2.2 (visible in `explain` as `boost 2.2`), norms are Lucene's SmallFloat;
* cardinality is ES's HyperLogLog++: MurmurHash3 x64_128 (h1) for strings / BitMixer.mix64 for numbers, linear counting of
  25-bit codes up to (2^p/4)·0.75, then registers and `m·ln(m/V)`;
* metric reduction: the top level is a compensated sum in shard order, with no per-shard compensation;
  terms/histogram buckets are merged through Lucene's binary heap `PriorityQueue` (like `reduceMergeSort`), and the order
  in which equal keys are extracted determines the summation order of sub-metrics — this is the only rule that
  explained all 13 last-bit discrepancies (simple permutations of shard order did not);
* `doc_count_error_upper_bound` = 0 with a single shard;
* highlighting — UnifiedHighlighter passages (BoundedBreakIteratorScanner + PassageScorer, k1 1.2, b 0.75, pivot 87),
  phrases and multi-word synonyms as a single fragment (weight matches);
* `icu_folding` — a set of replacements verified via `_analyze` on 13 scripts; `icu_analyzer` includes folding;
* sloppy phrases — a port of `SloppyPhraseMatcher.nextMatch` (weight 1/(1+length)).

**Rejected.** "Similar to ES" with tolerances on aggregations: the test bench requires an exact match, and the client may
compare numbers directly.

**Risk.** The rules were verified on version 9.5.7; if the reference version changes, they must be re-verified the same way
(scripts in `scripts/server/` of the parent repository ryntar/main).
