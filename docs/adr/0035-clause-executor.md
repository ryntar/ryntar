# ADR-0035. Clause executor: lazy per-segment clauses, sorted top-k with a shared bound, scorers for text

**Context.** A search evaluated the whole query on every segment into a match bitmap and, when scored, a dense
`f32` array per segment (`ShardCtx::eval`, `Res`), then ranked all matches. Every `bool` clause scanned the segment
on its own, totals were counted in full although only 10 000 are reported, sort keys came from whole decoded
columns, the pruning threshold was reset per segment.

**Decision.** `exec/` compiles the parsed query once per segment and request into a tree of clauses.
* **Clause** (`clause.rs`): stands for one row set and can estimate it (`est`, exact or an upper bound), give it as
  a bitmap (whole, inside a row window, inside a candidate set), test one row (`verifier`), report a constant
  score, and say when it is exactly a key range of one column. Deleted rows are subtracted by the caller, last.
* **Native leaves**: `match_all`, `match_none`, `ids`, `term`/`terms`/`range` on keyword, ip, version, numeric,
  date and boolean columns (value index, ADR-0034), `exists`, `constant_score`, `bool`, unscored single-term
  `match`/`term` and `match_phrase` on text, geo queries on `geo_point` (ADR-0037), `nested`.
* **`bool`** (`conj.rs`): required clauses by ascending estimate; the smallest is materialized, each next one
  either verifies the rows found so far (when they are 8 times fewer than its estimate) or gives its bitmap inside
  them.
* **Row-order hits** (`window.rs`): `_doc` order or one constant score, no aggregations — windows of 65 536 rows
  with early stop; totals stop at `track_total_hits`.
* **Sorted top-k** (`sortkey.rs`, `topk.rs`, `reduce.rs`): the first key becomes a `u64` rank with the order of
  the legacy comparison. Per segment either an index-order walk of the value index (chosen when `k·n < m²`, `n`
  rows, `m` estimated matches; abandoned after `2m + 4096` entries) or filter-first over column blocks taken best
  first by their statistics. Segments run best first; the first key of the `k`-th candidate is a bound shared by
  the segments and shards of the request (`SharedBound`, a mutex around the key), and segments, blocks and walks
  strictly worse than it are skipped. Shard lists are merged k-way.
* **Scored text** (`wand.rs`, `leaf_text.rs`, `leaf_phrase.rs`): a request sorted by `_score` alone whose query is
  text terms, `match`, `match_phrase` and `bool` over those runs on scorers over postings cursors with a heap of
  `k`. Once the total is counted up to `track_total_hits`, a term skips blocks by their maximum frequency and
  minimum norm and a disjunction uses MaxScore over the terms' maximum scores. This is block-max skipping plus
  MaxScore, not the WAND pivot algorithm the plan names. Sums keep the legacy clause order and widths, so scores
  are bit-identical; the oracle compares them exactly. Segments of a shard are scored one after another.

**What still runs on the legacy code** (inventory of plan task 13.2; each is the only implementation of
something):
* `LegacyClause` (one `ctx.eval`, result served as a clause): multi-term queries (prefix, wildcard, regexp,
  fuzzy), `query_string`, `multi_match`, `function_score`, script queries, spans and intervals, `match` with
  fuzziness or synonyms, fields of declared type `histogram`, predicates whose translation to key intervals is not
  provably the same, a `bool` holding a float `range` with two lower or two upper bounds or a malformed bound;
* dense scores from `ctx.eval`: any scored request with per-row scores that the scorers do not take (aggregations,
  `post_filter`, `search_after`, scroll, a further sort key, a query shape the scorers do not cover), and any
  request with `min_score`, `terminate_after`, a timeout, rescore, collapse or an index boost: those leave every
  top-k shortcut;
* `search::legacy_rank`: geo-distance, script and (except as the only key) nested sort keys, `sum`/`avg`/`median`
  modes, unmapped fields, collapse, `_score` first over dense scores (a selection over the match bitmap was about
  20 ms slower per request on 11.4M matches);
* decoded columns (`Dv`): row-by-row aggregation collectors and `docvalue_fields`.
Plan task 13.2 therefore removed only the `RYNTAR_LEGACY_EXEC` switch and dead code. The legacy executor of a
whole request is reachable from tests only, where the oracle runs every random request both ways.

**Consequences.**
* Two evaluators are maintained, and every native path must equal the legacy one bit for bit; a suspected
  legacy-versus-ES difference (list in the progress document) is reproduced, not fixed, by the native path.
* The filter-bitmap cache planned to replace the structure cache was not built.
* A request that falls to `LegacyClause` or dense scores costs what it did before.

**Measurement** (opbench on the Mac mini, not the final Rally run): http_logs sort operations p50 0.19–2.08 ms
(ES 1.24–35.4; before 30–441 ms); geonames `large_terms` 140 → 49 ms (ES 78); geonames `phrase` 1.08 → 0.40 ms
(ES 1.51); nested `randomized-nested-queries` 240 → 11.3 ms (ES 20.9).
