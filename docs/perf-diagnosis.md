# Diagnosis under load (stage 1)

Conditions: `small` data (988,600 docs), ryntar-server native (Apple M4, 10 cores), load is the bench's `bin/loadtest`
(mix: 60% list of 50 rows by group_id + data_owner_id sorted by a metric, 10% list by owner +
range, 15% filtered aggregations, 10% heavy aggregations over the whole index, 5% full-text), 16 threads,
`request_cache=false`. Profiles are `sample` (macOS), 5 s each during the load.

## Are all cores busy?

Yes. The server process held **~870% CPU** (of 1000%) at 967 QPS — the server was CPU-bound, not
wait-bound: there are no locks in the profile (HTTP threads wait only in the rayon pool's `psynch_cvwait` — waiting for
the results of their own shards), and the HTTP queue never overflowed (0 errors). The remainder up to 1000% is the load generator
on the same machine.

## Where the CPU went (descending, before fixes)

| place | share ¹ | cause | fix |
|---|---|---|---|
| sort keys by keyword (`key_sources`) | ~45% of `run_shard` | **every query** built an `Option<Arc<str>>` vector the size of the field's **entire dictionary** (400K for `doc_id`), then freed it | the segment dictionary stores `Arc<str>`, the key is a pointer clone (2.9x QPS) |
| allocator (`mi_page_fresh_alloc`, `madvise`, `memmove`) | ~25% | the same large temporary vectors + dense score vectors on every query → constant allocation and returning pages to the OS | see above and below |
| string hashing in terms/cardinality (`FxHash`, `HashMap<TKey,…>`) | ~20% of aggregations | the string key was hashed on every row | bucket slots by dictionary ordinals; a bitset of codes for cardinality (+50% QPS) |
| scoring for `size: 0` | 2 ms per query over 400K | an `f32` vector the size of the segment was filled although there is no result list | no scoring when `size: 0` (except top_hits) |
| `combine` in bool/match | ~45% of full-text | match counting via `HashMap<u32,_>` per document, bit-by-bit `insert` | union/intersection of bitmaps, a pass over sorted postings (match 4.0 → 1.15 ms) |

¹ share of samples in the query / load profile before the fix (see commit messages with before/after figures).

## Why filters scan all rows — and why that was not the cause of the lag

A `term` on a keyword goes to the core's column predicate (`SegmentView::filter`): the column's dictionary codes are compared
with the value block by block. The core's block indexes (min/max) are wired in and work, but the bench's segments are ordered
by `index.sort = doc_id`, so `group_id` and `data_owner_id` values are interleaved in every block and no block
can be pruned: each filter leaf really does read all 400K codes.

Measurement showed this is cheap: a filter of two `term`s with a count (`size: 0`) over 400K rows takes
**0.04 ms** (the core's vectorized pass over codes, ~20 µs per leaf). A tested alternative — per-segment postings
of keyword columns (rows of each value, CSR) — gave **0.06 ms**, i.e. worse, and needs
extra memory; the change was reverted (rule: no gain — revert).

Reordering segment rows by (group_id, data_owner_id) was not done: document order determines tie resolution
and the order of compensated summation, on which bit-exact agreement with ES depends. At volumes
where the pass over codes becomes noticeable (tens of millions of rows per shard), the question is worth revisiting.

## Execution plan of a typical query (list50), 400K rows

| step | before | after |
|---|---|---|
| 2 `term` leaves (pass over codes) | ~0.04 ms | ~0.04 ms |
| intersection, 32 matches | <0.01 ms | <0.01 ms |
| sort keys (`rate`, `doc_id`) | **~4–5 ms**: rebuilding the `doc_id` dictionary (400K `Arc<str>`) | <0.01 ms: pointer clone for 32 rows |
| fetching 32 documents (`_source`, JSON) | ~0.3 ms | ~0.3 ms |
| total per query (1 thread) | ~5 ms | **0.42 ms** (ES 0.92 ms) |
