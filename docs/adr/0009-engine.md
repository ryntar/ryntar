# ADR-0009. A custom vector engine; Arrow layout without a dependency on Arrow

**Decision.** The engine is written on top of custom batches in the Arrow layout (`batch.rs`: contiguous value buffers,
LSB-first validity, offsets + data for strings, dictionary arrays) — zero-copy exchange with Arrow is possible via the
C Data Interface, but the arrow-rs library itself is not linked. DataFusion is not used.

**Rationale.** (1) The main query — "filter → top-N → page" — benefits from things a general-purpose
engine lacks: point access to encoded blocks, block pruning by a shared top-N threshold, answering from the inverted index,
late materialization by (segment, row). (2) An expression over thousands of columns requires streaming column reads and
register management — in DataFusion that is a projection of all 2000 columns into a batch. (3) A query parser and SQL are not
required by the assignment. (4) Build time and dependency size.

**Confirmation.** 10M rows: filter + sort + page — 0.8 ms warm / 2.2–3.5 ms cold (p50);
an expression over 2000 columns × 200K rows — 250–280 ms with no more than 4 live vectors per thread (test `cse_and_liveness`).

**Cost.** No joins, window functions, sorting by keyword, or group by on numbers; arithmetic is f64 only.
