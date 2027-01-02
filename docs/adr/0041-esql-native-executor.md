# ADR-0041. ES|QL: a native source for geo_point indexes on the clause executor

**Context.** ES|QL read its rows through a `_doc` scroll of 1000 hits per page: every page ran the search again
and parsed the `_source` of every hit. On the geopoint track `polygon-intersects-count` took 133 s.

**Decision.** `esql_exec.rs`, a child module of `esql.rs`; the parser, the planner and the row steps (`Exec`) are
unchanged.
* **Native source.** `prepare` accepts a `FROM` of concrete index names (no alias, wildcard or data stream) whose
  fields are all either a plain `geo_point` (no `null_value`, `copy_to` into it, `ignore_malformed`, multi-field
  or alias) or of a type the legacy source reads as null, with no multi-valued point in any segment and no request
  `filter`. It then reads the same rows in the same order straight from the shards: segments in order, rows in
  order, shards merged as a `_doc` scroll returns them. Values come from the lat/lon columns; the pushed filter is
  compiled with `exec::compile` and read window by window, so a `LIMIT` stops after the first windows. Every row
  still passes through the steps, so the result is the legacy one by construction.
* **Without building rows**, when the steps before the first blocking one are fully understood:
  * `WHERE` conjuncts that are a spatial relation of the field and a literal shape (the `geo_shape` clause of
    ADR-0037), a bound on `ST_DISTANCE` of the field and a literal point (the geo index searched by the distance
    itself), or never true (answered at once);
  * `STATS` without groups of `COUNT(*)`, `COUNT(field)` and `ST_CENTROID_AGG(field)`: counts from the clauses and
    the index, centroids as integer sums of the quantized coordinates, which end in the same state in any order;
  * `STATS COUNT(*) BY ST_GEOHASH/ST_GEOTILE/ST_GEOHEX(field, …)`: cells counted per segment, groups in the order
    of their first row;
  * `SORT ST_DISTANCE(field, point) … LIMIT n`: the `n` nearest rows of each segment, ties included, by a
    best-first walk of the geo index, then through the steps in row order (the sort is stable).
* Everything else — other field types, a `LIMIT` before a blocking step, multi-valued points, request filters —
  keeps the scroll source. There is no switch: the `RYNTAR_ESQL_LEGACY` variable was removed, and a test forces the
  legacy source to compare both on random data (`native_equals_legacy`).

**Differs from the plan.** Stage 10 planned a general executor: pushdown of comparisons, `IN`, `LIKE`, typed
column batches of 8192 rows, `STATS … BY` on dictionary codes, `SORT … LIMIT` through the top-k collector. What
exists is the source and the shortcuts above for geo_point indexes only, which is what the geopoint track
measures. An ES|QL query over keyword or numeric fields still scrolls and parses `_source`.

**Since then.** What this record calls the scroll source is `esql_rows.rs`: the rows of all other fields and indices
are read from doc values on the nodes of the shards, and only a column that has none is read from `_source`. A scroll is
left for clusters with nodes of older versions.

**Consequences.**
* Two sources must give equal rows; equality is by construction for the row stream and by the comparison test for
  the shortcuts.
* The centroid shortcut depends on the coordinates being on the quantized lattice; it is exact for that reason
  and would not carry over to arbitrary doubles.
* Memory of the native source is not charged to the request quota (ADR-0042).

**Measurement** (opbench on the Mac mini, machine not quiet, not the final Rally run): 30 of 31 comparable ES|QL
geopoint operations not worse than ES; `polygon-intersects-count` 133 s → 3.17 ms (ES 5.24),
`distanceFilterEQ-esql` 0.44 ms (ES 3.84), `distanceSort-esql` 0.38 ms (ES 106). Not met:
`geoGrid_aggs_geotile-esql` 2.70 / 3.08 ms against ES 2.61 / 2.82. geohex operations are not comparable (ES
errors). Compat suite `esql-geo`: 70 same, 0 differ.
