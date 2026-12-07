# ADR-0037. Spatial index of geo_point fields: a value index over Morton keys

**Context.** Every geo query looped over all rows of every segment and tested each point; geo aggregations went
through the row-by-row collectors. Geopoint operations took 60–1375 ms.

**Decision.**
* **Index** (`gix.rs`). One file `{base}.gx{col}` per `geo_point` field and segment. It is not a format of its own
  (the plan had a points tree with magic `RGIX0001`): it is a value index (ADR-0034) whose key is the Morton code
  of the point in Lucene's 32-bit latitude/longitude encoding, longitude bit first, so a key range is a quadtree
  cell and a geohash cell of `n` characters is a key prefix of `5n` bits. Every point of a multi-valued row is an
  entry. The value index already gives sorted leaves of 512, O(log) counts of a key range and bulk rows of ranges.
* **Search.** A `Region` (box with dateline split, distance circle, polygon with holes, H3 cell) relates a cell to
  itself (disjoint, within, crosses) and classifies one encoded point (in, out, maybe). The walk goes down the
  quadtree two bits per level: disjoint cells are skipped, cells within contribute their key range, crossing cells
  are split until they hold at most 64 entries, which are classified one by one. Regions are conservative: "within"
  and "in" only when every point the cell can stand for satisfies the legacy predicate; "maybe" points are decided
  from the exact coordinates in the columns.
* **Clauses** (`exec/leaf_geo.rs`): `geo_bounding_box`, `geo_distance`, `geo_grid` (geohash, geotile, geohex) and
  `geo_shape` with a polygon or circle (intersects, within, disjoint) on `geo_point` fields. The estimate comes
  from the index without building rows (exact when the segment is single-valued and nothing was uncertain);
  multi-valued and uncertain rows are decided by the legacy per-point predicate; windows and the verifier read the
  lat/lon columns. A segment without the file scans the columns block by block.
* **Aggregations** (`aggs/geoblock.rs`): root `geo_centroid`, `geo_bounds`, `value_count`, `geo_distance` and the
  grids without sub-aggregations read the points of the matching rows in tight loops, from the decoded lat/lon
  columns when the matches are at least 1/32 of the rows, else by point reads, in row order so the sums equal the
  row-by-row collectors bit for bit. They do not use the spatial index.
* A single geo decay function in `function_score` is scored without per-row allocation, in parallel parts.

**Differs from the plan.** `geo_shape` fields have no spatial index. A `_geo_distance` sort of a search keeps the
legacy ranking (ES|QL has its own nearest-first walk, ADR-0041). Grids and `geo_distance` aggregations are not
answered from index counts.

**Consequences.**
* One more file per `geo_point` field, written at flush and merge from the two columns through the value-index
  sorter. Old segments get it at their next merge.
* Because centroid, distance-range and grid aggregations still read whole lat/lon columns, the decoded-column
  cache cannot shrink: a separate 10% quota for decoded columns (plan task 13.2) was tried and reverted — on
  geopoint the columns were evicted 210 688 times in one run and those operations ran up to twice slower. Decoded
  columns stay in the shared 45% structure cache of ADR-0030.
* Correctness rests on the regions being conservative; the oracle has a geo generator (points on borders, the
  poles, the date line, a multi-valued field) that compares the clauses with the legacy evaluation.

**Measurement** (opbench on the Mac mini, not the final Rally run): geopoint non-ES|QL operations 26 of 28 not
worse than ES (60–1375 ms → 0.15–97 ms). Open: `geoGrid_aggs_geotile` p50 1.49 ms against 1.40,
`distanceFilterCount100x200` 3.97 against 3.46; geohex grid operations are not comparable (ES errors). geonames
`decay_geo_gauss_function_score` 106 → 59 ms (ES 108).
