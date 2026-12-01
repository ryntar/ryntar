# ADR-0018. Block sums in metadata (segment format v2)

**Idea.** The data is immutable, so an aggregate over a fully selected block can be computed once at write time.
The block metadata record gained the sum of set values (f64, or i128 for long) and a "block contains NaN" flag;
min, max and the null count were already there. Block record: 37 → 53 bytes (at 10M rows and 8192-row blocks — +20 KB per column).

**Use.** count / sum / avg / min / max / stats without grouping over a fully selected block are taken from
metadata; the block's data is not read. This also works for filters on the sort key (a row range is selected): edge
blocks are read, inner ones are not.

**Measurement (10M rows):** stats over a column, all rows: 2.66 → 0.30 ms warm, 4.4 → 0.65 ms cold;
400 → 25,562 QPS with 10 clients. DuckDB on the same data — 7 ms, ClickHouse — 16 ms.

**Cost.** Block sums are added in a different order than row by row: the result differs in the last bits
(tests compare with a 1e-9 tolerance, as for shards). The format is incompatible with v1 (allowed: the product is unreleased).

**The NaN flag** appeared because of a bug found: block min/max ignore NaN, while in sorting NaN is the largest
value; descending top-N pruned blocks with NaN, and the range filter accepted a block with NaN whole.
