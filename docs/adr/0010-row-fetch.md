# ADR-0010. Reading a whole row of 2000 columns

**Decision.** There is no separate row-oriented store. A row is read by point access to encoded blocks:
for FOR/ALP a value is fetched by bit offset without unpacking the block (2.7 ns), and columns are read in parallel.

**Measured** (200K rows × 2014 columns, 10 segments): warm cache — 0.77 ms per row (a 50-row page with all
columns ≈ 38 ms); cold cache — 7.9 ms for one row (before parallel column reads it was 32 ms);
`get(key)` with a key lookup — 1.4 ms warm. On a narrow table (44 columns) — 0.02 ms warm, 0.9 ms cold.

**Alternative — a row-oriented "sidecar"** (groups of 16–32 rows, lz4-compressed): one read per row instead of 2 × 2000,
but it almost doubles the on-disk size (doubles compress poorly in row layout) and complicates merges. Not implemented:
the current numbers fit within p99 < 50 ms. If a full row becomes a frequent cold query, this is the next step.

**Known weak spot.** Looking up a row by document key is a scan of the key column's codes (there is no
"code → row" index): 1.4–6 ms on 10M rows.
