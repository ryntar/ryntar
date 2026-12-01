ClickHouse 26.11.6.4 (official build, macOS arm64), `clickhouse server` with default settings, 10 threads.
Table: MergeTree ORDER BY (group_id, data_owner_id), dimensions are LowCardinality(String), numbers are Nullable,
default compression (LZ4), bloom index on doc_key. 10M rows: 1.23 GiB = 132.2 bytes/row.
Load from a CSV stream: 26.9 s (of which ~23.8 s is CSV generation and printing by our tool), OPTIMIZE FINAL: 7.8 s.
Measurement: `clickhouse benchmark` (1 ms resolution); cold = with mark and uncompressed-block caches dropped before the query.

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| topn: owner = X → sort double → 50 | 23.00 | 40.00 | 15.000 | 19.000 | 22.000 | 64 | 144 | 143.00 |
| topn: group = X (sort key) → sort → 50 | 4.00 | 5.00 | 3.000 | 4.000 | 5.000 | 315 | 1180 | 23.00 |
| topn: no filter → sort double → 50 | 31.00 | 48.00 | 17.000 | 35.000 | 38.000 | 47 | 72 | 387.00 |
| agg: stats(double), all rows | 16.00 | 122.00 | 16.000 | 21.000 | 23.000 | 62 | 70 | 238.00 |
| agg: stats × 4, owner = X | 29.00 | 62.00 | 26.000 | 34.000 | 39.000 | 39 | 44 | 372.00 |
| agg: group by owner (200), sum × 2 | 38.00 | 43.00 | 33.000 | 39.000 | 41.000 | 29 | 32 | 448.00 |
| agg: count_distinct(pcp_id), group = X | 2.00 | 4.00 | 1.000 | 1.000 | 2.000 | 755 | 2738 | 10.00 |
| expr: sum over 15 ratios a/b (30 columns), all rows | 490.00 | 507.00 | 481.000 | 530.000 | 542.000 | 2 | 2 | 5640.00 |
| row: get(key), whole row | 24.00 | 80.00 | 8.000 | 9.000 | 10.000 | 112 | 456 | 45.00 |
