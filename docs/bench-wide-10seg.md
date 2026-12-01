### Table `wide`: 200000 rows × 2014 columns (2000 double), 1 shard(s), 10 segments, 935.6 MB, 4677.9 bytes/row

Threads: 10, block cache: 4915 MB, I/O: Pread. Table open time: 1.59 ms.
Cold = freshly reopened table with an empty block cache (open time included). Warm = 600 queries round-robin over 200 parameter sets after warm-up. Concurrent = 10 clients, 2 s.

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| topn: owner = X → sort double → 50 | 1.83 | 2.76 | 0.167 | 0.230 | 0.259 | 5923 | 19640 | 0.74 |
| topn: group = X (sort key) → sort → 50 | 1.70 | 2.47 | 0.159 | 0.228 | 0.236 | 6247 | 22198 | 0.66 |
| topn: owner IN (3) AND lob = Y AND exists(m) → sort → 50 | 1.94 | 2.26 | 0.184 | 0.246 | 0.260 | 5386 | 16412 | 0.88 |
| topn: owner = X AND range(double) → sort asc → offset 100 | 1.86 | 2.35 | 0.174 | 0.246 | 0.258 | 5883 | 19277 | 0.81 |
| topn: no filter → sort double → 50 | 2.05 | 2.87 | 0.263 | 0.366 | 0.398 | 3736 | 16405 | 1.19 |
| topn: owner = X → sort by expression a / b → 50 | 1.83 | 2.39 | 0.175 | 0.230 | 0.273 | 5694 | 18624 | 0.77 |
| agg: stats(double), all rows | 1.36 | 1.53 | 0.071 | 0.129 | 0.150 | 13632 | 421051 | 0.04 |
| agg: stats × 4, owner = X | 1.53 | 1.89 | 0.086 | 0.133 | 0.181 | 11529 | 59316 | 0.35 |
| agg: group by owner (200), sum × 2 | 1.82 | 2.04 | 0.480 | 0.578 | 0.583 | 2055 | 4746 | 3.60 |
| agg: count_distinct(pcp_id), group = X | 1.59 | 1.87 | 0.070 | 0.111 | 0.122 | 13950 | 141552 | 0.16 |
| expr: sum over 1000 ratios a/b (2000 columns), all rows | 120.38 | 134.63 | 70.826 | 72.815 | 72.815 | 14 | 16 | 794.57 |
| expr: sum over 1000 ratios a/b, owner = X | 72.54 | 98.02 | 13.188 | 15.496 | 15.496 | 81 | 94 | 146.57 |
| row: whole row (2014 columns) first in top-N by owner | 5.31 | 5.54 | 0.298 | 0.353 | 0.365 | 3362 | 5404 | 2.35 |
| row: get(key), whole row (2014 columns) | 5.29 | 5.38 | 0.247 | 0.316 | 0.329 | 4049 | 5774 | 2.26 |

Memory: 1287 MB tracked of a 12288 MB limit (block cache 1287 MB); peak process RSS 3180 MB.
