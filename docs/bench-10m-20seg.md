### Table `t10m`: 10000000 rows × 44 columns (30 double), 1 shard(s), 20 segments, 1301.5 MB, 130.2 bytes/row

Threads: 10, block cache: 4915 MB, I/O: Pread. Table open time: 0.62 ms.
Cold = freshly reopened table with an empty block cache (open time included). Warm = 2000 queries round-robin over 200 parameter sets after warm-up. Concurrent = 10 clients, 2 s.

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| topn: owner = X → sort double → 50 | 2.97 | 12.90 | 0.550 | 0.722 | 0.772 | 1847 | 4361 | 3.52 |
| topn: group = X (sort key) → sort → 50 | 1.34 | 2.82 | 0.304 | 0.420 | 0.471 | 3319 | 10398 | 1.97 |
| topn: owner IN (3) AND lob = Y AND exists(m) → sort → 50 | 4.81 | 13.95 | 0.944 | 1.374 | 1.566 | 1038 | 1896 | 8.52 |
| topn: owner = X AND range(double) → sort asc → offset 100 | 4.86 | 13.50 | 1.046 | 1.477 | 1.634 | 959 | 2040 | 7.28 |
| topn: no filter → sort double → 50 | 8.11 | 16.10 | 1.730 | 3.656 | 3.840 | 543 | 364 | 44.54 |
| topn: owner = X → sort by expression a / b → 50 | 3.64 | 13.64 | 0.775 | 1.801 | 2.326 | 1278 | 2077 | 11.26 |
| agg: stats(double), all rows | 0.65 | 0.83 | 0.296 | 0.368 | 0.453 | 3354 | 25032 | 0.81 |
| agg: stats × 4, owner = X | 4.99 | 20.30 | 0.886 | 1.121 | 1.187 | 1138 | 1350 | 10.22 |
| agg: group by owner (200), sum × 2 | 11.81 | 19.46 | 9.299 | 12.698 | 13.278 | 103 | 114 | 116.48 |
| agg: count_distinct(pcp_id), group = X | 0.91 | 1.21 | 0.127 | 0.196 | 0.266 | 7712 | 24399 | 0.88 |
| expr: sum over 15 ratios a/b (30 columns), all rows | 92.79 | 119.54 | 54.709 | 57.182 | 58.938 | 18 | 21 | 653.71 |
| expr: sum over 15 ratios a/b, owner = X | 55.23 | 88.39 | 7.225 | 8.318 | 8.496 | 140 | 173 | 77.60 |
| row: whole row (44 columns) first in top-N by owner | 2.08 | 6.51 | 0.297 | 0.408 | 0.506 | 3349 | 6082 | 2.39 |
| row: get(key), whole row (44 columns) | 1.41 | 2.32 | 0.104 | 0.158 | 0.192 | 9172 | 16148 | 4.92 |

Memory: 1681 MB tracked of a 12288 MB limit (block cache 1681 MB); peak process RSS 3742 MB.
