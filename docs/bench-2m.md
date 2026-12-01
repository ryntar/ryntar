### Table `t2m`: 2000000 rows × 44 columns (30 double), 1 shard(s), 4 segments, 260.3 MB, 130.2 bytes/row

Threads: 10, block cache: 4915 MB, I/O: Pread. Table open time: 0.26 ms.
Cold = freshly reopened table with an empty block cache (open time included). Warm = 2000 queries round-robin over 200 parameter sets after warm-up. Concurrent = 10 clients, 2 s.

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| topn: owner = X → sort double → 50 | 1.37 | 2.94 | 0.229 | 0.310 | 0.389 | 4340 | 13525 | 1.04 |
| topn: group = X (sort key) → sort → 50 | 0.59 | 1.35 | 0.184 | 0.273 | 0.314 | 5376 | 24584 | 0.67 |
| topn: owner IN (3) AND lob = Y AND exists(m) → sort → 50 | 1.93 | 3.82 | 0.346 | 0.501 | 0.566 | 2855 | 8474 | 1.81 |
| topn: owner = X AND range(double) → sort asc → offset 100 | 1.85 | 3.34 | 0.362 | 0.515 | 0.576 | 2767 | 8826 | 1.75 |
| topn: no filter → sort double → 50 | 2.65 | 4.12 | 0.530 | 0.997 | 1.070 | 1765 | 1994 | 9.64 |
| topn: owner = X → sort by expression a / b → 50 | 1.44 | 3.28 | 0.262 | 0.485 | 0.729 | 3755 | 9353 | 2.27 |
| agg: stats(double), all rows | 0.23 | 0.40 | 0.113 | 0.163 | 0.187 | 8725 | 136620 | 0.13 |
| agg: stats × 4, owner = X | 1.23 | 4.37 | 0.208 | 0.274 | 0.306 | 4799 | 8604 | 1.75 |
| agg: group by owner (200), sum × 2 | 2.57 | 3.98 | 2.027 | 2.651 | 2.919 | 478 | 578 | 26.22 |
| agg: count_distinct(pcp_id), group = X | 0.33 | 0.53 | 0.075 | 0.127 | 0.476 | 13008 | 116462 | 0.20 |
| expr: sum over 15 ratios a/b (30 columns), all rows | 18.82 | 20.71 | 10.774 | 11.347 | 11.436 | 93 | 100 | 128.38 |
| expr: sum over 15 ratios a/b, owner = X | 11.80 | 16.26 | 1.114 | 1.419 | 1.448 | 907 | 1104 | 12.58 |
| row: whole row (44 columns) first in top-N by owner | 0.83 | 2.35 | 0.107 | 0.161 | 0.185 | 9173 | 31308 | 0.52 |
| row: get(key), whole row (44 columns) | 0.75 | 1.09 | 0.084 | 0.137 | 0.160 | 11377 | 17179 | 5.25 |

Memory: 346 MB tracked of a 12288 MB limit (block cache 346 MB); peak process RSS 835 MB.

### With result cache (`--result-cache 4096`), 2M rows

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| topn: owner = X → sort double → 50 | 1.37 | 2.98 | 0.002 | 0.002 | 0.005 | 497121 | 249312 | 0.16 |
| agg: stats(double), all rows | 0.23 | 0.41 | 0.000 | 0.000 | 0.000 | 3940235 | 1489750 | 0.05 |
| agg: stats × 4, owner = X | 1.17 | 3.94 | 0.001 | 0.001 | 0.001 | 1656315 | 950286 | 0.06 |
| agg: group by owner (200), sum × 2 | 2.66 | 4.36 | 0.004 | 0.005 | 0.007 | 262324 | 170299 | 0.27 |
| agg: count_distinct(pcp_id), group = X | 0.35 | 0.61 | 0.000 | 0.000 | 0.001 | 2738788 | 1184600 | 0.06 |
| expr: sum over 15 ratios a/b (30 columns), all rows | 18.69 | 20.91 | 0.003 | 0.003 | 0.003 | 374345 | 625901 | 0.07 |
| expr: sum over 15 ratios a/b, owner = X | 12.14 | 15.52 | 0.003 | 0.004 | 0.005 | 349691 | 582060 | 0.07 |
