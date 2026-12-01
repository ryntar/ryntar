Elasticsearch 9.5.7 in Docker (heap 2 GB, 1 shard, index sorting by (group_id, data_owner_id), forcemerge to 1 segment).
2M documents: 1689.2 MB = 844.6 bytes/document; load 46.9 s + forcemerge = 82.6 s. Timing is measured on the client over keep-alive (HTTP + JSON).

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| topn: owner = X → sort double → 50 | 8.65 | 145.42 | 4.044 | 6.536 | 14.371 | 242 | 1193 | 18.12 |
| topn: group = X (sort key) → sort → 50 | 5.01 | 10.84 | 3.445 | 8.307 | 14.189 | 231 | 1292 | 17.59 |
| topn: no filter → sort double → 50 | 6.06 | 15.91 | 3.940 | 4.885 | 12.320 | 250 | 1274 | 15.98 |
| agg: stats(double), all rows | 18.16 | 45.77 | 0.338 | 1.498 | 3.704 | 2702 | 13127 | 1.81 |
| agg: stats × 4, owner = X | 1.16 | 3.69 | 0.212 | 0.357 | 0.759 | 4463 | 13365 | 1.65 |
| agg: group by owner (200), sum × 2 | 66.84 | 89.60 | 0.505 | 0.872 | 4.361 | 1756 | 8890 | 2.49 |
| agg: count_distinct(pcp_id), group = X | 1.73 | 19.25 | 0.347 | 0.461 | 2.576 | 2875 | 12097 | 1.65 |
| expr: sum over 15 ratios a/b (30 columns), all rows | 2858.65 | 4739.41 | 0.471 | 0.856 | 0.856 | 2011 | 13640 | 1.62 |
| row: get(key), whole row | 0.59 | 6.13 | 0.203 | 0.697 | 2.926 | 4504 | 18143 | 1.24 |

With the result cache disabled (`request_cache=false`), every query is computed:

| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
|---|---|---|---|---|---|---|---|---|
| agg: stats(double), all rows | 18.96 | 48.37 | 16.333 | 41.657 | 57.467 | 59 | 309 | 56.41 |
| agg: stats × 4, owner = X | 1.13 | 10.26 | 1.116 | 1.814 | 2.215 | 862 | 4359 | 4.85 |
| agg: group by owner (200), sum × 2 | 62.98 | 65.66 | 56.918 | 67.448 | 68.664 | 17 | 90 | 150.24 |
| agg: count_distinct(pcp_id), group = X | 0.63 | 1.16 | 0.557 | 0.745 | 1.827 | 1764 | 9441 | 2.05 |
