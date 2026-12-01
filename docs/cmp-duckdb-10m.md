| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, 10 clients | p99 under load |
| topn: owner = X → sort double → 50 | 24.00 | 121.00 | 7.000 | 8.000 | 10.000 | 144 | 138 | 173.00 |
| topn: group = X (sort key) → sort → 50 | 5.00 | 6.00 | 2.000 | 3.000 | 4.000 | 530 | 2035 | 14.00 |
| topn: no filter → sort double → 50 | 29.00 | 39.00 | 21.000 | 31.000 | 37.000 | 41 | 45 | 345.00 |
| agg: stats(double), all rows | 10.00 | 12.00 | 7.000 | 8.000 | 8.000 | 151 | 162 | 135.00 |
| agg: stats × 4, owner = X | 13.00 | 16.00 | 4.000 | 5.000 | 7.000 | 247 | 255 | 117.00 |
| agg: group by owner (200), sum × 2 | 17.00 | 20.00 | 11.000 | 14.000 | 15.000 | 89 | 91 | 211.00 |
| agg: count_distinct(pcp_id), group = X | 3.00 | 3.00 | 0.000 | 1.000 | 1.000 | 2538 | 6552 | 9.00 |
| expr: sum over 15 ratios a/b (30 columns), all rows | 246.00 | 251.00 | 200.000 | 258.000 | 258.000 | 5 | 5 | 3084.00 |
| row: get(key), whole row | 6.00 | 8.00 | 1.000 | 1.000 | 1.000 | 1000 | 3356 | 9.00 |
