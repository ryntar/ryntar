# prod-test 2026-12-01 14:36

Load: bench query mix with 8 threads, client with 3 retries (like the go/php clients); _bulk writes of 200 into prodtest_writes.

| scenario | QPS | errors after retries | retries | error types | time to green, s | written / lost | compare | result |
|---|---|---|---|---|---|---|---|---|
| kill_data | 1469 | 0 | 1 | — | 0 | 1281400 / 1912 | 461/462 | FAIL |
| drain_data | 977 | 0 | 12 | — | 0 | 556200 / 730 | 418/462 | FAIL |
| kill_master_leader | 1166 | 0 | 0 | — | 0 | 169400 / 0 | 418/462 | FAIL |
