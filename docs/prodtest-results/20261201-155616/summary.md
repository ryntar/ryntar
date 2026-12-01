# prod-test 2026-12-01 15:56

Load: bench query mix with 8 threads, client with 3 retries (like the go/php clients); _bulk writes of 200 into prodtest_writes.

| scenario | QPS | errors after retries | retries | error types | time to green, s | written / lost | compare | result |
|---|---|---|---|---|---|---|---|---|
| kill_data | 1526 | 0 | 3 | — | 0 | 421400 / 0 | 462/462 | OK |
| drain_data | 1096 | 0 | 0 | — | 0 | 753800 / 0 | 461/462 | FAIL |
| kill_master_leader | 696 | 0 | 0 | — | 0 | 354200 / 0 | 462/462 | OK |
