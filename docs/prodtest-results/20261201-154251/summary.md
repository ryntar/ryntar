# prod-test 2026-12-01 15:42

Load: bench query mix with 8 threads, client with 3 retries (like the go/php clients); _bulk writes of 200 into prodtest_writes.

| scenario | QPS | errors after retries | retries | error types | time to green, s | written / lost | compare | result |
|---|---|---|---|---|---|---|---|---|
| kill_data | 1742 | 0 | 3 | — | 1 | 595400 / 3898 | 462/462 | FAIL |
| drain_data | 1591 | 0 | 3 | — | 0 | 659400 / 60 | 462/462 | FAIL |
| kill_master_leader | 1144 | 0 | 0 | — | 0 | 203800 / 0 | 462/462 | OK |
