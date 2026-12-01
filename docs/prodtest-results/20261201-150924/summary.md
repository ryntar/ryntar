# prod-test 2026-12-01 15:09

Load: bench query mix with 8 threads, client with 3 retries (like the go/php clients); _bulk writes of 200 into prodtest_writes.

| scenario | QPS | errors after retries | retries | error types | time to green, s | written / lost | compare | result |
|---|---|---|---|---|---|---|---|---|
| kill_data | 1804 | 0 | 2 | — | 0 | 908400 / 0 | 423/462 | FAIL |
| drain_data | 1346 | 0 | 0 | — | 0 | 1411600 / 0 | 423/462 | FAIL |
| kill_master_leader | 247 | 1072 | 9 | 404:resource_not_found_exception: 1072 | 0 | 1007200 / 0 | 383/462 | FAIL |
