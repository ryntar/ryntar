# prod-test 2026-12-01 16:07

Load: bench query mix with 8 threads, client with 3 retries (like the go/php clients); _bulk writes of 200 into prodtest_writes.

| scenario | QPS | errors after retries | retries | error types | time to green, s | written / lost | compare | result |
|---|---|---|---|---|---|---|---|---|
| drain_data | 1299 | 0 | 2 | — | 0 | 687000 / 0 | 462/462 | OK |
