# prod-test 2026-12-01 16:10

Load: bench query mix with 8 threads, client with 3 retries (like the go/php clients); _bulk writes of 200 into prodtest_writes.

| scenario | QPS | errors after retries | retries | error types | time to green, s | written / lost | compare | result |
|---|---|---|---|---|---|---|---|---|
| kill_coordinator | 1458 | 0 | 4 | — | 0 | 155400 / 0 | 462/462 | OK |
| kill_two_nodes | 909 | 0 | 3 | — | 0 | 327600 / 0 | 462/462 | OK |
| partition_node | 208 | 0 | 0 | — | 0 | 37400 / 0 | 462/462 | OK |
| slow_network | 1216 | 0 | 0 | — | 0 | 79000 / 0 | 462/462 | OK |
| storage_down | 1154 | 0 | 0 | — | 0 | 89400 / 0 | 462/462 | OK |
| rolling_upgrade | 1184 | 0 | 11 | — | 0 | 635600 / 135 | 462/462 | FAIL |
| add_remove_node | 1097 | 0 | 0 | — | 0 | 175800 / 0 | 462/462 | OK |
| replicas_change | 995 | 0 | 3 | — | 0 | 130200 / 0 | 462/462 | OK |
| full_restore | — | — | — | snapshot 7 s, indices in the new cluster before restore: 0, restore to green 10 s | 1 | indices and docs.count match: no | 67/462 | FAIL |
