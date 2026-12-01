# ADR-0013. Sharding and result merging

Shard = hash(document key) mod N, with N set at table creation. A shard has its own directory, its own segments and its own
manifest. A query runs over a flat list of segments of all shards: filter and top-N/aggregation per segment run in
parallel tasks, then a merge: top-N by (value, document key), aggregates by merging partial states
(count, sum, exact long sum in i128, min/max, HLL registers), the total count is the sum of exact counts.

In a distributed variant the same partial results travel over the network (top-N candidates with keys, aggregate states);
the merge algorithm does not change. Double sums on 1 and N shards differ in addition order (1e-9 tolerance in tests).

**Not done.** Resharding (changing N), routing by a separate column, shard pruning by filter.
