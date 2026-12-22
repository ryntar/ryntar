# ryntar kv: keys, queues and pub/sub over the Redis protocol

ryntar kv is a key-value store with lists, hashes, sets, sorted sets, streams, transactions and pub/sub. It
lives inside `ryntar-server` and speaks the Redis protocol (RESP2 and RESP3), so `redis-cli`, redis-py,
ioredis and other client libraries connect to it with no changes. It is **compatible with the Redis
protocol**; it is not Redis.

It is off unless you turn it on:

```sh
ryntar-server --kv-addr 127.0.0.1:6379
```

## Settings

| Flag | Variable | Default | |
|---|---|---|---|
| `--kv-addr` | `RYNTAR_KV_ADDR` | off | `host:port` of the Redis protocol |
| `--kv-maxmemory` | `RYNTAR_KV_MAXMEMORY` | shared (see below) | memory for keys; when set, it comes off `memory_limit` |
| `--kv-maxmemory-policy` | `RYNTAR_KV_MAXMEMORY_POLICY` | `noeviction` | also `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`, `volatile-random`, `volatile-ttl` |
| `--kv-appendfsync` | `RYNTAR_KV_APPENDFSYNC` | `everysec` | `always`: a write is acknowledged once it is on disk; `no`: the system decides |
| `--kv-persist` | `RYNTAR_KV_PERSIST` | `true` | `false`: memory only |
| `--kv-maxclients` | `RYNTAR_KV_MAXCLIENTS` | `10000` | |
| `--kv-shards` | `RYNTAR_KV_SHARDS` | `1` | in a cluster: the keys are split in this many shards by hash slot, see below |
| `--kv-sentinel-name` | `RYNTAR_KV_SENTINEL_NAME` | `ryntar` | the name of the primary for Sentinel clients (one shard) |

**Shared memory.** Without `--kv-maxmemory` the keys and the search share `memory_limit`, so it need not be
split by hand: the keys may take all of it but the floor of the search (18%, at least 64MB; `INFO memory`
shows that as `maxmemory`), and the caches of the search take what the keys leave. Every 200 ms the caps of the
search caches follow what the keys hold, and what the caches hold above their share is evicted. With
`--kv-maxmemory` the split is fixed as before: that much comes off `memory_limit`.

The memory of kv is carved out of the server's `memory_limit`: with `--memory-limit 4gb` and the default,
search gets 3 GB and kv 1 GB. When kv is full, writes fail with the Redis error
`OOM command not allowed when used memory > 'maxmemory'.`, or keys are evicted, as the policy says.

Data lives in `<data dir>/kv`: a journal of write commands (`journal.<n>.resp`) and a snapshot
(`snapshot.resp`), both in the Redis protocol. The journal is rewritten into a snapshot in the background
once it passes 64 MB and twice the size of the last snapshot, or on `BGREWRITEAOF`. A kill -9 under load
loses nothing that was acknowledged in `always` mode, and at most about a second in `everysec`
(`scripts/kv-kill.py` checks both).

Streams longer than 64 MB of entries keep the older entries in segment files under `<data dir>/kv/streams`
and only their ids in memory (28 bytes an entry), so a stream may be larger than memory; reads of old
entries then go to disk. The files are a spill, not a record: the journal and snapshots hold every entry.

Snapshots of ryntar with `include_global_state` (the default) take the keys of kv as well, at the same
moment as the shards; a restore with `include_global_state: true` replaces the keys with those of the
snapshot.

## In a cluster

Every node started with `--kv-addr` runs kv; all of them use the same port. One node is the primary: the
cluster chooses it and keeps the choice in its state. The others are replicas: they take the primary's
keys and then each write, and answer writes with `READONLY You can't write against a read only replica.`,
as Redis replicas do. Clients connect to the primary; `INFO replication` and `ROLE` on any node say which
one it is (`master_host`, `master_port`).

When the primary's node is gone, the cluster makes the node with the most writes the primary within a few
seconds, and the others follow it. With `--kv-appendfsync always` a write is acknowledged once it is on
the primary's disk and on one replica, so a kill of the primary loses nothing acknowledged
(`tests/cluster.rs` `the_kv_module_fails_over_without_losing_acknowledged_writes`: writers through a kill
-9 of the primary, its return as a replica and a restart of all nodes). With `everysec` replicas follow a
few milliseconds behind, and a failover may lose those. `WAIT numreplicas timeout` waits for replicas as in
Redis.

With one shard (the default) all keys are on the primary: kv in a cluster gives failover, not more memory
or more writes than one node. Clients that find the primary through Sentinels (redis-py `Sentinel`, Jedis
`JedisSentinelPool`, Lettuce `RedisURI.sentinel`) can be given any nodes as Sentinels: every node answers
`SENTINEL get-master-addr-by-name`, `masters`, `master`, `replicas`, `sentinels`, `myid` and `ckquorum`
for the name `--kv-sentinel-name`, and publishes `+switch-master` on a failover.

### Shards

With `--kv-shards N` (N > 1, the same on every node) the 16384 hash slots of Redis Cluster are split in N
even ranges, and each data node with kv holds the keys of one shard: the cluster puts a new node in the
shard with the fewest nodes, and chooses a primary per shard, as above. Each shard fails over on its own;
with `always` an acknowledged write is on its primary and one replica of its shard, so give each shard two
nodes or more.

Redis Cluster clients (`redis-cli -c`, redis-py `RedisCluster`, Jedis `JedisCluster`, Lettuce
`RedisClusterClient`, go-redis `ClusterClient`) work as with Redis: `CLUSTER SLOTS`, `SHARDS`, `NODES`,
`INFO`, `MYID`, `KEYSLOT`, `COUNTKEYSINSLOT` and `GETKEYSINSLOT`; a key of another shard is answered with
`MOVED <slot> <host:port>`, keys of several slots in one command with `CROSSSLOT`, a shard without a
primary with `CLUSTERDOWN`; hash tags (`{user1}:a`) keep keys in one slot; `READONLY` lets a replica
answer reads; `SELECT` other than 0 is refused, as in Redis Cluster. `PUBLISH` reaches subscribers on all
nodes.

More shards on a running cluster: `PUT /_kv/_shards {"count": N}` (admin; N larger than now, up to 1024). New shards take
nodes that join, or a replica of the shard with the most nodes (it drops its keys first); then the leader moves
slots to them a range of at most 256 at a time until the slots are split evenly. While a range is copied
(`DUMP`/`RESTORE` with time to live, from primary to primary) writes to it answer `TRYAGAIN`, which Redis
Cluster clients retry and the proxy retries itself; reads go on. Once the range is copied its new owner is
written to the cluster state, and the old shard deletes the keys when it knows. `GET /_kv/_shards` shows the
shards, their nodes and slots, `target` and `balanced`.

Fewer shards: `PUT /_kv/_shards {"count": N}` with N smaller than now (at least 2). The shards numbered N and
up keep serving while their slots move to the first N, the same way and under the same load; once they hold no
slot they are removed (`count` becomes N) and their nodes join the remaining shards as replicas. Going down to
one shard is refused, as is resharding a cluster started with one shard (all keys on every node).

Nodes without the `data` role (coordinators) that run kv hold no keys: they are a proxy for clients that do
not speak Redis Cluster. A command with keys goes to the primary of its shard, over connections of that
client of their own, so blocking pops, `WATCH` and `MULTI` keep their meaning (a transaction stays on the
slot of its first key); `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS` and `TOUCH` with keys of several shards
are split and their replies put together (not atomic, as in other Redis proxies); `FLUSHALL`, `FLUSHDB`,
`SCRIPT LOAD` and `FUNCTION LOAD` go to every primary, `DBSIZE` and `KEYS` add up the shards. `SCAN`,
`RANDOMKEY` and `FT.*` are refused there: use a cluster client or a node of a shard.
Nodes replicate as the user `_ryntar_cluster` with the cluster secret as its password.

## Users

When the server has users (`RYNTAR_USERS_FILE` and the like), kv asks for them: `AUTH user password`, or
`AUTH password` for the users `default` and then `elastic`. Users with the role `read` or `monitor` may run
only commands that do not write (`NOPERM` otherwise); `write` and `admin` may run everything.

## Commands

The replies are those of Redis 7.4, byte for byte: `scripts/kv-diff.py` sends
`crates/cdb-kv/tests/diff/cases.txt` (some 540 commands with their edge cases, RESP2 and RESP3) to Redis and
to ryntar and compares the raw replies. The order of members in hashes and sets follows the compact
encodings of Redis (insertion order up to 128 entries, sorted integers in small sets) as Redis does.

- **Strings:** `GET SET (NX XX GET EX PX EXAT PXAT KEEPTTL) SETNX SETEX PSETEX GETSET GETDEL GETEX MGET MSET
  MSETNX APPEND STRLEN INCR DECR INCRBY DECRBY INCRBYFLOAT GETRANGE SUBSTR SETRANGE LCS`
- **Keys:** `DEL UNLINK EXISTS TYPE EXPIRE PEXPIRE EXPIREAT PEXPIREAT (NX XX GT LT) TTL PTTL EXPIRETIME
  PEXPIRETIME PERSIST RENAME RENAMENX COPY TOUCH KEYS SCAN RANDOMKEY DBSIZE FLUSHDB FLUSHALL`
- **Hashes:** `HSET HSETNX HMSET HGET HMGET HGETALL HDEL HEXISTS HLEN HKEYS HVALS HSTRLEN HINCRBY
  HINCRBYFLOAT HRANDFIELD HSCAN`
- **Sets:** `SADD SREM SMEMBERS SISMEMBER SMISMEMBER SCARD SPOP SRANDMEMBER SMOVE SINTER SINTERCARD
  SINTERSTORE SUNION SUNIONSTORE SDIFF SDIFFSTORE SSCAN`
- **Sorted sets:** `ZADD (NX XX GT LT CH INCR) ZINCRBY ZREM ZSCORE ZMSCORE ZCARD ZCOUNT ZLEXCOUNT ZRANK
  ZREVRANK ZRANGE (BYSCORE BYLEX REV LIMIT WITHSCORES) ZREVRANGE ZRANGEBYSCORE ZREVRANGEBYSCORE ZRANGEBYLEX
  ZREVRANGEBYLEX ZRANGESTORE ZREMRANGEBYSCORE ZREMRANGEBYRANK ZREMRANGEBYLEX ZPOPMIN ZPOPMAX ZMPOP BZPOPMIN
  BZPOPMAX BZMPOP ZUNION ZINTER ZDIFF ZUNIONSTORE ZINTERSTORE ZDIFFSTORE ZINTERCARD ZRANDMEMBER ZSCAN`
- **Lists and simple queues:** `LPUSH RPUSH LPUSHX RPUSHX LPOP RPOP LLEN LRANGE LINDEX LSET LINSERT LPOS LREM
  LTRIM LMOVE RPOPLPUSH LMPOP BLPOP BRPOP BLMOVE BRPOPLPUSH BLMPOP`. Blocked clients are served first come,
  first served.
- **Streams:** `XADD (NOMKSTREAM MAXLEN MINID LIMIT) XLEN XRANGE XREVRANGE XDEL XTRIM XREAD (BLOCK)
  XREADGROUP XGROUP (CREATE SETID DESTROY CREATECONSUMER DELCONSUMER) XACK XPENDING XCLAIM XAUTOCLAIM XINFO
  XSETID`
- **Transactions:** `MULTI EXEC DISCARD WATCH UNWATCH`
- **Pub/Sub:** `SUBSCRIBE UNSUBSCRIBE PSUBSCRIBE PUNSUBSCRIBE PUBLISH PUBSUB`, RESP3 pushes, keyspace
  notifications (`notify-keyspace-events`, expiry and eviction events included).
- **Connection and server:** `PING ECHO AUTH HELLO SELECT 0 RESET QUIT CLIENT (ID SETNAME GETNAME LIST INFO
  REPLY UNBLOCK NO-EVICT ...) INFO (several sections, commandstats, errorstats) CONFIG GET/SET/RESETSTAT COMMAND
  TIME DBSIZE LASTSAVE SAVE BGSAVE BGREWRITEAOF WAIT WAITAOF SLOWLOG MEMORY USAGE OBJECT (ENCODING FREQ
  IDLETIME REFCOUNT)`. `OBJECT ENCODING` names the encoding Redis would use for the value (listpack,
  quicklist, intset, hashtable, skiplist...), following the `*-max-listpack-*` settings, which `CONFIG SET`
  takes; kv keeps every value in one form of its own.

### The test suite of Redis

`scripts/kv-redis-tests.sh REDIS_SRC KV_BINARY` runs units of the Tcl test suite of Redis 7.4 against kv
(`--host`, so the tests that need to start or debug a server are left out by the suite itself). Passing in
full: `type/incr string hash set zset list list-2 list-3 stream stream-cgroups`, `keyspace`, `expire`,
`multi`, `pubsub`, `pubsubshard`, `protocol`, `info`, `info-command`, `auth` — some 1170 tests. Skipped by
name, with the reasons, in `crates/cdb-kv/tests/redis-suite/skip.txt`: those that use commands from the list
below (`DUMP`/`RESTORE`, `SORT`, bitmaps, scripts). Units about the server itself (`introspection`,
`tracking`, `querybuf`, `latency-monitor`, `CLIENT KILL`) are not run: kv does not have these.

### Not supported

- Lua and functions (`EVAL`, `FCALL`): libraries built on scripts (BullMQ, some lock libraries) do not run.
  redis-py's `Redis.lock()` releases its lock with a script: take a lock with `SET key token NX PX ms`
  instead. Checked with redis-py 8.2.1 and ioredis 6.2.0: cache, sessions, counters, rate limits, locks
  with `SET NX`, leaderboards, `WATCH`, pipelines, blocking queues, streams, pub/sub and RESP3 work.
- Databases other than 0 (`SELECT 1`, `MOVE`, `SWAPDB`), `DUMP`/`RESTORE`, `SORT`, `MIGRATE`.
- `CLIENT KILL`, `CLIENT TRACKING` (client-side caching), `CLIENT PAUSE`, `LATENCY`, `DEBUG`.
- Bitmaps, HyperLogLog, geo commands, the JSON and search modules of Redis.
- Replication to or from a Redis (`REPLICAOF`, `PSYNC`), Redis Cluster and Sentinel. Replication between
  ryntar nodes is described under "In a cluster".
- `INCRBYFLOAT` and `HINCRBYFLOAT` compute with 64-bit doubles: past 17 significant digits Redis (long double)
  may answer with more digits.
- A `BYLEX` range over members of different scores: undefined in Redis, and the results differ.

## What only ryntar has

**Hashes as search documents.** Declare a key prefix as an index; every hash under it becomes a document,
kept up to date as the hash changes or is deleted, and searchable with the Elasticsearch query DSL:

```sh
curl -XPUT localhost:9200/_kv/_index/users -H 'content-type: application/json' -d '{"prefix":"user:"}'
redis-cli HSET user:1 name Ann city Oslo
curl 'localhost:9200/users/_search?q=city:Oslo'
```

Each document carries the version of its key (external versioning), so a late update never overwrites a
newer one. The hashes that exist when the index is declared are indexed at once.

**A stream into an index.** A sink reads a stream with a consumer group and bulk-indexes its entries; an
entry is acknowledged once its document is in, so a crash between the two sends it again under the same id.
An entry with a single field `doc` holding a JSON object becomes that object; otherwise the fields are the
document.

```sh
curl -XPUT localhost:9200/_kv/_sink/events -H 'content-type: application/json' \
  -d '{"stream":"events","index":"events"}'
redis-cli XADD events '*' doc '{"type":"click","user":1}'
```

Declarations of indices and sinks are kept in the journal and outlive restarts. `GET /_kv/_index`,
`GET /_kv/_sink`, `DELETE /_kv/_index/{name}`, `DELETE /_kv/_sink/{name}`.

**HTTP, for places where a second port is unwelcome.**

| Request | |
|---|---|
| `GET /_kv/{key}` | the value of a string key (404 when there is none) |
| `PUT /_kv/{key}?ttl=10m` | sets it, with an optional time to live |
| `DELETE /_kv/{key}` | |
| `POST /_kv/_command` | any command as a JSON array, `["HGETALL","user:1"]`; the reply as JSON |
| `POST /_queue/{name}` | appends the body to a list |
| `POST /_queue/{name}/_pop` | takes the first element (204 when the queue is empty) |
| `GET /_queue/{name}` | the length |

Reading needs the role `read`, writing `write`, declaring indices and sinks `admin`.

## Speed

Measured against Redis 7.4 on one machine, each server alone in a container on two CPUs, the client on two
others, kv and Redis one after the other, twice (2026-12-19):

| | kv | Redis |
|---|---|---|
| `memtier_benchmark`, 50 connections, `SET`:`GET` 1:10, 100 bytes | 588 thousand/s, p99 0.21 ms, p99.9 0.39 ms | 421–426 thousand/s, p99 0.20 ms, p99.9 3.1 ms |
| `XADD`, 100 streams | 472 thousand/s | 410–419 thousand/s |
| `XREVRANGE ... COUNT 10` | 311 thousand/s | 192 thousand/s |
| `XREADGROUP ... COUNT 10` | 366 thousand/s | 274 thousand/s |
| `MSET` of 10 keys (`redis-benchmark`) | 236 thousand/s (2026-12-20) | 286 thousand/s |
| `MGET` of 10 keys | 237–241 thousand/s | 291–292 thousand/s |
| `PUBLISH` to 10,000 subscribers, delay p50 / p99 | 26 / 61 ms | 24–25 / 59–66 ms |

kv runs a thread per connection. Under a CPU quota (`--cpus 2` on a machine with more) it keeps the
connection threads on as many CPUs as the quota allows, the least busy ones (`KV_NO_CPU_FIT` turns this
off): 593 thousand/s and p99.9 0.37 ms against 426 thousand/s for Redis (2026-12-20; before, 229 thousand/s
with 50 ms stalls). Memory is higher than Redis's for streams (310–330 MB against 237 MB for 2 million
entries of 100 bytes, 2026-12-22; before, 480–640 MB: a write during a snapshot copied the whole stream). With `--kv-appendfsync always` one node does 43–48 thousand `SET`/s (Redis 52–57);
in a cluster of three, where a write waits for a replica's disk too, 7–21 thousand/s with p50 2–4 ms on the
Mac's disk (2026-12-20). The numbers vary between runs; compare only runs made side by side.
