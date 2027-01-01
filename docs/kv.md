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
| `--kv-maxclients` | `RYNTAR_KV_MAXCLIENTS` | `10000` | a client that has not said who it is after 30 seconds (3, when three quarters of the places are taken) is closed, where a password is asked for |
| `--kv-shards` | `RYNTAR_KV_SHARDS` | `1` | in a cluster: the keys are split in this many shards by hash slot, see below |
| `--kv-sentinel-name` | `RYNTAR_KV_SENTINEL_NAME` | `ryntar` | the name of the primary for Sentinel clients (one shard) |

**Shared memory.** Without `--kv-maxmemory` the keys and the search share `memory_limit`, so it need not be
split by hand: the keys may take all of it but the floor of the search (18%, at least 64MB; `INFO memory`
shows that as `maxmemory`), and the caches of the search take what the keys leave. Every 200 ms the caps of the
search caches follow what the keys hold, and what the caches hold above their share is evicted. With
`--kv-maxmemory` the split is fixed as before: that much comes off `memory_limit`.

When kv is full, writes fail with the Redis error
`OOM command not allowed when used memory > 'maxmemory'.`, or keys are evicted, as the policy says. What `FT.SEARCH`
built to search faster is dropped before that, and not kept while there is no room for it: leave some, or every query
builds it again.

Data lives in `<data dir>/kv`: a journal of write commands (`journal.<n>.resp`) and a snapshot
(`snapshot.resp`), both in the Redis protocol. The journal is rewritten into a snapshot in the background
once it passes 64 MB and twice the size of the last snapshot, or on `BGREWRITEAOF`. Commands go on meanwhile: the
names of the keys are copied in 1024 parts, each when it is written or before a key of it changes. A kill -9 under load
loses nothing that was acknowledged in `always` mode, and at most about a second in `everysec`
(`scripts/kv-kill.py` checks both).

The directory belongs to one server at a time, which holds the file `lock` in it, and its files are for the user of that
server alone. A snapshot ends with a checksum: one that is damaged or cut short, or a directory that lacks its snapshot or
one of its journals, stops the start with an error instead of an emptier store (snapshots of versions before 1.7 have no
checksum and are read as before). A record that a crash left unfinished at the end of a journal, zeros included, is cut off
and kept in `journal.<n>.cut`. When the disk failed to take the end of a journal (`journal.<n>.unsynced` says so), what was
written after that is put aside too: it may depend on what is missing. An automatic snapshot that fails is tried again after
10 seconds, then later and later, up to 10 minutes.

A replica that has to take all keys of its primary keeps the files of its last whole copy until the new keys are on disk:
the journal that goes with these is called `journal.<n>.new` until then, and a start without their snapshot removes
it. Meanwhile `SAVE`, `BGSAVE` and `BGREWRITEAOF` are errors there. In memory it has the keys already, and `INFO
replication` says so: it can become the primary, and takes writes once they are on disk.

Streams longer than 64 MB of entries keep the older entries in segment files under `<data dir>/kv/streams`
and only their ids in memory (28 bytes an entry), so a stream may be larger than memory; reads of old
entries then go to disk. The files are a spill, not a record: the journal and snapshots hold every entry. A file of which
three quarters are deleted is written anew without them.

Snapshots of ryntar with `include_global_state` (the default) take the keys of kv as well, at the same
moment as the shards; a restore with `include_global_state: true` replaces the keys with those of the
snapshot, also when they take more than `--kv-maxmemory` (writes are then refused or keys evicted as usual). While they are replaced, commands
of clients are answered with `-LOADING`, as Redis does while it loads: try again. The keys
are kept under `kv/` in the repository with a checksum, which is checked before the present keys go.
In a cluster the primary of every kv shard writes its keys when the files of the indices have been copied
(each shard at one moment of its own). A snapshot waits up to 30 seconds for a shard without a primary and for slots
that move, then it fails; with `partial: true` it is made without that shard and names it. Such a snapshot is restored
with its global state only with `partial: true`. A restore puts each key into the shard that has its slot now, however
many shards there were. Slots stay where they are while it runs, and a second restore of kv keys waits up to 30 seconds
for the first, then it fails. When slots or primaries change all the same (a failover), the keys are loaded again, and
after three times the restore fails and says so.

## In a cluster

Every node started with `--kv-addr` runs kv; all of them use the same port. One node is the primary: the
cluster chooses it and keeps the choice in its state. The others are replicas: they take the primary's
keys and then each write, and answer writes with `READONLY You can't write against a read only replica.`,
as Redis replicas do. Clients connect to the primary; `INFO replication` and `ROLE` on any node say which
one it is (`master_host`, `master_port`).

A primary takes writes only while it holds a lease of the cluster's masters (5 seconds, renewed all the time): cut
off from them, it answers writes with `CLUSTERDOWN this node has lost the masters of the cluster`. When the primary's node is gone,
the cluster waits 9 seconds, so that no lease of it is left, and then makes the node with the most writes the primary;
the others follow it. With `--kv-appendfsync always` a write is acknowledged once it is on
the primary's disk and on one replica, so a kill of the primary loses nothing acknowledged
(`tests/cluster.rs` `the_kv_module_fails_over_without_losing_acknowledged_writes`: writers through a kill
-9 of the primary, its return as a replica and a restart of all nodes). With `everysec` replicas follow a
few milliseconds behind, and a failover may lose those. `WAIT numreplicas timeout` waits for replicas as in
Redis, over HTTP too. A write that reached no replica in time in `always` mode is answered with `NOREPLICAS the write
reached no replica in time: it may be lost`.

A primary in `always` mode that has no replica goes on alone, and tells the cluster so: its writes are on its own disk
only. If it is gone then, a replica that is behind it does not take its place for 10 minutes: the shard waits for the
primary to come back, as the replica does not have what was acknowledged.

With one shard (the default) all keys are on the primary: kv in a cluster gives failover, not more memory
or more writes than one node. Clients that find the primary through Sentinels (redis-py `Sentinel`, Jedis
`JedisSentinelPool`, Lettuce `RedisURI.sentinel`) can be given any nodes as Sentinels: every node answers
`SENTINEL get-master-addr-by-name`, `masters`, `master`, `replicas`, `sentinels`, `myid` and `ckquorum`
for the name `--kv-sentinel-name`, and publishes `+switch-master` on a failover. `ckquorum` answers `NOQUORUM` on a node
that is not in touch with a majority of the masters: no other primary can be chosen then.

### Shards

With `--kv-shards N` (from 2 to 1024, the same on every node) the 16384 hash slots of Redis Cluster are split in N
even ranges, and each data node with kv holds the keys of one shard: the cluster puts a new node in the
shard with the fewest nodes, and chooses a primary per shard, as above. Each shard fails over on its own;
with `always` an acknowledged write is on its primary and one replica of its shard, so give each shard two
nodes or more.

A shard with a single node (three nodes and two shards, for instance) has no replica to take over. While that node is
away, for a restart or an upgrade, its slots answer `CLUSTERDOWN`, and the cluster waits 10 minutes for it to come
back with its keys. After that the shard goes on, empty, on another node. Give each shard two nodes to upgrade without
such a pause.

Redis Cluster clients (`redis-cli -c`, redis-py `RedisCluster`, Jedis `JedisCluster`, Lettuce
`RedisClusterClient`, go-redis `ClusterClient`) work as with Redis: `CLUSTER SLOTS`, `SHARDS`, `NODES`,
`INFO`, `MYID`, `KEYSLOT`, `COUNTKEYSINSLOT` and `GETKEYSINSLOT`; a key of another shard is answered with
`MOVED <slot> <host:port>`, keys of several slots in one command with `CROSSSLOT`, a shard without a
primary with `CLUSTERDOWN`; hash tags (`{user1}:a`) keep keys in one slot; `READONLY` lets a replica
answer reads; `SELECT` other than 0 is refused, as in Redis Cluster. `PUBLISH` reaches subscribers on all
nodes. The epoch in `CLUSTER INFO` and `NODES` is the version of the cluster state, the same for all shards. In
`CLUSTER SHARDS` a node tells the `replication-offset` of itself; the others have 0.

More shards on a running cluster: `PUT /_kv/_shards {"count": N}` (admin; N larger than now, up to 1024). New shards take
nodes that join, or a replica of the shard with the most nodes (it drops its keys first); then the leader moves
slots to them a range of at most 256 at a time until the slots are split evenly. While a range is copied
(`DUMP`/`RESTORE` with time to live, from primary to primary) writes to it answer `TRYAGAIN`, which Redis
Cluster clients retry and the proxy and the HTTP API retry themselves, for some seconds; reads go on. Once the range is copied its new owner is
written to the cluster state, and the old shard deletes the keys when it knows. `GET /_kv/_shards` shows the
shards, their nodes and slots, `target` and `balanced`.

Fewer shards: `PUT /_kv/_shards {"count": N}` with N smaller than now (at least 2). The shards numbered N and
up keep serving while their slots move to the first N, the same way and under the same load; once they hold no
slot they are removed (`count` becomes N) and their nodes join the remaining shards as replicas. Going down to
one shard is refused, as is resharding a cluster started with one shard (all keys on every node).

Nodes without the `data` role (coordinators) that run kv hold no keys: they are a proxy for clients that do
not speak Redis Cluster. A command with keys goes to the primary of its shard, over connections of that
client of their own, so blocking pops, `WATCH` and `MULTI` keep their meaning (a transaction stays on the
slot of its first key, and what it watches has to be in that slot too: `CROSSSLOT` otherwise. When the slot moved
since `WATCH`, `EXEC` answers nil); `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS` and `TOUCH` with keys of several shards
are split and their replies put together (not atomic, as in other Redis proxies); `FLUSHALL`, `FLUSHDB`,
`SCRIPT LOAD` and `FUNCTION LOAD` go to every primary, `DBSIZE` and `KEYS` add up the shards. `WAIT` asks the shards
the client wrote to through this connection and answers with the fewest replicas any of them has. `SCAN`,
`RANDOMKEY` and `FT.*` are refused there: use a cluster client or a node of a shard.
`SORT` with `BY` or `GET` patterns that may lead to other slots is refused, as in Redis Cluster.

Nodes replicate as the user `_ryntar_cluster` with the cluster secret as its password; when kv asks for users, no
other user may take the keys that way.

## Users

When the server has users (`RYNTAR_AUTH_FILE`, `RYNTAR_PASSWORD`), kv asks for them: `AUTH user password`, or
`AUTH password` for the users `default` and then `elastic`. Users made through the API (`_security/user`) and API keys
cannot log in to kv. A user needs a role everywhere: roles on some indices alone
say nothing about keys, so such a user cannot log in to kv, and neither can one with the role `monitor`, who may read no keys
over HTTP either. Users with the role `read` may run only
commands that do not write; `CONFIG SET`, `SAVE`, `BGREWRITEAOF`, `PUBLISH`, `CLIENT KILL`, `SCRIPT FLUSH`, `FUNCTION
LOAD` and the like are writes in this sense (`NOPERM` otherwise), also inside scripts and transactions. `write` and
`admin` may run everything. After 10 wrong passwords a connection is closed; the log tells of them once a second at most.

## Commands

The replies are those of Redis 7.4, byte for byte: `scripts/kv-diff.py` sends
`crates/rdb-kv/tests/diff/cases.txt` (some 700 commands with their edge cases, RESP2 and RESP3) to Redis and
to ryntar and compares the raw replies, once a week too. It has cases for all groups below but `JSON`, `Search`, `Pub/Sub`
and most of `Connection and server`, which the tests compare with replies written down; `DUMP` has a format of its own. The order of members in hashes and sets follows the compact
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
- **Bitmaps, HyperLogLog, geo:** `SETBIT GETBIT BITCOUNT BITPOS BITOP BITFIELD BITFIELD_RO`, `PFADD PFCOUNT
  PFMERGE`, `GEOADD GEOHASH GEOPOS GEODIST GEORADIUS GEORADIUSBYMEMBER (and _RO) GEOSEARCH GEOSEARCHSTORE`
- **Scripts:** `EVAL EVALSHA SCRIPT FUNCTION FCALL` and their `_RO` forms (Lua); the name of a library has at most 64 KB. A
  node of 1.3.2 or older reads the code of a library as text: bytes that are not UTF-8 are replaced there, as long as a
  cluster is updated node by node, and after a return to such a version
- **Databases and copies of values:** `SELECT 0..15 MOVE SWAPDB COPY ... DB`, `DUMP RESTORE`, `SORT SORT_RO`
- **JSON:** the `JSON.*` commands of RedisJSON, with JSONPath and the legacy paths
- **Search:** `FT.CREATE SEARCH AGGREGATE INFO DROPINDEX ALTER TAGVALS _LIST` of RediSearch 2.10 (dialect 1, TFIDF
  scores)
- **Connection and server:** `PING ECHO AUTH HELLO RESET QUIT CLIENT (ID SETNAME GETNAME LIST INFO
  REPLY UNBLOCK NO-EVICT KILL PAUSE UNPAUSE TRACKING CACHING ...) INFO (several sections, commandstats, errorstats) CONFIG GET/SET/RESETSTAT COMMAND
  TIME DBSIZE LASTSAVE SAVE BGSAVE BGREWRITEAOF WAIT WAITAOF SLOWLOG MEMORY USAGE OBJECT (ENCODING FREQ
  IDLETIME REFCOUNT)`. `OBJECT ENCODING` names the encoding Redis would use for the value (listpack,
  quicklist, intset, hashtable, skiplist...), following the `*-max-listpack-*` settings, which `CONFIG SET`
  takes; kv keeps every value in one form of its own. `WAITAOF` waits for the disk of this server alone: what replicas have on
  theirs is not known, none is counted.

### Limits and errors

- A value, the result of a script and the matches of a JSON path take at most 512 MB each, and so does a reply: a
  quarter of the memory of the server when that is less: a larger one is the error `the reply would be larger than ...`, and
  a command that would have removed what it returns (`SPOP`, `LPOP` with a count) removes nothing. The replies of one `EXEC` share this limit. `XREAD`,
  `XREADGROUP` and `XAUTOCLAIM` return the entries that fit, one at least, as with a smaller `COUNT`.
- A proxy refuses `CLIENT TRACKING`, and commands over all keys (`DBSIZE`, `KEYS`, `FLUSHALL`) inside `MULTI`. In a
  transaction it runs what is about the client's connection or the server (`CLIENT`, `SUBSCRIBE`, `INFO`, `CONFIG`)
  itself, after the shard ran the rest.
- The commands that are about the connection or the server are counted and listed (`COMMAND`, `INFO commandstats`) by their names
  alone, without subcommands. `COMMAND DOCS` is empty, and `COMMAND LIST FILTERBY ACLCAT` is refused.
- `SLOWLOG` keeps the last 128 commands that took 10 ms or more (`slowlog-max-len`, `slowlog-log-slower-than`).
- `CONFIG SET` refuses a setting that cannot be changed here (`it cannot be changed on this server`), `appendfsync` without a
  journal among them.
- Scripts that were sent stay until there are 100,000 of them or 64 MB: then those of `EVAL` go first, the longest unused
  before the others, and `EVALSHA` answers `NOSCRIPT`. A proxy refuses `SCRIPT LOAD`, `SCRIPT FLUSH` and `FUNCTION LOAD`,
  `DELETE`, `FLUSH` and `RESTORE` inside `MULTI`: they are for every shard.
- In scripts `cjson`, `cmsgpack`, `bit` and `struct` are there. Settings of `cjson` hold for the run that made them.
  `redis.set_repl` takes `REPL_ALL` alone: what a script changes is always written down. `redis.log` writes at most 20 lines a
  second from the level `NOTICE` on. The flags `no-cluster` and `allow-cross-slot-keys` mean what they do in Redis;
  `allow-stale` changes nothing.
- A script that a user with read rights only runs ends after 5 seconds (`ERR the script ran out of the time of its call`): it
  holds up all others, and such a user cannot stop it.
- An index of `FT.CREATE` has at most 1024 fields, 128 of them `TEXT`, 1024 prefixes and 65,536 stopwords; `FT.SEARCH` takes 1024 `FILTER`s. A query takes at most 5 seconds (`Timeout limit was reached`),
  1024 words with `*` or `%` and 50,000 words in all.
- What the fields of an index read of one document is at most 8 times its size and 1 MB more: past that, which takes a
  schema that names one long value many times, the values of a field are not indexed. `RETURN` and `LOAD` find also what
  is not in the schema, in JSON documents by path (`$` is the whole document); a path that names several values gives the first.
- A pattern of `KEYS`, `SCAN` and the like, `PUBSUB CHANNELS` or `PSUBSCRIBE` with `?` or `[...]` after a `*`, held against names of tens of kilobytes
  that it nearly matches everywhere, ends with `ERR the pattern takes too long to match against names this long`.
- Once a script or a transaction has changed something, it is not stopped for `maxmemory` or `min-replicas-to-write` any
  more, as in Redis, where this holds for scripts; a command of it still gets `OOM` when the server itself has no memory for it.
- In scripts `unpack` gives fewer than 8000 values, `cmsgpack.unpack` at most 4000, and a pattern (`string.find` and
  the like) has at most 200 of `? * + - ( )`.
- The kv port has no TLS, whatever `--tls-cert` says: clients' passwords and the data go over it in clear, also
  between the nodes of a cluster. Keep it in a private network. With TLS on, nodes log in to each other there with a
  password made from the cluster secret, not with the secret itself; nodes of versions before 1.3.1 do not know it, so
  while such a cluster is updated, replication goes on once both nodes have the new version.
- `HSCAN` and `SSCAN` return about `COUNT` members of a large value per call, with a cursor; `ZSCAN` returns a
  whole sorted set at once, whatever `COUNT` says.
- A subscriber that does not read loses its connection once 32 MB wait for it, and not before: a slow one is not cut off
  for the time it takes. Publishers never wait for subscribers.
- When the journal cannot be written (a full disk), writes are answered with `MISCONF Errors writing to the AOF file`
  until it can be written again; reads go on.
- `EXEC` runs its commands in one piece, whatever they are: no other client sees a part of them, and the journal has all
  of them or none. `BGSAVE` and `BGREWRITEAOF` in a transaction begin after it (`... scheduled`), as in Redis.

### The test suite of Redis

`scripts/kv-redis-tests.sh REDIS_SRC KV_BINARY` runs units of the Tcl test suite of Redis 7.4 against kv
(`--host`, so the tests that need to start or debug a server are left out by the suite itself). Passing in
full: `type/incr string hash set zset list list-2 list-3 stream stream-cgroups`, `keyspace`, `expire`,
`multi`, `pubsub`, `pubsubshard`, `protocol`, `info`, `info-command`, `auth` — some 1170 tests. Skipped by
name, with the reasons: `crates/rdb-kv/tests/redis-suite/skip.txt`.

### Not supported

- `MIGRATE`, `MONITOR`, `DEBUG`, `ACL`, `MODULE`.
- Of the keyspace notifications the classes `m` (a key that is not there), `n` (a new key) and `d` (modules):
  `notify-keyspace-events` takes the letters, but no such event is sent.
- Replication to or from a Redis (`REPLICAOF`, `PSYNC`). Replication between ryntar nodes is described under
  "In a cluster".
- In search: dialects other than 1 (the number is taken, `PARAMS` work), scorers other than TFIDF, languages other than
  English. `FT.CREATE` refuses `FILTER`, `TEMPORARY`, `LANGUAGE_FIELD` and `PAYLOAD_FIELD`; `FT.SEARCH` refuses
  `HIGHLIGHT`, `SUMMARIZE`, `GEOFILTER`, `SLOP`, `INORDER`, `EXPANDER`, `PAYLOAD`, `WITHPAYLOADS`, `WITHSORTKEYS` and
  `EXPLAINSCORE`. `FT.CREATE` also refuses `SKIPINITIALSCAN`, `NOFIELDS` and `NOFREQS`, and for a field `PHONETIC`, `INDEXEMPTY` and
  `INDEXMISSING`; `MAXTEXTFIELDS`, `NOOFFSETS`, `NOHL` and `WITHSUFFIXTRIE` are taken and change nothing. With several shards the `FT.*` commands, `SCAN` and `RANDOMKEY` need a connection to a node of a shard.
- `INCRBYFLOAT` and `HINCRBYFLOAT` compute with 64-bit doubles, Redis on x86-64 with 80-bit ones: `0.1` and `0.2` give
  `0.30000000000000004` here and `0.3` there, and past 17 significant digits Redis may answer with more digits.
- A JSON value of another type than the field of its index (a number under `TEXT`, a string of digits under `NUMERIC`) is indexed as
  the text it is written as; RediSearch leaves such a document out.
- In a filter of JSONPath the operator `=~` (a regular expression) is a syntax error.
- A legacy path (`.a..b`, without `$`) that names several values changes the first of them alone; RedisJSON changes
  all of them and answers with the last result. The journal and the replicas of older versions have such commands as they were sent, and have to come to
  the same values.
- Numbers in hexadecimal (`ZADD z 0x10 a`), which Redis reads with `strtod`: an error here, also in `INCRBYFLOAT` and as
  the end of a range of scores. Nodes of older versions could not read them in the journal.
- In database 0, names of keys that begin with the bytes `FF FE` and one of `01` to `0F`: keys of the other databases are
  kept under such names, so the key shows up in that database instead. Such bytes are no UTF-8 text.
- A `BYLEX` range over members of different scores: undefined in Redis, and the results differ.

## What only ryntar has

**Hashes as search documents.** Declare a key prefix as an index; every hash under it becomes a document,
kept up to date as the hash changes or is deleted, and searchable with the Elasticsearch query DSL:

```sh
curl -XPUT localhost:9200/_kv/_index/users -H 'content-type: application/json' -d '{"prefix":"user:"}'
redis-cli HSET user:1 name Ann city Oslo
curl 'localhost:9200/users/_search?q=city:Oslo'
```

The index belongs to the hashes: after a crash, or a change of the primary, documents under the prefix whose hash is
gone are deleted (with an empty prefix none are, as nothing would tell them from documents written by others). The hashes that exist when the index is declared are indexed at once; the answer counts them in `indexed`,
and those the index does not take (a value that does not fit the mapping) in `refused`, with the first errors.
Hashes of the databases 1 to 15 are in no index.
Prefixes may overlap: a hash is a document of every index whose prefix its key has.
A key is the `_id` of its document, which is text of at most 512 bytes: hashes with longer keys, or with keys that are not UTF-8,
are not indexed, and the log says so.
The prefix of a declared index cannot be changed, as nothing would delete the documents of the first one: delete the declaration
and the documents, and declare it again.

Changes wait in a queue until they are indexed. When too many wait, the module notes only that it is behind, and looks
through the hashes and the documents once the queue is empty. Deleted hashes that nothing would find that way have to stay in
the queue; while it is full of them, commands that take memory get `OOM command not allowed: too many deleted hashes still
have to leave their indexes, try again later.` An index that is closed, blocked for writes or away waits alone, with at most half of that queue, and is
tried again every 5 seconds or sooner; the others go on. Once a minute the store notes up to when all changes are in the indexes (of each index by itself, while one of them takes nothing), and
the replicas get that: a new primary begins there, however long an index took nothing. When slots move to another shard,
that shard is told of the changes that still waited here.

**A stream into an index.** A sink reads a stream with a consumer group and bulk-indexes its entries; an
entry is acknowledged once its document is in, so a crash between the two sends it again under the same id.
An entry the index will never take goes to the stream `{<stream>}:failed:<sink>` (the last 10,000 or so) with `sink`,
`id`, `error` and its fields, and the sink goes on (a name with a hash tag `{...}` gets no braces, and one with braces
that are no tag gets a tag of the same slot before it). An entry of more than 100 MB, or about a sixth of the memory, is
not tried: it goes there without its fields, as does any with more than 64 KB of them; they stay in the stream; while the index is busy, away, closed or blocked for writes the entries wait.
An entry with a single field `doc` holding a JSON object becomes that object; otherwise the fields are the
document.

```sh
curl -XPUT localhost:9200/_kv/_sink/events -H 'content-type: application/json' \
  -d '{"stream":"events","index":"events"}'
redis-cli XADD events '*' doc '{"type":"click","user":1}'
```

The `_id` of the document is the id of the entry. Two streams may have entries of the same id: a sink into an index that
another sink writes to from another stream puts the name of its stream before it, `clicks:1766570000000-0`.

Declarations of indices and sinks are kept in the journal and outlive restarts. With several shards the cluster keeps
them: any node takes the request, each shard indexes the hashes and runs the sinks of its slots, and the answer to a
declaration does not wait for the hashes there are. `GET /_kv/_index`, `GET /_kv/_sink`, `DELETE /_kv/_index/{name}`, `DELETE /_kv/_sink/{name}`.

**HTTP, for places where a second port is unwelcome.**

| Request | |
|---|---|
| `GET /_kv/{key}` | the value of a string key (404 when there is none) |
| `PUT /_kv/{key}?ttl=10m` | sets it, with an optional time to live |
| `DELETE /_kv/{key}` | |
| `POST /_kv/_command` | any command as a JSON array, `["HGETALL","user:1"]`; the reply as JSON. Bytes that are not UTF-8 become `U+FFFD`; where two names of a hash are the same after that, the reply is an array of `[name, value]` |
| `POST /_queue/{name}` | appends the body to a list |
| `POST /_queue/{name}/_pop` | takes the first element (204 when the queue is empty) |
| `GET /_queue/{name}` | the length |

Reading needs the role `read`, writing `write`, declaring indices and sinks `admin`. With shards any node takes the
request and sends it to the shard of the key. Web pages of other origins may not call these paths unless
`--allowed-origins` names them ([security.md](security.md#calls-from-web-pages)).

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
