# Memory: what a server needs, measured

The server keeps under the memory of its container (or machine) with the default settings. It does not rely on
`--memory-limit` alone for this. (The limit is the lowest of the cgroup of the process and those above it: also that
of a systemd service, as is the CPU quota. With cgroup v1 only
the limit at the root of the memory controller is seen, not that of a systemd service.)
It measures the process, and when memory runs short it makes writes wait, refuses
them with 429 after 30 s, and refuses heavy searches with 429 `circuit_breaking_exception`. A document answered
with success is never lost. See ADR-0044.

`scripts/small_memory.py` runs the scenarios below in containers of a given size and prints this table. Run it
before a release on an otherwise idle machine:

    scripts/small_memory.py --binary target/release/ryntar-server --memory 256,512 --cpus 1

## Minimum memory per scenario

The memory is the container's limit with no swap, and the server runs with its defaults. Measured on 2026-12-15
(Mac, OrbStack, arm64), 1 CPU unless noted. 5a0d7cc is the change; de510b5 is the server before it. "refused" means
some heavy searches got 429 at their end; no bulk was ever refused and no document was lost.

| scenario | before (de510b5) | after (5a0d7cc) |
|---|---|---|
| `load`: 500,000 geonames docs, 1 client, bulks of 1,000, force merge, searches | 768 MB | 128 MB (refused); 512 MB ok |
| `clients4`: the same from 4 clients | above 512 MB | 256 MB (refused); 512 MB ok |
| `clients4` on 4 CPUs | above 512 MB | 256 MB (refused); 512 MB ok |
| `bulk10mb`: bulks of 10 MB, 2 clients | above 1024 MB | 256 MB (refused); 1024 MB ok |
| `wide`: 20,000 docs of 400 fields | above 512 MB | 256 MB ok |
| `aggs`: `load` while 2 clients run terms aggregations with sub-aggregations and a sort over all docs | above 1024 MB | 256 MB (refused); 1024 MB ok |
| `indices20`: 500,000 docs into 20 indices at once | above 512 MB | 256 MB ok |
| `vectors`: 100,000 int8_hnsw vectors of 96 dims, kNN | 512 MB | 256 MB ok |
| `big`: ten times the memory in docs, then a force merge to one segment | above 1024 MB | 256 MB (refused), three runs out of three |

The heavy searches that get 429 are a terms aggregation over 500,000 docs with 1,000 buckets and three
sub-aggregations, and a sort of all docs by two fields. These need more memory than the container has. In 512 MB
they only fail while a load runs beside them; with 1 GB they all pass.

**Since 1.3.1** a request asks for its memory before it takes it, and is refused earlier. Measured again on
2026-12-24 (same machine, 1 CPU, one run): no bulk was lost and no server was killed in any scenario. In 512 MB the
two heavy searches get 429 after `load`, `clients4` and `bulk10mb`, too, without a load beside them (1.3.0, measured
the same day, answered them after `load` only); `aggs` also had bulks answered 429 to the client, which sent them again (36 at 256 MB, 3 at 512 MB). `wide`, `indices20` and
`vectors` pass from 256 MB as before, and with 1 GB `load`, `clients4`, `bulk10mb` and `aggs` pass without a refusal.

Peak memory (anonymous / resident, MB) of the final runs:

| scenario | 256 MB: load | merge | search | 512 MB: load | merge | search |
|---|---|---|---|---|---|---|
| load | 175/194 | 158/191 | 191/203 | 255/265 | 182/247 | 415/432 |
| clients4 | 193/209 | 154/193 | 195/205 | 311/347 | 262/313 | 416/433 |
| bulk10mb | 218/229 | 168/185 | 198/209 | 350/362 | 273/313 | 427/444 |
| wide | 175/196 | 116/160 | - | 284/315 | 203/321 | - |
| aggs | 223/236 | 151/187 | 188/198 | 421/438 | 226/292 | 425/442 |
| indices20 | 179/197 | 156/175 | - | 285/298 | 249/283 | - |
| vectors | 153/163 | 138/149 | 77/96 | 137/147 | 213/224 | - |
| big | 247/249 | 216/234 | 208/216 | 453/499 | 423/439 | 426/427 |

(`big` at 512 MB comes from a build of the same changes before the rebase onto the library split.)

Below 256 MB the server logs a warning at start and makes no promise. A 128 MB container still finished `load`
(force merge 67 s instead of 1.4 s).

## Where the memory went

* Memory counted by `--memory-limit` (caches, part of a search) was less than half of what the process held.
* The rest was the following:
  * keyword columns decoded to strings during merges (800 of 1,156 MB in one merge);
  * parsed bulk documents, several times the size of their JSON;
  * term maps and sorters of segment builds;
  * aggregation buckets and the copy made of them for the request cache;
  * freed memory the allocator had not yet returned;
  * 90 to 170 MB of transparent huge pages, charged to the container but not shown as resident. The server turns them
    off for itself at any memory size: with them each connection that used 256 KB of stack took 4 MB.
* Page cache did not matter: the kernel reclaimed it. A volume or the container's own layer as data directory made
  no difference.

## How a request that needs too much ends

The rules, for whoever changes the code. The module `memgov` has the details.

* **The allocator has the last word.** While a client's request runs, an allocation that does not fit under 92 % of
  the ceiling is refused, wherever it is made: the request unwinds and is answered with 429
  `circuit_breaking_exception`. This is what an exception of ClickHouse's `operator new` or an error of PostgreSQL's
  `palloc` does. It needs the alloc-error hook of the standard library, which is not stable: the small crate
  `rdb-alloc` uses it, and `.cargo/config.toml` sets `RUSTC_BOOTSTRAP` for that crate alone.
* **A request can be ended until it commits.** `memgov::request` begins it. What changes something others see
  (indices, the catalog, the state of the cluster, a key of kv) calls `memgov::commit` first. From there on nothing
  is refused, so all that may take much has to come before it. A request that only reads never commits.
* **Parts after a commit** that change nothing are `guarded` again (the next document of a bulk, the writing of an
  answer). A step that changes something within a larger reading piece of work stands in `memgov::apart`.
* **Critical sections** (`rdb_common::sync::firm`, the locks of data) are never left half way. What only orders
  requests is a `Turn`, not a lock of data: one may be ended while it is held.
* **What a change needs is had before it.** `memgov::reserve` counts what the change will take (a copy of a shared
  value, the room of a table that grows, the records of the journal) and refuses it while that is still possible.
  Tests watch how much a request takes after its commit (`watch_unstoppable`), and fail over a tenth of the memory.
  `crates/rdb-server/tests/accounted.rs` compares, for each command and each kind of write request, what was asked for with
  what the allocator gave: a new command needs a case there. A compare-and-set that lost changed nothing, so what follows
  it may be refused again (`memgov::if_unchanged`).
* **Lists that grow by doubling** take twice all they hold for one more entry. A list that all requests share is looked at
  before the change (`ShardWrite::may_grow`), not the one entry.
* **What is made once** (a dictionary of an analyzer, up to 100 MB) is asked for by the first request that needs it
  (`memgov::once`).
* **Queues of work for later** have a limit in bytes that follows the memory of the server, and a way to go on without what
  did not fit: spans are dropped, changed hashes are looked for again.
* **Replicas may refuse, the last copy may not.** What the primary has accepted passes the limits for new data on a
  replica (`memgov::accepted`), but where there is no memory the copy is given up and made anew. A journal replayed
  from storage may be the only copy (`memgov::acknowledged`). A copy of all kv keys is read record by record, each value
  right into the memory it stays in, and a replica without room for it has no keys and asks again.
* **What is accepted has to be readable.** Files are read back at a start entry by entry, into the types they are of
  and never into trees of JSON values, which take up to seventy times as much; never with their text beside them. A new kind of metadata must not take more to read than it takes to keep.
* **Shared pools** do not mix pieces of work: a thread that waits for a part takes up whatever its pool has. Each
  merge and each request of another node has a pool of its own (`pools`).
* **kv commands** are requests too (`rdb_kv::refuse`): one is refused before its first change of a key, or not at
  all. Commands that take little never are, so those that free memory work when it is short: up to 128 KB, and
  with more than 128 threads (each connection has one) up to 16 MB divided by their number. A command
  first plans: it reads, makes its records and its reply, reserves the room; then it changes. Long replies go to the
  socket in pieces.
* **What stays when a request is over** (subscriptions, watched keys, queued commands of a transaction, tracking tables
  and prefixes) is little each time, so no single request is too large. All of it together is held against the memory
  there is, a megabyte at a time (`refuse::kept`).
* **What waits for clients** of kv (messages, invalidations) cannot be refused to the command that gave rise to it, and
  one client that does not read may be a thousand. With every message all that waits is held against the memory there
  is, and where that is short the client goes for whom most waits (`refuse::clogged`). A connection gives back the
  buffers of a long pipeline as soon as it waits for its client.
* **What connections hold is counted where it is taken** (`rdb_common::holders`), not declared where they wait: there are
  too many such places, and one was missing in each review. The allocator adds what the thread of a connection takes to
  the connection, of HTTP and of kv alike. A connection is looked at where it takes something in from its client: while
  memory is short and others hold much, one that would hold more than its share is refused. Those that hold the most are
  ended then, like `maxmemory-clients` of Redis does it, except while they work or serve another node. A new client
  takes the place of the one that came first since memory is short, so an operator always comes in. No more than four
  replicas take all the keys at a time.
* **A wait says what is held.** A kv connection works for the whole of a command, and every wait of it goes through one
  entry (`Session::waits`): the exact bytes that stay with it (a queued transaction, watched keys, subscriptions), its
  stack given back, and it may be ended until the wait is over. An HTTP request says so before it waits for its turn; its
  parameters and headers are counted before they are taken apart, for they take many times the bytes they came in.
* **A thread keeps the pages of its stack.** What went deep once (a script, a nested query) would stay with an idle
  connection until it ends, counted nowhere: before it waits for its client it gives them back
  (`rdb_common::thread::shed_stack`).
* **What the threads have not counted yet** is some 32 MB for all of them, whatever their number
  (`rdb_common::thread::share`), and a thread that ends counts its rest.
* **A search index that is built for a query** is memory of that command, not of a cache: it is not counted against
  `maxmemory` until it is kept, and is kept only where there is room.
* **Work that grows with two lists at once** (index patterns against those of other templates, words against the
  values of query rules) takes no memory and has a budget of steps instead. Patterns of a request are compared with the
  names there are (indices, aliases, fields) by `util::named` only, which counts all of a request together.
* **A part of work on another thread ends with it.** `exec::Mode` carries the end of the time a request has to the
  threads of the pool; whoever starts parallel work runs its parts in it.
* **The state of the cluster has a limit,** of which the server's own documents may take all and those of clients seven
  eighths. A long phase of a lifecycle policy is there once for all indices that are in it, not in each of them.
* **Ordered maps** are those of `rdb_common::btree`. One of the standard library that is left in the middle of an
  insertion ends the process; `clippy.toml` of the server and of the kv module keeps it out.

`crates/rdb-server/tests/memory.rs` attacks a server, a node and a cluster of two in 640 MB with requests of growing
size, and starts each again over its files. Whatever is added to the API and can be made long gets an attack there.
Before a release all of them run on GitHub, in twelve parts at the same time: `gh workflow run memory --ref develop`.

## At normal memory

A 2.5 GB container with `--memory-limit 1500MB` uses the full sizes, as before. A geonames load (11.4 million docs,
2 clients), 3+3 interleaved runs on the Mac:

| | time (s) | server CPU (s) | peak RSS (MB) |
|---|---|---|---|
| before | 89.7, 88.9, 91.0 | 177.0, 175.6, 180.0 | 1660, 1605, 1613 |
| after | 88.0, 92.1, 88.8 | 173.7, 182.1, 175.6 | 1457, 1358, 1439 |
