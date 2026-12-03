# Progress log

## Stage 1 — skeleton, settings, logging, metrics, memory: DONE
- a workspace of 5 crates; `cdb-common`: errors, configuration (CLI → env → TOML → default, validation), logger
  (JSON/text, per-module levels, live switching, no allocations), Prometheus metrics, a memory budget with quotas.
- `ryntar config`, `ryntar serve` (SIGTERM/SIGINT — graceful shutdown, SIGHUP — re-read log levels,
  SIGUSR2 — dump metrics to a file).
- Tests: 10 pass.

## Next
Stage 2 — codecs and segment format.

## Stage 2 — codecs and segment format: DONE
- `cdb-codec`: bit-packing, integers (const/FOR/delta/RLE), double (ALP-lite/BSS/XOR/raw/intbits), blocks with nulls
  (all/none/bitmap/sparse), general-purpose compression (lz4/zstd), point access without decompression, SIMD kernels selected at startup.
- `cdb-format`: `Storage` (disk pread/mmap, memory, failures), CLOCK block cache within the memory budget, segment (writer/reader),
  dictionary in chunks, Roaring inverted index, bloom, CRC on everything.
- Tests: 22 (codec) + 11 (format): property tests of all codecs, garbage and flipped bits → error, mutation fuzz of
  the segment (4000 corruptions, 0 panics), a reference format v1 file in `tests/data/`.
- Known: `fuzz/` (cargo-fuzz) and miri were not run locally — no nightly.
- Not done at this stage: a measured comparison with Parquet (see ADR-0001).

## Stage 3 — batches, block cache, scanning with filters: DONE
- batches in Arrow layout (`batch.rs`, a buffer layout test), dictionary arrays;
- predicates Eq/In/Range/Exists/And/Or/Not/Expr → Roaring row bitmap: inverted index, code range of the
  sorted dictionary, block pruning by min/max, "whole block matches" without reading, point checking
  of candidates without decompression, parallel block traversal; late materialization (`SegmentView::cell`).

## Stage 4 — expressions, top-N, aggregations, parallel execution: DONE
- expressions: compilation with common-subexpression elimination, registers with a buffer pool, three-valued logic,
  division by zero → null; a property test "vector = row-by-row reference" (400 random expressions);
- top-N: block pruning by threshold (a single threshold for the whole query), point access on a sparse selection,
  stable order by document key, nulls first/last;
- aggregations: sum/min/max/avg/count/stats, group by dictionary codes, HLL, exact long sums, answers from block
  metadata; merging of partial states;
- `ExecCtx`: rayon pool, query memory reservation (refusal with a clear error), a slow-operation log by stage;
- a naive reference implementation and cross-checking: > 1200 combinations of "filter × sort × page" and aggregations on 1–5
  segments, deletes, errors instead of panics. Tests: 9 + 4.
- Known: sorting by keyword and group by on numeric columns are not supported (they return `Unsupported`).

## Stage 5 — manifest, atomic publication, batch loading, merges: DONE
- `cdb-format::manifest`: a table manifest + shard manifests, the commit point is an atomic replacement of `CURRENT`;
- `cdb-engine::table`: a load transaction (`begin` → `stage` from several threads → `commit`), UTF-8 and NFC validation,
  idempotency by document key (earlier row versions are marked deleted), delete by predicate,
  segment merge one column at a time with a write-rate limit, a background merge thread, file cleanup respecting
  live snapshots, recovery on open;
- `text.rs`: UTF-8 policy, NFC, `Collation` / `Tokenizer` interfaces + a registry, tests in 12 languages;
- `tests/table.rs` tests (9): atomicity and snapshot isolation, idempotency, parallel load, deletes,
  a merge concurrent with deletes and writes, a background merge, **120 write interruptions at random points**
  (load / delete / merge) — after reopening a whole version is visible and there are no stray files, the same on local disk.

## Stage 6 — sharding and result merging: DONE
- routing by document key hash, a shard = its own directory, its own segments and its own manifest;
- a query runs in parallel over all segments of all shards; top-N is merged by (value, document key), aggregates by
  merging partial states, the total count is exact;
- the test `one_shard_and_many_shards_give_identical_results`: 1, 2, 5 and 16 shards — pages match bit for bit,
  aggregates match (double sums within 1e-9).
- End-to-end measurements on 10M rows — `docs/bench-10m-20seg.md` and `docs/bench-10m-1seg.md`.

## Stage 7 — segment replication and node failure: DONE
- `cluster.rs`: `replicate_shards` (fetching missing files, size and CRC32 checks, manifests, atomic
  `CURRENT` switch as the last step), the interfaces `ClusterCatalog` / `PlacementStrategy` / `FailureDetector`,
  single-process implementations, `InProcessCluster` (nodes with their own storage and part of the shards);
- `tests/cluster.rs` tests (4): 3 nodes, 4 shards, RF = 2 — shutting down any node does not interrupt reads, results
  match the reference; two nodes down → an `Unavailable` error; a lagging replica does not take part in reads and
  fetches only what is missing; a corrupted transfer is rejected, the replica stays on its previous version; an interruption of
  delivery in the middle is invisible.
- Not implemented (design only in ADR-0014): metadata consensus (Raft), network transport.

## Completion: DONE
- the default block size is 8192 (by measurement), parallel page and wide-row fetching, mimalloc;
- commands `ryntar gen | compact | bench`; end-to-end measurements: `bench-10m-1seg.md`, `bench-10m-20seg.md`, `bench-wide-10seg.md`;
- Parquet metadata check (`tools/parquet-check`), an allocator benchmark;
- 16 ADRs, `docs/report.md`, CI (`.github/workflows/ci.yml`), fuzz targets;
- result: fmt and clippy (`-D warnings`) clean, 76 tests pass.

## What remains (see also section 5 of the report)
- not run: miri, cargo-fuzz, CI, x86-64 / Linux;
- not implemented: async / io_uring, object storage, Raft, spilling queries to disk, sorting by keyword,
  group by on numbers, a "key → row" index, reading part of a block;
- not measured: 10M × 2000 columns, 100M rows, cold disk, concurrent load.

---

# "Hardening" stage (second pass)

## H0 — baseline: DONE
- clean rebuild, 76/76 tests; all criterion benchmarks and end-to-end measurements repeated → `docs/baseline.md`;
- added: `ryntar hwprobe` (hardware limits), a new `ryntar bench` (cold / steady warm with p99.9 /
  concurrent clients / JSON), `ryntar e2e` (load → publication → cold → warm query);
- discrepancies with the previous report are recorded in `docs/baseline.md`.

## H1 — critical review: DONE → `docs/review.md`

## H2 — correctness and stability: DONE
- fixed: NaN in block pruning and in sort keys, a stale `CURRENT` in the reader, stack overflow on
  deep expressions; added: a directory lock, a panic boundary, a decompression limit, read failures / ENOSPC;
- tests `tests/stability.rs` (7) and `tests/expr_fuzz.rs` (2), the result cache (1): 86 in total;
- miri 27 tests, ASan 75, TSan 63 (0 races), libFuzzer 4 targets × 45 s — clean. `scripts/sanitizers.sh`.

## H3 — speed: DONE (each optimization is a separate commit with figures)
adaptive parallelism; lock-free metadata; single-pass decompression; block sums; group by by runs;
count_distinct via dictionary hashes; batch point reads; expressions over selected rows; compact nulls.

## H4 — ideas and comparison: DONE
ClickHouse and DuckDB at 10M rows, Elasticsearch at 2M; accepted and rejected ideas are in `hardening-report.md`.

## Stage result
`docs/hardening-report.md`, `docs/bench.md` ("hardening" section), ADR-0017…0019, CI extended.

## What remains
allocator memory beyond the budget; a "key → row" index; load speed; a bounded degree of parallelism;
runs on Linux / x86-64; cold disk; LSan; a long soak; comparison on the wide table.

## Phase 4: ES-compatible server (`cdb-server`, binary `ryntar-server`)

| Step | Status | `make compare` |
|---|---|---|
| 1. Skeleton, GET /, errors, headers | done: GET / returns 9.5.7, errors in ES format | — |
| 2. Indexes, mappings, _bulk, refresh, aliases | done: `make seed` passes, `_count` matches on 10/10 indexes | 256/498 (51.4%) |
| 3. Search, aggregations, PIT, scroll, msearch, full-text, highlighting | done | see below |
| 4. Comparison loop | BM25 (k1+1), routing_num_shards, HLL++, reduction order, ICU folding, highlighting, sloppy phrases | **462/498 (92.8%)**, raw and official client |

History of step 4: 51.4 → 65.9 (BM25, max_score, `_index`) → 73.1 (shard routing) → 77.9 (cardinality HLL++) →
83.3 (ICU folding, token_chars) → 86.9 (bool_prefix SAYT) → 88.6 (highlighting) → 89.6 (fuzzy + synonyms) →
90.2 (sloppy phrase) → 92.8 (terms/histogram reduction order).
The remaining 36 mismatches are only `ml_*`: dictionary-based segmentation (ICU CJK/Thai, smartcn, kuromoji, nori, thai), see `docs/compatibility.md`.

| 5. Benchmarks ES vs ryntar-server | done: `docs/server-report.md`, `docs/server-bench*.json` | 92,8% |
| 6. Example on the Go client | done: `examples/go-client`, output identical to ES | 92,8% |
| API check outside the bench | `scripts/server/api_conformance.py`: 37/37 | — |
| Documents | `compatibility.md`, `server-report.md`, ADR 0020–0022, assumptions 20–27, README | — |

## Phase 5: production readiness (cluster, storage, snapshots, Kubernetes, PHP, observability)

| section | status | verification |
|---|---|---|
| 1. Cluster: Raft, placement, replicas, coordinator | core done | 3 processes: compare 462/498 without replicas and with replicas (raw and official) — same as on a single node; kill -9 of the leader: queries without errors, green in ~3 s |
| 2. Object storage | fs and GCS JSON API with retries | fs verified; GCS — emulator in Kubernetes (below) |
| 3. Snapshots | `_snapshot` (repo, create, list, delete, restore, rename), incremental, `max_snapshots` | second snapshot: 0 copied / 60 reused; deleting the cluster and storage → restore in 6 s → compare 462/498 |
| 4. Kubernetes | Helm chart (masters, data StatefulSet + PVC, coordinator, PDB, anti-affinity, probes, drain), kind 1+3, fake-gcs | `make prod-up` → green, compare 462/498 on 3 data nodes with 1 replica |
| 5. Failure / upgrade / restore tests | `make prod-test` (12 scenarios under load with acked-write verification) | see `docs/prod-readiness.md`; bugs found and fixed on the way: ADR-0032 items 1–12 |
| 6. Observability | labelled Prometheus metrics, Grafana dashboard, alert rules, OTLP traces, slow log | metrics/slow log checked on a local server; dashboards and alerts installed by `deploy/monitoring/install.sh` |
| 7. PHP client compatibility | not started (postponed by the user's request) | — |


## Phase 6: performance under load

The cluster and Kubernetes are paused at this stage (the last commit of the stage is WIP Helm/Docker).

| step | free disk (df /) | docker system df | notes |
|---|---|---|---|
| stage start | 26 GB (after deleting the kind cluster and my own artifacts `target/debug`, `target/*san`) | images 6.9 GB, build cache 11.8 GB (part of it is my image builds; could not delete by id, I do not touch what is not mine) | 15 GB reserve → ~11 GB for data |
| reproduction of the report | 25 GB | — | `docs/perf-baseline.md`: the lag is confirmed |
| fair run of large (both in Docker, 8 CPU / 4 GB) | 29 GB | — | ES: load 193 s, disk 5.46 GB; ours: 141 s, 3.28 GB. Results: `docs/perf-results/{es,cdb}-large/`. Found and fixed along the way: OOM during merge (ADR-0029), an unbounded column cache (ADR-0030). Container memory was not recorded in this run (a script error, fixed) |
