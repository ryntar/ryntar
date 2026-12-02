# Production readiness (phase 5)

Status as of 2026-12-01. Everything below was run on one machine: Apple M4, 16 GB RAM, OrbStack Docker engine,
kind cluster `coredb` (1 control-plane + 3 workers labelled zone-a/b/c). Nothing touched a real cloud.
Raw outputs of every run are under `docs/prodtest-results/<timestamp>/` (not tracked in git, see `.gitignore`).

## What is implemented

| area | implementation | where |
|---|---|---|
| cluster metadata | own Raft (3 or 5 masters), persisted log with snapshot compaction every 64 entries | `raft.rs` |
| roles | `master`, `data`, `coordinator` (any combination); client Service selects only coordinator-capable pods | `main.rs`, Helm `data.yaml` |
| discovery | static master list (`COREDB_MASTERS`, k8s headless-service DNS names) | Helm `_helpers.tpl` |
| allocation | never two copies of a shard on one node; zone awareness (`COREDB_ZONE`); rebalancing by adding a copy first, removing the victim after it started; drain (`node_drain`) moves copies off before exit | `cluster.rs: allocate` |
| safety | node incarnation, allocation ids, compare-and-set routing updates, primary terms on journal and manifests, publish fencing, acknowledged write = on primary and on every in-routing replica (or replica removed via Raft before the ack) | ADR-0032 |
| replication | synchronous operation journal to replicas; segment replication through the object store (manifest per publish, 3 kept) | `cluster.rs: shard_bulk, publish` |
| search | coordinator scatter/gather, copy choice (local first, round robin), retry on another copy, `allow_partial_search_results` like ES, PIT/scroll pinned to a copy | `cluster.rs: Remote` |
| health | green/yellow/red computed like ES (red = a shard without an active primary) | `CState::health` |
| object storage | trait with local-dir and GCS (JSON API; tested against fake-gcs-server); retries with exponential backoff; reads of already downloaded data keep working during an outage; streaming copy with crc32 check; GC of unreferenced segment objects and of deleted indices | `objstore.rs` |
| local cache | segments are kept on the pod's PVC; a new node downloads what its copies need | `install_manifest` |
| snapshots | `_snapshot` API: register fs/gcs repo, create (incremental: reuses blobs), list, delete, restore all/selected, rename_pattern, `max_snapshots` (keep N latest) | `snapshot.rs` |
| Kubernetes | Helm chart: masters StatefulSet, data StatefulSet with PVC, optional coordinator Deployment, headless + client Services, ConfigMap/env, requests/limits, server memory limit derived from the container limit (`memoryFraction`), startup/readiness/liveness probes (not ready until its shards are recovered), PDB, required anti-affinity, SIGTERM drain with `terminationGracePeriodSeconds`, multi-arch distroless image | `deploy/helm/coredb`, `deploy/docker` |
| observability | Prometheus metrics with labels (requests/errors by endpoint, status and type; latency histograms per endpoint, per search stage, per index and shard; memory, caches, disk, fds; cluster status, shards, nodes, Raft; replication lag/failures, recoveries, publishes; indexing pressure; storage ops/retries/latency/health), Grafana dashboard, Prometheus alert rules, OpenTelemetry traces (OTLP/HTTP, W3C traceparent propagated to shard nodes), slow log with per-stage/per-shard breakdown | `obs.rs`, `deploy/grafana`, `deploy/alerts`, `deploy/monitoring` |

## How to run

```bash
make prod-up            # kind cluster + image + Helm + test data (SIZE=small), waits for green
make prod-test          # all failure / upgrade / restore scenarios under load; summary in docs/prodtest-results/<ts>/summary.md
make prod-test SCENARIOS="kill_data rolling_upgrade"   # selected scenarios
deploy/monitoring/install.sh   # Prometheus :30900, Grafana :30300, Jaeger
make prod-down
```

Each scenario: the stand's query mix (8 threads, client with 3 retries like the official clients) runs for 90 s, a
writer sends `_bulk` batches of 200 documents with sequential `_id`s and logs every acknowledged `_id`; the fault is
injected at 20 s; afterwards the cluster must return to green, every acknowledged `_id` must be found, and
`make compare` must give the baseline 462/498 (the 36 remaining mismatches are the dictionary analyzers, identical on
a single node).

## Results

### Failures, upgrades, restore — final run (image v14, `make prod-test`, 2026-12-01 19:17)

Data `small` (~1 M documents, 10 indices), 3 data pods (2 CPU / 2 GiB each), 3 masters, 1 coordinator,
`number_of_replicas: 1`. QPS is the stand's query mix during the 90 s window that contains the fault.

| scenario | QPS | errors after retries | retries | error types | to green, s | written / lost | compare | result |
|---|---|---|---|---|---|---|---|---|
| kill_data | 1793 | 0 | 1 | — | 0 | 694600 / 0 | 462/462 | OK |
| drain_data | 1806 | 0 | 1 | — | 0 | 506200 / 0 | 462/462 | OK |
| kill_master_leader | 1856 | 0 | 0 | — | 0 | 514600 / 0 | 462/462 | OK |
| kill_coordinator | 1552 | 0 | 1 | — | 1 | 490600 / 0 | 462/462 | OK |
| kill_two_nodes | 1391 | 0 | 5 | — | 0 | 445400 / 0 | 462/462 | OK |
| partition_node | 939 | 0 | 0 | — | 0 | 105800 / 0 | 462/462 | OK |
| slow_network | 1950 | 0 | 0 | — | 0 | 295000 / 0 | 462/462 | OK |
| storage_down | 1849 | 0 | 0 | — | 0 | 269400 / 0 | 462/462 | OK |
| rolling_upgrade | 1280 | 0 | 6 | — | 0 | 206400 / 0 | 462/462 | OK |
| add_remove_node | 1916 | 0 | 0 | — | 0 | 437000 / 0 | 462/462 | OK |
| replicas_change | 795 | 0 | 8 | — | 0 | 83600 / 0 | 462/462 | OK |
| full_restore | — | — | — | snapshot 6 s, indices in the new cluster before restore: 0, restore to green 15 s | 1 | indices and docs.count match: yes | 462/462 | OK |

Columns: *errors after retries* — requests that failed in the client after its 3 retries (what an application sees);
*to green* — seconds the cluster still needed after the 90 s load window (0 = already green); *written / lost* —
acknowledged `_id`s and how many of them were missing afterwards; *compare* — `make compare` right after the scenario
(baseline 462/498, identical to a single node and to the cluster before the fault).

How each fault is produced: `kill_*` — `kubectl delete pod --force --grace-period=0` (no SIGTERM, like a spot
preemption); `drain_data` — normal pod deletion (SIGTERM → drain); `kill_two_nodes` — two of three data pods at once;
`partition_node` — the kind node is disconnected from the Docker network for 30 s (all its pods, incl. a master);
`slow_network` — +100 ms `tc netem` on a node for 30 s; `storage_down` — the GCS emulator scaled to 0 for 30 s;
`rolling_upgrade` — `helm upgrade` that restarts every data pod; `add_remove_node` — data StatefulSet 3 → 4 → 3;
`replicas_change` — `number_of_replicas` 1 → 2 → 1 on all indices; `full_restore` — snapshot to a separate bucket,
`helm uninstall` + delete all PVCs, install a new cluster with a new storage prefix, restore, compare.

Earlier runs failed and led to fixes (all in ADR-0032): acknowledged writes lost on kill/drain (3 898, 60, 135, 121,
200, 3 588, 69, 70 in successive runs, each traced to one cause and fixed), endless rebalancing, OOM of the
coordinator during snapshot/restore and of data pods under writes, the host disk filling up (object-store leak),
`_cat/indices` counting only local copies. A run is only reported as passing when every scenario passed in the same run.

### Load: coredb cluster vs Elasticsearch in the same kind cluster

coredb in kind (3 data pods 2 CPU / 2 GiB, replicas 1), stand query mix, `scripts/prodtest/loadcmp.sh`:

| threads | cache | qps | p50 ms | p95 ms | p99 ms | errors |
|---|---|---|---|---|---|---|
| 8 | false | 2498 | 2.44 | 8.44 | 13.89 | 0 |
| 16 | false | 1845 | 6.70 | 22.36 | 30.74 | 0 |
| 64 | false | 1849 | 16.60 | 119.67 | 182.90 | 0 |
| 8 | true | 1807 | 3.77 | 9.98 | 13.60 | 0 |
| 16 | true | 1818 | 6.23 | 27.71 | 41.03 | 0 |
| 64 | true | 1820 | 25.73 | 117.60 | 187.36 | 0 |

The same measurement of Elasticsearch in the same kind cluster was **not run**: the local Kubernetes stand was removed
to free the machine. Single-node comparisons in Docker with equal limits are in `docs/perf-baseline.md` / phase 6.

### Soak

Stopped after 85 min of the planned 3 h (the local kind cluster was removed to free the machine). Load: the stand's query mix
(8 threads) + a writer overwriting a fixed set of 200 000 `_id`s in a loop.

| pod | metric | start | 35 min | 85 min (end) |
|---|---|---|---|---|
| coredb-data-0 | rss | 0.82 GiB | 1.02 GiB | 1.00 GiB |
| coredb-data-0 | fds | 83 | 617 | 1077 |
| coredb-data-0 | segments | 14 | 176 | 328 |
| coredb-data-0 | disk | 1.15 GiB | 1.18 GiB | 1.18 GiB |
| coredb-data-1 | rss | 0.75 GiB | 1.10 GiB | 1.10 GiB |
| coredb-data-1 | fds | 81 | 592 | 1058 |
| coredb-data-1 | segments | 13 | 175 | 330 |
| coredb-data-1 | disk | 0.80 GiB | 0.95 GiB | 0.95 GiB |
| coredb-data-2 | rss | 0.42 GiB | 0.73 GiB | 0.71 GiB |
| coredb-data-2 | fds | 93 | 609 | 1068 |
| coredb-data-2 | segments | 15 | 174 | 327 |
| coredb-data-2 | disk | 0.68 GiB | 0.70 GiB | 0.70 GiB |

Memory and disk plateaued. **Segments and open files did not**: after a plateau at ~170 segments / ~600 files at
35 min they grew to ~330 / ~1 070 by 85 min — under a steady overwrite load merges fall behind. This is an open
defect (merge policy for overwrite-heavy shards); it must be fixed and the soak repeated before production.

**Fixed on 2026-12-03.** The cause was not a lagging merge policy: the server had no automatic merging at all
(only `_forcemerge`), so a segment went away only when every row of it had been overwritten. A background
merger now runs a tiered policy (`merge_policy.rs`: 10 segments per tier, tiers 10 times apart, deleted rows
reclaimed above 20% of a shard); a merge reads a snapshot and takes the write lock of the shard only to publish.

Shown on one node (not on the three-node cluster of the soak above, which was not rebuilt): 3 shards, 200,000
ids overwritten in random order at 2,000 documents per second, `scripts/soak_overwrite.py`. The script checks
the index at the end against what it wrote (count, sum of the last versions, 500 documents by get and by search).

Without background merges (`COREDB_BACKGROUND_MERGE=false`, the behaviour before the fix), 5 minutes:

| time | segments | open files | docs | deleted | rss MiB | store MB | term query ms |
|---|---|---|---|---|---|---|---|
| start | 6 | 16 | 200000 | 0 | 177 | 2 | 0.7 |
| 30 s | 93 | 103 | 200000 | 58280 | 178 | 3 | 0.7 |
| 60 s | 181 | 193 | 200000 | 118230 | 178 | 3 | 0.8 |
| 90 s | 270 | 280 | 200000 | 179321 | 178 | 4 | 0.7 |
| 120 s | 357 | 367 | 200000 | 238596 | 179 | 5 | 0.8 |
| 150 s | 444 | 454 | 200000 | 298362 | 179 | 6 | 0.9 |
| 180 s | 531 | 541 | 200000 | 358118 | 181 | 7 | 1.5 |
| 210 s | 618 | 628 | 200000 | 418361 | 187 | 8 | 0.8 |
| 240 s | 703 | 715 | 200000 | 476822 | 189 | 9 | 0.9 |
| 270 s | 789 | 799 | 200000 | 536894 | 189 | 10 | 0.9 |
| 300 s | 876 | 886 | 200000 | 597657 | 190 | 11 | 1.0 |
| end | 876 | 886 | 200000 | 597657 | 190 | 11 | 0.3 |

With background merges, 20 minutes (2,400,000 documents written, contents correct, no failed merge):

| time | segments | open files | docs | deleted | rss MiB | store MB | term query ms |
|---|---|---|---|---|---|---|---|
| start | 6 | 16 | 200000 | 0 | 279 | 2 | 0.6 |
| 120 s | 18 | 36 | 200000 | 35309 | 236 | 3 | 0.5 |
| 240 s | 22 | 38 | 200000 | 23182 | 258 | 3 | 0.5 |
| 360 s | 21 | 37 | 200000 | 17760 | 266 | 3 | 0.5 |
| 480 s | 25 | 43 | 200000 | 32155 | 266 | 3 | 0.6 |
| 600 s | 24 | 43 | 200000 | 38367 | 269 | 3 | 0.7 |
| 720 s | 16 | 35 | 200000 | 31904 | 277 | 3 | 0.5 |
| 840 s | 17 | 35 | 200000 | 25108 | 277 | 3 | 0.5 |
| 960 s | 26 | 44 | 200000 | 26678 | 278 | 3 | 0.6 |
| 1080 s | 20 | 38 | 200000 | 35582 | 278 | 3 | 0.8 |
| 1200 s | 22 | 47 | 200000 | 25919 | 278 | 3 | 0.5 |
| end | 17 | 35 | 200000 | 26677 | 278 | 3 | 0.5 |

Still to do: repeat the soak on a cluster with replicas — there the primaries merge and the merged segments
reach the replicas with the next publication of the shard; that path is not covered by a run yet.

### Compatibility

| client / check | result |
|---|---|
| stand `make compare` (raw HTTP, 498 queries), single node | 462/498 (92.8%) — the 36 mismatches are dictionary analyzers (CJK/Thai), see `compatibility.md` |
| same, 3-node cluster with replicas, after each failure scenario | 462/498 |
| go-elasticsearch (`CLIENT=official`) | 462/498 (phase 4) |
| PHP 8.4 + elasticsearch-php 7.17 (compat=7 headers) | not done in this phase — postponed by the user |


## Not verified locally

| item | why | how to verify on staging |
|---|---|---|
| real GCS | emulator only (fake-gcs-server); auth via metadata server / Workload Identity never exercised | deploy with `storage.endpoint=""`, Workload Identity bound to a bucket; run `make prod-test SCENARIOS="storage_down full_restore"` with the bucket's IAM temporarily revoked instead of scaling the emulator |
| GKE spot preemption | simulated with `kubectl delete --force --grace-period=0`; real preemption gives ~30 s notice and may take the node's disk with it | spot node pool for data pods; `gcloud compute instances simulate-maintenance-event` / delete the VM; watch acked-write verification and time to green |
| inter-zone network | all "zones" are containers on one machine; latency and partitions between real zones not measured | regional cluster across 3 zones; run the load test and `partition_node` with a NetworkPolicy instead of `docker network disconnect` |
| node disk loss | PVCs survive pod deletion in kind; losing the disk together with the pod was only covered by `full_restore` | delete a PVC together with its pod |
| amd64 image under load | the image is built for amd64 and arm64; only arm64 was run | run the stand on an amd64 node pool |
| long soak | see "Soak" above for the duration actually run | 24–72 h soak on staging with the dashboards |

## Risks

| risk | impact | mitigation / status |
|---|---|---|
| own Raft and own allocation logic | consensus/allocation bugs are the most dangerous class; this phase found 16 data-safety bugs (ADR-0032), all fixed and covered by the scenario suite, but the suite is not a proof | keep `make prod-test` in CI on every change; add randomized (Jepsen-style) fault schedules; unit tests for allocator convergence exist |
| durability depends on the object store | every acknowledged shard bulk is journaled to the store before the ack (`COREDB_WAL=store`); a store outage makes writes fail with 503 (`translog_exception`) — correct, but writes stop | alert `CoredbStorageUnavailable`; reads of downloaded data keep working (verified by `storage_down`) |
| write latency on real GCS | one PUT per shard bulk adds tens of ms per bulk on GCS (≈ms locally) | measure on staging; batching of journal writes per node is the next optimisation |
| no local translog | a restarted pod does not reuse its local copy; it re-downloads segments from the store (fast locally, network-bound on GKE) | acceptable for the data sizes tested; reuse of local copies after restart is future work |
| scroll/PIT contexts are node-local | killing the node that holds a context returns 404 `search_context_missing_exception` (same as Elasticsearch) | clients restart the scroll; documented |
| memory sizing | a 2 GiB data pod was OOM-killed before the fixes (buffers, caches, full-file reads); after the fixes memory plateaued at ≤ 1.2 GiB of 2 GiB in the soak | keep `memoryFraction` at 70%, watch `CoredbContainerMemoryNearLimit`; larger shards need re-validation |
| segment count under heavy overwrite | bounded by the background merge policy since 2026-12-03 (see "Soak"): 5–9 segments per shard in the single-node run | repeat the soak on a cluster |
| compatibility | 92.8% of the stand's queries match ES; dictionary analyzers (CJK/Thai) differ; PHP client not tested yet | see `compatibility.md`; PHP is the next phase |
| tested only on arm64 / kind / emulator | GKE, amd64, real zones, real GCS not exercised | staging checklist below |
| `StatefulSet` policy change | existing installs with `podManagementPolicy: Parallel` must recreate the data StatefulSet once (`kubectl delete sts coredb-data --cascade=orphan`, then `helm upgrade`) | one-time step, pods keep running |


## Staging checklist

1. Image: build multi-arch (`docker buildx build --platform linux/amd64,linux/arm64 ...`), push to the registry, set
   `image.repository/tag`.
2. Storage: bucket per cluster, Workload Identity; `storage.url=gcs://<bucket>/<cluster>`, `storage.endpoint=""`,
   `gcsEmulator.enabled=false`; a separate bucket for snapshots.
3. Sizing: data pods `requests=limits` memory (the server derives its budget from the limit), PVC sized for the local
   segment cache (≈ data size per node × 1.3).
4. Topology: `COREDB_ZONE` from `topology.kubernetes.io/zone`; 3 masters in 3 zones; data replicas ≥ 1.
5. Monitoring: scrape annotations are on the pods; load `deploy/alerts/coredb-rules.yaml` and the Grafana dashboard;
   set `otel.endpoint` to the collector; `slowlogMs` to the SLO threshold.
6. Run `make prod-test` against staging (set `URL`, use the scenarios that do not need kind/docker access:
   kill_data, drain_data, kill_master_leader, kill_coordinator, kill_two_nodes, rolling_upgrade, add_remove_node,
   replicas_change, full_restore).
7. Snapshot policy: a CronJob calling `PUT _snapshot/<repo>/<name>` with `max_snapshots` on the repository.
8. Rolling upgrade: `helm upgrade` with the new tag; PDB allows one data pod at a time; watch `coredb_cluster_status`.
