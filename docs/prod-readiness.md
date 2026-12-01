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

RESULTS_PLACEHOLDER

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

RISKS_PLACEHOLDER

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
