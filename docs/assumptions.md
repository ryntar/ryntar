# Assumptions

1. **Location.** The project lives in `ryntar/` with its own git repository, separate from the Elasticsearch bench.
2. **Disk.** The development machine has ~11 GB free. A table of 10M × 2000 doubles (≥ 40 GB) does not fit, so:
   the goal "filter + sort + page on 10M rows" is measured on a table of 10M × 30 numeric + 12 keyword columns;
   the "2000 columns" scenarios (expression, row read, bytes/row) run on 100–200K rows × 2000 columns.
   The generator supports 1–10M × 2000, but it was not run locally at that size.
3. **"Cold" data** = a new process / new reader with an empty block cache and no loaded metadata.
   The OS page cache cannot be dropped on macOS without root (`purge`), so a "cold disk" was not measured.
4. **No nightly.** miri and cargo-fuzz were not run locally: there is a CI configuration and fuzz targets, and on stable
   a deterministic mutation fuzz test of format reading works (thousands of corrupted files).
5. **Metrics export** is Prometheus text via an API (`render_prometheus`) and to a file (`metrics_path`, on SIGUSR2 and at
   shutdown): we do not build an HTTP API, per the assignment.
6. **Changing the log level without a restart** — the `log::set_level` API and SIGHUP (re-read configuration) in the binary.
7. **Expression arithmetic** is in f64; long columns are converted to f64 (exact up to 2^53). sum/min/max aggregations
   directly on a long column are exact i64.
8. **Division by zero** in an expression yields null (not an error and not ±inf).
9. **Stable tie order** is by document key (byte order); it does not depend on the number of shards.
   A table always has a keyword document-key column.
10. **Double sums** on 1 and on N shards are compared with a relative tolerance of 1e-9 (the addition order differs);
    count/min/max/top-N and long sums are exact.
11. **The memory limit** applies to tracked allocations (block cache, query memory, load buffers). Small
    auxiliary structures (segment metadata, dictionary indexes) are accounted by estimate through the cache.
12. **Row update** = reloading a row with the same document key (the new version replaces the old one).

## "Hardening" stage (2026-12-01)

13. **Cold disk is not measured.** `F_NOCACHE` on macOS does not bypass already cached pages (probe: 15.6 GB/s — that is
    memory), and `purge` requires root. "Cold" = a new process or a freshly reopened table with an empty block cache.
14. **Hardware limits** are taken from `ryntar hwprobe` on this machine (Apple M4, 4P + 6E), not from spec sheets.
15. **Comparison with other engines** — the same generated data (same seed), queries equivalent in meaning to our
    scenarios; settings are the defaults from each engine's documentation, the sort key is the same (group_id, data_owner_id).
16. **Backward compatibility of the format is not preserved** (allowed by the assignment): the segment format version is bumped, old
    files need not be readable; the reference file in `tests/data` is regenerated.
17. **Elasticsearch is compared at 2M rows**, not 10M: the index took 6.9 GB already at 6.7M documents and did not
    fit on disk. Our figures for this comparison were taken on a table of the same size (`docs/bench-2m.md`).
18. **Comparison with ClickHouse and DuckDB**: their queries do not return an exact total match count; DuckDB's parallel clients
    are separate processes with an 800 MB memory limit (without the limit the machine hung and rebooted).
19. **The result cache is off by default**, so measurements show engine work rather than cache hits.

## "ES-compatible server" stage (2026-12-01)

20. **The bench is the parent directory** `/Users/doni/Documents/elasticsearch` (not `../es-stand`): it holds the `Makefile`,
    `queries/`, `golden/`, `bin/seed`, `bin/difftest`. The server is checked like this: `ES_URL=http://localhost:9201 make seed compare`
    (port 9201, so the reference ES on 9200 stays available).
21. **Server data does not survive a restart**: the `<data_dir>/server` directory is wiped at startup. The bench always
    reloads data; persistence of the index catalog is the next step.
22. **The behavior reference is the bench's live ES 9.5.7**, not the documentation: internal rules (routing, BM25,
    HLL++, reduction order, highlighting) were derived from its responses (`explain`, `_analyze`, `preference=_shards:N`,
    `include_defaults`).
23. **Dictionary-based analyzers** (ICU for CJK/Thai, smartcn, kuromoji, nori, thai) are not reproduced exactly:
    the assignment requires standard, edge n-gram, keyword, lowercase and ICU from full-text search; ICU is reproduced
    for all scripts except dictionary-based ones (CJK, Thai) — this is a documented exception.
24. **`reason` texts** in errors match in meaning; type and status match exactly; clients parse errors by type.
25. **Single node**: `number_of_replicas` is accepted and reflected in health (`yellow`); replicas are not placed.
26. **`date_histogram` is UTC only** (any other `time_zone` is a "not supported" error).
27. **Benchmark against ES** — on the same machine, ES in Docker with the heap from `docker-compose.yml`; both servers are loaded with
    `make seed SIZE=small`; the client is the same (Python, keep-alive). The ES request cache is measured in both modes.

## "Production readiness" stage (2026-12-01)

28. **Kubernetes is kind, not Docker Desktop**: the machine's Docker engine is OrbStack (Docker Desktop is not installed), so the
    local cluster is kind `ryntar` (1 control-plane + 3 workers, zone labels zone-a/b/c, NodePort 30920 → localhost).
    At least 3 worker nodes are needed to verify replica spreading and mandatory anti-affinity.
29. **Replica zone = Kubernetes node** (`RYNTAR_ZONE=$(NODE_NAME)`): in kind all "zones" are containers on one machine;
    real GKE zones are set through the same variable from the `topology.kubernetes.io/zone` label.
30. **GCS is emulated by fake-gcs-server** (file backend, `ryntar-gcs` pod in the chart); the same client code talks to
    real GCS (default endpoint, token from the metadata server / Workload Identity) — not verified locally.
31. **Spot eviction is modeled** with `kubectl delete pod --grace-period=0 --force` (no SIGTERM and no drain);
    network partition — `docker network disconnect` of a kind node; slow network — `tc netem` in the node container.
32. **Prod-test data volume is `small`** (≈1M documents): the machine's 16 GB of memory cannot hold a 7-pod cluster,
    the load generator and ES at `medium` simultaneously (the machine has already rebooted under memory pressure).
33. **The load client retries a request up to 3 times** on a network error or 503 — this is how the official clients behave
    (go-elasticsearch, elasticsearch-php: retry on another node). An error is whatever reaches the application.
34. **Acknowledged write** = a `_bulk` item with a 2xx status; the check is that all acknowledged `_id`s are found after
    cluster recovery (`writer.py` log). Documents sent without acknowledgment may or may not be present.
35. **Snapshot restore check** — snapshot into a separate emulator bucket, `helm uninstall` + deletion of node PVCs,
    a new cluster with a new data prefix in storage; the list of indexes with `docs.count` and `compare` are compared.
36. **The Docker VM has 8 GB of RAM and 10 CPUs** (OrbStack default on this 16 GB machine): the ryntar cluster
    (3 data pods × 2 GiB, 3 masters × 512 MiB, coordinator, GCS emulator) and the monitoring stack fit; Elasticsearch
    for the load comparison runs in the same kind cluster *after* ryntar is uninstalled (both do not fit at once).
37. **Fair load comparison** = same kind cluster, same per-node resources for the data nodes (2 CPU / 2 GiB; ES heap
    1 GiB = 50%), 3 data nodes, the same data (`small`) with `number_of_replicas: 1`, the same query mix and client
    from the host through the same NodePort. ryntar additionally runs 3 small master pods and a coordinator (ES nodes
    carry all roles) — this is listed next to the results.
38. **Write durability default** — every acknowledged shard bulk is journaled in the object store (`RYNTAR_WAL=store`),
    the closest equivalent of Elasticsearch's `index.translog.durability: request` in a design without a local
    translog.
39. **Scroll/PIT on a killed node** returns `404 search_context_missing_exception`, exactly as Elasticsearch does; the
    prod-test counts it as a correct error, not as a failure.
