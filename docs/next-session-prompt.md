# Prompt for the next session

Paste the text below into a new session opened in `/Users/doni/Documents/elasticsearch`.

---

You are continuing work on `coredb`, a Rust database that must be a request/response-exact copy of Elasticsearch
9.5.7 and faster than it. Answer me in Russian; code, comments, commit messages and docs are English only.

## Where things are

* Repo: `/Users/doni/Documents/elasticsearch/coredb` (git, branch `main`, remote `ryntar/ryntar`). Crates:
  `cdb-server` (HTTP API, cluster), `cdb-engine`, `cdb-format`, `cdb-codec`, `cdb-common`.
* The parent folder `/Users/doni/Documents/elasticsearch` is a Go test stand, not a git repo: `bin/seed`,
  `bin/difftest`, `queries/` (498 requests), `golden/` (reference answers).
* Read first: `coredb/docs/stopped-tasks.md` (what was in progress, what is left, and the findings of the
  production-readiness session) and `coredb/docs/compatibility.md` (what is supported, known differences).
  Speed by request stage and the engine's headroom: `coredb/docs/latency-breakdown.md`. Third-party data and licences are in
  `coredb/THIRD-PARTY.md`.
* State: the stand matches on 498 of 498. Done in the last sessions: dictionary analyzers (icu, smartcn,
  kuromoji, nori, thai), the standard tokenizer by Lucene's grammar, ingest pipelines, the `ip`, range,
  `dense_vector` (exact kNN) and `nested` types, fixes of existing aggregations.

## What to do now, in this order

1. **Make Elastic Rally run against coredb** (needed for the large-scale tests this weekend):
   `esrally race --pipeline=benchmark-only --target-hosts=...`, track `geonames` in `--test-mode` first. Run it
   against a server built from `main`, not the published 0.1.0 image (that one fails on a missing `jvm` section
   which `main` already has); Rally 2.13.0 is at `~/.local/bin/esrally`. Fix only what Rally trips on —
   expected: the tasks API and possibly `_nodes/stats` fields. Then try `nyc_taxis`,
   `http_logs`, `pmc`, `nested`, `geopoint`, `dense_vector` in test mode; where a track needs a feature that is a
   project of its own (`grok`, `auto_date_histogram`, geo grids), record which operation fails instead of
   implementing it. Fix the three stale lines listed in `stopped-tasks.md` and add a "Rally" section to
   `compatibility.md`.
2. The merge-policy defect (segments and file descriptors grow under overwrite, see `stopped-tasks.md` 3a) —
   it is the one open reliability defect and it will distort a long Rally run.
3. Only if the allowance remains: the missing aggregations (branch `wip/missing-aggregations` is an unverified
   sketch, about 10-15% done), then the rest of `stopped-tasks.md`.

I have little usage allowance left. Be economical: no broad exploration, short tool output, no status messages
unless something is decided or finished, do not start work I did not list.

## Rules that apply to every change

* Quality over speed of delivery, no hacks: an unsupported option returns a clear error, never a silently wrong
  result. If you meet a weak implementation in old code on your way, fix it.
* A new feature must not slow existing requests. Measure before and after every change and report the numbers
  honestly, including regressions.
* Verification before each commit: `cargo fmt --all`; `cargo clippy -j 3 --workspace --all-targets -- -D warnings`;
  `cargo test -j 3 --workspace`; a comparison of the new behaviour with the reference Elasticsearch (same
  requests to both, diff of the normalized JSON, zero unexplained differences); the stand
  (`ES_URL=http://localhost:PORT ./bin/seed -size small`, then `./bin/difftest compare` from the parent folder —
  must stay 498 of 498); the speed measurement; an update of `docs/compatibility.md`.
* Speed measurement: build the previous commit in a git worktree with its own `CARGO_TARGET_DIR` and the new tree,
  both `--release`. Run the two binaries **one after another on the same data directory and port** and compare
  the sums of median request times; two servers on two data directories differ by about 1% from segment layout
  alone and gave false alarms. Run-to-run variance is about ±1.5%.
* Commit after each verified step and push to `main`; another session may push too, so `git fetch` first and commit
  only your own files. Commit messages say what and why and give the measured numbers.
* GitHub Actions run only by hand (`workflow_dispatch`); leave them that way.

## The machine

* 16 GB Mac mini that crashes under memory pressure: `-j 3` for debug builds, `-j 2` for release, never two cargo
  commands at once, start servers with `--memory-limit 2GB`, stop the reference ES before a release build or a
  seed. The disk fills up (a few GB free): delete data directories and build caches you create; check `df -h`
  before a seed, a release build or a Rally data download.
* Reference Elasticsearch: `docker start esref` (127.0.0.1:9201, image `esbench-es:9.5.7` with the analysis
  plugins, disk watermarks disabled); stop it when not needed. Do not touch containers you did not start.
* Run a server: `COREDB_DESTRUCTIVE_REQUIRES_NAME=false target/release/coredb-server --http-addr 127.0.0.1:9302
  --data-dir <dir> --memory-limit 2GB`.
* The scripts of the previous sessions (comparison harnesses, benchmarks) were in a session scratch directory and
  may be gone; `scripts/bench_knn.py` and `scripts/bench_nested.py` are in the repo. A harness is small: a file of
  request lines sent to both servers and a diff of the JSON with volatile keys removed.

## Decisions already made — do not reopen

* The `thai` analyzer keeps the three OpenJDK data files (GPLv2 + Classpath Exception) for exact results.
* Everything stays in one binary, no optional features.
* kNN search is exact (a scan), while the reference is approximate.
* Never enter or handle credentials or tokens; I set repository secrets myself.

## Delegation that worked

For a large feature, a subagent with a fresh context and a precise brief (goal, the list of what to verify against
the reference, hard constraints of the machine, "do not commit", the exact final report) did the work in about
half a million tokens; the main session then re-ran the checks and the benchmark itself before committing. Never
run two agents on the working tree at once.
