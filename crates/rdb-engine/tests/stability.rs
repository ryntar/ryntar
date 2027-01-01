//! Stability: directory locking, read failures, "disk full", memory budget, long-running cycle (soak),
//! stress of concurrent loading / queries / merges, edge cases of reference cross-checking.
mod common;
use common::*;
use rdb_common::mem::{MemoryBudget, Pool};
use rdb_common::Error;
use rdb_engine::agg::{AggArg, AggFunc, AggOut, AggSpec};
use rdb_engine::naive::NaiveTable;
use rdb_engine::query::{exec_agg, exec_topn, AggQuery, ExecCtx, TopNQuery};
use rdb_engine::schema::{col, TableSchema, Value};
use rdb_engine::table::{Table, TableOptions};
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::{Array, Batch, Expr, Pred};
use rdb_format::storage::{FaultyStorage, LocalFs, MemStorage, Storage};
use rdb_format::{BlockCache, ColType};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn opts(shards: u32) -> TableOptions {
    TableOptions {
        shards,
        block_rows: 256,
        max_segments_per_shard: 4,
        ..Default::default()
    }
}
fn batch(rows: &[Vec<Value>]) -> Batch {
    to_batch(&schema(), rows)
}
fn upsert(m: &mut HashMap<Vec<u8>, Vec<Value>>, rows: &[Vec<Value>]) {
    for r in rows {
        m.insert(r[0].as_bytes().unwrap().to_vec(), r.clone());
    }
}
fn sample_queries() -> (Vec<TopNQuery>, Vec<AggQuery>) {
    let mut t = Vec::new();
    for (i, p) in preds(5).into_iter().enumerate().filter(|(i, _)| i % 3 == 0) {
        let s = sorts();
        t.push(TopNQuery {
            filter: p,
            sort: s[i % s.len()].clone(),
            offset: 0,
            limit: 25,
            columns: vec![1, 2, 3, 4, 5],
        });
    }
    let aggs = vec![
        AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Star,
        },
        AggSpec {
            func: AggFunc::Stats,
            arg: AggArg::Col(3),
        },
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Col(5),
        },
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Expr(Expr::col(3).div(Expr::col(6))),
        },
    ];
    (
        t,
        vec![
            AggQuery {
                filter: Pred::All,
                group_by: vec![],
                aggs: aggs.clone(),
            },
            AggQuery {
                filter: Pred::Exists(3),
                group_by: vec![1],
                aggs,
            },
        ],
    )
}
fn check(table: &Table, model: &HashMap<Vec<u8>, Vec<Value>>, ctx: &str) {
    let naive = NaiveTable {
        schema: schema(),
        rows: model.values().cloned().collect(),
    };
    let (topn, aggs) = sample_queries();
    for (i, q) in topn.iter().enumerate() {
        assert_eq!(table.topn(q).unwrap(), naive.topn(q), "{ctx}: topn #{i} {:?}", q.filter);
    }
    for (i, q) in aggs.iter().enumerate() {
        assert_agg_eq(&table.agg(q).unwrap(), &naive.agg(q), &format!("{ctx}: agg #{i}"));
    }
}
fn tmp(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("rdb-stab-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}
fn open_fds() -> usize {
    std::fs::read_dir("/dev/fd").map(|d| d.count()).unwrap_or(0)
}

#[test]
fn second_writer_is_rejected_readers_are_not() {
    let dir = tmp("lock");
    let fs: Arc<dyn Storage> = Arc::new(LocalFs::with_options(&dir, false, false).unwrap());
    let ctx = ExecCtx::for_tests(2);
    let t = Table::create(
        fs.clone(),
        "t",
        schema(),
        opts(1),
        BlockCache::unbounded(1 << 20),
        ctx.clone(),
    )
    .unwrap();
    let rows = gen_rows(300, 1, "a-");
    t.write(&batch(&rows)).unwrap();
    // a second writing object (including from another process — the lock is file-based) is rejected
    let fs2: Arc<dyn Storage> = Arc::new(LocalFs::with_options(&dir, false, false).unwrap());
    let e = Table::open(fs2.clone(), "t", BlockCache::unbounded(1 << 20), ctx.clone())
        .err()
        .expect("a refusal was expected");
    assert!(
        matches!(e, Error::Unavailable(_)) && e.to_string().contains("locked"),
        "{e}"
    );
    // a reader opens, deletes nothing and cannot write
    let files = fs.list("t").unwrap();
    let txn = t.begin();
    txn.stage(&batch(&gen_rows(100, 2, "staged-"))).unwrap(); // prepared but unpublished files
    let ro = Table::open_read_only(fs2.clone(), "t", BlockCache::unbounded(1 << 20), ctx.clone()).unwrap();
    assert!(
        fs.list("t").unwrap().len() > files.len(),
        "the reader did not touch foreign prepared files"
    );
    assert_eq!(ro.snapshot().live_rows(), 300);
    assert!(ro.write(&batch(&rows)).unwrap_err().to_string().contains("read-only"));
    assert!(ro.delete(&Pred::All).is_err() && ro.compact(0, &[1, 2]).is_err());
    txn.commit().unwrap();
    drop(t);
    // after the writer is closed the directory can be opened for writing again
    let t = Table::open(fs2, "t", BlockCache::unbounded(1 << 20), ctx).unwrap();
    assert_eq!(t.snapshot().live_rows(), 400);
    drop(t);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Read errors, corrupted blocks and a slow disk under a live table: an error or a correct answer, never a panic
/// and never silently wrong data; once the failure disappears the table works without reopening.
#[test]
fn read_faults_give_errors_not_wrong_answers() {
    let mem = Arc::new(MemStorage::new());
    let faulty = Arc::new(FaultyStorage::new(mem.clone(), i64::MAX / 4));
    let ctx = ExecCtx::for_tests(4);
    let mut model = HashMap::new();
    let rows = gen_rows(4000, 3, "doc-");
    {
        let t = Table::create(
            faulty.clone(),
            "t",
            schema(),
            opts(2),
            BlockCache::unbounded(0),
            ctx.clone(),
        )
        .unwrap();
        t.write(&batch(&rows[..2500])).unwrap();
        t.write(&batch(&rows[2500..])).unwrap();
        upsert(&mut model, &rows);
    }
    let naive = NaiveTable {
        schema: schema(),
        rows: model.values().cloned().collect(),
    };
    let (topn, aggs) = sample_queries();
    // 1. I/O errors after N reads (block cache disabled so that every access goes to storage)
    let t = Table::open(faulty.clone(), "t", BlockCache::unbounded(0), ctx.clone()).unwrap();
    let (mut failed, mut ok) = (0, 0);
    for n in [0i64, 1, 2, 5, 9, 17, 40, 90, 200] {
        faulty.fail_reads_after(n);
        for q in &topn {
            match t.topn(q) {
                Ok(r) => {
                    assert_eq!(r, naive.topn(q));
                    ok += 1;
                }
                Err(e) => {
                    assert!(matches!(e, Error::Io { .. }), "{e}");
                    failed += 1;
                }
            }
        }
        faulty.fail_reads_after(-1);
        check(&t, &model, &format!("after a read failure (n={n}) the table works"));
    }
    assert!(failed > 20, "failures {failed}, successes {ok}");
    // 2. data corruption on read: every k-th read is corrupted
    let (mut corrupt, mut good) = (0, 0);
    // Rates from "every read" to "one read in thousands": a query here makes from a handful to a few hundred
    // reads, so the dense rates exercise detection and the sparse ones guarantee that queries untouched by a
    // corruption still return the exact answer (which reads are hit depends on thread interleaving).
    for k in [1i64, 2, 3, 7, 50, 997, 5003] {
        faulty.corrupt_every(k);
        for q in &topn {
            match t.topn(q) {
                Ok(r) => {
                    assert_eq!(r, naive.topn(q), "silently wrong answer under corruption (k={k})");
                    good += 1;
                }
                Err(e) => {
                    assert!(matches!(e, Error::Corrupt(_)), "{e}");
                    corrupt += 1;
                }
            }
        }
        for q in &aggs {
            match t.agg(q) {
                Ok(r) => assert_agg_eq(&r, &naive.agg(q), "aggregate under corruption"),
                Err(e) => assert!(matches!(e, Error::Corrupt(_)), "{e}"),
            }
        }
    }
    faulty.corrupt_every(0);
    assert!(
        corrupt > 20 && good > 0,
        "corruptions detected {corrupt}, correct answers {good}"
    );
    check(&t, &model, "after corruptions");
    // opening a table with corrupted reads is also an error, not a panic
    faulty.corrupt_every(1);
    assert!(Table::open_read_only(faulty.clone(), "t", BlockCache::unbounded(0), ctx.clone()).is_err());
    faulty.corrupt_every(0);
    // 3. slow disk: answers are correct
    faulty.set_read_delay(Duration::from_micros(300));
    check(&t, &model, "slow disk");
    faulty.set_read_delay(Duration::ZERO);
}

#[test]
fn disk_full_fails_cleanly_and_recovers() {
    let mem = Arc::new(MemStorage::new());
    let faulty = Arc::new(FaultyStorage::new(mem.clone(), i64::MAX / 4));
    let ctx = ExecCtx::for_tests(2);
    let t = Table::create(
        faulty.clone(),
        "t",
        schema(),
        opts(2),
        BlockCache::unbounded(8 << 20),
        ctx,
    )
    .unwrap();
    let mut model = HashMap::new();
    // (two segments in a shard, or there is nothing to merge)
    let rows = gen_rows(1500, 1, "a-");
    let txn = t.begin();
    txn.stage(&batch(&rows[..700])).unwrap();
    txn.stage(&batch(&rows[700..])).unwrap();
    txn.commit().unwrap();
    upsert(&mut model, &rows);
    let files = mem.list("t").unwrap();
    let more = gen_rows(3000, 2, "b-");
    for free in [0i64, 100, 5_000, 40_000, 150_000] {
        faulty.set_disk_full_mode(true, free);
        let e = t.write(&batch(&more)).unwrap_err();
        assert!(
            matches!(e, Error::Io { .. }) && e.to_string().contains("no space left"),
            "{e}"
        );
        assert_eq!(
            mem.list("t").unwrap(),
            files,
            "with {free} bytes free, partially written files remained"
        );
        assert_eq!(t.version(), 2);
        check(&t, &model, "after \"disk full\"");
        // merge and delete on a full disk also fail with an error, without harm
        if free < 5_000 {
            assert!(t.delete(&Pred::Eq(1, Value::str("alpha"))).is_err());
            let e = t.compact_all().unwrap_err();
            assert!(e.to_string().contains("no space left"), "{e}");
            assert_eq!(t.version(), 2);
            assert_eq!(mem.list("t").unwrap(), files);
        }
    }
    // space has appeared — the same load succeeds
    faulty.set_disk_full_mode(true, i64::MAX / 4);
    t.write(&batch(&more)).unwrap();
    upsert(&mut model, &more);
    check(&t, &model, "after space was freed");
}

/// Ends the threads that run until then, also when an assertion fails: their scope waits for them.
struct Stop<'a>(&'a AtomicBool);
impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Memory budget: the tracker never exceeds the limit in any scenario; on shortage — a MemoryExceeded error.
#[test]
fn memory_budget_is_never_exceeded() {
    let limit = 24 << 20;
    let budget = MemoryBudget::new(limit, 6 << 20, 6 << 20, 16 << 20);
    let ctx = ExecCtx::new(4, budget.clone(), 1_000_000, false).unwrap();
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let cache = BlockCache::new(6 << 20, budget.clone());
    let t = Table::create(
        st,
        "t",
        schema(),
        TableOptions {
            shards: 2,
            block_rows: 1024,
            ..Default::default()
        },
        cache,
        ctx.clone(),
    )
    .unwrap();
    let stop = AtomicBool::new(false);
    let peak = AtomicUsize::new(0);
    let (mut ok, mut rejected) = (0, 0);
    rdb_common::thread::scope(|s| {
        let _stop = Stop(&stop);
        s.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                peak.fetch_max(budget.used(), Ordering::Relaxed);
                assert!(budget.pool_used(Pool::Cache) <= budget.pool_quota(Pool::Cache));
                std::thread::yield_now();
            }
        });
        let mut note = |r: Result<(), Error>| match r {
            Ok(()) => ok += 1,
            Err(e) => {
                assert!(
                    matches!(e, Error::MemoryExceeded { .. }),
                    "a budget error was expected, got: {e}"
                );
                rejected += 1;
            }
        };
        // loading in batches from small to ones certain not to fit into the ingest quota
        for (i, n) in [2_000usize, 8_000, 20_000, 60_000, 150_000, 5_000]
            .into_iter()
            .enumerate()
        {
            note(
                t.write(&batch(&gen_rows(n, 10 + i as u64, &format!("m{i}-"))))
                    .map(|_| ()),
            );
        }
        let (topn, aggs) = sample_queries();
        for round in 0..3 {
            for q in &topn {
                // large pages and heavy sorts, including a query certain to be too large
                let mut q = q.clone();
                q.limit = [50, 5_000, 2_000_000][round];
                note(t.topn(&q).map(|_| ()));
            }
            for q in &aggs {
                note(t.agg(q).map(|_| ()));
            }
            // grouping with a large number of groups (by the unique document key)
            note(
                t.agg(&AggQuery {
                    filter: Pred::All,
                    group_by: vec![0, 9],
                    aggs: vec![AggSpec {
                        func: AggFunc::CountDistinct,
                        arg: AggArg::Col(2),
                    }],
                })
                .map(|_| ()),
            );
        }
        note(t.compact_all().map(|_| ()));
        stop.store(true, Ordering::Relaxed);
    });
    let peak = peak.load(Ordering::Relaxed);
    assert!(peak <= limit, "peak tracked memory {peak} > limit {limit}");
    assert!(
        ok > 10 && rejected > 3,
        "successes {ok}, rejected for memory {rejected}"
    );
    assert_eq!(budget.pool_used(Pool::Query), 0, "query memory returned");
    assert_eq!(budget.pool_used(Pool::Ingest), 0, "ingest memory returned");
    drop(t);
    assert_eq!(
        budget.used(),
        0,
        "after the table is closed the tracker returns to zero"
    );
}

/// Long cycle: load → publish → queries → deletes → merges → cleanup of old versions.
/// Tracked memory, file count and open descriptors reach a plateau; at the end the tracker = 0.
/// 300 cycles by default; `RDB_SOAK_CYCLES=5000` — a long run.
#[test]
fn soak_resources_reach_plateau() {
    let cycles: usize = std::env::var("RDB_SOAK_CYCLES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let dir = tmp("soak");
    let fs: Arc<dyn Storage> = Arc::new(LocalFs::with_options(&dir, false, false).unwrap());
    let budget = MemoryBudget::new(256 << 20, 4 << 20, 64 << 20, 64 << 20);
    let ctx = ExecCtx::new(4, budget.clone(), 1_000_000, false).unwrap();
    let cache = BlockCache::new(4 << 20, budget.clone());
    let fds_start = open_fds();
    let t = Table::create(fs.clone(), "t", schema(), opts(2), cache, ctx).unwrap();
    let mut model: HashMap<Vec<u8>, Vec<Value>> = HashMap::new();
    let (topn, aggs) = sample_queries();
    let mut samples: Vec<(usize, usize, usize, u64)> = Vec::new(); // (files, descriptors, tracked memory, rows)
    let mut held = Vec::new();
    // at least 8 measurement points for any number of cycles (fewer cycles under sanitizers)
    let sample_every = (cycles / 12).max(1);
    for c in 0..cycles {
        // data as a "sliding window": new keys arrive, old ones are deleted — table size is stable
        let rows = gen_rows(200, 1000 + c as u64, &format!("w{:05}-", c));
        t.write(&batch(&rows)).unwrap();
        upsert(&mut model, &rows);
        if c >= 10 {
            let old = format!("w{:05}-", c - 10);
            let hi = format!("w{:05}.", c - 10);
            let pred = Pred::range(0, Some((Value::str(&old), true)), Some((Value::str(&hi), false)));
            t.delete(&pred).unwrap();
            model.retain(|k, _| !k.starts_with(old.as_bytes()));
        }
        // readers holding old versions for several cycles
        if c % 7 == 0 {
            held.push((c, t.snapshot()));
        }
        held.retain(|(at, _)| c - at < 5);
        let q = &topn[c % topn.len()];
        t.topn(q).unwrap();
        t.agg(&aggs[c % aggs.len()]).unwrap();
        t.maybe_compact().unwrap();
        t.gc();
        if c % sample_every == sample_every - 1 {
            check(&t, &model, &format!("cycle {c}"));
            samples.push((
                fs.list("t").unwrap().len(),
                open_fds(),
                budget.used(),
                t.snapshot().live_rows(),
            ));
        }
    }
    held.clear();
    t.gc();
    let n = samples.len();
    assert!(n >= 8);
    let (first, second) = samples.split_at(n / 2);
    let max =
        |s: &[(usize, usize, usize, u64)], f: fn(&(usize, usize, usize, u64)) -> usize| s.iter().map(f).max().unwrap();
    // plateau: the second half of the run does not exceed the first by more than noise
    assert!(
        max(second, |x| x.0) <= max(first, |x| x.0) + 4,
        "file count is growing: {samples:?}"
    );
    assert!(
        max(second, |x| x.1) <= max(first, |x| x.1) + 4,
        "open descriptor count is growing: {samples:?}"
    );
    assert!(
        max(second, |x| x.2) <= max(first, |x| x.2) * 11 / 10 + (64 << 10),
        "tracked memory is growing: {samples:?}"
    );
    assert!(
        samples.iter().all(|x| x.3 == samples[n - 1].3 || x.3 <= 2000 + 200),
        "{samples:?}"
    );
    // on disk — only the current version
    let snap = t.snapshot();
    let expected = 3 + snap
        .shards
        .iter()
        .flatten()
        .map(|s| {
            1 + s
                .manifest
                .segments
                .iter()
                .map(|e| 1 + e.deletes.is_some() as usize)
                .sum::<usize>()
        })
        .sum::<usize>();
    assert_eq!(
        fs.list("t").unwrap().len(),
        expected,
        "extra files after {cycles} cycles"
    );
    assert!(!fs.list("t").unwrap().iter().any(|f| f.ends_with(".tmp")));
    drop(snap);
    drop(t);
    assert_eq!(budget.used(), 0, "memory tracker returned to zero");
    drop(fs);
    assert!(
        open_fds() <= fds_start + 2,
        "descriptors not closed: was {fds_start}, now {}",
        open_fds()
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Stress: concurrent loaders, readers, deletes and background merges; each reader checks
/// consistency within its snapshot, the result is cross-checked against the model.
#[test]
fn concurrent_load_query_merge_delete() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let t = Table::create(
        st,
        "t",
        schema(),
        opts(3),
        BlockCache::unbounded(32 << 20),
        ExecCtx::for_tests(4),
    )
    .unwrap();
    let rounds: usize = std::env::var("RDB_STRESS_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(25);
    let stop = AtomicBool::new(false);
    let merger = t.spawn_merger(Duration::from_millis(3));
    let loaded: Vec<Vec<Vec<Value>>> = rdb_common::thread::scope(|s| {
        let _stop = Stop(&stop);
        let loaders: Vec<_> = (0..3u64)
            .map(|l| {
                let t = &t;
                s.spawn(move || {
                    let mut all = Vec::new();
                    for r in 0..rounds as u64 {
                        // 60 of the round's 150 rows are updates: their keys are of the last rows of the round before
                        let mut rows = gen_rows(150, l * 1000 + r, &format!("L{l}r{r:03}-"));
                        if r > 0 {
                            for (row, p) in rows.iter_mut().zip(&all[all.len() - 60..]) {
                                let p: &Vec<Value> = p;
                                row[0] = p[0].clone();
                            }
                        }
                        t.write(&batch(&rows)).unwrap();
                        all.extend(rows);
                    }
                    all
                })
            })
            .collect();
        for _ in 0..3 {
            let (t, stop) = (&t, &stop);
            s.spawn(move || {
                let q = TopNQuery {
                    filter: Pred::Exists(3),
                    sort: SortSpec {
                        by: SortBy::Col(3),
                        desc: true,
                        nulls_first: false,
                    },
                    offset: 0,
                    limit: 30,
                    columns: vec![4],
                };
                let count = AggQuery {
                    filter: Pred::Exists(3),
                    group_by: vec![1],
                    aggs: vec![AggSpec {
                        func: AggFunc::Count,
                        arg: AggArg::Star,
                    }],
                };
                while !stop.load(Ordering::Relaxed) {
                    // one snapshot — consistent answers: total top-N = sum of group counts; page order is correct
                    let snap = t.snapshot();
                    let segs = snap.segments(None).unwrap();
                    let a = exec_topn(t.ctx(), t.schema(), &segs, &q).unwrap();
                    let b = exec_agg(t.ctx(), t.schema(), &segs, &count).unwrap();
                    let sum: u64 = b
                        .groups
                        .iter()
                        .map(|g| if let AggOut::Count(c) = g.1[0] { c } else { 0 })
                        .sum();
                    assert_eq!(a.total, sum, "version {}", snap.version());
                    assert_eq!(a.total, b.total);
                    for w in a.rows.windows(2) {
                        let (x, y) = (w[0].sort_value.as_f64().unwrap(), w[1].sort_value.as_f64().unwrap());
                        assert!(x > y || (x == y && w[0].key < w[1].key), "page order violated");
                    }
                }
            });
        }
        {
            let (t, stop) = (&t, &stop);
            s.spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    t.delete(&Pred::Eq(2, Value::str("owner-013"))).unwrap();
                    t.gc();
                    std::thread::sleep(Duration::from_millis(2));
                }
            });
        }
        let out = loaders.into_iter().map(|h| h.join().unwrap()).collect();
        stop.store(true, Ordering::Relaxed);
        out
    });
    drop(merger);
    t.delete(&Pred::Eq(2, Value::str("owner-013"))).unwrap();
    let mut model = HashMap::new();
    for rows in &loaded {
        upsert(&mut model, rows); // loaders' keys do not overlap, order is preserved within a loader
    }
    assert_eq!(model.len(), 3 * (150 + (rounds - 1) * 90), "each round updates 60 rows");
    model.retain(|_, r| r[2] != Value::str("owner-013"));
    assert_eq!(t.snapshot().live_rows(), model.len() as u64);
    check(&t, &model, "stress test result");
    t.compact_all().unwrap();
    check(&t, &model, "after full merge");
}

/// Cross-check edge cases: empty table, one row, only null, 5000 columns.
#[test]
fn edge_shapes_match_naive() {
    let ctx = ExecCtx::for_tests(4);
    let (topn, aggs) = sample_queries();
    let mut only_nulls = gen_rows(300, 9, "null-");
    only_nulls.iter_mut().for_each(|r| r[1..].fill(Value::Null));
    for (label, rows) in [
        ("empty table", vec![]),
        ("one row", gen_rows(1, 7, "one-")),
        ("two rows", gen_rows(2, 8, "two-")),
        ("only nulls beside the key", only_nulls),
    ] {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let t = Table::create(st, "t", schema(), opts(2), BlockCache::unbounded(1 << 20), ctx.clone()).unwrap();
        if !rows.is_empty() {
            t.write(&batch(&rows)).unwrap();
        }
        let naive = NaiveTable {
            schema: schema(),
            rows: rows.clone(),
        };
        for q in &topn {
            assert_eq!(t.topn(q).unwrap(), naive.topn(q), "{label}: {:?}", q.filter);
        }
        for q in &aggs {
            assert_agg_eq(&t.agg(q).unwrap(), &naive.agg(q), label);
        }
        assert!(t.get(b"missing").unwrap().is_none());
        assert_eq!(t.compact_all().unwrap(), 0);
    }
    // 5000 numeric columns: values with NaN, infinities, null and sum overflow
    let ncols = 5000u32;
    let mut cols = vec![col(0, "k", ColType::Keyword)];
    cols.extend((1..=ncols).map(|i| col(i, &format!("c{i}"), ColType::F64)));
    let schema = TableSchema::new(cols, 0, vec![]).unwrap();
    let nrows = 120usize;
    let value = |r: usize, c: u32| -> Value {
        let h = rdb_common::hash::hash_u64((r as u64) << 20 | c as u64);
        match h % 40 {
            0 => Value::Null,
            1 => Value::F64(f64::NAN),
            2 => Value::F64(f64::INFINITY),
            3 => Value::F64(1e308),
            4 => Value::F64(0.0),
            _ => Value::F64((h % 20_001) as f64 / 100.0 - 100.0),
        }
    };
    let rows: Vec<Vec<Value>> = (0..nrows)
        .map(|r| {
            std::iter::once(Value::Str(format!("r{r:04}").into_bytes()))
                .chain((1..=ncols).map(|c| value(r, c)))
                .collect()
        })
        .collect();
    let mut b = Batch::new(nrows);
    for (ci, def) in schema.columns.iter().enumerate() {
        let vals: Vec<Value> = rows.iter().map(|r| r[ci].clone()).collect();
        b = b.with(def.id, Array::from_values(&vals).unwrap());
    }
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let t = Table::create(
        st,
        "wide",
        schema.clone(),
        TableOptions {
            shards: 2,
            block_rows: 64,
            ..Default::default()
        },
        BlockCache::unbounded(64 << 20),
        ctx,
    )
    .unwrap();
    t.write(&b).unwrap();
    let naive = NaiveTable {
        schema,
        rows: rows.clone(),
    };
    // expression over all 5000 columns: sum of ratios of adjacent columns (division by zero → null → 0)
    // The sum tree is balanced (depth ~12): the reference `eval_scalar` is recursive and on a chain
    // of 2500 terms overflows the stack under AddressSanitizer. Deep chains in the engine itself are checked by
    // the test `very_deep_expression_does_not_overflow_the_stack`.
    let mut terms: Vec<Expr> = (0..ncols / 2)
        .map(|p| Expr::col(2 * p + 1).div(Expr::col(2 * p + 2)).coalesce(Expr::lit(0.0)))
        .collect();
    while terms.len() > 1 {
        let mut next = Vec::with_capacity(terms.len() / 2 + 1);
        let mut it = terms.into_iter();
        while let Some(a) = it.next() {
            next.push(match it.next() {
                Some(b) => a.add(b),
                None => a,
            });
        }
        terms = next;
    }
    let e = terms.pop().unwrap();
    let q = AggQuery {
        filter: Pred::All,
        group_by: vec![],
        aggs: vec![
            AggSpec {
                func: AggFunc::Stats,
                arg: AggArg::Expr(e.clone()),
            },
            AggSpec {
                func: AggFunc::Sum,
                arg: AggArg::Col(77),
            },
            AggSpec {
                func: AggFunc::Max,
                arg: AggArg::Col(4999),
            },
        ],
    };
    assert_agg_eq(
        &t.agg(&q).unwrap(),
        &naive.agg(&q),
        "5000 columns: expression aggregate",
    );
    let q = TopNQuery {
        filter: Pred::range(10, Some((Value::F64(-50.0), true)), None),
        sort: SortSpec {
            by: SortBy::Expr(e),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 10,
        columns: (1..=ncols).collect(),
    };
    assert_eq!(
        t.topn(&q).unwrap(),
        naive.topn(&q),
        "5000 columns: sort by expression and whole rows"
    );
    assert_eq!(t.get(b"r0042").unwrap().unwrap(), rows[42], "5000 columns: whole row");
}
