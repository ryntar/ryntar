//! Table: atomic publication, idempotent loading, deletes, merges, crash recovery, sharding.
mod common;
use common::*;
use rdb_common::hash::hash_u64;
use rdb_common::mem::MemoryBudget;
use rdb_common::Error;
use rdb_engine::agg::{AggArg, AggFunc, AggSpec};
use rdb_engine::naive::NaiveTable;
use rdb_engine::query::{AggQuery, ExecCtx, TopNQuery};
use rdb_engine::schema::{col, TableSchema, Value};
use rdb_engine::table::{route, Table, TableOptions};
use rdb_engine::text::Utf8Policy;
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::{Array, Batch, Expr, Pred};
use rdb_format::storage::{FaultyStorage, LocalFs, MemStorage, Storage, StorageWrite};
use rdb_format::{BlockCache, ColType, StrVec};
use std::collections::HashMap;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};

fn opts(shards: u32) -> TableOptions {
    TableOptions {
        shards,
        block_rows: 256,
        max_segments_per_shard: 4,
        ..Default::default()
    }
}

fn new_table(st: Arc<dyn Storage>, shards: u32) -> Arc<Table> {
    Table::create(
        st,
        "t",
        schema(),
        opts(shards),
        BlockCache::unbounded(64 << 20),
        ExecCtx::for_tests(4),
    )
    .unwrap()
}

fn reopen(st: Arc<dyn Storage>) -> Arc<Table> {
    Table::open(st, "t", BlockCache::unbounded(64 << 20), ExecCtx::for_tests(4)).unwrap()
}

/// Table model: document key → row (reloading replaces the row).
#[derive(Default, Clone)]
struct Model {
    rows: HashMap<Vec<u8>, Vec<Value>>,
}
impl Model {
    fn upsert(&mut self, rows: &[Vec<Value>]) {
        for r in rows {
            self.rows.insert(r[0].as_bytes().unwrap().to_vec(), r.clone());
        }
    }
    fn naive(&self) -> NaiveTable {
        NaiveTable {
            schema: schema(),
            rows: self.rows.values().cloned().collect(),
        }
    }
}

fn queries() -> (Vec<TopNQuery>, Vec<AggQuery>) {
    let mut t = Vec::new();
    for (i, p) in preds(2).into_iter().enumerate() {
        let s = sorts();
        t.push(TopNQuery {
            filter: p,
            sort: s[i % s.len()].clone(),
            offset: i % 7,
            limit: 40,
            columns: vec![1, 2, 3, 4, 5, 7, 9],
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
            func: AggFunc::Max,
            arg: AggArg::Col(4),
        },
        AggSpec {
            func: AggFunc::CountDistinct,
            arg: AggArg::Col(2),
        },
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Expr(Expr::col(3).div(Expr::col(6))),
        },
    ];
    let a = vec![
        AggQuery {
            filter: Pred::All,
            group_by: vec![],
            aggs: aggs.clone(),
        },
        AggQuery {
            filter: Pred::All,
            group_by: vec![1],
            aggs: aggs.clone(),
        },
        AggQuery {
            filter: Pred::Exists(3),
            group_by: vec![1, 2],
            aggs,
        },
    ];
    (t, a)
}

/// The table answers the same as the naive model.
fn check(table: &Table, model: &Model, ctx: &str) {
    let naive = model.naive();
    let snap = table.snapshot();
    assert_eq!(snap.live_rows(), model.rows.len() as u64, "{ctx}: live row count");
    let (topn, aggs) = queries();
    for (i, q) in topn.iter().enumerate() {
        assert_eq!(table.topn(q).unwrap(), naive.topn(q), "{ctx}: topn #{i} {:?}", q.filter);
    }
    for (i, q) in aggs.iter().enumerate() {
        assert_agg_eq(&table.agg(q).unwrap(), &naive.agg(q), &format!("{ctx}: agg #{i}"));
    }
}

fn batch(rows: &[Vec<Value>]) -> Batch {
    to_batch(&schema(), rows)
}

#[test]
fn atomic_publish_idempotent_load_and_updates() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st.clone(), 3);
    let mut model = Model::default();
    assert_eq!(table.version(), 1);
    check(&table, &model, "empty table");

    let rows = gen_rows(3000, 1, "doc-");
    let v = table.write(&batch(&rows)).unwrap();
    assert_eq!(v, 2);
    model.upsert(&rows);
    check(&table, &model, "first load");

    // a reader with an old snapshot sees the previous version in full
    let old = table.snapshot();
    // reloading the same batch duplicates nothing
    table.write(&batch(&rows)).unwrap();
    check(&table, &model, "reload (idempotency)");
    assert_eq!(old.version(), 2);
    assert_eq!(old.live_rows(), model.rows.len() as u64);

    // update: the same keys, different values + new rows, in several batches within one transaction
    let mut upd = gen_rows(1500, 2, "doc-");
    for (i, r) in upd.iter_mut().enumerate().take(700) {
        r[0] = rows[i * 3][0].clone(); // existing key
    }
    let more = gen_rows(800, 3, "new-");
    let before = table.version();
    let txn = table.begin();
    txn.stage(&batch(&upd[..900])).unwrap();
    txn.stage(&batch(&upd[900..])).unwrap();
    // before commit readers see nothing
    assert_eq!(table.version(), before);
    assert_eq!(table.snapshot().live_rows(), model.rows.len() as u64);
    txn.stage(&batch(&more)).unwrap();
    let v = txn.commit().unwrap();
    assert_eq!(v, before + 1, "three batches — one version");
    model.upsert(&upd);
    model.upsert(&more);
    check(&table, &model, "update + new rows in one transaction");

    // duplicate keys within a single batch: the last row wins
    let mut dup = gen_rows(50, 4, "dup-");
    let key = dup[0][0].clone();
    for r in dup.iter_mut().take(10) {
        r[0] = key.clone();
    }
    table.write(&batch(&dup)).unwrap();
    model.upsert(&dup);
    check(&table, &model, "duplicates within a batch");

    // a cancelled transaction leaves no traces
    let files = st.list("t").unwrap().len();
    let txn = table.begin();
    txn.stage(&batch(&gen_rows(500, 9, "abort-"))).unwrap();
    assert!(st.list("t").unwrap().len() > files);
    drop(txn);
    assert_eq!(
        st.list("t").unwrap().len(),
        files,
        "files of the cancelled load are deleted"
    );
    check(&table, &model, "after cancel");

    // reopening reads the same version
    let v = table.version();
    drop(table);
    let table = reopen(st);
    assert_eq!(table.version(), v);
    check(&table, &model, "after reopen");
    assert!(table.get(key.as_bytes().unwrap()).unwrap().is_some());
    assert!(table.get(b"no-such-key").unwrap().is_none());
    let got = table.get(key.as_bytes().unwrap()).unwrap().unwrap();
    assert_eq!(got, model.rows[key.as_bytes().unwrap()], "whole document");
}

#[test]
fn parallel_loading_from_several_threads() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st, 4);
    let parts: Vec<Vec<Vec<Value>>> = (0..8).map(|i| gen_rows(700, 100 + i, &format!("p{i}-"))).collect();
    let txn = table.begin();
    rdb_common::thread::scope(|s| {
        for p in &parts {
            let txn = &txn;
            s.spawn(move || txn.stage(&batch(p)).unwrap());
        }
    });
    txn.commit().unwrap();
    let mut model = Model::default();
    parts.iter().for_each(|p| model.upsert(p));
    assert_eq!(table.version(), 2);
    check(&table, &model, "concurrent load");
}

#[test]
fn deletes_and_compaction() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st.clone(), 2);
    let mut model = Model::default();
    for i in 0..7 {
        let rows = gen_rows(400, 20 + i, &format!("b{i}-"));
        table.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    assert_eq!(table.snapshot().segment_count(), 14);

    // delete by predicate
    let pred = Pred::Eq(1, Value::str("beta"));
    let n = table.delete(&pred).unwrap();
    let naive = model.naive();
    let expect = naive.rows.iter().filter(|r| naive.matches(r, &pred)).count() as u64;
    assert_eq!(n, expect);
    model.rows.retain(|_, r| r[1] != Value::str("beta"));
    check(&table, &model, "after delete");
    assert_eq!(table.delete(&pred).unwrap(), 0, "repeated delete changes nothing");

    // a reader holds a snapshot while a merge runs
    let snap = table.snapshot();
    let before_files = st.list("t").unwrap().len();
    assert_eq!(table.maybe_compact().unwrap(), 2);
    assert!(table.snapshot().segment_count() < 14);
    check(&table, &model, "after partial merge");
    // the old snapshot is still readable: its segments are not deleted while it is alive
    let q = TopNQuery {
        filter: Pred::All,
        sort: SortSpec {
            by: SortBy::Col(4),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 20,
        columns: vec![3],
    };
    let via_old = rdb_engine::query::exec_topn(table.ctx(), table.schema(), &snap.segments(None).unwrap(), &q).unwrap();
    assert_eq!(via_old, model.naive().topn(&q));
    drop(snap);
    assert!(
        table.gc() > 0,
        "after the snapshot is released old segments are deleted"
    );

    assert_eq!(table.compact_all().unwrap(), 2);
    assert_eq!(table.snapshot().segment_count(), 2, "one segment per shard");
    check(&table, &model, "after full merge");
    table.gc();
    // on disk only what the current version references: CURRENT + table manifest + (manifest + segment) × 2
    let files = st.list("t").unwrap();
    assert_eq!(files.len(), 6, "{files:?} (before the merge there were {before_files})");
    // deleted rows are physically dropped
    assert_eq!(
        table
            .snapshot()
            .shards
            .iter()
            .flatten()
            .flat_map(|s| s.manifest.segments.iter())
            .map(|e| e.rows)
            .sum::<u64>(),
        model.rows.len() as u64
    );

    // deleting all rows removes segments from the manifest
    table.delete(&Pred::All).unwrap();
    model.rows.clear();
    assert_eq!(table.snapshot().segment_count(), 0);
    check(&table, &model, "after deleting everything");
    let rows = gen_rows(100, 77, "again-");
    table.write(&batch(&rows)).unwrap();
    model.upsert(&rows);
    check(&table, &model, "load after deleting everything");
}

/// A storage where the next file to be created waits, once the gate is shut: it says that it is there, and goes on when
/// it is told to.
struct Gate {
    inner: MemStorage,
    shut: Mutex<Option<(Sender<()>, Receiver<()>)>>,
}

impl Storage for Gate {
    fn create(&self, path: &str) -> rdb_common::Result<Box<dyn StorageWrite>> {
        let shut = self.shut.lock().unwrap().take();
        if let Some((there, go)) = shut {
            there.send(()).unwrap();
            go.recv().unwrap();
        }
        self.inner.create(path)
    }
    fn read_at(&self, path: &str, offset: u64, len: usize) -> rdb_common::Result<Vec<u8>> {
        self.inner.read_at(path, offset, len)
    }
    fn size(&self, path: &str) -> rdb_common::Result<u64> {
        self.inner.size(path)
    }
    fn exists(&self, path: &str) -> rdb_common::Result<bool> {
        self.inner.exists(path)
    }
    fn rename(&self, from: &str, to: &str) -> rdb_common::Result<()> {
        self.inner.rename(from, to)
    }
    fn delete(&self, path: &str) -> rdb_common::Result<()> {
        self.inner.delete(path)
    }
    fn list(&self, dir: &str) -> rdb_common::Result<Vec<String>> {
        self.inner.list(dir)
    }
}

#[test]
fn merge_concurrent_with_deletes_and_writes() {
    let st = Arc::new(Gate {
        inner: MemStorage::new(),
        shut: Mutex::default(),
    });
    let table = new_table(st.clone(), 1);
    let mut model = Model::default();
    for i in 0..5 {
        let rows = gen_rows(600, 40 + i, &format!("m{i}-"));
        table.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    let ids: Vec<u64> = table.snapshot().shards[0]
        .as_ref()
        .unwrap()
        .manifest
        .segments
        .iter()
        .map(|e| e.id)
        .collect();
    let (there, begun) = channel();
    let (go, gate) = channel();
    *st.shut.lock().unwrap() = Some((there, gate));
    rdb_common::thread::scope(|s| {
        let t = &table;
        let h = s.spawn(move || t.compact(0, &ids).unwrap());
        // (it has read what it merges, and writes nothing yet)
        begun.recv().unwrap();
        // while the merge runs: delete by predicate and update of existing keys
        t.delete(&Pred::Eq(1, Value::str("alpha"))).unwrap();
        let mut upd = gen_rows(300, 555, "m1-");
        let existing: Vec<Value> = model
            .rows
            .values()
            .filter(|r| r[1] != Value::str("alpha"))
            .take(300)
            .map(|r| r[0].clone())
            .collect();
        for (r, k) in upd.iter_mut().zip(existing) {
            r[0] = k;
        }
        t.write(&batch(&upd)).unwrap();
        model.rows.retain(|_, r| r[1] != Value::str("alpha"));
        model.upsert(&upd);
        go.send(()).unwrap();
        assert!(h.join().unwrap(), "the merge took place");
    });
    check(&table, &model, "merge concurrent with deletes and updates");
}

#[test]
fn background_merger_reduces_segments() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st, 1);
    let mut model = Model::default();
    let merger = table.spawn_merger(std::time::Duration::from_millis(10));
    for i in 0..12 {
        let rows = gen_rows(200, 300 + i, &format!("bg{i}-"));
        table.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while table.snapshot().segment_count() > 4 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    drop(merger);
    assert!(
        table.snapshot().segment_count() <= 4,
        "{} segments remained",
        table.snapshot().segment_count()
    );
    check(&table, &model, "after background merge");
}

/// Write interrupted at a random point: after reopening either the old version in full or the new one
/// in full is visible, and there is no garbage on disk.
#[test]
fn crash_at_random_point_leaves_no_trace() {
    let base_rows = gen_rows(1200, 5, "base-");
    let new_rows = {
        let mut r = gen_rows(900, 6, "new-");
        for (i, row) in r.iter_mut().enumerate().take(300) {
            row[0] = base_rows[i * 2][0].clone(); // some rows are updates
        }
        r
    };
    // how many "write units" (bytes + operations) a successful operation spends — crash points cover all of it
    let measure = |op: &dyn Fn(&Table)| -> u64 {
        let mem = Arc::new(MemStorage::new());
        {
            let t = new_table(mem.clone(), 2);
            t.write(&batch(&base_rows[..600])).unwrap();
            t.write(&batch(&base_rows[600..])).unwrap();
        }
        let big = 1i64 << 40;
        let counting = Arc::new(FaultyStorage::new(mem, big));
        let t = Table::open(
            counting.clone(),
            "t",
            BlockCache::unbounded(16 << 20),
            ExecCtx::for_tests(2),
        )
        .unwrap();
        op(&t);
        (big - counting.remaining()) as u64
    };
    type Op = (
        &'static str,
        Box<dyn Fn(&Table) -> rdb_common::Result<()>>,
        Box<dyn Fn(&mut Model)>,
    );
    let nr = new_rows.clone();
    let nr2 = new_rows.clone();
    let ops: Vec<Op> = vec![
        (
            "load",
            Box::new(move |t: &Table| t.write(&batch(&nr)).map(|_| ())),
            Box::new(move |m: &mut Model| m.upsert(&nr2)),
        ),
        (
            "delete",
            Box::new(|t: &Table| t.delete(&Pred::Eq(1, Value::str("alpha"))).map(|_| ())),
            Box::new(|m: &mut Model| m.rows.retain(|_, r| r[1] != Value::str("alpha"))),
        ),
        (
            "merge",
            Box::new(|t: &Table| t.compact_all().map(|_| ())),
            Box::new(|_m: &mut Model| {}),
        ),
    ];
    let (mut crashed, mut completed) = (0, 0);
    for (name, op, apply) in &ops {
        let total = measure(&|t| op(t).unwrap());
        for it in 0..40u64 {
            let mem = Arc::new(MemStorage::new());
            let mut model = Model::default();
            {
                let t = new_table(mem.clone(), 2);
                t.write(&batch(&base_rows[..600])).unwrap();
                t.write(&batch(&base_rows[600..])).unwrap();
                model.upsert(&base_rows);
            }
            let clean_files = {
                reopen(mem.clone());
                mem.list("t").unwrap()
            };
            // crash point: a random number of written bytes, including the earliest and the latest
            let budget = match it {
                0 => 0,
                1 => 1,
                2 => total as i64 - 1,
                3 => total as i64,
                _ => (hash_u64(it * 7919 + total) % total) as i64,
            };
            let faulty = Arc::new(FaultyStorage::new(mem.clone(), budget));
            let result = {
                let t = Table::open(
                    faulty.clone(),
                    "t",
                    BlockCache::unbounded(16 << 20),
                    ExecCtx::for_tests(2),
                )
                .unwrap();
                op(&t)
            };
            // "process restart": reopen the table on a healthy storage
            let t = reopen(mem.clone());
            match result {
                Ok(()) => {
                    // Ok means the version was published; a failure could have happened later, while cleaning old files —
                    // then recovery removes the garbage (checked below)
                    apply(&mut model);
                    completed += 1;
                }
                Err(e) => {
                    assert!(matches!(e, Error::Injected(_)), "{name}: unexpected error {e}");
                    crashed += 1;
                    if t.version() == 3 {
                        // commit point not passed: the previous version is visible, no garbage
                        assert_eq!(
                            mem.list("t").unwrap(),
                            clean_files,
                            "{name}, crash at {budget} bytes: garbage remained"
                        );
                    } else {
                        // the failure happened after atomic publication (during cleanup) — the version is new in full
                        apply(&mut model);
                    }
                }
            }
            check(&t, &model, &format!("{name}, crash at {budget} of ~{total} bytes"));
            // after recovery on disk there are exactly the files the current version references
            let files = mem.list("t").unwrap();
            let snap = t.snapshot();
            let expected = 2 + snap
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
            assert_eq!(files.len(), expected, "{name}, crash at {budget}: {files:?}");
            assert!(!files.iter().any(|f| f.ends_with(".tmp")));
        }
    }
    assert!(
        crashed >= 100 && completed >= 3,
        "crashes {crashed}, successes {completed}"
    );
}

#[test]
fn crash_recovery_on_local_disk() {
    let dir = std::env::temp_dir().join(format!("rdb-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let fs: Arc<dyn Storage> = Arc::new(LocalFs::with_options(&dir, false, false).unwrap());
    let rows = gen_rows(800, 8, "d-");
    let mut model = Model::default();
    {
        let t = new_table(fs.clone(), 2);
        t.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    let files_before = fs.list("t").unwrap();
    for budget in [50_000i64, 5_000, 300] {
        let faulty: Arc<dyn Storage> = Arc::new(FaultyStorage::new(fs.clone(), budget));
        let t = Table::open(faulty, "t", BlockCache::unbounded(16 << 20), ExecCtx::for_tests(2)).unwrap();
        assert!(t.write(&batch(&gen_rows(2000, 9, "x-"))).is_err());
        drop(t);
        assert!(fs.list("t").unwrap().len() >= files_before.len());
        let t = reopen(fs.clone());
        assert_eq!(
            fs.list("t").unwrap(),
            files_before,
            "partially written files removed on open"
        );
        check(&t, &model, "local disk after failure");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn text_policies_and_ingest_errors() {
    let schema = TableSchema::new(
        vec![
            col(0, "k", ColType::Keyword),
            rdb_engine::schema::ColumnDef {
                nfc: true,
                ..col(1, "name", ColType::Keyword)
            },
            col(2, "v", ColType::F64),
        ],
        0,
        vec![1],
    )
    .unwrap();
    let mk = |policy| {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        Table::create(
            st,
            "t",
            schema.clone(),
            TableOptions {
                utf8: policy,
                ..Default::default()
            },
            BlockCache::unbounded(1 << 20),
            ExecCtx::for_tests(2),
        )
        .unwrap()
    };
    let b = Batch::new(3)
        .with(
            0,
            Array::Str {
                values: StrVec::from_iter([b"a".as_slice(), b"b", b"c"]),
                validity: None,
            },
        )
        .with(
            1,
            Array::Str {
                values: StrVec::from_iter(["cafe\u{301}".as_bytes(), &[0xff, b'x'], "Κλινική".as_bytes()]),
                validity: None,
            },
        )
        .with(
            2,
            Array::F64 {
                values: vec![1.0, 2.0, 3.0],
                validity: None,
            },
        );
    let strict = mk(Utf8Policy::Reject);
    let err = strict.write(&b).unwrap_err().to_string();
    assert!(
        err.contains("column 'name', row 1") && err.contains("invalid UTF-8"),
        "{err}"
    );
    assert_eq!(strict.version(), 1, "a failed load is not published");
    let lenient = mk(Utf8Policy::Replace);
    lenient.write(&b).unwrap();
    assert_eq!(lenient.get(b"b").unwrap().unwrap()[1], Value::str("\u{fffd}x"));
    // NFC: "e + ́" is stored as "é", search by the normalized form finds the row
    assert_eq!(lenient.get(b"a").unwrap().unwrap()[1], Value::str("café"));
    let q = AggQuery {
        filter: Pred::Eq(1, Value::str("café")),
        group_by: vec![],
        aggs: vec![AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Star,
        }],
    };
    assert_eq!(lenient.agg(&q).unwrap().total, 1);

    // load errors: no key, null in key, unknown column, wrong type
    let t = mk(Utf8Policy::Reject);
    let no_key = Batch::new(1).with(
        2,
        Array::F64 {
            values: vec![1.0],
            validity: None,
        },
    );
    assert!(t.write(&no_key).unwrap_err().to_string().contains("document key"));
    let null_key = Batch::new(2).with(0, Array::from_values(&[Value::str("a"), Value::Null]));
    assert!(t
        .write(&null_key)
        .unwrap_err()
        .to_string()
        .contains("document key is null"));
    let unknown = Batch::new(1)
        .with(0, Array::from_values(&[Value::str("a")]))
        .with(9, Array::from_values(&[Value::F64(1.0)]));
    assert!(t.write(&unknown).is_err());
    let wrong = Batch::new(1)
        .with(0, Array::from_values(&[Value::str("a")]))
        .with(2, Array::from_values(&[Value::str("x")]));
    assert!(t.write(&wrong).is_err());
    assert_eq!(t.version(), 1);
    assert_eq!(t.snapshot().live_rows(), 0);

    // load memory budget: refusal with a clear error, the table does not change
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let tight = ExecCtx::new(2, MemoryBudget::new(8 << 20, 4 << 20, 4 << 20, 1024), 1_000_000, false).unwrap();
    let t = Table::create(
        st,
        "t",
        common::schema(),
        opts(1),
        BlockCache::unbounded(1 << 20),
        tight,
    )
    .unwrap();
    let e = t.write(&batch(&gen_rows(500, 1, "m-"))).unwrap_err();
    assert!(matches!(e, Error::MemoryExceeded { pool: "ingest", .. }), "{e}");
    assert_eq!(t.version(), 1);
}

/// The strings of a merged column are in the memory budget: a merge that would take more than there is ends with
/// an error and leaves the table as it was.
#[test]
fn a_merge_counts_its_strings() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let cache = || BlockCache::unbounded(1 << 20);
    let t = Table::create(
        st.clone(),
        "t",
        common::schema(),
        opts(1),
        cache(),
        ExecCtx::for_tests(2),
    )
    .unwrap();
    for part in ["a", "b"] {
        let mut rows = gen_rows(1000, 1, part);
        for (i, r) in rows.iter_mut().enumerate() {
            r[9] = Value::Str(format!("{part}{i}-{}", "x".repeat(2000)).into_bytes());
        }
        t.write(&batch(&rows)).unwrap();
    }
    drop(t);
    // (2000 rows of 24 bytes and a little, and 4 MB of tags)
    let budget = MemoryBudget::new(64 << 20, 4 << 20, 4 << 20, 4 << 20);
    let tight = ExecCtx::new(2, budget.clone(), 1_000_000, false).unwrap();
    let t = Table::open(st.clone(), "t", cache(), tight).unwrap();
    let e = t.compact_all().unwrap_err();
    assert!(matches!(e, Error::MemoryExceeded { pool: "ingest", .. }), "{e}");
    assert_eq!((t.snapshot().segment_count(), t.snapshot().live_rows()), (2, 2000));
    assert_eq!(budget.pool_used(rdb_common::mem::Pool::Ingest), 0);
    drop(t);
    let t = Table::open(st, "t", cache(), ExecCtx::for_tests(2)).unwrap();
    t.compact_all().unwrap();
    assert_eq!((t.snapshot().segment_count(), t.snapshot().live_rows()), (1, 2000));
}

/// Stage 6: the result on 1 shard and on N shards matches (top-N, aggregations, exact total count).
#[test]
fn one_shard_and_many_shards_give_identical_results() {
    let rows = gen_rows(5000, 11, "doc-");
    let upd = {
        let mut r = gen_rows(1500, 12, "doc-");
        for (i, row) in r.iter_mut().enumerate().take(600) {
            row[0] = rows[i * 5][0].clone();
        }
        r
    };
    let mut model = Model::default();
    model.upsert(&rows);
    model.upsert(&upd);
    model.rows.retain(|_, r| r[2] != Value::str("owner-007"));
    let mut tables = Vec::new();
    for shards in [1u32, 2, 5, 16] {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let t = new_table(st, shards);
        // loading in portions of different sizes: segment layout differs between tables
        for chunk in rows.chunks(700 + shards as usize * 100) {
            t.write(&batch(chunk)).unwrap();
        }
        t.write(&batch(&upd)).unwrap();
        t.delete(&Pred::Eq(2, Value::str("owner-007"))).unwrap();
        check(&t, &model, &format!("{shards} shards"));
        // rows are indeed distributed across shards by key hash
        let snap = t.snapshot();
        let per: Vec<u64> = snap
            .shards
            .iter()
            .map(|s| {
                s.as_ref()
                    .unwrap()
                    .manifest
                    .segments
                    .iter()
                    .map(|e| e.live_rows())
                    .sum()
            })
            .collect();
        assert_eq!(per.iter().sum::<u64>(), model.rows.len() as u64);
        if shards > 1 {
            let avg = model.rows.len() as f64 / shards as f64;
            assert!(
                per.iter().all(|c| (*c as f64) > avg * 0.6 && (*c as f64) < avg * 1.4),
                "shard skew: {per:?}"
            );
            let key = rows[17][0].as_bytes().unwrap();
            let sh = route(key, shards);
            let pred = Pred::Eq(0, Value::Str(key.to_vec()));
            for (s, state) in snap.shards.iter().enumerate() {
                let found: u64 = state
                    .as_ref()
                    .unwrap()
                    .segments
                    .iter()
                    .map(|v| v.filter(&pred).unwrap().len())
                    .sum();
                assert_eq!(found, (s as u32 == sh) as u64, "the key lies only in its own shard");
            }
        }
        tables.push(t);
    }
    // direct comparison of tables with each other: pages match bit for bit, including order on equal values
    let (topn, aggs) = queries();
    for q in &topn {
        let first = tables[0].topn(q).unwrap();
        for t in &tables[1..] {
            assert_eq!(t.topn(q).unwrap(), first, "{:?}", q.filter);
        }
    }
    for q in &aggs {
        let first = tables[0].agg(q).unwrap();
        for t in &tables[1..] {
            assert_agg_eq(&t.agg(q).unwrap(), &first, "1 shard vs N");
        }
    }
}

/// Result cache: a repeated query is served from the cache, and after a new version is published (load, delete,
/// merge) the answer always corresponds to the new data.
#[test]
fn result_cache_never_serves_stale_versions() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st, 2);
    let mut model = Model::default();
    let (topn, aggs) = queries();
    let all = (topn.len() + aggs.len()) as u64;
    for round in 0..4u64 {
        // (in two of the rounds not all answers have room, and some are dropped for others)
        let fits = round % 2 == 1;
        table.set_result_cache(if fits { 64 } else { 8 });
        let rows = gen_rows(600, 900 + round, &format!("rc{round}-"));
        table.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
        check(&table, &model, &format!("result cache, round {round}: first pass"));
        let before = table.result_cache_hits();
        check(
            &table,
            &model,
            &format!("result cache, round {round}: second pass (from cache)"),
        );
        let hits = table.result_cache_hits() - before;
        assert!(!fits || hits >= all, "{hits} of {all} answers came from the cache");
        // (one that was just given is there however few have room)
        let first = table.topn(&topn[0]).unwrap();
        let before = table.result_cache_hits();
        assert_eq!(table.topn(&topn[0]).unwrap(), first);
        assert_eq!(table.result_cache_hits(), before + 1);
        if round == 1 {
            table.delete(&Pred::Eq(1, Value::str("alpha"))).unwrap();
            model.rows.retain(|_, r| r[1] != Value::str("alpha"));
            check(&table, &model, "result cache: after delete");
        }
        if round == 2 {
            table.compact_all().unwrap();
            check(&table, &model, "result cache: after merge");
        }
    }
    table.set_result_cache(0);
    check(&table, &model, "result cache disabled");
}

/// Storage that can (a) report a failure of the CURRENT rename although it took effect — the
/// ambiguous outcome of a lost acknowledgement — and (b) fail reads of one manifest version.
struct TrickyStorage {
    inner: Arc<MemStorage>,
    lie_about_current: std::sync::atomic::AtomicBool,
    unreadable: std::sync::Mutex<Option<String>>,
}
impl TrickyStorage {
    fn check(&self, path: &str) -> rdb_common::Result<()> {
        match &*self.unreadable.lock().unwrap() {
            Some(p) if path.contains(p.as_str()) => Err(rdb_common::Error::io(
                path,
                std::io::Error::other("injected read error (EIO)"),
            )),
            _ => Ok(()),
        }
    }
}
impl Storage for TrickyStorage {
    fn open_read(&self, path: &str) -> rdb_common::Result<Option<Arc<dyn rdb_format::storage::ReadAt>>> {
        self.check(path)?;
        self.inner.open_read(path)
    }
    fn read_at(&self, path: &str, offset: u64, len: usize) -> rdb_common::Result<Vec<u8>> {
        self.check(path)?;
        self.inner.read_at(path, offset, len)
    }
    fn read_all(&self, path: &str) -> rdb_common::Result<Vec<u8>> {
        self.check(path)?;
        self.inner.read_all(path)
    }
    fn size(&self, path: &str) -> rdb_common::Result<u64> {
        self.check(path)?;
        self.inner.size(path)
    }
    fn exists(&self, path: &str) -> rdb_common::Result<bool> {
        self.inner.exists(path)
    }
    fn create(&self, path: &str) -> rdb_common::Result<Box<dyn rdb_format::storage::StorageWrite>> {
        self.inner.create(path)
    }
    fn rename(&self, from: &str, to: &str) -> rdb_common::Result<()> {
        self.inner.rename(from, to)?;
        if to.ends_with("/CURRENT") && self.lie_about_current.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(rdb_common::Error::io(
                to,
                std::io::Error::other("injected: rename applied, acknowledgement lost"),
            ));
        }
        Ok(())
    }
    fn delete(&self, path: &str) -> rdb_common::Result<()> {
        self.inner.delete(path)
    }
    fn list(&self, dir: &str) -> rdb_common::Result<Vec<String>> {
        self.inner.list(dir)
    }
}

/// The in-memory version never diverges from the durable CURRENT pointer, whatever fails around the
/// commit point, so a published manifest version is never written twice.
#[test]
fn publish_failures_never_desync_memory_from_current() {
    use rdb_format::manifest;
    use std::sync::atomic::Ordering;
    let st = Arc::new(TrickyStorage {
        inner: Arc::new(MemStorage::new()),
        lie_about_current: Default::default(),
        unreadable: Default::default(),
    });
    let rows = gen_rows(900, 21, "k-");
    let t = new_table(st.clone(), 2);
    let mut model = Model::default();
    t.write(&batch(&rows[..300])).unwrap();
    model.upsert(&rows[..300]);
    let current = |st: &TrickyStorage| manifest::read_current(st, "t").unwrap().unwrap();
    assert_eq!(t.version(), current(&st));

    // 1) the new version cannot be loaded (its shard manifests are unreadable): the commit must not
    //    happen at all — CURRENT stays, the table keeps answering from the old version
    let v = t.version();
    *st.unreadable.lock().unwrap() = Some(format!("manifest-{:08}.json", v + 1));
    assert!(t.write(&batch(&rows[300..600])).is_err());
    *st.unreadable.lock().unwrap() = None;
    assert_eq!(
        (t.version(), current(&st)),
        (v, v),
        "a failed load must not move CURRENT"
    );
    check(&t, &model, "after a failed load of the new version");
    // the retry reuses the unpublished version number and succeeds
    t.write(&batch(&rows[300..600])).unwrap();
    model.upsert(&rows[300..600]);
    assert_eq!((t.version(), current(&st)), (v + 1, v + 1));
    check(&t, &model, "after the retry");

    // 2) the CURRENT write reports an error although it took effect: the durable pointer wins,
    //    memory follows it, and the next commit gets a fresh version instead of rewriting this one
    st.lie_about_current.store(true, Ordering::SeqCst);
    t.write(&batch(&rows[600..750]))
        .expect("the commit took effect durably, so it is reported as committed");
    st.lie_about_current.store(false, Ordering::SeqCst);
    model.upsert(&rows[600..750]);
    assert_eq!(
        (t.version(), current(&st)),
        (v + 2, v + 2),
        "memory must follow the durable CURRENT"
    );
    check(&t, &model, "after an ambiguous CURRENT write");
    let published = st.inner.read_all(&manifest::table_manifest_path("t", v + 2)).unwrap();
    t.write(&batch(&rows[750..])).unwrap();
    model.upsert(&rows[750..]);
    assert_eq!((t.version(), current(&st)), (v + 3, v + 3));
    check(&t, &model, "after the next commit");
    // the previous table manifest is cleaned up after the next commit, never rewritten in place
    if let Ok(now) = st.inner.read_all(&manifest::table_manifest_path("t", v + 2)) {
        assert_eq!(now, published, "a published manifest version was rewritten");
    }
    drop(t);
    let t = reopen(st.clone());
    check(&t, &model, "after reopen");
}
