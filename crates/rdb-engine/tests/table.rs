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
use std::time::Duration;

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

/// How long a test waits for another thread before it fails.
const WAIT: Duration = Duration::from_secs(60);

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
            let _ = go.recv_timeout(WAIT);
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
        // (an assertion that fails here opens the gate: the scope waits for the merge)
        let go = go;
        let t = &table;
        let h = s.spawn(move || t.compact(0, &ids).unwrap());
        // (it has read what it merges, and writes nothing yet)
        begun.recv_timeout(WAIT).expect("the merge writes a file");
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
    // ... and so does the form that was loaded
    let q = AggQuery {
        filter: Pred::Not(Box::new(Pred::In(1, vec![Value::str("cafe\u{301}")]))),
        ..q
    };
    assert_eq!(lenient.agg(&q).unwrap().total, 2);
    let mut by_name = schema.clone();
    by_name.columns[0].nfc = true;
    let cache = BlockCache::unbounded(1 << 20);
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let named = Table::create(st, "t", by_name, opts(7), cache, ExecCtx::for_tests(2)).unwrap();
    let decomposed = "cafe\u{301}".as_bytes();
    let key = Array::from_values(&[Value::Str(decomposed.to_vec())]).unwrap();
    named.write(&Batch::new(1).with(0, key)).unwrap();
    assert!(named.get(decomposed).unwrap().is_some() && named.get("café".as_bytes()).unwrap().is_some());
    assert!(named.get(b"\xff").unwrap().is_none());
    assert_eq!(named.delete(&Pred::Eq(0, Value::Str(decomposed.to_vec()))).unwrap(), 1);

    // a dictionary column: what no row uses is not looked at, and a code outside it is an error
    let coded = |codes: Vec<u32>| {
        let dict = Arc::new(StrVec::from_iter([b"good".as_slice(), b"\xff"]));
        let keys: Vec<Value> = (0..codes.len()).map(|i| Value::str(&format!("d{i}"))).collect();
        let keys = Array::from_values(&keys).unwrap();
        let names = Array::Dict {
            codes,
            validity: None,
            dict,
        };
        Batch::new(keys.len()).with(0, keys).with(1, names)
    };
    let t = mk(Utf8Policy::Reject);
    t.write(&coded(vec![0, 0, 0])).unwrap();
    let err = t.write(&coded(vec![0, 1])).unwrap_err().to_string();
    assert!(
        err.contains("column 'name', dictionary entry 1: invalid UTF-8"),
        "{err}"
    );
    let err = t.write(&coded(vec![0, 7])).unwrap_err().to_string();
    assert!(err.contains("code 7 is outside the dictionary"), "{err}");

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
    let null_key = Batch::new(2).with(0, Array::from_values(&[Value::str("a"), Value::Null]).unwrap());
    assert!(t
        .write(&null_key)
        .unwrap_err()
        .to_string()
        .contains("document key is null"));
    let unknown = Batch::new(1)
        .with(0, Array::from_values(&[Value::str("a")]).unwrap())
        .with(9, Array::from_values(&[Value::F64(1.0)]).unwrap());
    assert!(t.write(&unknown).is_err());
    let wrong = Batch::new(1)
        .with(0, Array::from_values(&[Value::str("a")]).unwrap())
        .with(2, Array::from_values(&[Value::str("x")]).unwrap());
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
        check(&table, &model, &format!("result cache, round {round}: before the load"));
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
            // (the data is the same, so only the count tells an old answer)
            let before = table.result_cache_hits();
            table.topn(&topn[0]).unwrap();
            assert_eq!(
                table.result_cache_hits(),
                before,
                "an answer of the version before the merge"
            );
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
    /// Part of the names of files that cannot be created.
    unwritable: std::sync::Mutex<Option<String>>,
    /// How many times each file was created or put in its place.
    written: std::sync::Mutex<HashMap<String, usize>>,
}
fn tricky() -> Arc<TrickyStorage> {
    Arc::new(TrickyStorage {
        inner: Arc::new(MemStorage::new()),
        lie_about_current: Default::default(),
        unreadable: Default::default(),
        unwritable: Default::default(),
        written: Default::default(),
    })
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
        if (self.unwritable.lock().unwrap().as_ref()).is_some_and(|p| path.contains(p.as_str())) {
            return Err(rdb_common::Error::io(
                path,
                std::io::Error::other("injected write error"),
            ));
        }
        *self.written.lock().unwrap().entry(path.to_string()).or_default() += 1;
        self.inner.create(path)
    }
    fn rename(&self, from: &str, to: &str) -> rdb_common::Result<()> {
        self.inner.rename(from, to)?;
        *self.written.lock().unwrap().entry(to.to_string()).or_default() += 1;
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
    let st = tricky();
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
    // nothing says that the switch outlives a loss of power: the files of the version before it stay
    let has = |v: u64| st.inner.exists(&manifest::table_manifest_path("t", v)).unwrap();
    assert!(has(v + 1) && has(v + 2));
    let written = |v: u64| -> usize {
        let of_v = format!("manifest-{v:08}.json");
        let all = st.written.lock().unwrap();
        all.iter().filter(|(p, _)| p.ends_with(&of_v)).map(|(_, n)| n).sum()
    };
    let before = written(v + 2);
    assert!(before > 0);
    t.write(&batch(&rows[750..])).unwrap();
    model.upsert(&rows[750..]);
    assert_eq!((t.version(), current(&st)), (v + 3, v + 3));
    check(&t, &model, "after the next commit");
    assert_eq!(written(v + 2), before, "a published manifest version was rewritten");
    assert!(
        !has(v + 1) && !has(v + 2),
        "a switch that holds deletes what came before"
    );

    // 3) the switch fails and CURRENT cannot be read: which version is the durable one is unknown, and nothing more is
    //    written through this table
    st.lie_about_current.store(true, Ordering::SeqCst);
    *st.unreadable.lock().unwrap() = Some("/CURRENT".into());
    let more = gen_rows(100, 22, "u-");
    assert!(t.write(&batch(&more)).is_err());
    st.lie_about_current.store(false, Ordering::SeqCst);
    *st.unreadable.lock().unwrap() = None;
    check(&t, &model, "the version in memory is still read");
    let err = t.write(&batch(&more)).unwrap_err();
    assert!(
        matches!(&err, Error::Unavailable(m) if m.contains("out of sync")),
        "{err}"
    );
    assert!(t.compact_all().is_err());
    drop(t);
    let t = reopen(st.clone());
    model.upsert(&more);
    check(&t, &model, "after reopen");
}

/// A merge that is not published leaves nothing on the disk, and does not keep the other shards from theirs.
#[test]
fn a_failed_merge_leaves_no_files_and_hurts_one_shard() {
    use rdb_format::manifest;
    let st = tricky();
    let t = new_table(st.clone(), 2);
    let mut model = Model::default();
    for i in 0..6 {
        let rows = gen_rows(200, 60 + i, &format!("f{i}-"));
        t.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    let files = st.inner.list("t").unwrap();
    *st.unreadable.lock().unwrap() = Some(format!("manifest-{:08}.json", t.version() + 1));
    for _ in 0..3 {
        assert!(t.compact_all().is_err());
    }
    *st.unreadable.lock().unwrap() = None;
    assert_eq!(st.inner.list("t").unwrap(), files);
    assert_eq!(manifest::read_current(&*st, "t").unwrap(), Some(t.version()));

    *st.unwritable.lock().unwrap() = Some("shard-0000/seg-".into());
    assert!(t.maybe_compact().is_err());
    let segments = |s: usize| t.snapshot().shards[s].as_ref().unwrap().segments.len();
    assert_eq!((segments(0), segments(1)), (6, 4));
    check(&t, &model, "after half of the merges");
}

/// The thread of the merges ends soon, also in the middle of a merge that is held to a low speed.
#[test]
fn a_slow_merge_is_stopped() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let slow = TableOptions {
        merge_max_bytes_per_sec: 1,
        max_segments_per_shard: 1,
        ..opts(1)
    };
    let cache = BlockCache::unbounded(1 << 20);
    let t = Table::create(st.clone(), "t", schema(), slow, cache, ExecCtx::for_tests(2)).unwrap();
    for i in 0..2 {
        t.write(&batch(&gen_rows(50, i, &format!("s{i}-")))).unwrap();
    }
    let files = st.list("t").unwrap();
    let merger = t.spawn_merger(Duration::from_millis(1));
    std::thread::sleep(Duration::from_millis(100));
    let started = std::time::Instant::now();
    drop(merger);
    assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
    assert_eq!(t.snapshot().segment_count(), 2);
    assert_eq!(st.list("t").unwrap(), files);
}

/// A reader that opens the table while the writer publishes the next version gets that one.
#[test]
fn a_reader_opens_beside_a_writer() {
    /// At the first read of a manifest, the writer goes on.
    struct Beside {
        inner: Arc<MemStorage>,
        writer: Arc<Table>,
        left: std::sync::atomic::AtomicUsize,
    }
    impl Beside {
        fn meet(&self, path: &str) {
            use std::sync::atomic::Ordering::SeqCst;
            if path.contains("/manifest-") && self.left.load(SeqCst) > 0 {
                self.left.fetch_sub(1, SeqCst);
                self.writer.write(&batch(&gen_rows(20, 3, "w-"))).unwrap();
            }
        }
    }
    impl Storage for Beside {
        fn read_at(&self, path: &str, offset: u64, len: usize) -> rdb_common::Result<Vec<u8>> {
            self.inner.read_at(path, offset, len)
        }
        fn size(&self, path: &str) -> rdb_common::Result<u64> {
            self.meet(path);
            self.inner.size(path)
        }
        fn exists(&self, path: &str) -> rdb_common::Result<bool> {
            self.inner.exists(path)
        }
        fn create(&self, path: &str) -> rdb_common::Result<Box<dyn StorageWrite>> {
            self.inner.create(path)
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
    let inner = Arc::new(MemStorage::new());
    let writer = new_table(inner.clone(), 2);
    let st = Arc::new(Beside {
        inner,
        writer: writer.clone(),
        left: 3.into(),
    });
    let t = Table::open_read_only(st, "t", BlockCache::unbounded(1 << 20), ExecCtx::for_tests(2)).unwrap();
    assert_eq!((t.version(), writer.version()), (4, 4));
}

/// A table is not created where the data of one lies, nor by two at once.
#[test]
fn create_takes_over_nothing_of_value() {
    use rdb_format::manifest;
    let st = Arc::new(MemStorage::new());
    let t = new_table(st.clone(), 1);
    t.write(&batch(&gen_rows(50, 1, "c-"))).unwrap();
    drop(t);
    st.delete("t/CURRENT").unwrap();
    let files = st.list("t").unwrap();
    let create = |st: Arc<dyn Storage>| {
        let cache = BlockCache::unbounded(1 << 20);
        Table::create(st, "t", schema(), opts(1), cache, ExecCtx::for_tests(1)).map(|t| t.version())
    };
    let err = create(st.clone()).unwrap_err().to_string();
    assert!(err.contains("CURRENT is missing"), "{err}");
    assert_eq!(st.list("t").unwrap(), files);

    let dir = std::env::temp_dir().join(format!("rdb-create-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let fs: Arc<dyn Storage> = Arc::new(LocalFs::with_options(&dir, false, false).unwrap());
    let other = fs.lock_exclusive("t/LOCK").unwrap();
    assert!(create(fs.clone()).is_err());
    assert_eq!(
        manifest::read_current(&*fs, "t").unwrap(),
        None,
        "nothing is written beside the lock"
    );
    drop(other);
    assert_eq!(create(fs.clone()).unwrap(), 1);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A commit looks for each key of its batches once in each older segment, however many batches there are; of the same
/// key in several batches the last one stays.
#[test]
fn a_commit_of_many_batches_looks_for_its_keys_once() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let t = new_table(st, 1);
    let mut model = Model::default();
    let base = gen_rows(300, 1, "base-");
    t.write(&batch(&base)).unwrap();
    model.upsert(&base);
    let mut per_key = Vec::new();
    for batches in [10u64, 40] {
        let before = t.keys_sought();
        let txn = t.begin();
        let mut first = Vec::new();
        for i in 0..batches {
            let mut rows = gen_rows(30, 100 * batches + i, &format!("{batches}x{i:02}-"));
            // one key of each batch is of the base, and one comes in all of them
            rows[0][0] = base[(batches + i) as usize][0].clone();
            first.push(rows[1][0].clone());
            rows[1][0] = first[0].clone();
            txn.stage(&batch(&rows)).unwrap();
            model.upsert(&rows);
        }
        let old = t.snapshot().segment_count() as u64;
        txn.commit().unwrap();
        check(&t, &model, &format!("{batches} batches"));
        per_key.push((t.keys_sought() - before, old * (batches * 29 + 1) + batches - 1));
    }
    for (sought, expected) in per_key {
        assert_eq!(sought, expected);
    }
}

/// Everything that was not synced is lost: the files that were not finished, and the entries of a directory since its
/// last rename.
struct PowerLoss {
    now: Arc<MemStorage>,
    /// What is on the disk: the files there, with the directory entries that are durable.
    durable: Arc<MemStorage>,
    left: std::sync::atomic::AtomicI64,
}
impl PowerLoss {
    fn step(&self) -> rdb_common::Result<()> {
        if self.left.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) <= 0 {
            return Err(Error::Injected("no power".into()));
        }
        Ok(())
    }
}
impl Storage for PowerLoss {
    fn read_at(&self, path: &str, offset: u64, len: usize) -> rdb_common::Result<Vec<u8>> {
        self.now.read_at(path, offset, len)
    }
    fn size(&self, path: &str) -> rdb_common::Result<u64> {
        self.now.size(path)
    }
    fn exists(&self, path: &str) -> rdb_common::Result<bool> {
        self.now.exists(path)
    }
    fn create(&self, path: &str) -> rdb_common::Result<Box<dyn StorageWrite>> {
        self.step()?;
        self.now.create(path)
    }
    fn rename(&self, from: &str, to: &str) -> rdb_common::Result<()> {
        self.step()?;
        self.now.rename(from, to)?;
        // the directory is synced: all its entries are as they are now
        let dir = &to[..to.rfind('/').unwrap() + 1];
        let of_dir = |st: &MemStorage| -> Vec<String> {
            let all = st.list("t").unwrap();
            all.into_iter()
                .filter(|f| f.starts_with(dir) && !f[dir.len()..].contains('/'))
                .collect()
        };
        for f in of_dir(&self.durable) {
            self.durable.delete(&f)?;
        }
        for f in of_dir(&self.now) {
            self.durable.put(&f, &self.now.read_all(&f)?)?;
        }
        Ok(())
    }
    fn rename_unsynced(&self, from: &str, to: &str) -> rdb_common::Result<()> {
        self.step()?;
        self.now.rename(from, to)
    }
    fn delete(&self, path: &str) -> rdb_common::Result<()> {
        self.step()?;
        self.now.delete(path)?;
        // (a file system may well write this one before all that is not synced)
        let _ = self.durable.delete(path);
        Ok(())
    }
    fn list(&self, dir: &str) -> rdb_common::Result<Vec<String>> {
        self.now.list(dir)
    }
}

/// Whatever step the power goes at, the table is there again with all that was acknowledged.
#[test]
fn a_loss_of_power_loses_nothing_acknowledged() {
    let mut steps = 0;
    for left in 0.. {
        let st = Arc::new(PowerLoss {
            now: Arc::new(MemStorage::new()),
            durable: Arc::new(MemStorage::new()),
            left: i64::MAX.into(),
        });
        let t = new_table(st.clone(), 2);
        let mut model = Model::default();
        let rows = gen_rows(60, 1, "p-");
        t.write(&batch(&rows[..30])).unwrap();
        model.upsert(&rows[..30]);
        st.left.store(left, std::sync::atomic::Ordering::SeqCst);
        // (a change that fails may be there or not)
        let mut maybe = model.clone();
        let mut done = 0;
        type Change<'a> = &'a dyn Fn(&mut Model) -> rdb_common::Result<()>;
        let changes: [Change; 3] = [
            &|m| {
                m.upsert(&rows[20..]);
                t.write(&batch(&rows[20..])).map(|_| ())
            },
            &|m| {
                m.rows.retain(|_, r| r[1] != Value::str("alpha"));
                t.delete(&Pred::Eq(1, Value::str("alpha"))).map(|_| ())
            },
            &|_| t.compact_all().map(|_| ()),
        ];
        for change in changes {
            if change(&mut maybe).is_err() {
                break;
            }
            model = maybe.clone();
            done += 1;
        }
        let back = reopen(st.durable.clone());
        let live = back.snapshot().live_rows() as usize;
        let is =
            |m: &Model| live == m.rows.len() && m.rows.iter().all(|(k, r)| back.get(k).unwrap().as_ref() == Some(r));
        assert!(
            is(&model) || is(&maybe),
            "the power went at step {left}, after {done} changes"
        );
        steps = left;
        if st.left.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            break;
        }
    }
    assert!(steps > 20, "{steps} steps");
}
