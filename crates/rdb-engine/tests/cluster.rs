//! Replication: segment delivery, checksum verification, atomic switch, node failure.
mod common;
use common::*;
use rdb_common::{Error, Result};
use rdb_engine::agg::{AggArg, AggFunc, AggSpec};
use rdb_engine::cluster::{replicate_shards, InProcessCluster};
use rdb_engine::naive::NaiveTable;
use rdb_engine::query::{AggQuery, ExecCtx, TopNQuery};
use rdb_engine::schema::Value;
use rdb_engine::table::{Table, TableOptions};
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::Pred;
use rdb_format::manifest;
use rdb_format::storage::{MemStorage, Storage, StorageWrite};
use rdb_format::BlockCache;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

fn opts(shards: u32) -> TableOptions {
    TableOptions {
        shards,
        block_rows: 256,
        ..Default::default()
    }
}

fn check(c: &InProcessCluster, rows: &HashMap<Vec<u8>, Vec<Value>>, ctx: &str) {
    let naive = NaiveTable {
        schema: schema(),
        rows: rows.values().cloned().collect(),
    };
    for (i, p) in preds(4).into_iter().enumerate().filter(|(i, _)| i % 2 == 0) {
        let s = sorts();
        let q = TopNQuery {
            filter: p,
            sort: s[i % s.len()].clone(),
            offset: 0,
            limit: 30,
            columns: vec![1, 2, 3, 5],
        };
        assert_eq!(c.topn(&q).unwrap(), naive.topn(&q), "{ctx}: topn #{i}");
    }
    let q = AggQuery {
        filter: Pred::All,
        group_by: vec![1],
        aggs: vec![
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
                func: AggFunc::CountDistinct,
                arg: AggArg::Col(2),
            },
        ],
    };
    assert_agg_eq(&c.agg(&q).unwrap(), &naive.agg(&q), ctx);
}

fn upsert(m: &mut HashMap<Vec<u8>, Vec<Value>>, rows: &[Vec<Value>]) {
    for r in rows {
        m.insert(r[0].as_bytes().unwrap().to_vec(), r.clone());
    }
}

/// Several "nodes" in one process; one is shut down — reads continue from a replica.
#[test]
fn reads_survive_node_failure() {
    let c = InProcessCluster::create(3, "t", schema(), opts(4), 1, ExecCtx::for_tests(4)).unwrap();
    let mut model = HashMap::new();
    let rows = gen_rows(4000, 1, "doc-");
    c.write(&to_batch(&schema(), &rows)).unwrap();
    upsert(&mut model, &rows);
    check(&c, &model, "all nodes alive");

    // each shard lives on two nodes, each node holds only its own shards
    let placement = c.catalog.placement("t").unwrap();
    assert!(placement.shards.iter().all(|r| r.len() == 2));
    for n in &c.nodes {
        assert!(
            n.hosted().len() < 4,
            "node {} does not hold all shards: {:?}",
            n.id,
            n.hosted()
        );
        for s in 0..4u32 {
            let has = !n.storage.list(&manifest::shard_dir("t", s)).unwrap().is_empty();
            assert_eq!(has, n.hosted().contains(&s), "node {} shard {s}", n.id);
        }
        assert_eq!(n.version(), Some(2));
    }
    let (_, served_before) = c.route().unwrap();

    for dead in 0..3u32 {
        c.kill(dead);
        let (_, served) = c.route().unwrap();
        assert!(
            !served.contains(&dead),
            "shut-down node {dead} does not serve reads: {served:?}"
        );
        check(&c, &model, &format!("node {dead} shut down"));
        c.revive(dead).unwrap();
    }
    assert_eq!(
        c.route().unwrap().1,
        served_before,
        "after nodes return, routing is the same as before"
    );

    // two of three nodes with RF=2: some shards are unavailable — a clear error, not a panic
    c.kill(0);
    c.kill(1);
    let q = TopNQuery {
        filter: Pred::All,
        sort: SortSpec {
            by: SortBy::Col(3),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 5,
        columns: vec![],
    };
    let e = c.topn(&q).unwrap_err();
    assert!(matches!(e, Error::Unavailable(_)), "{e}");
    assert!(e.to_string().contains("no live replica"));
    c.revive(0).unwrap();
    c.revive(1).unwrap();
    check(&c, &model, "all nodes back in service");
}

/// Write while a node is shut down: after it returns it downloads only what is missing and switches atomically.
/// A damaged file of a replica comes again, though it is as long as it should be.
#[test]
fn a_damaged_file_of_a_replica_is_replaced() {
    let (src, dst) = (Arc::new(MemStorage::new()), MemStorage::new());
    let t = Table::create(
        src.clone(),
        "t",
        schema(),
        opts(1),
        BlockCache::unbounded(1 << 20),
        ExecCtx::for_tests(1),
    )
    .unwrap();
    t.write(&to_batch(&schema(), &gen_rows(300, 1, "a-"))).unwrap();
    replicate_shards(&*src, &dst, "t", &[0]).unwrap();
    let seg = dst
        .list("t")
        .unwrap()
        .into_iter()
        .find(|f| f.contains("/seg-"))
        .unwrap();
    let good = dst.read_all(&seg).unwrap();
    let mut bad = good.clone();
    bad[good.len() / 2] ^= 1;
    dst.put(&seg, &bad).unwrap();
    t.write(&to_batch(&schema(), &gen_rows(300, 2, "b-"))).unwrap();
    let stats = replicate_shards(&*src, &dst, "t", &[0]).unwrap();
    assert_eq!((stats.files_copied, stats.files_present), (2, 0));
    assert!(dst.read_all(&seg).unwrap() == good);
}

/// Reads go on beside writes and merges: the nodes get a new version one after another, and the one before it is there
/// until all have it.
#[test]
fn reads_are_answered_while_versions_are_published() {
    let c = InProcessCluster::create(3, "t", schema(), opts(3), 1, ExecCtx::for_tests(2)).unwrap();
    c.write(&to_batch(&schema(), &gen_rows(300, 1, "a-"))).unwrap();
    let done = AtomicBool::new(false);
    let q = TopNQuery {
        filter: Pred::All,
        sort: sorts()[0].clone(),
        offset: 0,
        limit: 5,
        columns: vec![1, 9],
    };
    rdb_common::thread::scope(|s| {
        struct Done<'a>(&'a AtomicBool);
        impl Drop for Done<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let readers: Vec<_> = (0..2)
            .map(|_| {
                s.spawn(|| {
                    let mut last = 0;
                    while !done.load(Ordering::Relaxed) {
                        let total = c.topn(&q).expect("a version is there").total;
                        assert!(total >= last, "{total} rows after {last}");
                        last = total;
                    }
                })
            })
            .collect();
        {
            let _done = Done(&done);
            let writers: Vec<_> = (0..2u64)
                .map(|w| {
                    let c = &c;
                    s.spawn(move || {
                        for i in 0..20 {
                            let rows = gen_rows(20, 100 * w + i, &format!("w{w}i{i:02}-"));
                            c.write(&to_batch(&schema(), &rows)).unwrap();
                            if i % 7 == 6 {
                                c.compact_all().unwrap();
                            }
                        }
                    })
                })
                .collect();
            for w in writers {
                w.join().unwrap();
            }
        }
        for r in readers {
            r.join().unwrap();
        }
    });
    assert_eq!(c.topn(&q).unwrap().total, 300 + 2 * 20 * 20);
    // what the nodes hold is what the last two versions need
    c.compact_all().unwrap();
    c.write(&to_batch(&schema(), &gen_rows(20, 999, "z-"))).unwrap();
    c.write(&to_batch(&schema(), &gen_rows(20, 998, "y-"))).unwrap();
    for n in &c.nodes {
        let files = n.storage.list("t").unwrap();
        let segments = files.iter().filter(|f| f.contains("/seg-")).count();
        assert_eq!(segments, n.hosted().len() * 3, "{files:?}");
    }
}

/// A node whose disk takes nothing does not stop the others.
#[test]
fn a_node_that_cannot_write_is_left_behind() {
    use rdb_format::storage::FaultyStorage;
    let bad = Arc::new(FaultyStorage::new(Arc::new(MemStorage::new()), i64::MAX / 4));
    let storage = |id: u32| match id {
        1 => bad.clone() as Arc<dyn Storage>,
        _ => Arc::new(MemStorage::new()),
    };
    let ctx = ExecCtx::for_tests(2);
    let c = InProcessCluster::create_on(3, "t", schema(), opts(3), 1, ctx, &storage).unwrap();
    let mut rows = HashMap::new();
    let first = gen_rows(300, 1, "a-");
    c.write(&to_batch(&schema(), &first)).unwrap();
    upsert(&mut rows, &first);
    bad.set_disk_full_mode(true, 0);
    let second = gen_rows(300, 2, "b-");
    c.write(&to_batch(&schema(), &second)).unwrap();
    upsert(&mut rows, &second);
    check(&c, &rows, "one node is full");
    assert!(!c.route().unwrap().1.contains(&1));
    // without the other copy of a shard the version cannot be published, and the one before it is read
    c.kill(2);
    assert!(c.write(&to_batch(&schema(), &gen_rows(10, 3, "c-"))).is_err());
    bad.set_disk_full_mode(true, i64::MAX / 4);
    c.revive(2).unwrap();
    c.revive(1).unwrap();
    let fourth = gen_rows(10, 4, "d-");
    c.write(&to_batch(&schema(), &fourth)).unwrap();
    upsert(&mut rows, &gen_rows(10, 3, "c-"));
    upsert(&mut rows, &fourth);
    check(&c, &rows, "all nodes are back");
}

#[test]
fn lagging_replica_catches_up_incrementally() {
    let c = InProcessCluster::create(3, "t", schema(), opts(3), 1, ExecCtx::for_tests(4)).unwrap();
    let mut model = HashMap::new();
    let a = gen_rows(2000, 10, "a-");
    c.write(&to_batch(&schema(), &a)).unwrap();
    upsert(&mut model, &a);

    c.kill(2);
    // while node 2 is shut down: a new load (with updates) and a deletion
    let mut b = gen_rows(1500, 11, "b-");
    for (i, r) in b.iter_mut().enumerate().take(400) {
        r[0] = a[i * 2][0].clone();
    }
    c.write(&to_batch(&schema(), &b)).unwrap();
    upsert(&mut model, &b);
    c.delete(&Pred::Eq(1, Value::str("alpha"))).unwrap();
    model.retain(|_, r| r[1] != Value::str("alpha"));
    check(&c, &model, "node 2 shut down, writes continue");
    let lagging = c.nodes[2].version().unwrap();
    assert_eq!(lagging, 2, "the shut-down node stayed on the old version");
    assert_eq!(c.catalog.table_version("t").unwrap(), 4);

    // a node that has returned but not yet caught up does not take part in reads
    c.detector.mark_up(2);
    assert!(!c.route().unwrap().1.contains(&2) || c.nodes[2].version() == Some(4));
    let files_before = c.nodes[2].storage.list("t").unwrap().len();
    let stats = c.revive(2).unwrap();
    assert_eq!(stats.version, 4);
    assert!(
        stats.files_copied > 0 && stats.files_present > 0,
        "only what was missing was downloaded: {stats:?}"
    );
    assert_eq!(c.nodes[2].version(), Some(4));
    assert!(c.nodes[2].storage.list("t").unwrap().len() >= files_before);
    // repeated synchronization copies nothing
    assert_eq!(c.sync_node(&c.nodes[2]).unwrap().files_copied, 0);
    // now shut down the others one by one — node 2 serves its shards with up-to-date data
    for dead in [0u32, 1] {
        c.kill(dead);
        check(&c, &model, &format!("node {dead} shut down, node 2 caught up"));
        c.revive(dead).unwrap();
    }
    // a merge on the primary copy also reaches the replicas; old files on the nodes are cleaned up on reopen
    c.compact_all().unwrap();
    check(&c, &model, "after merge");
    for n in &c.nodes {
        let segs: usize = n
            .storage
            .list("t")
            .unwrap()
            .iter()
            .filter(|f| f.ends_with(".seg"))
            .count();
        assert_eq!(segs, n.hosted().len(), "node {}: one segment per placed shard", n.id);
    }
}

/// A source that corrupts data in transit.
struct Corrupting {
    inner: Arc<dyn Storage>,
    on: AtomicBool,
}
impl Storage for Corrupting {
    fn read_at(&self, p: &str, o: u64, l: usize) -> Result<Vec<u8>> {
        let mut b = self.inner.read_at(p, o, l)?;
        if self.on.load(Ordering::Relaxed) && p.ends_with(".seg") && o == 0 && b.len() > 100 {
            let mid = b.len() / 2;
            b[mid] ^= 0x40; // one flipped bit in the middle of the segment
        }
        Ok(b)
    }
    fn size(&self, p: &str) -> Result<u64> {
        self.inner.size(p)
    }
    fn exists(&self, p: &str) -> Result<bool> {
        self.inner.exists(p)
    }
    fn create(&self, p: &str) -> Result<Box<dyn StorageWrite>> {
        self.inner.create(p)
    }
    fn rename(&self, a: &str, b: &str) -> Result<()> {
        self.inner.rename(a, b)
    }
    fn delete(&self, p: &str) -> Result<()> {
        self.inner.delete(p)
    }
    fn list(&self, d: &str) -> Result<Vec<String>> {
        self.inner.list(d)
    }
}

#[test]
fn corrupted_transfer_is_rejected_and_replica_keeps_old_version() {
    let src: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let ctx = ExecCtx::for_tests(2);
    let primary = Table::create(
        src.clone(),
        "t",
        schema(),
        opts(2),
        BlockCache::unbounded(8 << 20),
        ctx.clone(),
    )
    .unwrap();
    let a = gen_rows(1000, 1, "a-");
    primary.write(&to_batch(&schema(), &a)).unwrap();
    let dst: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let s = replicate_shards(&*src, &*dst, "t", &[0, 1]).unwrap();
    assert_eq!((s.version, s.files_present), (2, 0));
    assert!(s.files_copied >= 2);
    let replica = Table::open(dst.clone(), "t", BlockCache::unbounded(8 << 20), ctx.clone()).unwrap();
    assert_eq!(replica.snapshot().live_rows(), 1000);

    primary.write(&to_batch(&schema(), &gen_rows(800, 2, "b-"))).unwrap();
    let bad = Corrupting {
        inner: src.clone(),
        on: AtomicBool::new(true),
    };
    let files_before = dst.list("t").unwrap();
    let e = replicate_shards(&bad, &*dst, "t", &[0, 1]).unwrap_err();
    assert!(
        matches!(e, Error::Corrupt(_)) && e.to_string().contains("checksum"),
        "{e}"
    );
    // the replica stayed on the previous version in full; no corrupted file appeared
    assert_eq!(manifest::read_current(&*dst, "t").unwrap(), Some(2));
    assert_eq!(dst.list("t").unwrap(), files_before);
    let replica = Table::open(dst.clone(), "t", BlockCache::unbounded(8 << 20), ctx.clone()).unwrap();
    assert_eq!((replica.version(), replica.snapshot().live_rows()), (2, 1000));

    // healthy channel: the replica switches to the new version
    bad.on.store(false, Ordering::Relaxed);
    let s = replicate_shards(&bad, &*dst, "t", &[0, 1]).unwrap();
    assert_eq!(s.version, 3);
    assert!(s.files_present >= 2 && s.files_copied >= 2, "{s:?}");
    let replica = Table::open(dst.clone(), "t", BlockCache::unbounded(8 << 20), ctx).unwrap();
    assert_eq!((replica.version(), replica.snapshot().live_rows()), (3, 1800));
    let q = TopNQuery {
        filter: Pred::All,
        sort: SortSpec {
            by: SortBy::Col(4),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 20,
        columns: vec![1, 3],
    };
    assert_eq!(replica.topn(&q).unwrap(), primary.topn(&q).unwrap());
    assert!(replicate_shards(&*src, &*dst, "nope", &[0]).is_err());
    assert!(replicate_shards(&*src, &*dst, "t", &[9]).is_err());
}

/// Delivery interrupted midway: the replica stays on the old version and catches up after a repeated sync.
#[test]
fn interrupted_replication_is_invisible() {
    use rdb_format::storage::FaultyStorage;
    let src: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let ctx = ExecCtx::for_tests(2);
    let primary = Table::create(
        src.clone(),
        "t",
        schema(),
        opts(2),
        BlockCache::unbounded(8 << 20),
        ctx.clone(),
    )
    .unwrap();
    primary.write(&to_batch(&schema(), &gen_rows(600, 1, "a-"))).unwrap();
    let dst = Arc::new(MemStorage::new());
    replicate_shards(&*src, &*dst, "t", &[0, 1]).unwrap();
    primary.write(&to_batch(&schema(), &gen_rows(900, 2, "b-"))).unwrap();
    let mut interrupted = 0;
    for budget in [0i64, 500, 5_000, 20_000, 60_000] {
        let faulty = FaultyStorage::new(dst.clone(), budget);
        if replicate_shards(&*src, &faulty, "t", &[0, 1]).is_ok() {
            break;
        }
        interrupted += 1;
        // the partially downloaded version is not visible: CURRENT is unchanged, the table opens and serves the old data
        let t = Table::open(dst.clone(), "t", BlockCache::unbounded(8 << 20), ctx.clone()).unwrap();
        assert_eq!(
            (t.version(), t.snapshot().live_rows()),
            (2, 600),
            "interrupted at {budget} bytes"
        );
        assert!(
            !dst.list("t").unwrap().iter().any(|f| f.ends_with(".tmp")),
            "recovery removed the partially downloaded files"
        );
    }
    // (one that began to copy among them)
    assert!(interrupted > 1, "{interrupted} deliveries were interrupted");
    replicate_shards(&*src, &*dst, "t", &[0, 1]).unwrap();
    let t = Table::open(dst, "t", BlockCache::unbounded(8 << 20), ctx).unwrap();
    assert_eq!((t.version(), t.snapshot().live_rows()), (3, 1500));
}
