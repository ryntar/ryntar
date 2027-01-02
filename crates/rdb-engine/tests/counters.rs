//! Counts of the whole process: one test, so that nothing else adds to them.
use rdb_common::metrics::METRICS;
use rdb_engine::agg::{AggArg, AggFunc, AggSpec};
use rdb_engine::query::{AggQuery, ExecCtx, TopNQuery};
use rdb_engine::schema::{col, TableSchema, Value};
use rdb_engine::table::{Table, TableOptions};
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::{Array, Batch, Expr, Pred};
use rdb_format::storage::{MemStorage, Storage};
use rdb_format::{BlockCache, ColType};
use std::sync::Arc;

#[test]
fn work_that_is_not_needed_is_not_done() {
    let columns = vec![
        col(0, "k", ColType::Keyword),
        col(1, "v", ColType::F64),
        col(2, "g", ColType::Keyword),
    ];
    let schema = TableSchema::new(columns, 0, vec![]).unwrap();
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let opts = TableOptions {
        block_rows: 64,
        ..Default::default()
    };
    let t = Table::create(
        st,
        "t",
        schema,
        opts,
        BlockCache::unbounded(64 << 20),
        ExecCtx::for_tests(1),
    )
    .unwrap();
    let n = 6400;
    let of = |f: &dyn Fn(usize) -> Value| Array::from_values(&(0..n).map(f).collect::<Vec<_>>()).unwrap();
    // values grow from block to block, and each block has nulls
    let batch = Batch::new(n)
        .with(0, of(&|i| Value::str(&format!("{i:06}"))))
        .with(1, of(&|i| if i % 10 == 0 { Value::Null } else { Value::F64(i as f64) }))
        .with(2, of(&|i| Value::str(&format!("g{}", i % 3))));
    t.write(&batch).unwrap();
    let mut q = TopNQuery {
        filter: Pred::All,
        sort: SortSpec {
            by: SortBy::Col(1),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 10,
        columns: vec![],
    };
    let before = METRICS.blocks_read_total.get();
    assert_eq!(t.topn(&q).unwrap().rows[0].sort_value, Value::F64(6399.0));
    let read = METRICS.blocks_read_total.get() - before;
    assert!(read < 10, "{read} blocks of 200 are read");

    // a context of one thread answers on the thread of its caller, and rayon starts no pool of its own for it
    q.sort.by = SortBy::Expr(Expr::col(1).add(Expr::lit(1.0)));
    t.topn(&q).unwrap();
    for group_by in [vec![], vec![2], vec![0, 2]] {
        let aggs = vec![AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Star,
        }];
        let filter = Pred::range(1, Some((Value::F64(5.0), true)), None);
        t.agg(&AggQuery { filter, group_by, aggs }).unwrap();
    }
    t.get(b"000001").unwrap().unwrap();
    t.delete(&Pred::range(1, Some((Value::F64(6000.0), true)), None))
        .unwrap();
    rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build_global()
        .expect("rayon has a pool already");
}
