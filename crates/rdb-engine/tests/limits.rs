//! Input that is refused, and memory that is asked for before it is taken.
use rdb_codec::Bitmap;
use rdb_common::mem::{MemoryBudget, Pool};
use rdb_common::Error;
use rdb_engine::agg::{AggArg, AggFunc, AggSpec};
use rdb_engine::naive::NaiveTable;
use rdb_engine::query::{exec_agg, exec_topn, AggQuery, ExecCtx, TopNQuery};
use rdb_engine::schema::{cmp_i64_f64, col, TableSchema, Value};
use rdb_engine::table::{Table, TableOptions};
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::{Array, Batch, Expr, Pred};
use rdb_format::storage::{MemStorage, Storage};
use rdb_format::{BlockCache, ColType, StrVec};
use std::sync::Arc;

const MB: usize = 1 << 20;

fn table(schema: &TableSchema, query: usize, ingest: usize, threads: usize) -> Arc<Table> {
    let budget = MemoryBudget::new(usize::MAX / 2, usize::MAX / 2, query, ingest);
    let ctx = ExecCtx::new(threads, budget, 1 << 40, false).unwrap();
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let opts = TableOptions {
        block_rows: 1024,
        ..Default::default()
    };
    Table::create(st, "t", schema.clone(), opts, BlockCache::unbounded(64 * MB), ctx).unwrap()
}

fn two_columns(ty: ColType) -> TableSchema {
    TableSchema::new(vec![col(0, "k", ColType::Keyword), col(1, "v", ty)], 0, vec![]).unwrap()
}

/// Keys `from..from + values.len()` with the values of column 1.
fn rows(from: usize, values: &[Value]) -> Batch {
    let keys: Vec<Value> = (from..from + values.len())
        .map(|i| Value::str(&format!("{i:08}")))
        .collect();
    let values_of = Array::from_values(values).unwrap();
    Batch::new(values.len())
        .with(0, Array::from_values(&keys).unwrap())
        .with(1, values_of)
}

fn topn(filter: Pred, by: SortBy, limit: usize) -> TopNQuery {
    TopNQuery {
        filter,
        sort: SortSpec {
            by,
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit,
        columns: vec![1],
    }
}

fn count(filter: Pred, group_by: Vec<u32>) -> AggQuery {
    AggQuery {
        filter,
        group_by,
        aggs: vec![AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Star,
        }],
    }
}

fn out_of_memory<T: std::fmt::Debug>(r: rdb_common::Result<T>, pool: &str) {
    assert!(
        matches!(&r, Err(Error::MemoryExceeded { pool: p, .. }) if *p == pool),
        "{r:?}"
    );
}

#[test]
fn longs_and_doubles_compare_exactly() {
    let t = table(&two_columns(ColType::I64), usize::MAX / 2, usize::MAX / 2, 1);
    let p53 = 1i64 << 53;
    let longs = [
        i64::MIN,
        i64::MIN + 1,
        -p53,
        -1,
        0,
        1,
        p53,
        p53 + 1,
        9_100_000_000_000_000_000,
        i64::MAX,
    ];
    let values: Vec<Value> = longs.iter().map(|v| Value::I64(*v)).collect();
    t.write(&rows(0, &values)).unwrap();
    let model = NaiveTable {
        schema: two_columns(ColType::I64),
        rows: (0..longs.len())
            .map(|i| vec![Value::str(&format!("{i:08}")), values[i].clone()])
            .collect(),
    };
    let two63 = -(i64::MIN as f64);
    let doubles = [
        -1e30,
        -two63,
        -(p53 as f64),
        -0.5,
        -0.0,
        0.5,
        1.0,
        p53 as f64,
        9.1e18,
        two63,
        1e30,
        f64::NAN,
    ];
    for d in doubles {
        let v = Value::F64(d);
        let mut preds = vec![Pred::Eq(1, v.clone()), Pred::In(1, vec![v.clone(), Value::I64(1)])];
        for inclusive in [false, true] {
            preds.push(Pred::range(1, Some((v.clone(), inclusive)), None));
            preds.push(Pred::range(1, None, Some((v.clone(), inclusive))));
        }
        for p in preds {
            let n = t.agg(&count(p.clone(), vec![])).unwrap().total;
            let expected = model.rows.iter().filter(|r| model.matches(r, &p)).count() as u64;
            assert_eq!(n, expected, "{p:?}");
        }
        // the model itself, against whole numbers of 128 bits
        for l in longs {
            let exact = (!d.is_nan()).then(|| (l as i128 * 2).cmp(&((d * 2.0) as i128)));
            assert_eq!(cmp_i64_f64(l, d), exact, "{l} and {d}");
        }
    }
    assert_eq!(t.agg(&count(Pred::Eq(1, Value::F64(9.1e18)), vec![])).unwrap().total, 1);
}

#[test]
fn unknown_columns_and_bottomless_queries_are_refused() {
    let t = table(&two_columns(ColType::F64), usize::MAX / 2, usize::MAX / 2, 2);
    t.write(&rows(0, &[Value::F64(1.0), Value::F64(2.0)])).unwrap();
    let unknown = Expr::col(77).add(Expr::lit(1.0));
    let sum = AggSpec {
        func: AggFunc::Sum,
        arg: AggArg::Expr(unknown.clone()),
    };
    let positive = |e: Expr| {
        Pred::Expr(Expr::Cmp(
            rdb_engine::expr::CmpOp::Gt,
            Box::new(e),
            Box::new(Expr::lit(0.0)),
        ))
    };
    let bad = [
        positive(unknown.clone()),
        positive(Expr::col(0)),
        Pred::Eq(77, Value::I64(1)),
        Pred::And(vec![Pred::All, Pred::Not(Box::new(Pred::Exists(77)))]),
        Pred::range(77, None, None),
    ];
    for p in bad {
        assert!(t.topn(&topn(p.clone(), SortBy::Col(1), 1)).is_err(), "{p:?}");
        assert!(t.agg(&count(p.clone(), vec![])).is_err(), "{p:?}");
        assert!(t.delete(&p).is_err(), "{p:?}");
    }
    assert!(t.topn(&topn(Pred::All, SortBy::Expr(unknown), 1)).is_err());
    assert!(t
        .agg(&AggQuery {
            aggs: vec![sum],
            ..count(Pred::All, vec![])
        })
        .is_err());

    // (the cache writes the whole query down)
    t.set_result_cache(10);
    let mut long = Expr::col(1);
    for _ in 0..300_000 {
        long = long.add(Expr::lit(1.0));
    }
    assert!(long.clone() == long);
    assert!(
        format!(
            "{:?}",
            Expr::If(
                Box::new(Expr::IsNull(Box::new(Expr::col(1)))),
                Box::new(Expr::Null),
                Box::new(Expr::lit(2.0))
            )
        ) == "If(IsNull(Col(1)), Null, Lit(2.0))"
    );
    let q = topn(Pred::All, SortBy::Expr(long), 1);
    assert_eq!(t.topn(&q).unwrap().rows[0].sort_value, Value::F64(300_002.0));
    t.topn(&q).unwrap();
    assert_eq!(t.result_cache_hits(), 1);
    let nested = |n: usize| (0..n).fold(Pred::All, |p, _| Pred::Not(Box::new(p)));
    assert_eq!(t.agg(&count(nested(Pred::MAX_DEPTH - 2), vec![])).unwrap().total, 2);
    for n in [Pred::MAX_DEPTH, 300_000] {
        let err = t.agg(&count(nested(n), vec![])).unwrap_err().to_string();
        assert!(err.contains("nested deeper"), "{err}");
    }
}

#[test]
fn a_page_of_everything_takes_what_there_is() {
    let t = table(&two_columns(ColType::F64), 4 * MB, usize::MAX / 2, 1);
    for i in 0..20 {
        t.write(&rows(i * 10, &[Value::F64(1.0), Value::F64(2.0)])).unwrap();
    }
    let r = t.topn(&topn(Pred::All, SortBy::Col(1), usize::MAX)).unwrap();
    assert_eq!((r.total, r.rows.len()), (40, 40));
}

#[test]
fn a_query_asks_for_its_memory_first() {
    // the registers of a sum that is nested to the right: one for each column
    let n = 600;
    let mut cols = vec![col(0, "k", ColType::Keyword)];
    cols.extend((1..=n).map(|i| col(i, &format!("c{i}"), ColType::F64)));
    let wide = TableSchema::new(cols, 0, vec![]).unwrap();
    let t = table(&wide, 2 * MB, usize::MAX / 2, 1);
    t.write(&rows(0, &vec![Value::F64(1.0); 2000])).unwrap();
    let sum = (1..n).rev().fold(Expr::col(n), |e, i| Expr::col(i).add(e));
    out_of_memory(t.topn(&topn(Pred::All, SortBy::Expr(sum.clone()), 1)), "query");
    let over = Pred::Expr(Expr::IsNull(Box::new(sum)));
    out_of_memory(t.topn(&topn(over.clone(), SortBy::Col(1), 1)), "query");
    out_of_memory(t.agg(&count(over, vec![])), "query");
    assert!(t.topn(&topn(Pred::All, SortBy::Col(1), 1)).is_ok());
    // the cells of a page
    let mut page = topn(Pred::All, SortBy::Col(1), 2000);
    assert!(t.topn(&page).is_ok());
    page.columns = (1..=n).collect();
    out_of_memory(t.topn(&page), "query");

    // the keys of groups, and the strings of a page
    let t = table(&two_columns(ColType::Keyword), 6 * MB, usize::MAX / 2, 2);
    let long: Vec<Value> = (0..3000)
        .map(|i| Value::str(&format!("{i:04}{}", "x".repeat(4000))))
        .collect();
    t.write(&rows(0, &long)).unwrap();
    out_of_memory(t.agg(&count(Pred::All, vec![1])), "query");
    assert_eq!(
        t.agg(&count(
            Pred::range(0, None, Some((Value::str("00000100"), false))),
            vec![1]
        ))
        .unwrap()
        .groups
        .len(),
        100
    );
    let page = topn(Pred::All, SortBy::Expr(Expr::lit(1.0)), 3000);
    out_of_memory(t.topn(&page), "query");
    assert_eq!(t.topn(&TopNQuery { limit: 100, ..page }).unwrap().rows.len(), 100);
    assert_eq!(t.ctx().budget.pool_used(Pool::Query), 0);
}

/// The tables of a segment are given back with it, and without memory for flat ones the groups are found by hash.
#[test]
fn groups_of_many_segments_fit() {
    let t = table(&two_columns(ColType::Keyword), 8 * MB, usize::MAX / 2, 2);
    let values: Vec<Value> = (0..2000).map(|i| Value::str(&format!("g{i:04}"))).collect();
    for i in 0..60 {
        t.write(&rows(i * 2000, &values)).unwrap();
    }
    let mut q = count(Pred::All, vec![1]);
    q.aggs = vec![q.aggs[0].clone(); 6];
    // (flat arrays of one segment take 1.6 MB, and its groups 1.4 MB)
    let snap = t.snapshot();
    let segs = snap.segments(None).unwrap();
    assert_eq!(segs.len(), 60);
    let r = exec_agg(t.ctx(), t.schema(), &segs, &q).unwrap();
    assert_eq!((r.total, r.groups.len()), (120_000, 2000));
    assert!(r.groups.iter().all(|g| g.1[5] == rdb_engine::agg::AggOut::Count(60)));
    assert_eq!(t.ctx().budget.used(), 0);
    // nulls that go last are not wanted beside enough values, and the page is the same
    let naive = exec_topn(
        t.ctx(),
        t.schema(),
        &segs,
        &topn(Pred::All, SortBy::Expr(Expr::Null), 3),
    )
    .unwrap();
    assert_eq!(
        naive.rows.iter().map(|r| r.key.clone()).collect::<Vec<_>>(),
        [b"00000000", b"00000001", b"00000002"]
    );
}

#[test]
fn a_load_asks_for_its_memory() {
    let schema = two_columns(ColType::Keyword);
    let t = table(&schema, usize::MAX / 2, 4 * MB, 1);
    // one long string, a hundred rows
    let dict = Arc::new(StrVec::from_iter(["x".repeat(MB / 2).as_bytes()]));
    let coded = |n: usize, validity| {
        let values = Array::Dict {
            codes: vec![0; n],
            validity,
            dict: dict.clone(),
        };
        let keys: Vec<Value> = (0..n).map(|i| Value::str(&format!("{i}"))).collect();
        Batch::new(n)
            .with(0, Array::from_values(&keys).unwrap())
            .with(1, values)
    };
    out_of_memory(t.write(&coded(100, None)), "ingest");
    // (the strings of nulls are not written out)
    t.write(&coded(100, Some(Bitmap::from_fn(100, |i| i < 2)))).unwrap();

    // the keys stay until the commit
    let ingest = |t: &Table| t.ctx().budget.pool_used(Pool::Ingest);
    let txn = t.begin();
    let long: Vec<Value> = (0..1000)
        .map(|i| Value::str(&format!("{i:04}{}", "k".repeat(96))))
        .collect();
    let keys = Batch::new(1000).with(0, Array::from_values(&long).unwrap());
    txn.stage(&keys).unwrap();
    assert!(ingest(&t) >= 100_000, "{}", ingest(&t));
    txn.commit().unwrap();
    assert_eq!(ingest(&t), 0);

    // a merge asks for the dictionaries as it reads them
    let t = table(&schema, usize::MAX / 2, 24 * MB, 1);
    for b in 0..2 {
        let long: Vec<Value> = (0..4000)
            .map(|i| Value::str(&format!("{b}{i:04}{}", "v".repeat(1500))))
            .collect();
        t.write(&rows(b * 4000, &long)).unwrap();
    }
    out_of_memory(t.compact_all(), "ingest");
    assert_eq!((ingest(&t), t.snapshot().segment_count()), (0, 2));
}

#[test]
fn cached_answers_are_counted_and_go_with_their_version() {
    let t = table(&two_columns(ColType::Keyword), usize::MAX / 2, usize::MAX / 2, 1);
    let long = vec![Value::str(&"s".repeat(10_000)); 100];
    t.write(&rows(0, &long)).unwrap();
    t.set_result_cache(64);
    let cached = || t.ctx().budget.pool_used(Pool::Cache);
    let none = cached();
    let q = topn(Pred::All, SortBy::Expr(Expr::lit(0.0)), 100);
    let first = t.topn(&q).unwrap();
    assert!(cached() - none >= MB - 50_000, "{}", cached() - none);
    assert_eq!(t.topn(&q).unwrap(), first);
    assert_eq!(t.result_cache_hits(), 1);
    t.write(&rows(1000, &[Value::str("one")])).unwrap();
    assert_eq!(cached(), none);
}

/// Conditions over rows of every kind give the same with the blocks of nulls left out.
#[test]
fn nulls_beside_values_match_the_model() {
    let schema = two_columns(ColType::F64);
    let t = table(&schema, usize::MAX / 2, usize::MAX / 2, 4);
    let values: Vec<Value> = (0..20_000)
        .map(|i| match i % 10 {
            0 => Value::Null,
            _ => Value::F64((i / 100) as f64),
        })
        .collect();
    t.write(&rows(0, &values)).unwrap();
    let naive = NaiveTable {
        schema,
        rows: (0..values.len())
            .map(|i| vec![Value::str(&format!("{i:08}")), values[i].clone()])
            .collect(),
    };
    for filter in [
        Pred::All,
        Pred::range(0, Some((Value::str("00000050"), true)), None),
        Pred::In(0, (0..40).map(|i| Value::str(&format!("{:08}", i * 497))).collect()),
    ] {
        for limit in [10, 50, 30_000] {
            for (desc, nulls_first) in [(true, false), (false, false), (true, true)] {
                for by in [SortBy::Col(1), SortBy::Expr(Expr::col(1).mul(Expr::lit(2.0)))] {
                    let sort = SortSpec { by, desc, nulls_first };
                    let q = TopNQuery {
                        sort,
                        ..topn(filter.clone(), SortBy::Col(1), limit)
                    };
                    assert!(t.topn(&q).unwrap() == naive.topn(&q), "{:?} of {limit}", q.sort);
                }
            }
        }
    }
}
