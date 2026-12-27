use criterion::{black_box, criterion_group, criterion_main, Criterion};
use rdb_codec::compress::Compression;
use rdb_engine::agg::{AggArg, AggFunc, AggSpec};
use rdb_engine::datagen::{GenSpec, COL_GROUP, COL_OWNER};
use rdb_engine::expr::{CmpOp, CompiledExpr};
use rdb_engine::query::{exec_agg, exec_topn, AggQuery, ExecCtx, TopNQuery};
use rdb_engine::schema::Value;
use rdb_engine::segbuild::write_segment;
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::{Expr, Pred, SegmentView};
use rdb_format::segment::WriteOpts;
use rdb_format::storage::MemStorage;
use rdb_format::{BlockCache, SegmentReader};
use std::sync::Arc;
use std::time::Duration;

fn bench(c: &mut Criterion) {
    // 1M rows × (11 dimensions + 2 long + 61 double: from the 60th on, half of the values are null), one in-memory segment, warm cache
    let g = GenSpec {
        seed: 7,
        doubles: 61,
        longs: 2,
    };
    let schema = g.schema().unwrap();
    let rows = 1_000_000;
    let st = Arc::new(MemStorage::new());
    let t = std::time::Instant::now();
    let sum = write_segment(
        &*st,
        "seg",
        &schema,
        &g.batch(0, rows),
        WriteOpts {
            block_rows: 65536,
            compression: Compression::Lz4,
        },
    )
    .unwrap();
    eprintln!(
        "segment: {rows} rows, {:.1} MB, {:.1} bytes/row, built in {:.1} s",
        sum.bytes as f64 / 1e6,
        sum.bytes as f64 / rows as f64,
        t.elapsed().as_secs_f64()
    );
    let cache = BlockCache::unbounded(2 << 30);
    let segs = vec![SegmentView::new(SegmentReader::open(st.clone(), "seg", cache).unwrap())];
    let ctx = ExecCtx::for_tests(rdb_common::sysinfo::available_cpus());
    let ctx1 = ExecCtx::for_tests(1);
    let d = |i| g.double_col(i);
    let owner = |i: u32| Value::Str(format!("DO_{i:04}").into_bytes());
    let sort = |col| SortSpec {
        by: SortBy::Col(col),
        desc: true,
        nulls_first: false,
    };

    let mut grp = c.benchmark_group("filter_1M");
    for (name, p) in [
        ("eq_inverted_owner", Pred::Eq(COL_OWNER, owner(3))),
        ("eq_sortkey_group", Pred::Eq(COL_GROUP, Value::str("G0007"))),
        (
            "in_3_owners",
            Pred::In(COL_OWNER, vec![owner(1), owner(50), owner(120)]),
        ),
        (
            "range_double_10pct",
            Pred::range(d(0), Some((Value::F64(9000.0), true)), None),
        ),
        (
            "and_eq_range_exists",
            Pred::And(vec![
                Pred::Eq(COL_OWNER, owner(3)),
                Pred::range(d(4), Some((Value::F64(0.5), true)), None),
                Pred::Exists(d(60)),
            ]),
        ),
        (
            "expr_a_div_b_gt",
            Pred::Expr(Expr::col(d(0)).div(Expr::col(d(6))).cmp(CmpOp::Gt, Expr::lit(10.0))),
        ),
    ] {
        grp.bench_function(name, |b| b.iter(|| black_box(segs[0].filter(&p).unwrap().len())));
    }
    grp.finish();

    let mut grp = c.benchmark_group("topn_1M");
    for (name, filter, s) in [
        ("no_filter_sort_double_pruned", Pred::All, sort(d(0))),
        ("eq_owner_sort_double", Pred::Eq(COL_OWNER, owner(3)), sort(d(1))),
        (
            "eq_group_sort_double",
            Pred::Eq(COL_GROUP, Value::str("G0007")),
            sort(d(1)),
        ),
        (
            "range_10pct_sort_other",
            Pred::range(d(0), Some((Value::F64(9000.0), true)), None),
            sort(d(2)),
        ),
        ("no_filter_sort_ties_counts", Pred::All, sort(d(6))),
        ("no_filter_sort_half_null", Pred::All, sort(d(60))),
        (
            "no_filter_sort_expr_a_div_b",
            Pred::All,
            SortSpec {
                by: SortBy::Expr(Expr::col(d(0)).div(Expr::col(d(6)))),
                desc: true,
                nulls_first: false,
            },
        ),
    ] {
        let q = TopNQuery {
            filter,
            sort: s,
            offset: 0,
            limit: 50,
            columns: vec![COL_GROUP, COL_OWNER, d(0), d(1), d(2), d(3)],
        };
        grp.bench_function(name, |b| {
            b.iter(|| black_box(exec_topn(&ctx, &schema, &segs, &q).unwrap().total))
        });
        if name.starts_with("eq_owner") || name.starts_with("range") {
            grp.bench_function(format!("{name}/1_thread"), |b| {
                b.iter(|| black_box(exec_topn(&ctx1, &schema, &segs, &q).unwrap().total))
            });
        }
    }
    grp.finish();

    let mut grp = c.benchmark_group("agg_1M");
    grp.sample_size(20);
    let agg = |func, arg| AggSpec { func, arg };
    for (name, q) in [
        (
            "sum_from_block_stats",
            AggQuery {
                filter: Pred::All,
                group_by: vec![],
                aggs: vec![agg(AggFunc::Sum, AggArg::Col(d(0)))],
            },
        ),
        (
            // (a filter that leaves out some rows of every block: the values themselves are read)
            "sum_double_most_rows",
            AggQuery {
                filter: Pred::range(d(1), Some((Value::F64(500.0), true)), None),
                group_by: vec![],
                aggs: vec![agg(AggFunc::Sum, AggArg::Col(d(0)))],
            },
        ),
        (
            "min_max_count_from_block_stats",
            AggQuery {
                filter: Pred::All,
                group_by: vec![],
                aggs: vec![
                    agg(AggFunc::Min, AggArg::Col(d(0))),
                    agg(AggFunc::Max, AggArg::Col(d(0))),
                    agg(AggFunc::Count, AggArg::Col(d(0))),
                ],
            },
        ),
        (
            "stats_x4_filtered_owner",
            AggQuery {
                filter: Pred::Eq(COL_OWNER, owner(3)),
                group_by: vec![],
                aggs: (0..4).map(|i| agg(AggFunc::Stats, AggArg::Col(d(i)))).collect(),
            },
        ),
        (
            "group_by_owner_sum_x2",
            AggQuery {
                filter: Pred::All,
                group_by: vec![COL_OWNER],
                aggs: vec![
                    agg(AggFunc::Sum, AggArg::Col(d(0))),
                    agg(AggFunc::Sum, AggArg::Col(d(1))),
                ],
            },
        ),
        (
            "group_by_group_owner_count",
            AggQuery {
                filter: Pred::All,
                group_by: vec![COL_GROUP, COL_OWNER],
                aggs: vec![agg(AggFunc::Count, AggArg::Star)],
            },
        ),
        (
            "count_distinct_pcp_hll",
            AggQuery {
                filter: Pred::Eq(COL_GROUP, Value::str("G0007")),
                group_by: vec![],
                aggs: vec![agg(AggFunc::CountDistinct, AggArg::Col(6))],
            },
        ),
        (
            "sum_expr_a_div_b",
            AggQuery {
                filter: Pred::All,
                group_by: vec![],
                aggs: vec![agg(AggFunc::Sum, AggArg::Expr(Expr::col(d(0)).div(Expr::col(d(6)))))],
            },
        ),
    ] {
        grp.bench_function(name, |b| {
            b.iter(|| black_box(exec_agg(&ctx, &schema, &segs, &q).unwrap().total))
        });
        if name == "sum_double_most_rows" || name == "group_by_owner_sum_x2" {
            grp.bench_function(format!("{name}/1_thread"), |b| {
                b.iter(|| black_box(exec_agg(&ctx1, &schema, &segs, &q).unwrap().total))
            });
        }
    }
    grp.finish();

    // expression: one block of 65,536 rows, 12 a/b pairs with a common subexpression
    let mut e = Expr::col(d(0)).div(Expr::col(d(6)));
    for i in 1..12 {
        e = e.add(Expr::col(d(i)).div(Expr::col(d((i + 6) % 24))));
    }
    let ce = CompiledExpr::compile(&e).unwrap();
    let mut ev = ce.evaluator();
    c.bench_function("expr/12_ratios_one_block_64k", |b| {
        b.iter(|| black_box(ev.eval_num_block(&segs[0], 3).unwrap().0[5]))
    });
}

criterion_group! {name = benches; config = Criterion::default().warm_up_time(Duration::from_millis(400)).measurement_time(Duration::from_millis(1500)).sample_size(30); targets = bench}
criterion_main!(benches);
