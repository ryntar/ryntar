//! Cross-check of the engine against the naive reference implementation on random data and queries.
mod common;
use common::*;
use rdb_codec::compress::Compression;
use rdb_engine::agg::{AggArg, AggFunc, AggSpec};
use rdb_engine::expr::CmpOp;
use rdb_engine::naive::NaiveTable;
use rdb_engine::query::{exec_agg, exec_topn, AggQuery, ExecCtx, TopNQuery};
use rdb_engine::schema::Value;
use rdb_engine::segbuild::write_segment;
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::{Expr, Pred, SegmentView};
use rdb_format::segment::WriteOpts;
use rdb_format::storage::MemStorage;
use rdb_format::{BlockCache, SegmentReader};
use std::sync::Arc;

struct Fixture {
    naive: NaiveTable,
    segs: Vec<SegmentView>,
    ctx: ExecCtx,
}

/// Data is distributed across `nsegs` segments (like shards) with small blocks.
fn fixture(n: usize, nsegs: usize, seed: u64, block_rows: u32) -> Fixture {
    fixture_rows(gen_rows(n, seed, "doc-"), nsegs, block_rows)
}

fn fixture_rows(rows: Vec<Vec<Value>>, nsegs: usize, block_rows: u32) -> Fixture {
    let schema = schema();
    let st = Arc::new(MemStorage::new());
    let cache = BlockCache::unbounded(256 << 20);
    let mut segs = Vec::new();
    for s in 0..nsegs {
        let part: Vec<Vec<Value>> = rows
            .iter()
            .enumerate()
            .filter(|(i, _)| i % nsegs == s)
            .map(|(_, r)| r.clone())
            .collect();
        let path = format!("seg-{s}");
        write_segment(
            &*st,
            &path,
            &schema,
            &to_batch(&schema, &part),
            WriteOpts {
                block_rows,
                compression: Compression::Lz4,
            },
        )
        .unwrap();
        segs.push(SegmentView::new(
            SegmentReader::open(st.clone(), &path, cache.clone()).unwrap(),
        ));
    }
    Fixture {
        naive: NaiveTable { schema, rows },
        segs,
        ctx: ExecCtx::for_tests(4),
    }
}

#[test]
fn topn_matches_naive() {
    for (n, nsegs, br) in [(6000, 1, 512), (6000, 3, 256), (700, 5, 64)] {
        let f = fixture(n, nsegs, 42 + nsegs as u64, br);
        let mut checked = 0;
        for (pi, p) in preds(nsegs as u64).iter().enumerate() {
            for (si, s) in sorts().iter().enumerate() {
                if (pi + si) % 3 != 0 && pi > 4 {
                    continue; // thinning of combinations
                }
                for (offset, limit) in [(0, 50), (37, 10), (0, 1), (n, 5), (0, 0)] {
                    let q = TopNQuery {
                        filter: p.clone(),
                        sort: s.clone(),
                        offset,
                        limit,
                        columns: vec![1, 3, 5, 9, 8],
                    };
                    let got = exec_topn(&f.ctx, &f.naive.schema, &f.segs, &q).unwrap();
                    let want = f.naive.topn(&q);
                    assert_eq!(got.total, want.total, "total: pred #{pi} {p:?}");
                    assert_eq!(got.rows.len(), want.rows.len(), "pred #{pi} sort #{si} off {offset}");
                    for (ri, (g, w)) in got.rows.iter().zip(&want.rows).enumerate() {
                        assert_eq!(
                            g, w,
                            "n={n} segs={nsegs} pred #{pi} {p:?} sort #{si} {s:?} offset {offset} row {ri}"
                        );
                    }
                    checked += 1;
                }
            }
        }
        assert!(checked > 400, "{checked}");
    }
}

#[test]
fn aggregations_match_naive() {
    let aggs = vec![
        AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Star,
        },
        AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Col(3),
        },
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Col(3),
        },
        AggSpec {
            func: AggFunc::Min,
            arg: AggArg::Col(4),
        },
        AggSpec {
            func: AggFunc::Max,
            arg: AggArg::Col(4),
        },
        AggSpec {
            func: AggFunc::Avg,
            arg: AggArg::Col(3),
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
            func: AggFunc::Min,
            arg: AggArg::Col(5),
        },
        AggSpec {
            func: AggFunc::Max,
            arg: AggArg::Col(5),
        },
        AggSpec {
            func: AggFunc::Stats,
            arg: AggArg::Col(5),
        },
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Col(7),
        },
        AggSpec {
            func: AggFunc::Stats,
            arg: AggArg::Col(8),
        },
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Expr(Expr::col(3).div(Expr::col(6))),
        },
        AggSpec {
            func: AggFunc::Stats,
            arg: AggArg::Expr(Expr::col(5).mul(Expr::lit(2.0)).sub(Expr::col(3))),
        },
        AggSpec {
            func: AggFunc::CountDistinct,
            arg: AggArg::Col(2),
        },
        AggSpec {
            func: AggFunc::CountDistinct,
            arg: AggArg::Col(9),
        },
        AggSpec {
            func: AggFunc::CountDistinct,
            arg: AggArg::Col(5),
        },
        AggSpec {
            func: AggFunc::CountDistinct,
            arg: AggArg::Col(3),
        },
        AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Col(1),
        },
    ];
    for (n, nsegs, br) in [(8000, 1, 1024), (8000, 4, 256), (300, 2, 64)] {
        let f = fixture(n, nsegs, 7 + nsegs as u64, br);
        for (pi, p) in preds(1).iter().enumerate() {
            for group_by in [vec![], vec![1], vec![2], vec![1, 2], vec![1, 9]] {
                if !group_by.is_empty() && pi % 4 != 0 {
                    continue;
                }
                let q = AggQuery {
                    filter: p.clone(),
                    group_by: group_by.clone(),
                    aggs: aggs.clone(),
                };
                let got = exec_agg(&f.ctx, &f.naive.schema, &f.segs, &q).unwrap();
                assert_agg_eq(
                    &got,
                    &f.naive.agg(&q),
                    &format!("n={n} segs={nsegs} pred #{pi} {p:?} group_by {group_by:?}"),
                );
            }
        }
        // (a column of numbers cannot be grouped by, also one without a value)
        let q = AggQuery {
            filter: Pred::All,
            group_by: vec![1, 8],
            aggs: aggs.clone(),
        };
        assert!(exec_agg(&f.ctx, &f.naive.schema, &f.segs, &q).is_err());
    }
}

#[test]
fn deletes_are_invisible() {
    let mut f = fixture(3000, 2, 99, 256);
    // delete every third row of the first segment and everything with group = alpha in the second
    let mut del0 = roaring::RoaringBitmap::new();
    (0..f.segs[0].num_rows()).filter(|r| r % 3 == 0).for_each(|r| {
        del0.insert(r);
    });
    let del1 = f.segs[1].filter(&Pred::Eq(1, Value::str("alpha"))).unwrap();
    let mut gone = std::collections::HashSet::new();
    for (si, d) in [(0usize, &del0), (1, &del1)] {
        for r in d.iter() {
            gone.insert(f.segs[si].cell(0, r).unwrap().as_bytes().unwrap().to_vec());
        }
    }
    f.segs[0].deletes = Some(Arc::new(del0));
    f.segs[1].deletes = Some(Arc::new(del1));
    f.naive.rows.retain(|r| !gone.contains(r[0].as_bytes().unwrap()));
    for p in preds(3) {
        let q = TopNQuery {
            filter: p.clone(),
            sort: SortSpec {
                by: SortBy::Col(4),
                desc: true,
                nulls_first: false,
            },
            offset: 0,
            limit: 25,
            columns: vec![2],
        };
        assert_eq!(
            exec_topn(&f.ctx, &f.naive.schema, &f.segs, &q).unwrap(),
            f.naive.topn(&q),
            "{p:?}"
        );
        let q = AggQuery {
            filter: p.clone(),
            group_by: vec![1],
            aggs: vec![
                AggSpec {
                    func: AggFunc::Count,
                    arg: AggArg::Star,
                },
                AggSpec {
                    func: AggFunc::CountDistinct,
                    arg: AggArg::Col(2),
                },
            ],
        };
        assert_agg_eq(
            &exec_agg(&f.ctx, &f.naive.schema, &f.segs, &q).unwrap(),
            &f.naive.agg(&q),
            &format!("{p:?}"),
        );
    }
}

#[test]
fn errors_not_panics() {
    let f = fixture(500, 1, 5, 64);
    let s = &f.naive.schema;
    let topn = |sort: SortBy, cols: Vec<u32>| {
        exec_topn(
            &f.ctx,
            s,
            &f.segs,
            &TopNQuery {
                filter: Pred::All,
                sort: SortSpec {
                    by: sort,
                    desc: true,
                    nulls_first: false,
                },
                offset: 0,
                limit: 5,
                columns: cols,
            },
        )
    };
    assert!(topn(SortBy::Col(1), vec![]).is_err(), "sort by keyword");
    assert!(topn(SortBy::Col(77), vec![]).is_err(), "no such column");
    assert!(topn(SortBy::Col(3), vec![77]).is_err());
    assert!(
        topn(SortBy::Expr(Expr::col(3).cmp(CmpOp::Lt, Expr::lit(1.0))), vec![]).is_err(),
        "boolean expression in sort"
    );
    assert!(
        topn(SortBy::Expr(Expr::col(1).add(Expr::lit(1.0))), vec![]).is_err(),
        "keyword in arithmetic"
    );
    let agg = |g: Vec<u32>, a: AggSpec| {
        exec_agg(
            &f.ctx,
            s,
            &f.segs,
            &AggQuery {
                filter: Pred::All,
                group_by: g,
                aggs: vec![a],
            },
        )
    };
    assert!(
        agg(
            vec![3],
            AggSpec {
                func: AggFunc::Count,
                arg: AggArg::Star
            }
        )
        .is_err(),
        "group by a number"
    );
    assert!(
        agg(
            vec![],
            AggSpec {
                func: AggFunc::Sum,
                arg: AggArg::Col(1)
            }
        )
        .is_err(),
        "sum over keyword"
    );
    assert!(agg(
        vec![],
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Star
        }
    )
    .is_err());
    assert!(
        f.segs[0].filter(&Pred::Expr(Expr::col(3))).is_err(),
        "non-boolean expression in filter"
    );
    assert!(f.segs[0]
        .filter(&Pred::range(1, Some((Value::F64(1.0), true)), None))
        .is_err());
    // memory budget: the query is rejected with a clear error
    let tight = ExecCtx::new(
        2,
        rdb_common::mem::MemoryBudget::new(1 << 20, 1 << 20, 1024, 1 << 20),
        1_000_000,
        false,
    )
    .unwrap();
    let e = exec_topn(
        &tight,
        s,
        &f.segs,
        &TopNQuery {
            filter: Pred::All,
            sort: SortSpec {
                by: SortBy::Col(3),
                desc: true,
                nulls_first: false,
            },
            offset: 0,
            limit: 5,
            columns: vec![],
        },
    )
    .unwrap_err();
    assert!(e.to_string().contains("memory budget exceeded in pool 'query'"), "{e}");
    assert_eq!(tight.budget.used(), 0);
}

/// The registers of count_distinct are in the budget, and the tables of the parts do not grow with the rows.
#[test]
fn groups_are_counted_with_their_states() {
    let f = fixture(40_000, 1, 5, 64);
    let q = |func, by: u32| AggQuery {
        filter: Pred::All,
        group_by: vec![by],
        aggs: vec![AggSpec {
            func,
            arg: AggArg::Col(4),
        }],
    };
    let with = |query: usize| {
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 1 << 20, query, 1 << 20);
        ExecCtx::new(4, budget, 1_000_000, false).unwrap()
    };
    let run = |mem: usize, q: &AggQuery| exec_agg(&with(mem), &f.naive.schema, &f.segs, q);
    // 40 groups in each of at least two parts, 4 KB each
    let distinct = q(AggFunc::CountDistinct, 2);
    let e = run(200 << 10, &distinct).unwrap_err();
    assert!(e.to_string().contains("memory budget exceeded"), "{e}");
    assert_agg_eq(&run(64 << 20, &distinct).unwrap(), &f.naive.agg(&distinct), "distinct");
    // 40,000 groups in 625 blocks: arrays per 16 blocks would take 40 times 1.6 MB
    let sum = q(AggFunc::Sum, 0);
    assert_agg_eq(&run(56 << 20, &sum).unwrap(), &f.naive.agg(&sum), "sum");
}

/// Slow operation log: breakdown by stage, including reads and decoding on worker threads.
#[test]
fn slow_log_has_stage_breakdown() {
    use std::io::Write;
    use std::sync::Mutex;
    struct Capture(Arc<Mutex<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let f = fixture(20_000, 2, 3, 512);
    let buf = Arc::new(Mutex::new(Vec::new()));
    rdb_common::log::set_sink(Some(Box::new(Capture(buf.clone()))));
    rdb_common::log::set_format(rdb_common::log::Format::Json);
    // threshold 0 ms: any query counts as slow
    let ctx = ExecCtx::new(4, rdb_common::mem::MemoryBudget::unlimited(), 0, false).unwrap();
    let before = rdb_common::metrics::METRICS.slow_queries_total.get();
    let q = TopNQuery {
        filter: Pred::range(4, Some((Value::F64(-5000.0), true)), None),
        sort: SortSpec {
            by: SortBy::Col(3),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 10,
        columns: vec![4],
    };
    exec_topn(&ctx, &f.naive.schema, &f.segs, &q).unwrap();
    let q = AggQuery {
        filter: Pred::All,
        group_by: vec![1],
        aggs: vec![AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Expr(Expr::col(3).div(Expr::col(6))),
        }],
    };
    exec_agg(&ctx, &f.naive.schema, &f.segs, &q).unwrap();
    rdb_common::log::set_sink(None);
    rdb_common::log::set_format(rdb_common::log::Format::Text);
    let out = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = out.lines().filter(|l| l.contains("\"module\":\"slow\"")).collect();
    assert!(lines.len() >= 2, "{out}");
    assert!(rdb_common::metrics::METRICS.slow_queries_total.get() >= before + 2);
    let field = |line: &str, name: &str| -> f64 {
        let key = format!("\"{name}\":");
        let rest = &line[line.find(&key).unwrap_or_else(|| panic!("no field {name}: {line}")) + key.len()..];
        rest[..rest.find([',', '}']).unwrap()].parse().unwrap()
    };
    let topn = lines.iter().find(|l| l.contains("\"kind\":\"topn\"")).unwrap();
    for name in [
        "total_ms",
        "read_ms",
        "decode_ms",
        "filter_ms",
        "sort_ms",
        "aggregate_ms",
        "fetch_ms",
    ] {
        assert!(field(topn, name) >= 0.0);
    }
    // the first query reads blocks from "disk" and decodes them on worker threads — times are non-zero
    assert!(
        field(topn, "read_ms") > 0.0
            && field(topn, "decode_ms") > 0.0
            && field(topn, "filter_ms") > 0.0
            && field(topn, "sort_ms") > 0.0,
        "{topn}"
    );
    let agg = lines.iter().find(|l| l.contains("\"kind\":\"aggregate\"")).unwrap();
    assert!(
        field(agg, "aggregate_ms") > 0.0 && field(agg, "decode_ms") > 0.0,
        "{agg}"
    );
}

/// Pinning threads to cores (on Linux — sched_setaffinity, on other OSes — a no-op): the pool works.
#[test]
fn pinned_thread_pool_executes_queries() {
    let f = fixture(2000, 2, 8, 128);
    let ctx = ExecCtx::new(3, rdb_common::mem::MemoryBudget::unlimited(), 1_000_000, true).unwrap();
    let q = TopNQuery {
        filter: Pred::All,
        sort: SortSpec {
            by: SortBy::Col(4),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 10,
        columns: vec![3],
    };
    assert_eq!(exec_topn(&ctx, &f.naive.schema, &f.segs, &q).unwrap(), f.naive.topn(&q));
}

/// Far more rows share the sort value (or are null) than the tie buffer holds: ties are resolved by
/// document key in bounded portions, and the result must stay exactly the naive one.
#[test]
fn topn_with_massive_ties_and_nulls_matches_naive() {
    let n = 30_000;
    let mut rows = gen_rows(n, 77, "doc-");
    for (i, r) in rows.iter_mut().enumerate() {
        // rate: one value for ~70% of rows, null for ~20%, a few better/worse values
        r[3] = match i % 10 {
            0 | 1 => Value::Null,
            2 => Value::F64((i % 7) as f64),
            _ => Value::F64(3.0),
        };
        // qty: two values only
        r[5] = Value::I64((i % 2) as i64);
    }
    for (nsegs, br) in [(1, 1024), (2, 256)] {
        let f = fixture_rows(rows.clone(), nsegs, br);
        let mut checked = 0;
        for p in [Pred::All, Pred::Exists(1)] {
            for s in sorts() {
                for (offset, limit) in [(0, 50), (4990, 20), (0, 1), (0, 6000)] {
                    let q = TopNQuery {
                        filter: p.clone(),
                        sort: s.clone(),
                        offset,
                        limit,
                        columns: vec![3, 5],
                    };
                    let got = exec_topn(&f.ctx, &f.naive.schema, &f.segs, &q).unwrap();
                    let want = f.naive.topn(&q);
                    assert_eq!(got.total, want.total);
                    assert_eq!(
                        got.rows, want.rows,
                        "segs={nsegs} {p:?} {s:?} offset {offset} limit {limit}"
                    );
                    checked += 1;
                }
            }
        }
        assert!(checked >= 100, "{checked}");
    }
}

/// count_distinct over an integer column counts exact i64 values: neighbours above 2^53 collapse
/// into one value when converted to f64 and must still be counted separately.
#[test]
fn count_distinct_on_large_integers_is_not_merged_by_float_rounding() {
    let n = 4000usize;
    let mut rows = gen_rows(n, 5, "doc-");
    let base = (1i64 << 53) + 1;
    for (i, r) in rows.iter_mut().enumerate() {
        r[5] = Value::I64(base + i as i64); // every second value is not representable as f64
    }
    for (nsegs, br) in [(1, 512), (3, 256)] {
        let f = fixture_rows(rows.clone(), nsegs, br);
        for filter in [Pred::All, Pred::Exists(1)] {
            let q = AggQuery {
                filter,
                group_by: vec![],
                aggs: vec![AggSpec {
                    func: AggFunc::CountDistinct,
                    arg: AggArg::Col(5),
                }],
            };
            let want = match f.naive.agg(&q).groups[0].1[0] {
                rdb_engine::agg::AggOut::Distinct(v) => v,
                ref o => panic!("{o:?}"),
            };
            let got = match exec_agg(&f.ctx, &f.naive.schema, &f.segs, &q).unwrap().groups[0].1[0] {
                rdb_engine::agg::AggOut::Distinct(v) => v,
                ref o => panic!("{o:?}"),
            };
            assert!(want > 3700.0, "the reference counts exact integers: {want}");
            assert!((got - want).abs() / want < 0.05, "HLL estimate {got}, exact {want}");
        }
    }
}
