//! Сверка движка с наивной эталонной реализацией на случайных данных и запросах.
use cdb_codec::compress::Compression;
use cdb_common::hash::hash_u64;
use cdb_engine::agg::{AggArg, AggFunc, AggOut, AggSpec};
use cdb_engine::expr::CmpOp;
use cdb_engine::naive::NaiveTable;
use cdb_engine::query::{exec_agg, exec_topn, AggQuery, AggResult, ExecCtx, TopNQuery};
use cdb_engine::schema::{col, TableSchema, Value};
use cdb_engine::segbuild::write_segment;
use cdb_engine::topn::{SortBy, SortSpec};
use cdb_engine::{Array, Batch, Expr, Pred, SegmentView};
use cdb_format::segment::WriteOpts;
use cdb_format::storage::MemStorage;
use cdb_format::{BlockCache, ColType, SegmentReader};
use std::sync::Arc;

const GROUPS: [&str; 6] = ["alpha", "бета", "γάμμα", "デルタ", "", "ε 🏥"];
const OWNERS: usize = 40;

// колонки: 0 doc_key, 1 group, 2 owner, 3 rate(f64, много равных), 4 amount(f64), 5 qty(i64), 6 den(f64, бывают нули),
// 7 sparse(f64), 8 always_null(f64), 9 tag(keyword, высокая кардинальность)
fn schema() -> TableSchema {
    TableSchema::new(
        vec![
            col(0, "doc_key", ColType::Keyword),
            col(1, "group", ColType::Keyword),
            col(2, "owner", ColType::Keyword),
            col(3, "rate", ColType::F64),
            col(4, "amount", ColType::F64),
            col(5, "qty", ColType::I64),
            col(6, "den", ColType::F64),
            col(7, "sparse", ColType::F64),
            col(8, "always_null", ColType::F64),
            col(9, "tag", ColType::Keyword),
        ],
        0,
        vec![1, 2],
    )
    .unwrap()
}

fn gen_rows(n: usize, seed: u64, key_prefix: &str) -> Vec<Vec<Value>> {
    let h = |i: usize, s: u64| hash_u64(seed.wrapping_mul(31) ^ (i as u64) ^ (s << 44));
    (0..n)
        .map(|i| {
            let null = |s: u64, pct: u64| h(i, s) % 100 < pct;
            vec![
                Value::Str(format!("{key_prefix}{:06}", h(i, 1) % 1_000_000 * 1000 + i as u64 % 1000).into_bytes()),
                if null(2, 5) {
                    Value::Null
                } else {
                    Value::str(GROUPS[(h(i, 3) % 6) as usize])
                },
                Value::Str(format!("owner-{:03}", h(i, 4) % OWNERS as u64).into_bytes()),
                if null(5, 10) {
                    Value::Null
                } else {
                    Value::F64((h(i, 6) % 21) as f64 / 20.0)
                },
                match h(i, 7) % 50 {
                    0 => Value::Null,
                    1 => Value::F64(-0.0),
                    2 => Value::F64(1e300),
                    3 => Value::F64(-1e300),
                    4 => Value::F64(5e-324),
                    _ => Value::F64((h(i, 8) % 2_000_001) as f64 / 100.0 - 10_000.0),
                },
                if null(9, 3) {
                    Value::Null
                } else {
                    Value::I64((h(i, 10) % 2001) as i64 - 1000)
                },
                Value::F64((h(i, 11) % 5) as f64),
                if h(i, 12) % 200 == 0 {
                    Value::F64(i as f64)
                } else {
                    Value::Null
                },
                Value::Null,
                Value::Str(format!("t{}", h(i, 13) % (n as u64 / 2 + 1)).into_bytes()),
            ]
        })
        .collect()
}

fn to_batch(schema: &TableSchema, rows: &[Vec<Value>]) -> Batch {
    let mut b = Batch::new(rows.len());
    for (ci, def) in schema.columns.iter().enumerate() {
        let vals: Vec<Value> = rows.iter().map(|r| r[ci].clone()).collect();
        if vals.iter().all(|v| v.is_null()) {
            continue; // колонки нет в батче
        }
        b = b.with(def.id, Array::from_values(&vals));
    }
    b
}

struct Fixture {
    naive: NaiveTable,
    segs: Vec<SegmentView>,
    ctx: ExecCtx,
}

/// Данные раскладываются по `nsegs` сегментам (как по шардам) с маленькими блоками.
fn fixture(n: usize, nsegs: usize, seed: u64, block_rows: u32) -> Fixture {
    let schema = schema();
    let rows = gen_rows(n, seed, "doc-");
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

fn preds(seed: u64) -> Vec<Pred> {
    let owner = |i: u64| Value::Str(format!("owner-{:03}", i % OWNERS as u64).into_bytes());
    vec![
        Pred::All,
        Pred::Eq(1, Value::str("бета")),
        Pred::Eq(1, Value::str("")),
        Pred::Eq(1, Value::str("нет такого")),
        Pred::Eq(2, owner(seed)),
        Pred::In(
            2,
            vec![owner(seed + 1), owner(seed + 2), Value::str("missing"), owner(seed + 9)],
        ),
        Pred::range(2, Some((owner(5), true)), Some((owner(12), false))),
        Pred::range(1, Some((Value::str("b"), false)), None),
        Pred::range(3, Some((Value::F64(0.25), true)), Some((Value::F64(0.75), true))),
        Pred::range(3, Some((Value::F64(0.5), false)), None),
        Pred::range(4, None, Some((Value::F64(0.0), false))),
        Pred::range(4, Some((Value::F64(1e299), true)), None),
        Pred::range(5, Some((Value::I64(-10), true)), Some((Value::I64(10), false))),
        Pred::range(5, Some((Value::F64(0.5), true)), Some((Value::F64(100.5), true))),
        Pred::Eq(5, Value::I64(7)),
        Pred::Eq(3, Value::F64(0.5)),
        Pred::Eq(4, Value::F64(0.0)),
        Pred::In(
            5,
            vec![Value::I64(1), Value::I64(-1000), Value::I64(1000), Value::F64(3.0)],
        ),
        Pred::Exists(7),
        Pred::Exists(8),
        Pred::Exists(1),
        Pred::Not(Box::new(Pred::Exists(3))),
        Pred::Not(Box::new(Pred::Eq(1, Value::str("alpha")))),
        Pred::And(vec![
            Pred::Eq(1, Value::str("alpha")),
            Pred::range(3, Some((Value::F64(0.3), true)), None),
            Pred::Not(Box::new(Pred::Exists(7))),
        ]),
        Pred::Or(vec![Pred::Eq(2, owner(3)), Pred::Eq(5, Value::I64(0)), Pred::Exists(7)]),
        Pred::And(vec![Pred::Eq(2, owner(seed + 4)), Pred::Eq(1, Value::str("デルタ"))]),
        Pred::Expr(Expr::col(4).div(Expr::col(6)).cmp(CmpOp::Gt, Expr::lit(100.0))),
        Pred::And(vec![
            Pred::Exists(1),
            Pred::Expr(Expr::col(3).mul(Expr::lit(2.0)).cmp(CmpOp::Le, Expr::col(6))),
        ]),
        Pred::Eq(9, Value::str("t7")),
        Pred::Eq(0, Value::str("doc-does-not-exist")),
        Pred::And(vec![]),
        Pred::Or(vec![]),
    ]
}

fn sorts() -> Vec<SortSpec> {
    let mut v = Vec::new();
    for desc in [true, false] {
        for nulls_first in [true, false] {
            v.push(SortSpec {
                by: SortBy::Col(3),
                desc,
                nulls_first,
            }); // много равных значений
            v.push(SortSpec {
                by: SortBy::Col(4),
                desc,
                nulls_first,
            });
            v.push(SortSpec {
                by: SortBy::Col(5),
                desc,
                nulls_first,
            });
        }
        v.push(SortSpec {
            by: SortBy::Col(8),
            desc,
            nulls_first: false,
        }); // колонки нет: всё null
        v.push(SortSpec {
            by: SortBy::Col(7),
            desc,
            nulls_first: desc,
        }); // разреженная
        v.push(SortSpec {
            by: SortBy::Expr(Expr::col(4).div(Expr::col(6))),
            desc,
            nulls_first: !desc,
        });
        v.push(SortSpec {
            by: SortBy::Expr(Expr::col(3).add(Expr::col(5))),
            desc,
            nulls_first: false,
        });
    }
    v
}

#[test]
fn topn_matches_naive() {
    for (n, nsegs, br) in [(6000, 1, 512), (6000, 3, 256), (700, 5, 64)] {
        let f = fixture(n, nsegs, 42 + nsegs as u64, br);
        let mut checked = 0;
        for (pi, p) in preds(nsegs as u64).iter().enumerate() {
            for (si, s) in sorts().iter().enumerate() {
                if (pi + si) % 3 != 0 && pi > 4 {
                    continue; // прореживание комбинаций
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

fn close(a: f64, b: f64) -> bool {
    a == b
        || (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1e-300)
        || (a.abs() > 1e290 && b.abs() > 1e290 && (a / b - 1.0).abs() < 1e-9)
}

fn assert_agg_eq(got: &AggResult, want: &AggResult, ctx: &str) {
    assert_eq!(got.total, want.total, "{ctx}");
    assert_eq!(got.groups.len(), want.groups.len(), "{ctx}: число групп");
    for ((gk, gv), (wk, wv)) in got.groups.iter().zip(&want.groups) {
        assert_eq!(gk, wk, "{ctx}");
        for (i, (g, w)) in gv.iter().zip(wv).enumerate() {
            let ok = match (g, w) {
                (AggOut::Count(a), AggOut::Count(b)) => a == b,
                (AggOut::Int(a), AggOut::Int(b)) => a == b,
                (AggOut::Float(a), AggOut::Float(b)) => match (a, b) {
                    (Some(a), Some(b)) => close(*a, *b),
                    (a, b) => a == b,
                },
                (
                    AggOut::Stats {
                        count: c1,
                        sum: s1,
                        min: mn1,
                        max: mx1,
                        avg: a1,
                    },
                    AggOut::Stats {
                        count: c2,
                        sum: s2,
                        min: mn2,
                        max: mx2,
                        avg: a2,
                    },
                ) => {
                    c1 == c2
                        && close(*s1, *s2)
                        && mn1 == mn2
                        && mx1 == mx2
                        && a1.zip(*a2).is_none_or(|(x, y)| close(x, y))
                        && a1.is_some() == a2.is_some()
                }
                // HLL: стандартная ошибка 1,6% → допускаем 6% (или ±2 на малых значениях)
                (AggOut::Distinct(a), AggOut::Distinct(b)) => (a - b).abs() <= (0.06 * b).max(2.0),
                _ => false,
            };
            assert!(ok, "{ctx}: группа {gk:?} агрегат #{i}: получено {g:?}, ожидалось {w:?}");
        }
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
            for group_by in [vec![], vec![1], vec![2], vec![1, 2], vec![1, 8]] {
                if !group_by.is_empty() && pi % 4 != 0 {
                    continue;
                }
                let group_by: Vec<u32> = group_by.into_iter().filter(|g| *g != 8).collect();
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
    }
}

#[test]
fn deletes_are_invisible() {
    let mut f = fixture(3000, 2, 99, 256);
    // удаляем каждую третью строку первого сегмента и всё со значением group = alpha во втором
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
    assert!(topn(SortBy::Col(1), vec![]).is_err(), "сортировка по keyword");
    assert!(topn(SortBy::Col(77), vec![]).is_err(), "нет колонки");
    assert!(topn(SortBy::Col(3), vec![77]).is_err());
    assert!(
        topn(SortBy::Expr(Expr::col(3).cmp(CmpOp::Lt, Expr::lit(1.0))), vec![]).is_err(),
        "булево выражение в сортировке"
    );
    assert!(
        topn(SortBy::Expr(Expr::col(1).add(Expr::lit(1.0))), vec![]).is_err(),
        "keyword в арифметике"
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
        "group by по числу"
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
        "sum по keyword"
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
        "небулево выражение в фильтре"
    );
    assert!(f.segs[0]
        .filter(&Pred::range(1, Some((Value::F64(1.0), true)), None))
        .is_err());
    // бюджет памяти: запрос отклоняется понятной ошибкой
    let tight = ExecCtx::new(
        2,
        cdb_common::mem::MemoryBudget::new(1 << 20, 1 << 20, 1024, 1 << 20),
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
