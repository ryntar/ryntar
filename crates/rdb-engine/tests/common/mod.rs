#![allow(dead_code, unused_imports)]
//! Shared test helpers: schema, row generator, sets of predicates and sort orders, aggregate comparison.
use rdb_codec::compress::Compression;
use rdb_common::hash::hash_u64;
use rdb_engine::agg::{AggArg, AggFunc, AggOut, AggSpec};
use rdb_engine::expr::CmpOp;
use rdb_engine::naive::NaiveTable;
use rdb_engine::query::{exec_agg, exec_topn, AggQuery, AggResult, ExecCtx, TopNQuery};
use rdb_engine::schema::{col, TableSchema, Value};
use rdb_engine::segbuild::write_segment;
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::{Array, Batch, Expr, Pred, SegmentView};
use rdb_format::segment::WriteOpts;
use rdb_format::storage::MemStorage;
use rdb_format::{BlockCache, ColType, SegmentReader};
use std::sync::Arc;

pub const GROUPS: [&str; 6] = ["alpha", "beta", "γάμμα", "デルタ", "", "ε 🏥"];
pub const OWNERS: usize = 40;

// columns: 0 doc_key, 1 group, 2 owner, 3 rate(f64, many equal), 4 amount(f64), 5 qty(i64), 6 den(f64, has zeros),
// 7 sparse(f64), 8 always_null(f64), 9 tag(keyword, high cardinality)
pub fn schema() -> TableSchema {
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

pub fn gen_rows(n: usize, seed: u64, key_prefix: &str) -> Vec<Vec<Value>> {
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
                    5 => Value::F64(f64::NAN),
                    6 => Value::F64(f64::INFINITY),
                    7 => Value::F64(f64::NEG_INFINITY),
                    8 => Value::F64(f64::from_bits(0xfff8_0000_0000_0001)), // "negative" NaN with payload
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

pub fn to_batch(schema: &TableSchema, rows: &[Vec<Value>]) -> Batch {
    let mut b = Batch::new(rows.len());
    for (ci, def) in schema.columns.iter().enumerate() {
        let vals: Vec<Value> = rows.iter().map(|r| r[ci].clone()).collect();
        if vals.iter().all(|v| v.is_null()) {
            continue; // the column is absent from the batch
        }
        b = b.with(def.id, Array::from_values(&vals).unwrap());
    }
    b
}

pub fn preds(seed: u64) -> Vec<Pred> {
    let owner = |i: u64| Value::Str(format!("owner-{:03}", i % OWNERS as u64).into_bytes());
    vec![
        Pred::All,
        Pred::Eq(1, Value::str("beta")),
        Pred::Eq(1, Value::str("")),
        Pred::Eq(1, Value::str("no such value")),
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

pub fn sorts() -> Vec<SortSpec> {
    let mut v = Vec::new();
    for desc in [true, false] {
        for nulls_first in [true, false] {
            v.push(SortSpec {
                by: SortBy::Col(3),
                desc,
                nulls_first,
            }); // many equal values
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
        }); // the column is absent: all null
        v.push(SortSpec {
            by: SortBy::Col(7),
            desc,
            nulls_first: desc,
        }); // sparse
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

pub fn close(a: f64, b: f64) -> bool {
    if (a.is_nan() && b.is_nan()) || (a.is_infinite() && b.is_infinite() && a.signum() == b.signum()) {
        return true;
    }
    a == b
        || a.is_finite() && b.is_finite() && (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1e-300)
        || (a.abs() > 1e290 && b.abs() > 1e290 && (a / b - 1.0).abs() < 1e-9)
}

pub fn assert_agg_eq(got: &AggResult, want: &AggResult, ctx: &str) {
    assert_eq!(got.total, want.total, "{ctx}");
    assert_eq!(got.groups.len(), want.groups.len(), "{ctx}: group count");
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
                // HLL: standard error 1.6% → allow 6% (or ±2 at small values)
                (AggOut::Distinct(a), AggOut::Distinct(b)) => (a - b).abs() <= (0.06 * b).max(2.0),
                _ => false,
            };
            assert!(ok, "{ctx}: group {gk:?} aggregate #{i}: got {g:?}, expected {w:?}");
        }
    }
}
