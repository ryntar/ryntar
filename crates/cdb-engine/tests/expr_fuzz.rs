//! Deterministic fuzz of the expression engine on stable (a mirror of the `expr_eval` fuzz target): random trees,
//! data with NaN, infinities, −0, denormals and null; the vector result is compared
//! bit for bit with the row-by-row reference. Iteration count: `CDB_FUZZ_ITERS` (default 3000).
use cdb_common::hash::hash_u64;
use cdb_engine::expr::{eval_scalar, CmpOp, CompiledExpr, Expr, ScalarVal, SliceSource};

fn build(d: &mut &[u8], depth: u32) -> Expr {
    let Some((&b, rest)) = d.split_first() else {
        return Expr::Lit(1.0);
    };
    *d = rest;
    if depth > 6 {
        return Expr::Col((b % 4) as u32);
    }
    let ops = [CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge, CmpOp::Eq, CmpOp::Ne];
    let cmp = |d: &mut &[u8]| build(d, depth + 1).cmp(ops[(b as usize >> 4) % 6], build(d, depth + 1));
    match b % 12 {
        0 | 1 => Expr::Col((b >> 4) as u32 % 4),
        2 => Expr::Lit(((b >> 4) as f64) - 8.0),
        3 => Expr::Null,
        4 => build(d, depth + 1).add(build(d, depth + 1)),
        5 => build(d, depth + 1).sub(build(d, depth + 1)),
        6 => build(d, depth + 1).mul(build(d, depth + 1)),
        7 => build(d, depth + 1).div(build(d, depth + 1)),
        8 => build(d, depth + 1).neg(),
        9 => build(d, depth + 1).coalesce(build(d, depth + 1)),
        10 => Expr::if_else(cmp(d), build(d, depth + 1), build(d, depth + 1)),
        _ => Expr::if_else(
            cmp(d).not().or(build(d, depth + 1).is_null()),
            build(d, depth + 1),
            build(d, depth + 1),
        ),
    }
}

#[test]
fn random_expressions_with_special_values_match_scalar() {
    let iters: u64 = std::env::var("CDB_FUZZ_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3000);
    let special = [
        0.0,
        -0.0,
        1.0,
        -3.5,
        2.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        1e308,
        5e-324,
        -1e308,
    ];
    for it in 0..iters {
        let bytes: Vec<u8> = (0..48).map(|k| (hash_u64(it * 64 + k) >> 13) as u8).collect();
        let mut rest = &bytes[..];
        let e = build(&mut rest, 0);
        // 70 and 200 rows: an incomplete last bitmap word and several words
        for rows in [1usize, 64, 70, 200] {
            let col = |c: u32, r: usize| -> Option<f64> {
                let x = hash_u64(it ^ ((c as u64) << 20) ^ ((r as u64) << 32));
                (!x.is_multiple_of(5)).then(|| special[(x >> 8) as usize % special.len()])
            };
            let ce = CompiledExpr::compile(&e).unwrap();
            let mut ev = ce.evaluator();
            for _pass in 0..2 {
                let (vals, valid) = ev.eval_num(&mut SliceSource { rows, cols: &col }).unwrap();
                for i in 0..rows {
                    let want = match eval_scalar(&e, &|c| col(c, i)) {
                        ScalarVal::Num(v) => v,
                        _ => unreachable!(),
                    };
                    let got = valid.is_none_or(|v| v.get(i)).then(|| vals[i]);
                    // NaN sign and payload are not defined by the standard (they depend on operand order) — NaN equals NaN
                    let canon = |v: f64| if v.is_nan() { f64::NAN.to_bits() } else { v.to_bits() };
                    assert_eq!(
                        got.map(canon),
                        want.map(canon),
                        "iteration {it}, rows {rows}, row {i}: {e:?}"
                    );
                }
            }
        }
    }
}

/// Regression (AddressSanitizer: stack-overflow in `Builder::add`): a very deep expression — a chain of
/// 300K terms — compiles, evaluates and is released without recursion over tree depth.
#[test]
fn very_deep_expression_does_not_overflow_the_stack() {
    let depth = 300_000u32;
    // run in a thread with a small stack: a recursive implementation would certainly fail here
    cdb_common::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(move || {
            let mut e = Expr::col(0);
            for i in 1..depth {
                e = e.add(Expr::col(i % 4).mul(Expr::lit((i % 7) as f64)));
            }
            let ce = CompiledExpr::compile(&e).unwrap();
            // each addition is its own node; shared columns, literals and products (28 combinations) are reused
            // and live until last use, so simultaneously live vectors number in the dozens, not hundreds of thousands
            assert!(
                ce.node_count() as u32 >= depth && ce.node_count() as u32 <= depth + 64,
                "nodes {}",
                ce.node_count()
            );
            assert!(ce.max_live() <= 48, "live registers {}", ce.max_live());
            let col = |c: u32, r: usize| Some((c as usize + r) as f64);
            let mut ev = ce.evaluator();
            let (vals, valid) = ev.eval_num(&mut SliceSource { rows: 3, cols: &col }).unwrap();
            assert!(valid.is_none());
            for (r, v) in vals.iter().enumerate() {
                let mut want = r as f64;
                for i in 1..depth {
                    want += ((i % 4) as usize + r) as f64 * (i % 7) as f64;
                }
                assert_eq!(*v, want);
            }
            drop(e); // iterative Drop
        })
        .unwrap()
        .join()
        .unwrap();
}
