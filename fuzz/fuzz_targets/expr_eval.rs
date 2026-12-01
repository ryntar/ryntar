#![no_main]
//! Expression engine: a random tree built from bytes; vectorized evaluation is checked against a row-by-row reference.
use cdb_engine::expr::{eval_scalar, CmpOp, CompiledExpr, Expr, ScalarVal, SliceSource};
use libfuzzer_sys::fuzz_target;

fn build(d: &mut &[u8], depth: u32) -> Expr {
    let Some((&b, rest)) = d.split_first() else { return Expr::Lit(1.0) };
    *d = rest;
    if depth > 6 {
        return Expr::Col((b % 4) as u32);
    }
    let cmp = |d: &mut &[u8]| build(d, depth + 1).cmp([CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge, CmpOp::Eq, CmpOp::Ne][(b as usize >> 4) % 6], build(d, depth + 1));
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
        _ => Expr::if_else(cmp(d).not().or(build(d, depth + 1).is_null()), build(d, depth + 1), build(d, depth + 1)),
    }
}

fuzz_target!(|data: &[u8]| {
    if data.len() < 8 {
        return;
    }
    let (seed, mut rest) = data.split_at(4);
    let e = build(&mut rest, 0);
    let rows = 70usize;
    let special = [0.0, -0.0, 1.0, -3.5, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e308, 5e-324];
    let col = |c: u32, r: usize| -> Option<f64> {
        let x = seed[(c as usize) % 4] as usize + r * 7 + c as usize * 13;
        (x % 5 != 0).then(|| special[x % special.len()])
    };
    let Ok(ce) = CompiledExpr::compile(&e) else { return };
    if ce.is_bool() {
        return;
    }
    let mut ev = ce.evaluator();
    let (vals, valid) = ev.eval_num(&mut SliceSource { rows, cols: &col }).expect("eval");
    for i in 0..rows {
        let want = match eval_scalar(&e, &|c| col(c, i)) {
            ScalarVal::Num(v) => v,
            _ => unreachable!(),
        };
        let got = valid.is_none_or(|v| v.get(i)).then(|| vals[i]);
        let canon = |v: f64| if v.is_nan() { f64::NAN.to_bits() } else { v.to_bits() };
        assert_eq!(got.map(canon), want.map(canon), "row {i} expr {e:?}");
    }
});
