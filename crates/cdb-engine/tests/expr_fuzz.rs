//! Детерминированный fuzz движка выражений на stable (зеркало fuzz-цели `expr_eval`): случайные деревья,
//! данные с NaN, бесконечностями, −0, денормализованными числами и null; векторный результат сверяется
//! с построчным эталоном бит-в-бит. Число итераций: `CDB_FUZZ_ITERS` (по умолчанию 3000).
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
        // 70 и 200 строк: неполное последнее слово битовой карты и несколько слов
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
                    // знак и нагрузка NaN не определены стандартом (зависят от порядка операндов) — NaN равен NaN
                    let canon = |v: f64| if v.is_nan() { f64::NAN.to_bits() } else { v.to_bits() };
                    assert_eq!(
                        got.map(canon),
                        want.map(canon),
                        "итерация {it}, строк {rows}, строка {i}: {e:?}"
                    );
                }
            }
        }
    }
}

/// Регрессия (AddressSanitizer: stack-overflow в `Builder::add`): очень глубокое выражение — цепочка из
/// 300 тыс. слагаемых — компилируется, вычисляется и освобождается без рекурсии по глубине дерева.
#[test]
fn very_deep_expression_does_not_overflow_the_stack() {
    let depth = 300_000u32;
    // запускаем в потоке с маленьким стеком: рекурсивная реализация упала бы здесь наверняка
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(move || {
            let mut e = Expr::col(0);
            for i in 1..depth {
                e = e.add(Expr::col(i % 4).mul(Expr::lit((i % 7) as f64)));
            }
            let ce = CompiledExpr::compile(&e).unwrap();
            // каждое сложение — свой узел; общие колонки, литералы и произведения (28 сочетаний) переиспользуются
            // и живут до последнего использования, поэтому одновременно живых векторов — десятки, а не сотни тысяч
            assert!(
                ce.node_count() as u32 >= depth && ce.node_count() as u32 <= depth + 64,
                "узлов {}",
                ce.node_count()
            );
            assert!(ce.max_live() <= 48, "живых регистров {}", ce.max_live());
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
            drop(e); // итеративный Drop
        })
        .unwrap()
        .join()
        .unwrap();
}
