//! Сканирование сегмента: предикаты с pushdown в индексы (обратный индекс, min/max блоков, словарь).
//!
//! Результат фильтра — Roaring-битмап номеров строк сегмента. Остальные колонки читаются позже и
//! только для прошедших фильтр строк (поздняя материализация).
use crate::expr::{CompiledExpr, Expr};
use crate::schema::Value;
use crate::segbuild::{f64_key, i64_key};
use cdb_codec::{simd, Bitmap};
use cdb_common::metrics::METRICS;
use cdb_common::{Error, Result};
use cdb_format::segment::{ColumnMeta, SegmentReader};
use cdb_format::ColType;
use roaring::RoaringBitmap;
use std::sync::Arc;

/// Буферы распаковки потока.
#[derive(Default)]
pub struct Scratch {
    f: Vec<f64>,
    i: Vec<i64>,
}

/// Сегмент + битовая карта удалённых строк: то, что видит запрос.
#[derive(Clone, Debug)]
pub struct SegmentView {
    pub reader: Arc<SegmentReader>,
    pub deletes: Option<Arc<RoaringBitmap>>,
    /// Профиль текущего запроса: в него рабочие потоки складывают времена стадий.
    pub profile: Option<Arc<cdb_common::stage::Profile>>,
    /// Разрешено ли дробить работу на задачи пула (см. `par.rs`); решает исполнитель запроса.
    pub par: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bound {
    pub value: Value,
    pub inclusive: bool,
}

/// Предикат фильтра.
#[derive(Clone, Debug, PartialEq)]
pub enum Pred {
    All,
    Eq(u32, Value),
    In(u32, Vec<Value>),
    Range {
        col: u32,
        lo: Option<Bound>,
        hi: Option<Bound>,
    },
    Exists(u32),
    And(Vec<Pred>),
    Or(Vec<Pred>),
    Not(Box<Pred>),
    /// Произвольное булево выражение над числовыми колонками.
    Expr(Expr),
}

impl Pred {
    pub fn range(col: u32, lo: Option<(Value, bool)>, hi: Option<(Value, bool)>) -> Pred {
        Pred::Range {
            col,
            lo: lo.map(|(value, inclusive)| Bound { value, inclusive }),
            hi: hi.map(|(value, inclusive)| Bound { value, inclusive }),
        }
    }
    /// Оценка стоимости для порядка вычисления конъюнкции: сначала индексные предикаты.
    fn cost(&self) -> u32 {
        match self {
            Pred::All => 0,
            Pred::Eq(..) => 1,
            Pred::In(..) => 2,
            Pred::Exists(..) => 3,
            Pred::Range { .. } => 4,
            Pred::And(_) | Pred::Or(_) | Pred::Not(_) => 5,
            Pred::Expr(_) => 9,
        }
    }
}

fn add_block_bits(sel: &mut RoaringBitmap, base: u32, bits: &Bitmap) {
    if bits.none() {
        return;
    }
    if bits.all() {
        sel.insert_range(base..base + bits.len() as u32);
        return;
    }
    let _ = sel.append(bits.iter_ones().map(|i| base + i as u32));
}

impl SegmentView {
    pub fn new(reader: Arc<SegmentReader>) -> Self {
        SegmentView {
            reader,
            deletes: None,
            profile: None,
            par: true,
        }
    }
    /// Представление сегмента для одного запроса: профиль стадий и режим параллелизма.
    pub fn for_query(&self, profile: Arc<cdb_common::stage::Profile>, par: bool) -> Self {
        SegmentView {
            reader: self.reader.clone(),
            deletes: self.deletes.clone(),
            profile: Some(profile),
            par,
        }
    }
    /// Выполнить листовую задачу, отнеся её времена стадий к профилю запроса.
    #[inline]
    pub fn scope<T>(&self, f: impl FnOnce() -> T) -> T {
        match &self.profile {
            Some(p) => p.scope(f),
            None => f(),
        }
    }
    pub fn num_rows(&self) -> u32 {
        self.reader.num_rows() as u32
    }
    /// Живые строки (без удалённых).
    pub fn live(&self) -> RoaringBitmap {
        let mut all = RoaringBitmap::new();
        all.insert_range(0..self.num_rows());
        if let Some(d) = &self.deletes {
            all -= &**d;
        }
        all
    }
    pub fn live_count(&self) -> u64 {
        self.num_rows() as u64 - self.deletes.as_ref().map_or(0, |d| d.len())
    }

    /// Вычислить предикат: строки сегмента, прошедшие фильтр (удалённые исключены).
    pub fn filter(&self, pred: &Pred) -> Result<RoaringBitmap> {
        let mut sel = self.eval(pred, None)?;
        if let Some(d) = &self.deletes {
            sel -= &**d;
        }
        METRICS.rows_scanned_total.add(sel.len());
        Ok(sel)
    }

    fn block_range(&self, b: usize) -> std::ops::Range<u32> {
        let base = (b * self.reader.block_rows()) as u32;
        base..base + self.reader.rows_in_block(b) as u32
    }

    fn has_candidates(restrict: Option<&RoaringBitmap>, r: std::ops::Range<u32>) -> bool {
        restrict.is_none_or(|s| s.range_cardinality(r) > 0)
    }

    fn eval(&self, pred: &Pred, restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let n = self.num_rows();
        let universe = || match restrict {
            Some(r) => r.clone(),
            None => {
                let mut a = RoaringBitmap::new();
                a.insert_range(0..n);
                a
            }
        };
        Ok(match pred {
            Pred::All => universe(),
            Pred::And(ps) => {
                if ps.is_empty() {
                    return Ok(universe());
                }
                let mut order: Vec<&Pred> = ps.iter().collect();
                order.sort_by_key(|p| p.cost());
                let mut acc = self.eval(order[0], restrict)?;
                for p in &order[1..] {
                    if acc.is_empty() {
                        break;
                    }
                    // следующие предикаты смотрят только блоки, где ещё есть кандидаты
                    acc &= self.eval(p, Some(&acc))?;
                }
                if let Some(r) = restrict {
                    acc &= r;
                }
                acc
            }
            Pred::Or(ps) => {
                let mut acc = RoaringBitmap::new();
                for p in ps {
                    acc |= self.eval(p, restrict)?;
                }
                acc
            }
            Pred::Not(p) => {
                let mut u = universe();
                u -= self.eval(p, restrict)?;
                u
            }
            Pred::Exists(col) => self.eval_exists(*col, restrict)?,
            Pred::Eq(col, v) => self.eval_in(*col, std::slice::from_ref(v), restrict)?,
            Pred::In(col, vs) => self.eval_in(*col, vs, restrict)?,
            Pred::Range { col, lo, hi } => self.eval_range(*col, lo.as_ref(), hi.as_ref(), restrict)?,
            Pred::Expr(e) => self.eval_expr(e, restrict)?,
        })
    }

    fn eval_exists(&self, col: u32, restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let mut sel = RoaringBitmap::new();
        let Some(meta) = self.reader.column(col)? else {
            return Ok(sel);
        };
        for (b, bm) in meta.blocks.iter().enumerate() {
            let r = self.block_range(b);
            if bm.null_count == 0 {
                sel.insert_range(r);
            } else if (bm.null_count as usize) < r.len() && Self::has_candidates(restrict, r.clone()) {
                let blk = self.reader.block(&meta, b)?;
                if let Some(rs) = restrict.filter(|rs| rs.range_cardinality(r.clone()) * 16 <= r.len() as u64) {
                    for row in rs.range(r.clone()) {
                        let i = (row - r.start) as usize;
                        let present = if meta.ty == ColType::F64 {
                            blk.get_f64(i)?.is_some()
                        } else {
                            blk.get_i64(i)?.is_some()
                        };
                        if present {
                            sel.push(row);
                        }
                    }
                } else if let Some(v) = blk.validity() {
                    add_block_bits(&mut sel, r.start, &v);
                }
            }
        }
        Ok(sel)
    }

    /// Сканирование блоков колонки с отсечением по min/max: `overlap(min, max)` говорит, может ли блок
    /// содержать подходящие значения, `contains_all` — что подходят все; `test` проверяет распакованный
    /// блок, `test_row` — одну строку точечным доступом. Блоки проверяются параллельно.
    fn scan_blocks(
        &self,
        meta: &ColumnMeta,
        restrict: Option<&RoaringBitmap>,
        overlap: impl Fn(u64, u64) -> bool + Sync,
        contains_all: impl Fn(u64, u64) -> bool + Sync,
        test: impl Fn(&cdb_codec::EncodedBlock, &mut Scratch) -> Result<Bitmap> + Sync,
        test_row: impl Fn(&cdb_codec::EncodedBlock, usize) -> Result<bool> + Sync,
    ) -> Result<RoaringBitmap> {
        enum Out {
            Skip,
            Full,
            Bits(Bitmap),
            Rows(Vec<u32>),
        }
        let one = |b: usize, scratch: &mut Scratch| -> Result<Out> {
            let bm = &meta.blocks[b];
            let r = self.block_range(b);
            if !bm.has_minmax || !overlap(bm.min, bm.max) || !Self::has_candidates(restrict, r.clone()) {
                METRICS.blocks_pruned_total.inc();
                return Ok(Out::Skip);
            }
            // блок с NaN нельзя принять целиком по min/max: NaN не удовлетворяет ни одному сравнению
            if bm.null_count == 0 && !bm.has_nan && contains_all(bm.min, bm.max) {
                return Ok(Out::Full); // блок подходит целиком — не читаем его
            }
            let blk = self.reader.block(meta, b)?;
            // кандидатов в блоке мало → проверяем только их точечным доступом, без распаковки блока
            if let Some(rs) = restrict.filter(|rs| rs.range_cardinality(r.clone()) * 16 <= r.len() as u64) {
                let mut rows = Vec::new();
                for row in rs.range(r.clone()) {
                    if test_row(&blk, (row - r.start) as usize)? {
                        rows.push(row);
                    }
                }
                return Ok(Out::Rows(rows));
            }
            let mut bits = test(&blk, scratch)?;
            if let Some(v) = blk.validity() {
                bits.and_assign(&v);
            }
            Ok(Out::Bits(bits))
        };
        let nb = meta.blocks.len();
        let outs: Vec<Result<Out>> = if nb >= 4 {
            // блоки проверяются пачками: один буфер распаковки на пачку
            let chunk = if self.par {
                (nb / (rayon::current_num_threads() * 4).max(1)).clamp(1, 64)
            } else {
                nb
            };
            crate::par::map_range(self.par, nb.div_ceil(chunk), |ci| {
                self.scope(|| {
                    let mut sc = Scratch::default();
                    (ci * chunk..((ci + 1) * chunk).min(nb))
                        .map(|b| one(b, &mut sc))
                        .collect::<Vec<_>>()
                })
            })
            .into_iter()
            .flatten()
            .collect()
        } else {
            let mut sc = Scratch::default();
            (0..nb).map(|b| one(b, &mut sc)).collect()
        };
        let mut sel = RoaringBitmap::new();
        for (b, o) in outs.into_iter().enumerate() {
            let r = self.block_range(b);
            match o? {
                Out::Skip => {}
                Out::Full => {
                    sel.insert_range(r);
                }
                Out::Bits(bits) => add_block_bits(&mut sel, r.start, &bits),
                Out::Rows(rows) => {
                    let _ = sel.append(rows);
                }
            }
        }
        Ok(sel)
    }

    fn eval_in(&self, col: u32, values: &[Value], restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let Some(meta) = self.reader.column(col)? else {
            return Ok(RoaringBitmap::new());
        };
        match meta.ty {
            ColType::Keyword => {
                let mut codes: Vec<i64> = Vec::new();
                for v in values {
                    if let Some(code) = v
                        .as_bytes()
                        .map(|b| self.reader.dict_lookup(&meta, b))
                        .transpose()?
                        .flatten()
                    {
                        codes.push(code as i64);
                    }
                }
                codes.sort_unstable();
                codes.dedup();
                if codes.is_empty() {
                    return Ok(RoaringBitmap::new());
                }
                if meta.kw.is_some_and(|k| k.has_inverted()) {
                    let mut sel = RoaringBitmap::new();
                    for c in &codes {
                        if let Some(p) = self.reader.postings(&meta, *c as u32)? {
                            sel |= &*p;
                        }
                    }
                    return Ok(sel);
                }
                self.scan_codes(&meta, &codes, restrict)
            }
            ColType::I64 => {
                let mut want: Vec<i64> = values
                    .iter()
                    .filter_map(|v| match v {
                        Value::I64(x) => Some(*x),
                        Value::F64(x) if x.fract() == 0.0 && x.abs() < 9e18 => Some(*x as i64),
                        _ => None,
                    })
                    .collect();
                want.sort_unstable();
                want.dedup();
                if want.is_empty() {
                    return Ok(RoaringBitmap::new());
                }
                self.scan_codes(&meta, &want, restrict)
            }
            ColType::F64 => {
                let want: Vec<f64> = values.iter().filter_map(|v| v.as_f64()).collect();
                if want.is_empty() {
                    return Ok(RoaringBitmap::new());
                }
                let keys: Vec<u64> = want.iter().map(|v| f64_key(*v)).collect();
                let (kmin, kmax) = (
                    keys.iter().copied().min().unwrap_or(0),
                    keys.iter().copied().max().unwrap_or(0),
                );
                // −0.0 и +0.0 равны по значению, но различаются ключом — расширяем границы на них
                let zero = want.contains(&0.0);
                self.scan_blocks(
                    &meta,
                    restrict,
                    |mn, mx| {
                        let (bmin, bmax) = (f64_key(f64::from_bits(mn)), f64_key(f64::from_bits(mx)));
                        (bmin <= kmax && bmax >= kmin) || (zero && bmin <= f64_key(0.0) && bmax >= f64_key(-0.0))
                    },
                    |mn, mx| mn == mx && want.len() == 1 && f64::from_bits(mn) == want[0],
                    |blk, sc| {
                        blk.decode_f64(&mut sc.f)?;
                        Ok(Bitmap::from_fn(sc.f.len(), |i| want.iter().any(|w| sc.f[i] == *w)))
                    },
                    |blk, i| Ok(blk.get_f64(i)?.is_some_and(|v| want.contains(&v))),
                )
            }
        }
    }

    /// Строки, где целочисленное значение (или код словаря) входит в отсортированный список.
    fn scan_codes(&self, meta: &ColumnMeta, want: &[i64], restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let (lo, hi) = (want[0], want[want.len() - 1]);
        self.scan_blocks(
            meta,
            restrict,
            |mn, mx| (mn as i64) <= hi && (mx as i64) >= lo && want.iter().any(|w| *w >= mn as i64 && *w <= mx as i64),
            |mn, mx| mn == mx && want.binary_search(&(mn as i64)).is_ok(),
            |blk, sc| {
                if let Some(c) = blk.const_i64() {
                    return Ok(Bitmap::new(blk.rows(), want.binary_search(&c).is_ok()));
                }
                blk.decode_i64(&mut sc.i)?;
                let vals = &sc.i;
                Ok(if want.len() == 1 {
                    let w = want[0];
                    Bitmap::from_fn(vals.len(), |i| vals[i] == w)
                } else {
                    Bitmap::from_fn(vals.len(), |i| want.binary_search(&vals[i]).is_ok())
                })
            },
            |blk, i| Ok(blk.get_i64(i)?.is_some_and(|v| want.binary_search(&v).is_ok())),
        )
    }

    fn eval_range(
        &self,
        col: u32,
        lo: Option<&Bound>,
        hi: Option<&Bound>,
        restrict: Option<&RoaringBitmap>,
    ) -> Result<RoaringBitmap> {
        let Some(meta) = self.reader.column(col)? else {
            return Ok(RoaringBitmap::new());
        };
        match meta.ty {
            ColType::Keyword => {
                // диапазон строк → диапазон кодов [a, b) отсортированного словаря
                let a = match lo {
                    Some(b) => self.reader.dict_rank(
                        &meta,
                        b.value
                            .as_bytes()
                            .ok_or_else(|| Error::invalid("keyword range bound must be a string"))?,
                        !b.inclusive,
                    )?,
                    None => 0,
                } as i64;
                let b = match hi {
                    Some(b) => self.reader.dict_rank(
                        &meta,
                        b.value
                            .as_bytes()
                            .ok_or_else(|| Error::invalid("keyword range bound must be a string"))?,
                        b.inclusive,
                    )?,
                    None => meta.kw.map_or(0, |k| k.dict_count),
                } as i64;
                if a >= b {
                    return Ok(RoaringBitmap::new());
                }
                if b - a <= 64 && meta.kw.is_some_and(|k| k.has_inverted()) {
                    let mut sel = RoaringBitmap::new();
                    for c in a..b {
                        if let Some(p) = self.reader.postings(&meta, c as u32)? {
                            sel |= &*p;
                        }
                    }
                    return Ok(sel);
                }
                self.scan_int_range(&meta, a, b - 1, restrict)
            }
            ColType::I64 => {
                let conv = |b: &Bound, is_lo: bool| -> Result<Option<i64>> {
                    Ok(match &b.value {
                        Value::I64(x) => {
                            if b.inclusive {
                                Some(*x)
                            } else if is_lo {
                                x.checked_add(1)
                            } else {
                                x.checked_sub(1)
                            }
                        }
                        Value::F64(x) => {
                            if x.is_nan() {
                                None
                            } else if is_lo {
                                let c = x.ceil();
                                let c = if c == *x && !b.inclusive { c + 1.0 } else { c };
                                (c <= 9.2e18).then_some(c.max(-9.2e18) as i64)
                            } else {
                                let f = x.floor();
                                let f = if f == *x && !b.inclusive { f - 1.0 } else { f };
                                (f >= -9.2e18).then_some(f.min(9.2e18) as i64)
                            }
                        }
                        _ => return Err(Error::invalid("numeric range bound must be a number")),
                    })
                };
                let a = match lo {
                    Some(b) => match conv(b, true)? {
                        Some(v) => v,
                        None => return Ok(RoaringBitmap::new()),
                    },
                    None => i64::MIN,
                };
                let z = match hi {
                    Some(b) => match conv(b, false)? {
                        Some(v) => v,
                        None => return Ok(RoaringBitmap::new()),
                    },
                    None => i64::MAX,
                };
                if a > z {
                    return Ok(RoaringBitmap::new());
                }
                self.scan_int_range(&meta, a, z, restrict)
            }
            ColType::F64 => {
                let num = |b: &Bound| {
                    b.value
                        .as_f64()
                        .ok_or_else(|| Error::invalid("numeric range bound must be a number"))
                };
                let (mut a, mut z) = (f64::NEG_INFINITY, f64::INFINITY);
                let (mut a_excl, mut z_excl) = (false, false);
                if let Some(b) = lo {
                    a = num(b)?;
                    a_excl = !b.inclusive;
                }
                if let Some(b) = hi {
                    z = num(b)?;
                    z_excl = !b.inclusive;
                }
                if a.is_nan() || z.is_nan() {
                    return Ok(RoaringBitmap::new());
                }
                self.scan_blocks(
                    &meta,
                    restrict,
                    |mn, mx| {
                        let (mn, mx) = (f64::from_bits(mn), f64::from_bits(mx));
                        mx >= a && mn <= z
                    },
                    |mn, mx| {
                        let (mn, mx) = (f64::from_bits(mn), f64::from_bits(mx));
                        (if a_excl { mn > a } else { mn >= a }) && (if z_excl { mx < z } else { mx <= z })
                    },
                    |blk, sc| {
                        blk.decode_f64(&mut sc.f)?;
                        let vals = &sc.f;
                        let mut bits = simd::range_f64(vals, a, z);
                        if a_excl || z_excl {
                            for i in bits.clone().iter_ones() {
                                if (a_excl && vals[i] == a) || (z_excl && vals[i] == z) {
                                    bits.clear(i);
                                }
                            }
                        }
                        Ok(bits)
                    },
                    |blk, i| {
                        Ok(blk.get_f64(i)?.is_some_and(|v| {
                            (if a_excl { v > a } else { v >= a }) && (if z_excl { v < z } else { v <= z })
                        }))
                    },
                )
            }
        }
    }

    fn scan_int_range(
        &self,
        meta: &ColumnMeta,
        a: i64,
        z: i64,
        restrict: Option<&RoaringBitmap>,
    ) -> Result<RoaringBitmap> {
        self.scan_blocks(
            meta,
            restrict,
            |mn, mx| (mx as i64) >= a && (mn as i64) <= z,
            |mn, mx| (mn as i64) >= a && (mx as i64) <= z,
            |blk, sc| {
                blk.decode_i64(&mut sc.i)?;
                Ok(Bitmap::from_fn(sc.i.len(), |i| sc.i[i] >= a && sc.i[i] <= z))
            },
            |blk, i| Ok(blk.get_i64(i)?.is_some_and(|v| v >= a && v <= z)),
        )
    }

    fn eval_expr(&self, e: &Expr, restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let compiled = CompiledExpr::compile(e)?;
        if !compiled.is_bool() {
            return Err(Error::invalid("filter expression must be boolean"));
        }
        let mut ev = compiled.evaluator();
        let mut sel = RoaringBitmap::new();
        for b in 0..self.reader.num_blocks() {
            let r = self.block_range(b);
            if !Self::has_candidates(restrict, r.clone()) {
                continue;
            }
            let bits = ev.eval_bool_block(self, b)?;
            add_block_bits(&mut sel, r.start, &bits);
        }
        Ok(sel)
    }

    /// Значение ячейки (точечный доступ) — поздняя материализация страницы результата.
    pub fn cell(&self, col: u32, row: u32) -> Result<Value> {
        let Some(meta) = self.reader.column(col)? else {
            return Ok(Value::Null);
        };
        let br = self.reader.block_rows();
        let blk = self.reader.block(&meta, row as usize / br)?;
        let r = row as usize % br;
        Ok(match meta.ty {
            ColType::F64 => blk.get_f64(r)?.map_or(Value::Null, Value::F64),
            ColType::I64 => blk.get_i64(r)?.map_or(Value::Null, Value::I64),
            ColType::Keyword => match blk.get_i64(r)? {
                Some(code) => Value::Str(self.reader.dict_get(&meta, code as u32)?),
                None => Value::Null,
            },
        })
    }

    /// Ключ сортировки ячейки числовой колонки: `None` для null.
    pub fn sort_key_at(&self, meta: &ColumnMeta, row: u32) -> Result<Option<u64>> {
        let br = self.reader.block_rows();
        let blk = self.reader.block(meta, row as usize / br)?;
        let r = row as usize % br;
        Ok(match meta.ty {
            ColType::F64 => blk.get_f64(r)?.map(f64_key),
            _ => blk.get_i64(r)?.map(i64_key),
        })
    }
}
