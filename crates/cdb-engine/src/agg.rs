//! Агрегации sum/min/max/avg/count/stats и приблизительное число уникальных, с группировкой по
//! keyword-колонкам. Группировка идёт по кодам словаря сегмента; строки ключей восстанавливаются
//! один раз на группу при слиянии сегментов. Частичные состояния сливаемы (шарды, реплики).
use crate::expr::{CompiledExpr, Expr};
use crate::hll::Hll;
use crate::scan::SegmentView;
use cdb_codec::{simd, Bitmap};
use cdb_common::hash::{hash_bytes, hash_u64};
use cdb_common::mem::Reservation;
use cdb_common::stage::{self, Stage};
use cdb_common::{Error, Result};
use cdb_format::segment::ColumnMeta;
use cdb_format::ColType;
use roaring::RoaringBitmap;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    Stats,
    /// Приблизительное число уникальных (HyperLogLog).
    CountDistinct,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AggArg {
    /// Все строки (только для Count).
    Star,
    Col(u32),
    Expr(Expr),
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggSpec {
    pub func: AggFunc,
    pub arg: AggArg,
}

/// Сливаемое частичное состояние одной агрегации.
#[derive(Clone, Debug)]
pub struct AggState {
    pub count: u64,
    pub sum: f64,
    /// Точная сумма для long-колонок.
    pub isum: i128,
    pub min: f64,
    pub max: f64,
    pub imin: i64,
    pub imax: i64,
    pub hll: Option<Box<Hll>>,
}

impl Default for AggState {
    fn default() -> Self {
        AggState {
            count: 0,
            sum: 0.0,
            isum: 0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            imin: i64::MAX,
            imax: i64::MIN,
            hll: None,
        }
    }
}

impl AggState {
    #[inline]
    fn add_f64(&mut self, v: f64) {
        self.count += 1;
        self.sum += v;
        if v < self.min {
            self.min = v;
        }
        if v > self.max {
            self.max = v;
        }
    }
    #[inline]
    fn add_i64(&mut self, v: i64) {
        self.count += 1;
        self.isum += v as i128;
        self.imin = self.imin.min(v);
        self.imax = self.imax.max(v);
    }
    #[inline]
    fn add_hash(&mut self, h: u64) {
        self.hll.get_or_insert_with(|| Box::new(Hll::new())).add_hash(h);
    }
    pub fn merge(&mut self, o: &AggState) {
        self.count += o.count;
        self.sum += o.sum;
        self.isum += o.isum;
        self.min = self.min.min(o.min);
        self.max = self.max.max(o.max);
        self.imin = self.imin.min(o.imin);
        self.imax = self.imax.max(o.imax);
        if let Some(h) = &o.hll {
            match &mut self.hll {
                Some(mine) => mine.merge(h),
                None => self.hll = Some(h.clone()),
            }
        }
    }
}

/// Итоговое значение агрегации.
#[derive(Clone, Debug, PartialEq)]
pub enum AggOut {
    Count(u64),
    /// `None` — не было ни одного значения.
    Float(Option<f64>),
    Int(Option<i64>),
    Stats {
        count: u64,
        sum: f64,
        min: Option<f64>,
        max: Option<f64>,
        avg: Option<f64>,
    },
    Distinct(f64),
}

/// Хеш числового значения для HLL: −0 и +0 считаются одним значением.
#[inline]
pub fn num_hash(v: f64) -> u64 {
    hash_u64(if v == 0.0 { 0 } else { v.to_bits() })
}

pub fn finalize(spec: &AggSpec, st: &AggState, int_col: bool) -> AggOut {
    let some = st.count > 0;
    match spec.func {
        AggFunc::Count => AggOut::Count(st.count),
        AggFunc::CountDistinct => AggOut::Distinct(st.hll.as_ref().map_or(0.0, |h| h.estimate())),
        AggFunc::Sum if int_col => AggOut::Int(some.then(|| st.isum.clamp(i64::MIN as i128, i64::MAX as i128) as i64)),
        AggFunc::Min if int_col => AggOut::Int(some.then_some(st.imin)),
        AggFunc::Max if int_col => AggOut::Int(some.then_some(st.imax)),
        AggFunc::Sum => AggOut::Float(some.then_some(st.sum)),
        AggFunc::Min => AggOut::Float((st.min <= st.max).then_some(st.min)),
        AggFunc::Max => AggOut::Float((st.min <= st.max).then_some(st.max)),
        AggFunc::Avg | AggFunc::Stats => {
            let (sum, min, max) = if int_col {
                (st.isum as f64, st.imin as f64, st.imax as f64)
            } else {
                (st.sum, st.min, st.max)
            };
            let avg = some.then(|| sum / st.count as f64);
            if spec.func == AggFunc::Avg {
                AggOut::Float(avg)
            } else {
                let mm = some && min <= max;
                AggOut::Stats {
                    count: st.count,
                    sum,
                    min: mm.then_some(min),
                    max: mm.then_some(max),
                    avg,
                }
            }
        }
    }
}

pub type GroupKey = Vec<Option<Vec<u8>>>;

/// Частичный результат сегмента: группы со строковыми ключами и состояниями.
pub struct Partial {
    pub groups: HashMap<GroupKey, Vec<AggState>>,
}

enum Arg {
    Star,
    Missing,
    Num(Arc<ColumnMeta>),
    Kw(Arc<ColumnMeta>),
    Expr(CompiledExpr),
}

const NULL_GROUP_BYTES: usize = 96;

/// Агрегировать строки `sel` сегмента. `budget` — резерв памяти запроса под таблицу групп.
pub fn segment_agg(
    view: &SegmentView,
    sel: &RoaringBitmap,
    group_by: &[u32],
    aggs: &[AggSpec],
    budget: &Mutex<Reservation>,
    unfiltered: bool,
) -> Result<Partial> {
    let reader = &view.reader;
    let mut args = Vec::with_capacity(aggs.len());
    for a in aggs {
        args.push(match &a.arg {
            AggArg::Star => {
                if a.func != AggFunc::Count {
                    return Err(Error::invalid("only count(*) accepts '*'"));
                }
                Arg::Star
            }
            AggArg::Col(c) => match reader.column(*c)? {
                None => Arg::Missing,
                Some(m) if m.ty == ColType::Keyword => {
                    if !matches!(a.func, AggFunc::Count | AggFunc::CountDistinct) {
                        return Err(Error::invalid("keyword columns support only count and count_distinct"));
                    }
                    Arg::Kw(m)
                }
                Some(m) => Arg::Num(m),
            },
            AggArg::Expr(e) => {
                let ce = CompiledExpr::compile(e)?;
                if ce.is_bool() {
                    return Err(Error::invalid("aggregate argument must be numeric"));
                }
                Arg::Expr(ce)
            }
        });
    }
    // колонки группировки: код null = dict_count (отдельная группа)
    let mut gcols: Vec<(Option<Arc<ColumnMeta>>, u64)> = Vec::new();
    let mut radix: u128 = 1;
    for g in group_by {
        let m = reader.column(*g)?;
        if let Some(m) = &m {
            if m.ty != ColType::Keyword {
                return Err(Error::Unsupported("group by is supported for keyword columns".into()));
            }
        }
        let card = m.as_ref().and_then(|m| m.kw).map_or(0, |k| k.dict_count as u64) + 1;
        radix = radix.saturating_mul(card as u128);
        gcols.push((m, card));
    }
    if radix > u64::MAX as u128 {
        return Err(Error::Unsupported("group key space is too large".into()));
    }

    let nblocks = reader.num_blocks();
    let br = reader.block_rows() as u32;
    let block_range = |b: usize| (b as u32 * br)..(b as u32 * br + reader.rows_in_block(b) as u32);
    let blocks: Vec<(usize, u64)> = (0..nblocks)
        .map(|b| (b, sel.range_cardinality(block_range(b))))
        .filter(|x| x.1 > 0)
        .collect();

    // быстрый путь count_distinct по keyword без фильтра: достаточно словаря, строки не читаем
    let dict_only: Vec<bool> = aggs
        .iter()
        .zip(&args)
        .map(|(a, arg)| {
            a.func == AggFunc::CountDistinct
                && matches!(arg, Arg::Kw(_))
                && unfiltered
                && group_by.is_empty()
                && view.deletes.as_ref().is_none_or(|d| d.is_empty())
        })
        .collect();

    // Таблица групп потока: ключ → плотный индекс; состояния лежат одним массивом (группа × агрегат).
    struct Local {
        dense: Vec<u32>,
        hash: HashMap<u64, u32>,
        keys: Vec<u64>,
        states: Vec<AggState>,
    }
    impl Local {
        #[inline]
        fn index(&mut self, key: u64, na: usize) -> u32 {
            if !self.dense.is_empty() {
                let slot = &mut self.dense[key as usize];
                if *slot == 0 {
                    self.keys.push(key);
                    self.states.extend(std::iter::repeat_with(AggState::default).take(na));
                    *slot = self.keys.len() as u32;
                }
                *slot - 1
            } else {
                match self.hash.get(&key) {
                    Some(i) => *i,
                    None => {
                        let i = self.keys.len() as u32;
                        self.hash.insert(key, i);
                        self.keys.push(key);
                        self.states.extend(std::iter::repeat_with(AggState::default).take(na));
                        i
                    }
                }
            }
        }
    }
    let na = aggs.len();
    let dense_ok = radix <= 1 << 20;
    let chunk = (blocks.len() / (rayon::current_num_threads() * 2).max(1)).clamp(1, 8);
    let parts: Vec<Result<Local>> = crate::par::map_chunks(view.par, &blocks, chunk, |part| {
        view.scope(|| {
            let mut local = Local {
                dense: if dense_ok {
                    vec![0u32; radix as usize]
                } else {
                    Vec::new()
                },
                hash: HashMap::new(),
                keys: Vec::new(),
                states: Vec::new(),
            };
            let mut gidx: Vec<u32> = Vec::new();
            let mut evals: Vec<Option<crate::expr::Evaluator<'_>>> = args
                .iter()
                .map(|a| {
                    if let Arg::Expr(ce) = a {
                        Some(ce.evaluator())
                    } else {
                        None
                    }
                })
                .collect();
            let (mut fv, mut iv, mut codes) = (Vec::<f64>::new(), Vec::<i64>::new(), Vec::<i64>::new());
            let mut gkeys: Vec<u64> = Vec::new();
            let mut rows_buf: Vec<u32> = Vec::new();
            let mut kw_hash: Vec<HashMap<i64, u64>> = args.iter().map(|_| HashMap::new()).collect();
            let mut kw_seen: Vec<Option<Bitmap>> = args.iter().map(|_| None).collect();
            let mut codes32: Vec<u32> = Vec::new();
            for &(b, cnt) in part {
                let r = block_range(b);
                let n = r.len();
                let full = cnt as usize == n;
                rows_buf.clear();
                if !full {
                    rows_buf.extend(sel.range(r.clone()).map(|x| x - r.start));
                }
                // ключи групп для строк блока
                let single = gcols.is_empty();
                if !single {
                    gkeys.clear();
                    gkeys.resize(n, 0);
                    let mut mult = 1u64;
                    for (m, card) in &gcols {
                        match m {
                            None => gkeys.iter_mut().for_each(|k| *k += (card - 1) * mult),
                            Some(m) => {
                                let blk = reader.block(m, b)?;
                                stage::timed(Stage::Decode, || blk.decode_i64(&mut codes))?;
                                let valid = blk.validity();
                                for i in 0..n {
                                    let c = if valid.as_ref().is_none_or(|v| v.get(i)) {
                                        codes[i] as u64
                                    } else {
                                        card - 1
                                    };
                                    gkeys[i] += c * mult;
                                }
                            }
                        }
                        mult = mult.wrapping_mul(*card);
                    }
                }
                let before = local.keys.len();
                // плотные индексы групп для выбранных строк; без группировки — единственная группа 0
                if single {
                    local.index(0, na);
                } else {
                    gidx.clear();
                    gidx.resize(n, 0);
                    if full {
                        for i in 0..n {
                            gidx[i] = local.index(gkeys[i], na);
                        }
                    } else {
                        for i in &rows_buf {
                            gidx[*i as usize] = local.index(gkeys[*i as usize], na);
                        }
                    }
                }
                let added = local.keys.len() - before;
                if added > 0 {
                    let mut res = budget
                        .lock()
                        .map_err(|_| Error::Unavailable("budget lock poisoned".into()))?;
                    res.grow(added * (NULL_GROUP_BYTES + na * std::mem::size_of::<AggState>()))?;
                }

                for (ai, (spec, arg)) in aggs.iter().zip(&args).enumerate() {
                    if dict_only[ai] {
                        continue;
                    }
                    // обход выбранных строк: f(индекс в блоке)
                    macro_rules! for_rows {
                        (|$i:ident| $body:block) => {
                            if full {
                                for $i in 0..n $body
                            } else {
                                for &ri in &rows_buf { let $i = ri as usize; $body }
                            }
                        };
                    }
                    macro_rules! state {
                        ($i:expr) => {
                            &mut local.states[if single { 0 } else { gidx[$i] as usize } * na + ai]
                        };
                    }
                    let distinct = spec.func == AggFunc::CountDistinct;
                    match arg {
                        Arg::Star => {
                            if single {
                                state!(0).count += cnt;
                            } else {
                                for_rows!(|i| {
                                    state!(i).count += 1;
                                });
                            }
                        }
                        Arg::Missing => {}
                        Arg::Num(m) => {
                            let bm = &m.blocks[b];
                            let is_int = m.ty == ColType::I64;
                            // блок выбран целиком и нужны только count/min/max → хватает метаданных блока
                            if single && full && matches!(spec.func, AggFunc::Count | AggFunc::Min | AggFunc::Max) {
                                let s = state!(0);
                                s.count += (n as u32 - bm.null_count) as u64;
                                if bm.has_minmax {
                                    if is_int {
                                        s.imin = s.imin.min(bm.min as i64);
                                        s.imax = s.imax.max(bm.max as i64);
                                    } else {
                                        s.min = s.min.min(f64::from_bits(bm.min));
                                        s.max = s.max.max(f64::from_bits(bm.max));
                                    }
                                }
                                continue;
                            }
                            if bm.null_count as usize == n {
                                continue;
                            }
                            let blk = reader.block(m, b)?;
                            if !full && (cnt as usize) * 16 <= n && !distinct {
                                // выбранных строк мало: точечный доступ без распаковки блока
                                for &ri in &rows_buf {
                                    let i = ri as usize;
                                    if is_int {
                                        if let Some(v) = blk.get_i64(i)? {
                                            state!(i).add_i64(v);
                                        }
                                    } else if let Some(v) = blk.get_f64(i)? {
                                        state!(i).add_f64(v);
                                    }
                                }
                                continue;
                            }
                            let valid = blk.validity();
                            if is_int && !distinct {
                                stage::timed(Stage::Decode, || blk.decode_i64(&mut iv))?;
                                for_rows!(|i| {
                                    if valid.as_ref().is_none_or(|v| v.get(i)) {
                                        state!(i).add_i64(iv[i]);
                                    }
                                });
                            } else {
                                stage::timed(Stage::Decode, || blk.decode_f64(&mut fv))?;
                                if distinct {
                                    for_rows!(|i| {
                                        if valid.as_ref().is_none_or(|v| v.get(i)) {
                                            state!(i).add_hash(num_hash(fv[i]));
                                        }
                                    });
                                } else if single && full {
                                    // векторные ядра по целому блоку
                                    let (sum, c) = simd::sum_f64(&fv, valid.as_ref());
                                    let s = state!(0);
                                    s.sum += sum;
                                    s.count += c;
                                    if let Some((mn, mx)) = simd::min_max_f64(&fv, valid.as_ref()) {
                                        s.min = s.min.min(mn);
                                        s.max = s.max.max(mx);
                                    }
                                } else {
                                    for_rows!(|i| {
                                        if valid.as_ref().is_none_or(|v| v.get(i)) {
                                            state!(i).add_f64(fv[i]);
                                        }
                                    });
                                }
                            }
                        }
                        Arg::Kw(m) => {
                            let blk = reader.block(m, b)?;
                            let valid = blk.validity();
                            if distinct && single {
                                // без группировки: отмечаем встреченные коды в битовой карте словаря, а строки
                                // словаря хешируем один раз на код после прохода (а не на каждую строку)
                                stage::timed(Stage::Decode, || blk.decode_u32(&mut codes32))?;
                                let card = m.kw.map_or(0, |k| k.dict_count) as usize;
                                let seen = kw_seen[ai].get_or_insert_with(|| Bitmap::new(card, false));
                                match (&valid, full) {
                                    (None, true) => codes32.iter().for_each(|c| seen.set(*c as usize)),
                                    _ => {
                                        for_rows!(|i| {
                                            if valid.as_ref().is_none_or(|v| v.get(i)) {
                                                seen.set(codes32[i] as usize);
                                            }
                                        });
                                    }
                                }
                            } else if distinct {
                                stage::timed(Stage::Decode, || blk.decode_i64(&mut codes))?;
                                let cache = &mut kw_hash[ai];
                                for_rows!(|i| {
                                    if valid.as_ref().is_none_or(|v| v.get(i)) {
                                        let code = codes[i];
                                        let h = match cache.get(&code) {
                                            Some(h) => *h,
                                            None => {
                                                let h = hash_bytes(&reader.dict_get(m, code as u32)?);
                                                cache.insert(code, h);
                                                h
                                            }
                                        };
                                        state!(i).add_hash(h);
                                    }
                                });
                            } else {
                                for_rows!(|i| {
                                    if valid.as_ref().is_none_or(|v| v.get(i)) {
                                        state!(i).count += 1;
                                    }
                                });
                            }
                        }
                        Arg::Expr(_) => {
                            let Some(ev) = evals[ai].as_mut() else {
                                return Err(Error::corrupt("evaluator missing"));
                            };
                            let (vals, valid): (&[f64], Option<&Bitmap>) = ev.eval_num_block(view, b)?;
                            if distinct {
                                for_rows!(|i| {
                                    if valid.is_none_or(|v| v.get(i)) {
                                        state!(i).add_hash(num_hash(vals[i]));
                                    }
                                });
                            } else if single && full {
                                let (sum, c) = simd::sum_f64(vals, valid);
                                let s = state!(0);
                                s.sum += sum;
                                s.count += c;
                                if let Some((mn, mx)) = simd::min_max_f64(vals, valid) {
                                    s.min = s.min.min(mn);
                                    s.max = s.max.max(mx);
                                }
                            } else {
                                for_rows!(|i| {
                                    if valid.is_none_or(|v| v.get(i)) {
                                        state!(i).add_f64(vals[i]);
                                    }
                                });
                            }
                        }
                    }
                }
            }
            for (ai, seen) in kw_seen.iter().enumerate() {
                if let (Some(seen), Arg::Kw(m)) = (seen, &args[ai]) {
                    let g = local.index(0, na) as usize;
                    match reader.dict_hashes(m)? {
                        Some(hashes) => {
                            for code in seen.iter_ones() {
                                if let Some(h) = hashes.get(code) {
                                    local.states[g * na + ai].add_hash(*h);
                                }
                            }
                        }
                        None => {
                            for code in seen.iter_ones() {
                                let h = hash_bytes(&reader.dict_get(m, code as u32)?);
                                local.states[g * na + ai].add_hash(h);
                            }
                        }
                    }
                }
            }
            Ok(local)
        })
    });

    // слияние частей сегмента по коду группы — в ту же плоскую таблицу, без выделений на группу
    let mut total = Local {
        dense: if dense_ok {
            vec![0u32; radix as usize]
        } else {
            Vec::new()
        },
        hash: HashMap::new(),
        keys: Vec::new(),
        states: Vec::new(),
    };
    for p in parts {
        let p = p?;
        for (gi, k) in p.keys.iter().enumerate() {
            let t = total.index(*k, na) as usize;
            for ai in 0..na {
                total.states[t * na + ai].merge(&p.states[gi * na + ai]);
            }
        }
    }
    // count_distinct по словарю целиком
    for (ai, arg) in args.iter().enumerate() {
        if let (true, Arg::Kw(m)) = (dict_only[ai], arg) {
            if !sel.is_empty() {
                let t = total.index(0, na) as usize;
                for code in 0..m.kw.map_or(0, |k| k.dict_count) {
                    total.states[t * na + ai].add_hash(hash_bytes(&reader.dict_get(m, code)?));
                }
            }
        }
    }
    let mut it = total.states.into_iter();
    let merged: Vec<(u64, Vec<AggState>)> = total
        .keys
        .iter()
        .map(|k| (*k, it.by_ref().take(na).collect()))
        .collect();
    // коды групп → строки (каждая строка словаря читается один раз)
    let mut dict_cache: Vec<HashMap<u64, Vec<u8>>> = gcols.iter().map(|_| HashMap::new()).collect();
    let mut groups: HashMap<GroupKey, Vec<AggState>> = HashMap::with_capacity(merged.len());
    for (mut k, states) in merged {
        let mut key: GroupKey = Vec::with_capacity(gcols.len());
        for (gi, (m, card)) in gcols.iter().enumerate() {
            let c = k % card;
            k /= card;
            key.push(match m {
                Some(m) if c < card - 1 => Some(match dict_cache[gi].get(&c) {
                    Some(v) => v.clone(),
                    None => {
                        let v = reader.dict_get(m, c as u32)?;
                        dict_cache[gi].insert(c, v.clone());
                        v
                    }
                }),
                _ => None,
            });
        }
        groups.insert(key, states);
    }
    Ok(Partial { groups })
}
