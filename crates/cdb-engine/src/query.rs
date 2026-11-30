//! Исполнение запросов над набором сегментов (одного или многих шардов): параллельно по сегментам и
//! блокам, с корректным слиянием top-N, агрегаций и точного общего счётчика.
use crate::agg::{self, AggOut, AggSpec, AggState, GroupKey};
use crate::scan::{Pred, SegmentView};
use crate::schema::{TableSchema, Value};
use crate::segbuild::key_f64;
use crate::topn::{segment_topn, Cand, SortBy, SortSpec, NO_CODE};
use cdb_common::log::{Level, Module};
use cdb_common::mem::{MemoryBudget, Pool};
use cdb_common::metrics::METRICS;
use cdb_common::stage::{self, Profile, Stage, STAGES};
use cdb_common::{log, Error, Result};
use cdb_format::ColType;
use rayon::prelude::*;
use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Контекст исполнения: пул потоков, бюджет памяти, порог журнала медленных операций.
#[derive(Clone)]
pub struct ExecCtx {
    pub pool: Arc<rayon::ThreadPool>,
    pub budget: Arc<MemoryBudget>,
    pub slow_threshold: Duration,
    /// Число запросов, выполняющихся прямо сейчас (для выбора степени параллелизма).
    active: Arc<std::sync::atomic::AtomicUsize>,
}

/// Отметка «запрос выполняется»; снимается при уничтожении.
pub struct ActiveQuery {
    active: Arc<std::sync::atomic::AtomicUsize>,
    /// Дробить ли этот запрос на задачи пула.
    pub par: bool,
}
impl Drop for ActiveQuery {
    fn drop(&mut self) {
        self.active.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl ExecCtx {
    pub fn new(threads: usize, budget: Arc<MemoryBudget>, slow_ms: u64, pin_threads: bool) -> Result<Self> {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads.max(1))
            .thread_name(|i| format!("cdb-exec-{i}"))
            .start_handler(move |i| {
                if pin_threads {
                    pin_current_thread(i);
                }
            })
            .build()
            .map_err(|e| Error::Unavailable(format!("cannot start thread pool: {e}")))?;
        Ok(ExecCtx {
            pool: Arc::new(pool),
            budget,
            slow_threshold: Duration::from_millis(slow_ms),
            active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
    }

    /// Начать запрос и решить, параллелить ли его. Пока одновременных запросов мало (не больше четверти
    /// потоков), каждый использует весь пул — минимальная задержка. Когда их много, ядра уже заняты, и запрос
    /// выполняется целиком на потоке клиента — максимальная пропускная способность без очередей в пуле.
    pub fn enter(&self) -> ActiveQuery {
        let now = self.active.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let threads = self.pool.current_num_threads();
        ActiveQuery {
            active: self.active.clone(),
            par: threads > 1 && now <= (threads / 4).max(1),
        }
    }

    /// Выполнить замыкание в пуле (если запрос параллельный) или на текущем потоке.
    pub fn run<T: Send>(&self, par: bool, f: impl FnOnce() -> T + Send) -> T {
        if par {
            self.pool.install(f)
        } else {
            f()
        }
    }
    /// Контекст для тестов: без ограничений памяти.
    pub fn for_tests(threads: usize) -> Self {
        Self::new(threads, MemoryBudget::unlimited(), u64::MAX / 2_000_000, false).unwrap_or_else(|_| unreachable_ctx())
    }
}

fn unreachable_ctx() -> ExecCtx {
    // пул из одного потока создаётся всегда; ветка нужна только чтобы не паниковать
    ExecCtx {
        pool: Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(1)
                .build()
                .expect("thread pool"),
        ),
        budget: MemoryBudget::unlimited(),
        slow_threshold: Duration::MAX,
        active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    }
}

/// Привязка потока к ядру (Linux); на других ОС — ничего не делает.
#[allow(unused_variables)]
fn pin_current_thread(i: usize) {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: cpu_set_t — POD, обнуляется; CPU_SET пишет в пределах набора (индекс взят по модулю
        // CPU_SETSIZE); sched_setaffinity читает набор размером size_of::<cpu_set_t>().
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_SET(i % libc::CPU_SETSIZE as usize, &mut set);
            libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TopNQuery {
    pub filter: Pred,
    pub sort: SortSpec,
    pub offset: usize,
    pub limit: usize,
    /// Колонки, возвращаемые для строк страницы.
    pub columns: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    /// Ключ документа.
    pub key: Vec<u8>,
    /// Значение сортировки (null → `Value::Null`).
    pub sort_value: Value,
    pub values: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TopNResult {
    /// Точное число строк, прошедших фильтр.
    pub total: u64,
    pub rows: Vec<Row>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggQuery {
    pub filter: Pred,
    pub group_by: Vec<u32>,
    pub aggs: Vec<AggSpec>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggResult {
    pub total: u64,
    /// Группы, отсортированные по ключу (null первым).
    pub groups: Vec<(GroupKey, Vec<AggOut>)>,
}

fn slow_log(kind: &'static str, started: Instant, profile: &Profile, ctx: &ExecCtx, segments: usize, total: u64) {
    let el = started.elapsed();
    METRICS.queries_total.inc();
    METRICS.query_seconds.observe(el);
    if el >= ctx.slow_threshold {
        METRICS.slow_queries_total.inc();
        let p = profile.all();
        let ms = |i: usize| p[i] as f64 / 1e6;
        debug_assert_eq!(STAGES.len(), 6);
        log!(Module::Slow, Level::Warn, "slow query";
            kind = kind, total_ms = el.as_secs_f64() * 1e3, segments = segments, matched = total,
            read_ms = ms(0), decode_ms = ms(1), filter_ms = ms(2), sort_ms = ms(3), aggregate_ms = ms(4), fetch_ms = ms(5));
    }
}

/// Граница запроса: паника в любой рабочей задаче превращается в ошибку запроса, процесс и пул потоков живут дальше.
fn no_panic<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(r) => r,
        Err(p) => {
            let msg = p
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| p.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".into());
            log!(Module::Exec, Level::Error, "panic inside query execution"; panic = &msg);
            Err(Error::Internal(format!("query execution panicked: {msg}")))
        }
    }
}

fn fail<T>(r: Result<T>) -> Result<T> {
    if let Err(e) = &r {
        METRICS.queries_failed_total.inc();
        if matches!(e, Error::MemoryExceeded { .. }) {
            METRICS.queries_rejected_memory_total.inc();
        }
    }
    r
}

/// Первая фаза запроса — фильтр по всем сегментам.
///
/// Проверялся вариант «тяжёлый запрос дробится на задачи пула даже под нагрузкой» (порог 400 тыс. выбранных
/// строк). Измерение на 10 млн строк при 10 клиентах: top-N без фильтра 318 → 638 QPS, но p99 54 → 166 мс;
/// group by: 72 → 64 QPS и p99 172 мс → 2,1 с (задачи пула раздаются нечестно, запросы голодают).
/// Отвергнуто: под нагрузкой запрос выполняется на потоке клиента, справедливость обеспечивает планировщик ОС.
fn filter_phase(
    ctx: &ExecCtx,
    par: bool,
    segs: &[SegmentView],
    pred: &Pred,
    profile: &Arc<Profile>,
) -> Result<(Vec<roaring::RoaringBitmap>, bool)> {
    let sels: Vec<Result<roaring::RoaringBitmap>> = ctx.run(par, || {
        crate::par::map_range(par, segs.len(), |si| {
            profile.scope(|| stage::timed(Stage::Filter, || segs[si].filter(pred)))
        })
    });
    Ok((sels.into_iter().collect::<Result<Vec<_>>>()?, par))
}

/// Фильтр → сортировка → страница.
pub fn exec_topn(ctx: &ExecCtx, schema: &TableSchema, segs: &[SegmentView], q: &TopNQuery) -> Result<TopNResult> {
    fail(no_panic(|| exec_topn_inner(ctx, schema, segs, q)))
}

fn exec_topn_inner(ctx: &ExecCtx, schema: &TableSchema, segs: &[SegmentView], q: &TopNQuery) -> Result<TopNResult> {
    let started = Instant::now();
    let profile = Arc::new(Profile::new());
    let aq = ctx.enter();
    let par = aq.par;
    let with_profile: Vec<SegmentView> = segs.iter().map(|v| v.for_query(profile.clone(), par)).collect();
    let segs = &with_profile[..];
    let k = q
        .offset
        .checked_add(q.limit)
        .ok_or_else(|| Error::invalid("offset + limit overflows"))?;
    if let SortBy::Col(c) = &q.sort.by {
        if schema.ty(*c)? == ColType::Keyword {
            return Err(Error::Unsupported(
                "sorting by a keyword column is not supported".into(),
            ));
        }
    }
    for c in &q.columns {
        schema.ty(*c)?;
    }
    // память запроса: кандидаты + буферы распаковки на поток
    let block_rows = segs.first().map_or(65536, |s| s.reader.block_rows());
    let est = k.saturating_mul(64).saturating_mul(segs.len().max(1)) + ctx.pool.current_num_threads() * block_rows * 24;
    let _res = ctx.budget.reserve(Pool::Query, est)?;

    let shared = AtomicU64::new(0);
    let (sels, par) = filter_phase(ctx, par, segs, &q.filter, &profile)?;
    let per_seg: Vec<Result<(u64, Vec<Cand>)>> = ctx.run(par, || {
        crate::par::map_range(par, segs.len(), |si| {
            let view = &segs[si];
            let sel = &sels[si];
            let t = Instant::now();
            let cands = segment_topn(view, sel, &q.sort, k, schema.doc_key, &shared)?;
            // время сортировки учитываем целиком: внутри идёт параллельный обход блоков
            profile.scope(|| stage::add(Stage::Sort, t.elapsed().as_nanos() as u64));
            Ok((sel.len(), cands))
        })
    });
    let mut total = 0u64;
    let mut all: Vec<(usize, Cand)> = Vec::new();
    for (si, r) in per_seg.into_iter().enumerate() {
        let (n, cands) = r?;
        total += n;
        all.extend(cands.into_iter().map(|c| (si, c)));
    }

    let page = profile.scope(|| -> Result<Vec<Row>> {
        let t = Instant::now();
        // глобальный порядок: null-группа, затем значение; равные значения — по строке ключа документа
        let rank = |c: &Cand| (c.null != q.sort.nulls_first) as u8;
        all.sort_by(|a, b| {
            rank(&a.1)
                .cmp(&rank(&b.1))
                .then(b.1.ord.cmp(&a.1.ord))
                .then(a.0.cmp(&b.0))
                .then(a.1.row.cmp(&b.1.row))
        });
        let dk_meta: Vec<_> = segs
            .iter()
            .map(|s| s.reader.column(schema.doc_key))
            .collect::<Result<_>>()?;
        let key_of = |si: usize, c: &Cand| -> Result<Vec<u8>> {
            let Some(meta) = &dk_meta[si] else {
                return Ok(Vec::new());
            };
            let code = if c.code != NO_CODE {
                Some(c.code)
            } else {
                let br = segs[si].reader.block_rows();
                segs[si]
                    .reader
                    .block(meta, c.row as usize / br)?
                    .get_i64(c.row as usize % br)?
                    .map(|x| x as u32)
            };
            match code {
                Some(code) if code < meta.kw.map_or(0, |k| k.dict_count) => segs[si].reader.dict_get(meta, code),
                _ => Ok(Vec::new()),
            }
        };
        let mut keys: Vec<Option<Vec<u8>>> = vec![None; all.len()];
        let mut i = 0;
        while i < all.len() && i < k {
            let mut j = i + 1;
            while j < all.len() && all[j].1.null == all[i].1.null && all[j].1.ord == all[i].1.ord {
                j += 1;
            }
            if j - i > 1 {
                let mut group: Vec<(Vec<u8>, (usize, Cand))> = Vec::with_capacity(j - i);
                for item in &all[i..j] {
                    group.push((key_of(item.0, &item.1)?, *item));
                }
                group.sort_by(|a, b| a.0.cmp(&b.0).then(a.1 .0.cmp(&b.1 .0)));
                for (o, (key, item)) in group.into_iter().enumerate() {
                    all[i + o] = item;
                    keys[i + o] = Some(key);
                }
            }
            i = j;
        }
        stage::add(Stage::Sort, t.elapsed().as_nanos() as u64);

        let t = Instant::now();
        let end = k.min(all.len());
        let sort_ty = match &q.sort.by {
            SortBy::Col(c) => schema.ty(*c)?,
            SortBy::Expr(_) => ColType::F64,
        };
        // поздняя материализация страницы: строки читаются параллельно (на холодных данных каждая ячейка —
        // это чтение блока с диска)
        let start = q.offset.min(end);
        let page_keys: Vec<Option<Vec<u8>>> = (start..end).map(|i| keys[i].take()).collect();
        let build = |idx: usize, known: Option<Vec<u8>>| -> Result<Row> {
            let (si, c) = all[idx];
            let key = match known {
                Some(k) => k,
                None => key_of(si, &c)?,
            };
            let raw = if q.sort.desc { c.ord } else { !c.ord };
            let sort_value = if c.null {
                Value::Null
            } else if sort_ty == ColType::I64 {
                Value::I64((raw ^ (1 << 63)) as i64)
            } else {
                Value::F64(key_f64(raw))
            };
            // широкая строка (сотни и тысячи колонок) читается параллельно по колонкам
            let values = fetch_row_par(ctx, par, &segs[si], c.row, &q.columns)?;
            Ok(Row {
                key,
                sort_value,
                values,
            })
        };
        let rows: Vec<Row> = if end - start > 1 && par {
            ctx.pool.install(|| {
                page_keys
                    .into_par_iter()
                    .enumerate()
                    .map(|(o, k)| build(start + o, k))
                    .collect::<Result<Vec<_>>>()
            })?
        } else {
            page_keys
                .into_iter()
                .enumerate()
                .map(|(o, k)| build(start + o, k))
                .collect::<Result<Vec<_>>>()?
        };
        stage::add(Stage::Fetch, t.elapsed().as_nanos() as u64);
        Ok(rows)
    })?;
    slow_log("topn", started, &profile, ctx, segs.len(), total);
    Ok(TopNResult { total, rows: page })
}

/// Прочитать строку целиком (или набор колонок) точечным доступом, параллельно по колонкам.
pub fn fetch_row(ctx: &ExecCtx, view: &SegmentView, row: u32, cols: &[u32]) -> Result<Vec<Value>> {
    let aq = ctx.enter();
    fetch_row_par(ctx, aq.par, view, row, cols)
}

fn fetch_row_par(ctx: &ExecCtx, par: bool, view: &SegmentView, row: u32, cols: &[u32]) -> Result<Vec<Value>> {
    if cols.len() < 64 || !par {
        return cols.iter().map(|c| view.cell(*c, row)).collect();
    }
    ctx.pool
        .install(|| cols.par_iter().with_min_len(32).map(|c| view.cell(*c, row)).collect())
}

/// Агрегации с группировкой.
pub fn exec_agg(ctx: &ExecCtx, schema: &TableSchema, segs: &[SegmentView], q: &AggQuery) -> Result<AggResult> {
    fail(no_panic(|| exec_agg_inner(ctx, schema, segs, q)))
}

fn exec_agg_inner(ctx: &ExecCtx, schema: &TableSchema, segs: &[SegmentView], q: &AggQuery) -> Result<AggResult> {
    let started = Instant::now();
    let profile = Arc::new(Profile::new());
    let aq = ctx.enter();
    let par = aq.par;
    let with_profile: Vec<SegmentView> = segs.iter().map(|v| v.for_query(profile.clone(), par)).collect();
    let segs = &with_profile[..];
    for g in &q.group_by {
        if schema.ty(*g)? != ColType::Keyword {
            return Err(Error::Unsupported("group by is supported for keyword columns".into()));
        }
    }
    let mut int_col = Vec::with_capacity(q.aggs.len());
    let mut expr_mem = 0usize;
    let block_rows = segs.first().map_or(65536, |s| s.reader.block_rows());
    for a in &q.aggs {
        int_col.push(match &a.arg {
            agg::AggArg::Col(c) => schema.ty(*c)? == ColType::I64,
            agg::AggArg::Expr(e) => {
                expr_mem += crate::expr::CompiledExpr::compile(e)?.memory_estimate(block_rows);
                false
            }
            agg::AggArg::Star => false,
        });
    }
    // память: буферы распаковки и регистры выражений на каждый поток + таблица групп (растёт по мере появления)
    let threads = ctx.pool.current_num_threads();
    let res = ctx
        .budget
        .reserve(Pool::Query, threads * (expr_mem + block_rows * 32))?;
    let res = Mutex::new(res);
    let unfiltered = q.filter == Pred::All;

    let (sels, par) = filter_phase(ctx, par, segs, &q.filter, &profile)?;
    let parts: Vec<Result<(u64, agg::Partial)>> = ctx.run(par, || {
        crate::par::map_range(par, segs.len(), |si| {
            let view = &segs[si];
            let sel = &sels[si];
            let t = Instant::now();
            let p = agg::segment_agg(view, sel, &q.group_by, &q.aggs, &res, unfiltered)?;
            profile.scope(|| stage::add(Stage::Aggregate, t.elapsed().as_nanos() as u64));
            Ok((sel.len(), p))
        })
    });
    let mut total = 0;
    let mut merged: HashMap<GroupKey, Vec<AggState>> = HashMap::new();
    for p in parts {
        let (n, part) = p?;
        total += n;
        for (k, states) in part.groups {
            match merged.get_mut(&k) {
                Some(mine) => mine.iter_mut().zip(&states).for_each(|(a, b)| a.merge(b)),
                None => {
                    merged.insert(k, states);
                }
            }
        }
    }
    // без группировки результат всегда одна строка, даже если строк нет
    if q.group_by.is_empty() && merged.is_empty() {
        merged.insert(Vec::new(), vec![AggState::default(); q.aggs.len()]);
    }
    let mut groups: Vec<(GroupKey, Vec<AggOut>)> = merged
        .into_iter()
        .map(|(k, st)| {
            let out = q
                .aggs
                .iter()
                .zip(&st)
                .zip(&int_col)
                .map(|((spec, s), ic)| agg::finalize(spec, s, *ic))
                .collect();
            (k, out)
        })
        .collect();
    groups.sort_by(|a, b| a.0.cmp(&b.0));
    slow_log("aggregate", started, &profile, ctx, segs.len(), total);
    Ok(AggResult { total, groups })
}

/// Слияние отсортированных потоков (k-way merge) с сохранением порядка источников при равенстве.
pub fn merge_sorted<T, I, F>(streams: Vec<I>, mut less: F) -> Vec<T>
where
    I: Iterator<Item = T>,
    F: FnMut(&T, &T) -> bool,
{
    let mut its: Vec<I> = streams;
    let mut heads: Vec<Option<T>> = its.iter_mut().map(|s| s.next()).collect();
    let mut out = Vec::new();
    loop {
        let mut best: Option<usize> = None;
        for i in 0..heads.len() {
            let Some(x) = &heads[i] else { continue };
            best = match best.and_then(|b| heads[b].as_ref().map(|y| (b, y))) {
                // строго меньше → берём; при равенстве остаётся более ранний поток
                Some((b, y)) => Some(if less(x, y) { i } else { b }),
                None => Some(i),
            };
        }
        let Some(b) = best else { return out };
        if let Some(v) = heads[b].take() {
            out.push(v);
        }
        heads[b] = its[b].next();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn kway_merge_is_stable() {
        let a = vec![(1, 'a'), (3, 'a'), (5, 'a')];
        let b = vec![(1, 'b'), (2, 'b'), (5, 'b'), (9, 'b')];
        let c: Vec<(i32, char)> = vec![];
        let d = vec![(0, 'd'), (5, 'd')];
        let m = merge_sorted(
            vec![a.into_iter(), b.into_iter(), c.into_iter(), d.into_iter()],
            |x, y| x.0 < y.0,
        );
        assert_eq!(
            m,
            vec![
                (0, 'd'),
                (1, 'a'),
                (1, 'b'),
                (2, 'b'),
                (3, 'a'),
                (5, 'a'),
                (5, 'b'),
                (5, 'd'),
                (9, 'b')
            ]
        );
    }
}
