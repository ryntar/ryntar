//! Команды `gen` (генерация и загрузка тестовой таблицы) и `bench` (сквозные замеры на таблице).
use cdb_common::config::{Config, IoMode};
use cdb_common::hash::hash_u64;
use cdb_common::mem::MemoryBudget;
use cdb_common::{Error, Result};
use cdb_engine::agg::{AggArg, AggFunc, AggSpec};
use cdb_engine::datagen::{GenSpec, COL_GROUP, COL_OWNER};
use cdb_engine::query::{AggQuery, ExecCtx, TopNQuery};
use cdb_engine::schema::Value;
use cdb_engine::table::{Table, TableOptions};
use cdb_engine::topn::{SortBy, SortSpec};
use cdb_engine::{Expr, Pred};
use cdb_format::storage::{LocalFs, Storage};
use cdb_format::BlockCache;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub struct Flags(pub Vec<String>);
impl Flags {
    pub fn get(&self, name: &str) -> Option<&str> {
        let flag = format!("--{name}");
        self.0
            .iter()
            .position(|a| *a == flag)
            .and_then(|i| self.0.get(i + 1))
            .map(|s| s.as_str())
    }
    pub fn num(&self, name: &str, default: u64) -> Result<u64> {
        match self.get(name) {
            None => Ok(default),
            Some(v) => v
                .replace('_', "")
                .parse()
                .map_err(|_| Error::invalid(format!("--{name}: ожидается число, получено '{v}'"))),
        }
    }
    pub fn has(&self, name: &str) -> bool {
        self.0.iter().any(|a| *a == format!("--{name}"))
    }
}

pub struct Engine {
    pub storage: Arc<dyn Storage>,
    pub budget: Arc<MemoryBudget>,
    pub ctx: ExecCtx,
    pub cfg: Config,
}

impl Engine {
    pub fn new(cfg: &Config) -> Result<Engine> {
        let storage: Arc<dyn Storage> =
            Arc::new(LocalFs::with_options(&cfg.data_dir, cfg.io_mode == IoMode::Mmap, true)?);
        let budget = MemoryBudget::new(
            cfg.memory_limit,
            cfg.block_cache_size,
            cfg.query_memory,
            cfg.ingest_memory,
        );
        let ctx = ExecCtx::new(cfg.threads, budget.clone(), cfg.slow_query_ms, cfg.pin_threads)?;
        Ok(Engine {
            storage,
            budget,
            ctx,
            cfg: cfg.clone(),
        })
    }
    pub fn cache(&self) -> Arc<BlockCache> {
        BlockCache::new(self.cfg.block_cache_size, self.budget.clone())
    }
    /// Открыть таблицу «с нуля»: новые файловые дескрипторы, пустой кэш блоков, метаданные не загружены.
    pub fn open_cold(&self, table: &str) -> Result<Arc<Table>> {
        let storage: Arc<dyn Storage> = Arc::new(LocalFs::with_options(
            &self.cfg.data_dir,
            self.cfg.io_mode == IoMode::Mmap,
            true,
        )?);
        Table::open(storage, table, self.cache(), self.ctx.clone())
    }
}

fn spec_of(table: &Table) -> GenSpec {
    let doubles = table
        .schema()
        .columns
        .iter()
        .filter(|c| c.name.starts_with('m'))
        .count() as u32;
    let longs = table
        .schema()
        .columns
        .iter()
        .filter(|c| c.name.starts_with('n') && c.name.len() == 3)
        .count() as u32;
    GenSpec {
        seed: 20_251_201,
        doubles,
        longs,
    }
}

pub fn gen(cfg: &Config, f: &Flags) -> Result<()> {
    let eng = Engine::new(cfg)?;
    let name = f.get("table").unwrap_or("bench");
    let rows = f.num("rows", 1_000_000)?;
    let doubles = f.num("doubles", 30)? as u32;
    let batch_rows = f.num("batch-rows", if doubles > 500 { 20_000 } else { 500_000 })?;
    let loaders = f.num("loaders", 2)?.max(1) as usize;
    let spec = GenSpec {
        seed: 20_251_201,
        doubles,
        longs: 2,
    };
    let opts = TableOptions {
        shards: f.num("shards", cfg.default_shards as u64)? as u32,
        block_rows: cfg.block_rows,
        compression: cfg.compression.as_str().into(),
        max_segments_per_shard: f.num("max-segments", 64)? as usize,
        merge_max_bytes_per_sec: cfg.merge_max_bytes_per_sec,
        ..Default::default()
    };
    let table = Table::create(
        eng.storage.clone(),
        name,
        spec.schema()?,
        opts,
        eng.cache(),
        eng.ctx.clone(),
    )?;
    let t0 = Instant::now();
    let mut start = 0u64;
    let mut gen_time = Duration::ZERO;
    while start < rows {
        // раунд: `loaders` потоков готовят батчи одной транзакции, затем одна атомарная публикация
        let txn = table.begin();
        let tg = Instant::now();
        let ranges: Vec<(u64, usize)> = (0..loaders as u64)
            .map(|i| start + i * batch_rows)
            .filter(|s| *s < rows)
            .map(|s| (s, batch_rows.min(rows - s) as usize))
            .collect();
        let errs: Vec<Result<()>> = std::thread::scope(|sc| {
            let hs: Vec<_> = ranges
                .iter()
                .map(|(s, n)| {
                    let (txn, spec) = (&txn, &spec);
                    sc.spawn(move || txn.stage(&spec.batch(*s, *n)))
                })
                .collect();
            hs.into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(Error::Unavailable("loader thread panicked".into())))
                })
                .collect()
        });
        for e in errs {
            e?;
        }
        gen_time += tg.elapsed();
        txn.commit()?;
        start += loaders as u64 * batch_rows;
        eprintln!(
            "  загружено {} / {rows} строк ({:.0} с)",
            start.min(rows),
            t0.elapsed().as_secs_f64()
        );
    }
    let load = t0.elapsed();
    let snap = table.snapshot();
    println!(
        "таблица '{name}': {} строк, {} колонок, {} шард(ов), {} сегментов",
        snap.live_rows(),
        table.schema().columns.len(),
        snap.manifest.num_shards,
        snap.segment_count()
    );
    println!(
        "диск: {:.1} МБ = {:.1} байт/строку = {:.3} байт/значение",
        snap.disk_bytes() as f64 / 1e6,
        snap.disk_bytes() as f64 / rows as f64,
        snap.disk_bytes() as f64 / (rows as f64 * table.schema().columns.len() as f64)
    );
    println!("загрузка (генерация + кодирование + запись + fsync, {loaders} потока): {:.1} с = {:.0} строк/с = {:.1} млн значений/с", load.as_secs_f64(), rows as f64 / load.as_secs_f64(), rows as f64 * table.schema().columns.len() as f64 / load.as_secs_f64() / 1e6);
    let _ = gen_time;
    if f.has("compact") {
        let t = Instant::now();
        table.compact_all()?;
        table.gc();
        let snap = table.snapshot();
        println!(
            "слияние в {} сегмент(ов): {:.1} с; диск {:.1} МБ = {:.1} байт/строку",
            snap.segment_count(),
            t.elapsed().as_secs_f64(),
            snap.disk_bytes() as f64 / 1e6,
            snap.disk_bytes() as f64 / rows as f64
        );
    }
    Ok(())
}

pub fn compact(cfg: &Config, f: &Flags) -> Result<()> {
    let eng = Engine::new(cfg)?;
    let name = f.get("table").unwrap_or("bench");
    let table = Table::open(eng.storage.clone(), name, eng.cache(), eng.ctx.clone())?;
    let before = table.snapshot().segment_count();
    let t = Instant::now();
    table.compact_all()?;
    table.gc();
    let snap = table.snapshot();
    println!(
        "слияние: {before} → {} сегмент(ов) за {:.1} с; диск {:.1} МБ = {:.1} байт/строку",
        snap.segment_count(),
        t.elapsed().as_secs_f64(),
        snap.disk_bytes() as f64 / 1e6,
        snap.disk_bytes() as f64 / snap.live_rows().max(1) as f64
    );
    Ok(())
}

struct Lat(Vec<f64>);
impl Lat {
    fn summary(&mut self) -> String {
        self.0.sort_by(|a, b| a.total_cmp(b));
        let q = |p: f64| self.0[((self.0.len() as f64 * p) as usize).min(self.0.len() - 1)];
        format!(
            "{:.2} | {:.2} | {:.2} | {:.2}",
            q(0.5),
            q(0.95),
            q(0.99),
            self.0[self.0.len() - 1]
        )
    }
}

fn time_ms<T>(f: impl FnOnce() -> Result<T>) -> Result<(f64, T)> {
    let t = Instant::now();
    let r = f()?;
    Ok((t.elapsed().as_secs_f64() * 1e3, r))
}

pub fn bench(cfg: &Config, f: &Flags) -> Result<()> {
    let eng = Engine::new(cfg)?;
    let name = f.get("table").unwrap_or("bench");
    let iters = f.num("iters", 300)? as usize;
    let cold_iters = f.num("cold-iters", 100)? as usize;
    let t_open = Instant::now();
    let table = Table::open(eng.storage.clone(), name, eng.cache(), eng.ctx.clone())?;
    let open_ms = t_open.elapsed().as_secs_f64() * 1e3;
    let spec = spec_of(&table);
    let snap = table.snapshot();
    let rows = snap.live_rows();
    let ncols = table.schema().columns.len();
    println!("### Таблица `{name}`: {rows} строк × {ncols} колонок ({} double), {} шард(ов), {} сегментов, {:.1} МБ, {:.1} байт/строку\n", spec.doubles, snap.manifest.num_shards, snap.segment_count(), snap.disk_bytes() as f64 / 1e6, snap.disk_bytes() as f64 / rows.max(1) as f64);
    println!("Потоков: {}, кэш блоков: {} МБ, ввод-вывод: {:?}. Открытие таблицы (манифесты + футеры сегментов + восстановление): {open_ms:.2} мс.\n", cfg.threads, cfg.block_cache_size >> 20, cfg.io_mode);
    drop(snap);

    let _d = |i: u64| spec.double_col((i % spec.doubles as u64) as u32);
    // «плотные» колонки (индекс % 100 < 60) — по ним сортируем
    let dense = |i: u64| {
        let mut c = hash_u64(i) % spec.doubles as u64;
        while c % 100 >= 60 {
            c = (c + 1) % spec.doubles as u64;
        }
        spec.double_col(c as u32)
    };
    let owner = |i: u64| Value::Str(format!("DO_{:04}", hash_u64(i) % 200).into_bytes());
    let group = |i: u64| Value::Str(format!("G{:04}", hash_u64(i ^ 77) % 300).into_bytes());
    let page_cols = |i: u64| {
        vec![
            COL_GROUP,
            COL_OWNER,
            dense(i + 1),
            dense(i + 2),
            dense(i + 3),
            dense(i + 4),
        ]
    };
    let sort = |c| SortSpec {
        by: SortBy::Col(c),
        desc: true,
        nulls_first: false,
    };
    type QF<'a> = Box<dyn Fn(u64) -> TopNQuery + 'a>;
    let scenarios: Vec<(&str, QF)> = vec![
        (
            "фильтр owner = X → сортировка по double → 50 строк",
            Box::new(|i| TopNQuery {
                filter: Pred::Eq(COL_OWNER, owner(i)),
                sort: sort(dense(i)),
                offset: 0,
                limit: 50,
                columns: page_cols(i),
            }),
        ),
        (
            "фильтр group = X (ключ сортировки сегмента) → сортировка → 50 строк",
            Box::new(|i| TopNQuery {
                filter: Pred::Eq(COL_GROUP, group(i)),
                sort: sort(dense(i)),
                offset: 0,
                limit: 50,
                columns: page_cols(i),
            }),
        ),
        (
            "фильтр owner IN (3) AND lob = Y AND exists(m) → сортировка → 50 строк",
            Box::new(|i| TopNQuery {
                filter: Pred::And(vec![
                    Pred::In(COL_OWNER, vec![owner(i), owner(i + 1000), owner(i + 2000)]),
                    Pred::Eq(3, Value::Str(format!("line_of_business_id-{}", i % 4).into_bytes())),
                    Pred::Exists(dense(i + 9)),
                ]),
                sort: sort(dense(i)),
                offset: 0,
                limit: 50,
                columns: page_cols(i),
            }),
        ),
        (
            "фильтр owner = X AND диапазон по double → сортировка → страница 3 (offset 100)",
            Box::new(|i| TopNQuery {
                filter: Pred::And(vec![
                    Pred::Eq(COL_OWNER, owner(i)),
                    Pred::range(
                        spec.double_col(0),
                        Some((Value::F64(2000.0), true)),
                        Some((Value::F64(8000.0), false)),
                    ),
                ]),
                sort: SortSpec {
                    by: SortBy::Col(dense(i)),
                    desc: false,
                    nulls_first: false,
                },
                offset: 100,
                limit: 50,
                columns: page_cols(i),
            }),
        ),
        (
            "без фильтра → сортировка по double → 50 строк",
            Box::new(|i| TopNQuery {
                filter: Pred::All,
                sort: sort(dense(i)),
                offset: 0,
                limit: 50,
                columns: page_cols(i),
            }),
        ),
        (
            "фильтр owner = X → сортировка по выражению a / b → 50 строк",
            Box::new(|i| TopNQuery {
                filter: Pred::Eq(COL_OWNER, owner(i)),
                sort: SortSpec {
                    by: SortBy::Expr(Expr::col(dense(i)).div(Expr::col(dense(i + 5)))),
                    desc: true,
                    nulls_first: false,
                },
                offset: 0,
                limit: 50,
                columns: page_cols(i),
            }),
        ),
    ];
    println!(
        "| сценарий (фильтр + сортировка + страница) | режим | p50, мс | p95 | p99 | макс |\n|---|---|---|---|---|---|"
    );
    for (label, mk) in &scenarios {
        // тёплый: один процесс, кэш блоков заполняется по ходу; запросы с разными параметрами
        for i in 0..20 {
            table.topn(&mk(1_000_000 + i))?;
        }
        let mut warm = Lat(Vec::new());
        let mut total = 0u64;
        for i in 0..iters as u64 {
            let (ms, r) = time_ms(|| table.topn(&mk(i)))?;
            warm.0.push(ms);
            total += r.total;
        }
        println!("| {label} | тёплый | {} |", warm.summary());
        // холодный: каждый запрос — на заново открытой таблице с пустым кэшем (время открытия включено)
        let (mut cold, mut cold_q) = (Lat(Vec::new()), Lat(Vec::new()));
        for i in 0..cold_iters as u64 {
            let t0 = Instant::now();
            let t = eng.open_cold(name)?;
            let (ms, _) = time_ms(|| t.topn(&mk(i + 5000)))?;
            cold.0.push(t0.elapsed().as_secs_f64() * 1e3);
            cold_q.0.push(ms);
        }
        println!("| | холодный (открытие + запрос) | {} |", cold.summary());
        println!("| | холодный (только запрос) | {} |", cold_q.summary());
        let _ = total;
    }

    println!("\n| агрегация | режим | p50, мс | p95 | p99 | макс |\n|---|---|---|---|---|---|");
    let agg = |func, arg| AggSpec { func, arg };
    // выражение над всеми double-колонками: сумма отношений соседних колонок
    let pairs = (spec.doubles / 2).max(1);
    let mut e = Expr::col(spec.double_col(0)).div(Expr::col(spec.double_col(1)));
    for p in 1..pairs {
        e = e.add(
            Expr::col(spec.double_col(2 * p))
                .div(Expr::col(spec.double_col((2 * p + 1) % spec.doubles)))
                .coalesce(Expr::lit(0.0)),
        );
    }
    type AF<'a> = Box<dyn Fn(u64) -> AggQuery + 'a>;
    let aggs: Vec<(String, AF, usize)> = vec![
        (
            "sum + avg + min + max по double, все строки".into(),
            Box::new(|i| AggQuery {
                filter: Pred::All,
                group_by: vec![],
                aggs: vec![agg(AggFunc::Stats, AggArg::Col(dense(i)))],
            }),
            iters / 3,
        ),
        (
            "stats по 4 колонкам, фильтр owner = X".into(),
            Box::new(|i| AggQuery {
                filter: Pred::Eq(COL_OWNER, owner(i)),
                group_by: vec![],
                aggs: (0..4).map(|k| agg(AggFunc::Stats, AggArg::Col(dense(i + k)))).collect(),
            }),
            iters / 3,
        ),
        (
            "group by owner (200 групп): sum × 2".into(),
            Box::new(|i| AggQuery {
                filter: Pred::All,
                group_by: vec![COL_OWNER],
                aggs: vec![
                    agg(AggFunc::Sum, AggArg::Col(dense(i))),
                    agg(AggFunc::Sum, AggArg::Col(dense(i + 1))),
                ],
            }),
            iters / 10,
        ),
        (
            "count_distinct(pcp_id) (HLL), фильтр group = X".into(),
            Box::new(|i| AggQuery {
                filter: Pred::Eq(COL_GROUP, group(i)),
                group_by: vec![],
                aggs: vec![agg(AggFunc::CountDistinct, AggArg::Col(6))],
            }),
            iters / 3,
        ),
        (
            format!(
                "sum выражения над всеми {} double-колонками ({} отношений a/b), все строки",
                spec.doubles, pairs
            ),
            Box::new(|_| AggQuery {
                filter: Pred::All,
                group_by: vec![],
                aggs: vec![agg(AggFunc::Sum, AggArg::Expr(e.clone()))],
            }),
            (iters / 60).max(3),
        ),
        (
            format!(
                "sum выражения над всеми {} double-колонками, фильтр owner = X",
                spec.doubles
            ),
            Box::new(|i| AggQuery {
                filter: Pred::Eq(COL_OWNER, owner(i)),
                group_by: vec![],
                aggs: vec![agg(AggFunc::Sum, AggArg::Expr(e.clone()))],
            }),
            (iters / 60).max(3),
        ),
    ];
    for (label, mk, n) in &aggs {
        let (cold_ms, _) = {
            let t = eng.open_cold(name)?;
            time_ms(|| t.agg(&mk(999)))?
        };
        let mut warm = Lat(Vec::new());
        for i in 0..(*n).max(3) as u64 {
            warm.0.push(time_ms(|| table.agg(&mk(i)))?.0);
        }
        println!("| {label} | тёплый | {} |", warm.summary());
        println!("| | холодный, первый запрос | {cold_ms:.2} | | | |");
    }

    // чтение документа целиком
    println!("\n| чтение целой строки ({ncols} колонок) | p50, мс | p95 | p99 | макс |\n|---|---|---|---|---|");
    let key = |i: u64| GenSpec::doc_key(hash_u64(i * 13) % rows.max(1));
    let all_cols: Vec<u32> = table.schema().columns.iter().map(|c| c.id).collect();
    // строки берём из результата top-N: (сегмент, строка) уже известны → только точечные чтения колонок
    let q = TopNQuery {
        filter: Pred::All,
        sort: sort(dense(1)),
        offset: 0,
        limit: 50,
        columns: vec![],
    };
    let page_all = TopNQuery {
        columns: all_cols.clone(),
        ..q.clone()
    };
    let mut lat = Lat(Vec::new());
    for _ in 0..(iters / 30).max(3) {
        let base = time_ms(|| table.topn(&q))?.0;
        let full = time_ms(|| table.topn(&page_all))?.0;
        lat.0.push((full - base).max(0.0) / 50.0);
    }
    println!(
        "| одна строка из страницы top-N, тёплый (на строку) | {} |",
        lat.summary()
    );
    let mut lat = Lat(Vec::new());
    for i in 0..(cold_iters / 10).max(3) as u64 {
        let t = eng.open_cold(name)?;
        let q1 = TopNQuery {
            filter: Pred::Eq(COL_OWNER, owner(i)),
            sort: sort(dense(i)),
            offset: 0,
            limit: 1,
            columns: vec![],
        };
        let base = time_ms(|| t.topn(&q1))?.0;
        let t = eng.open_cold(name)?;
        let full = time_ms(|| {
            t.topn(&TopNQuery {
                columns: all_cols.clone(),
                ..q1.clone()
            })
        })?
        .0;
        lat.0.push((full - base).max(0.0));
    }
    println!(
        "| одна строка, холодный (пустой кэш; сверх запроса без колонок) | {} |",
        lat.summary()
    );
    let mut lat = Lat(Vec::new());
    for i in 0..(iters / 30).max(3) as u64 {
        let (ms, r) = time_ms(|| table.get(key(i).as_bytes()))?;
        if r.is_none() {
            return Err(Error::corrupt("generated key not found"));
        }
        lat.0.push(ms);
    }
    println!(
        "| `get(key)`: поиск по ключу документа + вся строка, тёплый | {} |",
        lat.summary()
    );

    println!(
        "\nПамять: учтено {} МБ из лимита {} МБ (кэш блоков {} МБ).",
        eng.budget.used() >> 20,
        eng.budget.limit() >> 20,
        eng.budget.pool_used(cdb_common::mem::Pool::Cache) >> 20
    );
    Ok(())
}
