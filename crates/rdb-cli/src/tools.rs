//! Commands `gen` (generate and load a test table) and `bench` (end-to-end measurements on a table).
use rdb_common::config::{Config, IoMode};
use rdb_common::hash::hash_u64;
use rdb_common::mem::MemoryBudget;
use rdb_common::{Error, Result};
use rdb_engine::agg::{AggArg, AggFunc, AggSpec};
use rdb_engine::datagen::{GenSpec, COL_GROUP, COL_OWNER};
use rdb_engine::query::{AggQuery, ExecCtx, TopNQuery};
use rdb_engine::schema::Value;
use rdb_engine::table::{Table, TableOptions};
use rdb_engine::topn::{SortBy, SortSpec};
use rdb_engine::{Expr, Pred};
use rdb_format::storage::{LocalFs, Storage};
use rdb_format::BlockCache;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The flags of a command.
#[derive(Debug)]
pub struct Flags(BTreeMap<String, String>);
impl Flags {
    /// `--name value`, `--name=value` for the names in `valued`, `--name` for those in `switches`. Anything else
    /// is an error: a command that runs with the default of a mistyped flag works on another table than meant.
    pub fn parse(args: &[String], valued: &[&str], switches: &[&str]) -> Result<Flags> {
        let mut flags = BTreeMap::new();
        let mut args = args.iter();
        while let Some(a) = args.next() {
            let Some(flag) = a.strip_prefix("--") else {
                return Err(Error::invalid(format!("unexpected argument '{a}'")));
            };
            let (name, value) = match flag.split_once('=') {
                Some((n, v)) => (n, Some(v.to_string())),
                None => (flag, None),
            };
            let value = if valued.contains(&name) {
                match value {
                    Some(v) => v,
                    // (the next flag is none: `--table --compact` is not about a table of this name)
                    None => args
                        .next()
                        .filter(|v| !v.starts_with("--"))
                        .cloned()
                        .ok_or_else(|| Error::invalid(format!("--{name}: a value is missing")))?,
                }
            } else if switches.contains(&name) && value.is_none() {
                String::new()
            } else {
                return Err(Error::invalid(format!("unknown option '{a}' of this command")));
            };
            flags.insert(name.to_string(), value);
        }
        Ok(Flags(flags))
    }
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(|v| v.as_str())
    }
    pub fn num(&self, name: &str, default: u64) -> Result<u64> {
        match self.get(name) {
            None => Ok(default),
            Some(v) => v
                .replace('_', "")
                .parse()
                .map_err(|_| Error::invalid(format!("--{name}: expected a number, got '{v}'"))),
        }
    }
    pub fn has(&self, name: &str) -> bool {
        self.0.contains_key(name)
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
    /// Open the table "from scratch": new file descriptors, empty block cache, metadata not loaded.
    pub fn open_cold(&self, table: &str) -> Result<Arc<Table>> {
        let storage: Arc<dyn Storage> = Arc::new(LocalFs::with_options(
            &self.cfg.data_dir,
            self.cfg.io_mode == IoMode::Mmap,
            true,
        )?);
        Table::open_read_only(storage, table, self.cache(), self.ctx.clone())
    }
}

/// The data directory of a server that runs is not to be written to, nor its disk to be kept busy: the lock the server
/// holds (`lock_data_dir` of rdb-server), until the result goes. Without a server there nothing is made.
pub fn lock_of_server(cfg: &Config) -> Result<Box<dyn std::any::Any + Send + Sync>> {
    if !cfg.data_dir.join("server").is_dir() {
        return Ok(Box::new(()));
    }
    LocalFs::new(&cfg.data_dir)?
        .lock_exclusive("server/node.lock")
        .map_err(|e| match e {
            Error::Unavailable(_) => Error::Unavailable(format!(
                "a ryntar-server runs in the data directory {}: give another with --data-dir",
                cfg.data_dir.display()
            )),
            e => e,
        })
}

/// `--rows` of a table to be made.
fn rows_of(f: &Flags, default: u64) -> Result<u64> {
    match f.num("rows", default)? {
        0 => Err(Error::invalid("--rows: expected at least 1")),
        n => Ok(n),
    }
}

/// `--batch-rows`: as many rows as the memory for loading holds for each loader, which keeps its batch twice in it
/// (`Txn::stage`). Where nothing is said, the usual number, with room left for the batches themselves, which are made
/// before that memory is asked for.
fn batch_rows_of(f: &Flags, spec: &GenSpec, loaders: u64, cfg: &Config) -> Result<u64> {
    const SAMPLE: usize = 64;
    let row = (spec.batch(0, SAMPLE).heap_bytes() / SAMPLE) as u64 + 1;
    let fit = cfg.ingest_memory as u64 / loaders / row / 2;
    let usual = if spec.doubles > 500 { 20_000 } else { 500_000 };
    let n = f.num("batch-rows", usual.min(fit * 2 / 3).max(1))?;
    match n {
        0 => Err(Error::invalid("--batch-rows: expected at least 1")),
        n if n > fit => Err(Error::invalid(format!(
            "--batch-rows: batches of {n} rows for {loaders} loader(s) do not fit into the memory for loading \
             (--ingest-memory, {} MB): at most {fit} rows",
            cfg.ingest_memory >> 20
        ))),
        n => Ok(n),
    }
}

/// Fills a table that was made for it with `load`; where that fails before anything was published, the table goes, so
/// that the command can be given again.
fn filled(eng: &Engine, name: &str, table: Arc<Table>, load: impl FnOnce(&Table) -> Result<()>) -> Result<Arc<Table>> {
    let Err(e) = load(&table) else {
        return Ok(table);
    };
    if table.snapshot().live_rows() == 0 {
        drop(table);
        for file in eng.storage.list(name)? {
            eng.storage.delete(&file)?;
        }
        eng.storage.remove_empty(name);
    }
    Err(e)
}

/// `--doubles`: a table without any has nothing to aggregate.
fn doubles_of(f: &Flags) -> Result<u32> {
    match f.num("doubles", 30)? {
        n @ 1..=10_000 => Ok(n as u32),
        n => Err(Error::invalid(format!("--doubles: expected 1 to 10000, got {n}"))),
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

/// Loads rows 0 to `rows` into `table`, a transaction for each round of the loaders.
fn load(table: &Table, spec: &GenSpec, rows: u64, batch_rows: u64, loaders: u64) -> Result<()> {
    let t0 = Instant::now();
    let mut start = 0u64;
    while start < rows {
        // round: `loaders` threads prepare batches of one transaction, then one atomic publish
        let txn = table.begin();
        let ranges: Vec<(u64, usize)> = (0..loaders)
            .map(|i| start.saturating_add(i * batch_rows))
            .filter(|s| *s < rows)
            .map(|s| (s, batch_rows.min(rows - s) as usize))
            .collect();
        let errs: Vec<Result<()>> = rdb_common::thread::scope(|sc| {
            let hs: Vec<_> = ranges
                .iter()
                .map(|(s, n)| {
                    let txn = &txn;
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
        txn.commit()?;
        start = start.saturating_add(loaders * batch_rows);
        eprintln!(
            "  loaded {} / {rows} rows ({:.0} s)",
            start.min(rows),
            t0.elapsed().as_secs_f64()
        );
    }
    Ok(())
}

pub fn gen(cfg: &Config, f: &Flags) -> Result<()> {
    let _alone = lock_of_server(cfg)?;
    let eng = Engine::new(cfg)?;
    let name = f.get("table").unwrap_or("bench");
    let rows = rows_of(f, 1_000_000)?;
    let doubles = doubles_of(f)?;
    let loaders = match f.num("loaders", 2)? {
        n @ 1..=256 => n,
        n => return Err(Error::invalid(format!("--loaders: expected 1 to 256, got {n}"))),
    };
    let spec = GenSpec {
        seed: 20_251_201,
        doubles,
        longs: 2,
    };
    let batch_rows = batch_rows_of(f, &spec, loaders, cfg)?;
    let opts = TableOptions {
        shards: u32::try_from(f.num("shards", cfg.default_shards as u64)?)
            .map_err(|_| Error::invalid("--shards: the number is too large"))?,
        block_rows: cfg.block_rows,
        compression: cfg.compression.as_str().into(),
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
    let table = filled(&eng, name, table, |t| load(t, &spec, rows, batch_rows, loaders))?;
    let took = t0.elapsed();
    let snap = table.snapshot();
    println!(
        "table '{name}': {} rows, {} columns, {} shard(s), {} segments",
        snap.live_rows(),
        table.schema().columns.len(),
        snap.manifest.num_shards,
        snap.segment_count()
    );
    println!(
        "disk: {:.1} MB = {:.1} bytes/row = {:.3} bytes/value",
        snap.disk_bytes() as f64 / 1e6,
        snap.disk_bytes() as f64 / rows as f64,
        snap.disk_bytes() as f64 / (rows as f64 * table.schema().columns.len() as f64)
    );
    println!(
        "load (generation + encoding + write + fsync, {loaders} threads): {:.1} s = {:.0} rows/s = {:.1} M values/s",
        took.as_secs_f64(),
        rows as f64 / took.as_secs_f64(),
        rows as f64 * table.schema().columns.len() as f64 / took.as_secs_f64() / 1e6
    );
    if f.has("compact") {
        let t = Instant::now();
        table.compact_all()?;
        table.gc();
        let snap = table.snapshot();
        println!(
            "merge into {} segment(s): {:.1} s; disk {:.1} MB = {:.1} bytes/row",
            snap.segment_count(),
            t.elapsed().as_secs_f64(),
            snap.disk_bytes() as f64 / 1e6,
            snap.disk_bytes() as f64 / rows as f64
        );
    }
    Ok(())
}

pub fn compact(cfg: &Config, f: &Flags) -> Result<()> {
    let _alone = lock_of_server(cfg)?;
    let eng = Engine::new(cfg)?;
    let name = f.get("table").unwrap_or("bench");
    let table = Table::open(eng.storage.clone(), name, eng.cache(), eng.ctx.clone())?;
    let before = table.snapshot().segment_count();
    let t = Instant::now();
    table.compact_all()?;
    table.gc();
    let snap = table.snapshot();
    println!(
        "merge: {before} → {} segment(s) in {:.1} s; disk {:.1} MB = {:.1} bytes/row",
        snap.segment_count(),
        t.elapsed().as_secs_f64(),
        snap.disk_bytes() as f64 / 1e6,
        snap.disk_bytes() as f64 / snap.live_rows().max(1) as f64
    );
    Ok(())
}

struct Lat(Vec<f64>);
impl Lat {
    fn q(&mut self, p: f64) -> f64 {
        self.0.sort_by(|a, b| a.total_cmp(b));
        if self.0.is_empty() {
            return 0.0;
        }
        // (the nearest rank: p99 of 100 is the 99th)
        let rank = (self.0.len() as f64 * p).ceil() as usize;
        self.0[rank.clamp(1, self.0.len()) - 1]
    }
}

fn time_ms<T>(f: impl FnOnce() -> Result<T>) -> Result<(f64, T)> {
    let t = Instant::now();
    let r = f()?;
    Ok((t.elapsed().as_secs_f64() * 1e3, r))
}

/// Peak RSS of the process, MB.
pub fn peak_rss_mb() -> f64 {
    // SAFETY: getrusage fills the passed structure; the pointer is valid for the duration of the call.
    let ru = unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut ru);
        ru
    };
    if cfg!(target_os = "macos") {
        ru.ru_maxrss as f64 / 1e6
    } else {
        ru.ru_maxrss as f64 / 1e3
    }
}

#[derive(Default)]
struct ScenarioResult {
    name: String,
    cold_p50: f64,
    cold_p99: f64,
    warm_p50: f64,
    warm_p99: f64,
    warm_p999: f64,
    qps_1: f64,
    qps_n: f64,
    conc_p99: f64,
}

/// Benchmark scenarios: name → query by iteration number (returns the number of matched rows).
type Scenario<'a> = (String, Box<dyn Fn(&Table, u64) -> Result<u64> + Sync + 'a>, usize);

fn scenarios<'a>(spec: &'a GenSpec, rows: u64, ncols: usize, all_cols: &'a [u32]) -> Vec<Scenario<'a>> {
    let dense = move |i: u64| {
        let mut c = hash_u64(i) % spec.doubles as u64;
        while c % 100 >= 60 {
            c = (c + 1) % spec.doubles as u64;
        }
        spec.double_col(c as u32)
    };
    let owner = |i: u64| Value::Str(format!("DO_{:04}", hash_u64(i) % 200).into_bytes());
    let group = |i: u64| Value::Str(format!("G{:04}", hash_u64(i ^ 77) % 300).into_bytes());
    let page_cols = move |i: u64| {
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
    let agg = |func, arg| AggSpec { func, arg };
    let pairs = (spec.doubles / 2).max(1);
    let mut e = Expr::col(spec.double_col(0)).div(Expr::col(spec.double_col(1.min(spec.doubles - 1))));
    for p in 1..pairs {
        e = e.add(
            Expr::col(spec.double_col(2 * p))
                .div(Expr::col(spec.double_col((2 * p + 1) % spec.doubles)))
                .coalesce(Expr::lit(0.0)),
        );
    }
    let (e1, e2) = (e.clone(), e);
    let heavy = if ncols > 500 { 40 } else { 8 };
    vec![
        (
            "topn: owner = X → sort double → 50".into(),
            Box::new(move |t: &Table, i| {
                Ok(t.topn(&TopNQuery {
                    filter: Pred::Eq(COL_OWNER, owner(i)),
                    sort: sort(dense(i)),
                    offset: 0,
                    limit: 50,
                    columns: page_cols(i),
                })?
                .total)
            }),
            1,
        ),
        (
            "topn: group = X (sort key) → sort → 50".into(),
            Box::new(move |t: &Table, i| {
                Ok(t.topn(&TopNQuery {
                    filter: Pred::Eq(COL_GROUP, group(i)),
                    sort: sort(dense(i)),
                    offset: 0,
                    limit: 50,
                    columns: page_cols(i),
                })?
                .total)
            }),
            1,
        ),
        (
            "topn: owner IN (3) AND lob = Y AND exists(m) → sort → 50".into(),
            Box::new(move |t: &Table, i| {
                let f = Pred::And(vec![
                    Pred::In(COL_OWNER, vec![owner(i), owner(i + 1000), owner(i + 2000)]),
                    Pred::Eq(3, Value::Str(format!("line_of_business_id-{}", i % 4).into_bytes())),
                    Pred::Exists(dense(i + 9)),
                ]);
                Ok(t.topn(&TopNQuery {
                    filter: f,
                    sort: sort(dense(i)),
                    offset: 0,
                    limit: 50,
                    columns: page_cols(i),
                })?
                .total)
            }),
            1,
        ),
        (
            "topn: owner = X AND range(double) → sort asc → offset 100".into(),
            Box::new(move |t: &Table, i| {
                let f = Pred::And(vec![
                    Pred::Eq(COL_OWNER, owner(i)),
                    Pred::range(
                        spec.double_col(0),
                        Some((Value::F64(2000.0), true)),
                        Some((Value::F64(8000.0), false)),
                    ),
                ]);
                Ok(t.topn(&TopNQuery {
                    filter: f,
                    sort: SortSpec {
                        by: SortBy::Col(dense(i)),
                        desc: false,
                        nulls_first: false,
                    },
                    offset: 100,
                    limit: 50,
                    columns: page_cols(i),
                })?
                .total)
            }),
            1,
        ),
        (
            "topn: no filter → sort double → 50".into(),
            Box::new(move |t: &Table, i| {
                Ok(t.topn(&TopNQuery {
                    filter: Pred::All,
                    sort: sort(dense(i)),
                    offset: 0,
                    limit: 50,
                    columns: page_cols(i),
                })?
                .total)
            }),
            1,
        ),
        (
            "topn: owner = X → sort by expression a / b → 50".into(),
            Box::new(move |t: &Table, i| {
                Ok(t.topn(&TopNQuery {
                    filter: Pred::Eq(COL_OWNER, owner(i)),
                    sort: SortSpec {
                        by: SortBy::Expr(Expr::col(dense(i)).div(Expr::col(dense(i + 5)))),
                        desc: true,
                        nulls_first: false,
                    },
                    offset: 0,
                    limit: 50,
                    columns: page_cols(i),
                })?
                .total)
            }),
            1,
        ),
        (
            "agg: stats(double), all rows".into(),
            Box::new(move |t: &Table, i| {
                Ok(t.agg(&AggQuery {
                    filter: Pred::All,
                    group_by: vec![],
                    aggs: vec![agg(AggFunc::Stats, AggArg::Col(dense(i)))],
                })?
                .total)
            }),
            2,
        ),
        (
            "agg: stats × 4, owner = X".into(),
            Box::new(move |t: &Table, i| {
                Ok(t.agg(&AggQuery {
                    filter: Pred::Eq(COL_OWNER, owner(i)),
                    group_by: vec![],
                    aggs: (0..4).map(|k| agg(AggFunc::Stats, AggArg::Col(dense(i + k)))).collect(),
                })?
                .total)
            }),
            1,
        ),
        (
            "agg: group by owner (200), sum × 2".into(),
            Box::new(move |t: &Table, i| {
                Ok(t.agg(&AggQuery {
                    filter: Pred::All,
                    group_by: vec![COL_OWNER],
                    aggs: vec![
                        agg(AggFunc::Sum, AggArg::Col(dense(i))),
                        agg(AggFunc::Sum, AggArg::Col(dense(i + 1))),
                    ],
                })?
                .total)
            }),
            4,
        ),
        (
            "agg: count_distinct(pcp_id), group = X".into(),
            Box::new(move |t: &Table, i| {
                Ok(t.agg(&AggQuery {
                    filter: Pred::Eq(COL_GROUP, group(i)),
                    group_by: vec![],
                    aggs: vec![agg(AggFunc::CountDistinct, AggArg::Col(6))],
                })?
                .total)
            }),
            2,
        ),
        (
            format!(
                "expr: sum over {} ratios a/b ({} columns), all rows",
                pairs, spec.doubles
            ),
            Box::new(move |t: &Table, _| {
                Ok(t.agg(&AggQuery {
                    filter: Pred::All,
                    group_by: vec![],
                    aggs: vec![agg(AggFunc::Sum, AggArg::Expr(e1.clone()))],
                })?
                .total)
            }),
            heavy,
        ),
        (
            format!("expr: sum over {} ratios a/b, owner = X", pairs),
            Box::new(move |t: &Table, i| {
                Ok(t.agg(&AggQuery {
                    filter: Pred::Eq(COL_OWNER, owner(i)),
                    group_by: vec![],
                    aggs: vec![agg(AggFunc::Sum, AggArg::Expr(e2.clone()))],
                })?
                .total)
            }),
            heavy,
        ),
        (
            format!("row: full row ({ncols} columns) of the first in top-N by owner"),
            Box::new(move |t: &Table, i| {
                Ok(t.topn(&TopNQuery {
                    filter: Pred::Eq(COL_OWNER, owner(i)),
                    sort: sort(dense(i)),
                    offset: 0,
                    limit: 1,
                    columns: all_cols.to_vec(),
                })?
                .total)
            }),
            if ncols > 500 { 4 } else { 1 },
        ),
        (
            format!("row: get(key), full row ({ncols} columns)"),
            Box::new(move |t: &Table, i| {
                Ok(t.get(GenSpec::doc_key(hash_u64(i * 13) % rows.max(1)).as_bytes())?
                    .map_or(0, |_| 1))
            }),
            if ncols > 500 { 4 } else { 1 },
        ),
    ]
}

/// Tells the clients of a measurement to end.
struct Stop<'a>(&'a std::sync::atomic::AtomicBool);
impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

pub fn bench(cfg: &Config, f: &Flags) -> Result<()> {
    let eng = Engine::new(cfg)?;
    let name = f.get("table").unwrap_or("bench");
    let iters = f.num("iters", 2000)? as usize;
    let cold_iters = f.num("cold-iters", 100)? as usize;
    let params = f.num("params", 200)?; // how many distinct parameter sets cycle in warm mode
    let conc_secs = match f.num("conc-secs", 2)? {
        0 => return Err(Error::invalid("--conc-secs: expected at least 1")),
        n => n,
    };
    let only = f.get("only");
    let t_open = Instant::now();
    let table = Table::open(eng.storage.clone(), name, eng.cache(), eng.ctx.clone())?;
    let open_ms = t_open.elapsed().as_secs_f64() * 1e3;
    // --result-cache N: result cache (off by default so that measurements show the engine itself)
    table.set_result_cache(f.num("result-cache", 0)? as usize);
    let spec = spec_of(&table);
    if spec.doubles == 0 {
        return Err(Error::invalid(format!(
            "table `{name}` has no double columns: there is nothing to measure"
        )));
    }
    let snap = table.snapshot();
    let rows = snap.live_rows();
    let ncols = table.schema().columns.len();
    println!("### Table `{name}`: {rows} rows × {ncols} columns ({} double), {} shard(s), {} segments, {:.1} MB, {:.1} bytes/row\n", spec.doubles, snap.manifest.num_shards, snap.segment_count(), snap.disk_bytes() as f64 / 1e6, snap.disk_bytes() as f64 / rows.max(1) as f64);
    println!(
        "Threads: {}, block cache: {} MB, I/O: {:?}. Table open: {open_ms:.2} ms.",
        cfg.threads,
        cfg.block_cache_size >> 20,
        cfg.io_mode
    );
    println!("Cold = freshly opened table with an empty block cache (open time included). Warm = {iters} queries (fewer for a heavy scenario: divided by its weight, at least 20) in a loop over up to {params} parameter sets after warm-up. Concurrent = {} clients for {conc_secs} s.\n", cfg.threads);
    drop(snap);
    let all_cols: Vec<u32> = table.schema().columns.iter().map(|c| c.id).collect();
    let scs = scenarios(&spec, rows, ncols, &all_cols);
    println!("| scenario | cold p50 | p99 | warm p50 | p99 | p99.9 | QPS, 1 client | QPS, {} clients | p99 under them |\n|---|---|---|---|---|---|---|---|---|", cfg.threads);
    let mut results = Vec::new();
    for (label, run, weight) in &scs {
        if only.is_some_and(|o| !label.contains(o)) {
            continue;
        }
        let n_warm = (iters / weight).max(20);
        let n_cold = if cold_iters == 0 {
            0
        } else {
            (cold_iters / weight).max(5)
        };
        let np = params.min(n_warm as u64).max(1);
        let mut cold = Lat(Vec::new());
        for i in 0..n_cold as u64 {
            let t0 = Instant::now();
            let t = eng.open_cold(name)?;
            run(&t, i + 5000)?;
            cold.0.push(t0.elapsed().as_secs_f64() * 1e3);
        }
        for i in 0..np {
            run(&table, i)?; // warm-up: all blocks that will be needed are already in the cache
        }
        let mut warm = Lat(Vec::new());
        let t_all = Instant::now();
        for i in 0..n_warm as u64 {
            warm.0.push(time_ms(|| run(&table, i % np))?.0);
        }
        let qps_1 = n_warm as f64 / t_all.elapsed().as_secs_f64();
        // parallel clients
        let clients = cfg.threads.max(1);
        let stop = std::sync::atomic::AtomicBool::new(false);
        let t_conc = Instant::now();
        let conc: Vec<Result<Vec<f64>>> = rdb_common::thread::scope(|s| {
            // (also when this closure ends early: the clients run until they are told)
            let _stop = Stop(&stop);
            let mut hs = Vec::new();
            for c in 0..clients {
                let (stop, table) = (&stop, &table);
                let client = move || -> Result<Vec<f64>> {
                    let mut lat = Vec::new();
                    let mut i = c as u64 * 7919;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        lat.push(time_ms(|| run(table, i % np))?.0);
                        i += 1;
                    }
                    Ok(lat)
                };
                let h = s.try_spawn(client);
                hs.push(h.map_err(|e| Error::io(format!("the thread of client {} of {clients}", c + 1), e))?);
            }
            std::thread::sleep(Duration::from_secs(conc_secs));
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            let ended = hs.into_iter().map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err(Error::Unavailable("client thread panicked".into())))
            });
            Ok::<_, Error>(ended.collect())
        })?;
        let mut all = Lat(Vec::new());
        for c in conc {
            all.0.extend(c?);
        }
        let qps_n = all.0.len() as f64 / t_conc.elapsed().as_secs_f64();
        let r = ScenarioResult {
            name: label.clone(),
            cold_p50: cold.q(0.5),
            cold_p99: cold.q(0.99),
            warm_p50: warm.q(0.5),
            warm_p99: warm.q(0.99),
            warm_p999: warm.q(0.999),
            qps_1,
            qps_n,
            conc_p99: all.q(0.99),
        };
        println!(
            "| {} | {:.2} | {:.2} | {:.3} | {:.3} | {:.3} | {:.0} | {:.0} | {:.2} |",
            r.name, r.cold_p50, r.cold_p99, r.warm_p50, r.warm_p99, r.warm_p999, r.qps_1, r.qps_n, r.conc_p99
        );
        results.push(r);
    }
    if results.is_empty() {
        return Err(Error::invalid("--only: no scenario has this text in its name"));
    }
    println!(
        "\nMemory: tracker accounts for {} MB of the {} MB limit (block cache {} MB); peak process RSS {:.0} MB.",
        eng.budget.used() >> 20,
        eng.budget.limit() >> 20,
        eng.budget.pool_used(rdb_common::mem::Pool::Cache) >> 20,
        peak_rss_mb()
    );
    if let Some(path) = f.get("json") {
        let mut out = String::from("{\n");
        for (i, r) in results.iter().enumerate() {
            out.push_str(&format!("  {:?}: {{\"cold_p50\": {:.4}, \"cold_p99\": {:.4}, \"warm_p50\": {:.4}, \"warm_p99\": {:.4}, \"warm_p999\": {:.4}, \"qps_1\": {:.1}, \"qps_n\": {:.1}}}{}\n", r.name, r.cold_p50, r.cold_p99, r.warm_p50, r.warm_p99, r.warm_p999, r.qps_1, r.qps_n, if i + 1 < results.len() { "," } else { "" }));
        }
        out.push_str("}\n");
        std::fs::write(path, out).map_err(|e| Error::io(format!("write {path}"), e))?;
    }
    Ok(())
}

/// End-to-end scenario in one process: load → publish → cold query → warm query.
pub fn e2e(cfg: &Config, f: &Flags) -> Result<()> {
    let _alone = lock_of_server(cfg)?;
    let eng = Engine::new(cfg)?;
    let name = f.get("table").unwrap_or("e2e");
    let rows = rows_of(f, 2_000_000)?;
    let doubles = doubles_of(f)?;
    let spec = GenSpec {
        seed: 20_251_201,
        doubles,
        longs: 2,
    };
    let batch_rows = batch_rows_of(f, &spec, 1, cfg)?;
    let opts = TableOptions {
        shards: cfg.default_shards,
        block_rows: cfg.block_rows,
        compression: cfg.compression.as_str().into(),
        ..Default::default()
    };
    let t0 = Instant::now();
    let table = Table::create(
        eng.storage.clone(),
        name,
        spec.schema()?,
        opts,
        eng.cache(),
        eng.ctx.clone(),
    )?;
    let (mut gen_s, mut stage_s, mut commit_s) = (0.0, 0.0, 0.0);
    let table = filled(&eng, name, table, |table| {
        let mut start = 0u64;
        while start < rows {
            let n = batch_rows.min(rows - start) as usize;
            let t = Instant::now();
            let b = spec.batch(start, n);
            gen_s += t.elapsed().as_secs_f64();
            let txn = table.begin();
            let t = Instant::now();
            txn.stage(&b)?;
            stage_s += t.elapsed().as_secs_f64();
            let t = Instant::now();
            txn.commit()?;
            commit_s += t.elapsed().as_secs_f64();
            start += n as u64;
        }
        Ok(())
    })?;
    let total = t0.elapsed().as_secs_f64();
    let ncols = table.schema().columns.len();
    let snap = table.snapshot();
    let q = |i: u64| TopNQuery {
        filter: Pred::Eq(
            COL_OWNER,
            Value::Str(format!("DO_{:04}", hash_u64(i) % 200).into_bytes()),
        ),
        sort: SortSpec {
            by: SortBy::Col(spec.double_col((i % spec.doubles.min(10) as u64) as u32)),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 50,
        columns: vec![
            COL_GROUP,
            COL_OWNER,
            spec.double_col(0),
            spec.double_col(1.min(spec.doubles - 1)),
        ],
    };
    drop(table);
    // first query after publishing: a new process is modeled by a freshly opened table
    let (first_ms, _) = time_ms(|| eng.open_cold(name)?.topn(&q(1)))?;
    let table = eng.open_cold(name)?;
    let mut cold = Lat(Vec::new());
    for i in 0..10 {
        cold.0.push(time_ms(|| table.topn(&q(i)))?.0);
    }
    let mut warm = Lat(Vec::new());
    for i in 0..2000 {
        warm.0.push(time_ms(|| table.topn(&q(i % 10)))?.0);
    }
    println!("| end-to-end scenario: {rows} rows × {ncols} columns | value |\n|---|---|");
    println!("| data generation (not part of the load) | {gen_s:.2} s |");
    println!(
        "| load: encoding + writing segments | {stage_s:.2} s = {:.0} K rows/s = {:.1} M values/s |",
        rows as f64 / stage_s / 1e3,
        rows as f64 * ncols as f64 / stage_s / 1e6
    );
    println!(
        "| publish (manifests + fsync + CURRENT), {} versions | {commit_s:.2} s |",
        snap.version() - 1
    );
    println!("| total from table creation to published data | {total:.2} s |");
    println!(
        "| on disk | {:.1} MB = {:.1} bytes/row |",
        snap.disk_bytes() as f64 / 1e6,
        snap.disk_bytes() as f64 / rows as f64
    );
    println!("| first query after publishing (open + cold top-N) | {first_ms:.2} ms |");
    println!(
        "| first 10 queries (different parameters), p50 | {:.2} ms |",
        cold.q(0.5)
    );
    println!(
        "| warm top-N: p50 / p99 / p99.9 | {:.3} / {:.3} / {:.3} ms |",
        warm.q(0.5),
        warm.q(0.99),
        warm.q(0.999)
    );
    println!("| peak process RSS | {:.0} MB |", peak_rss_mb());
    Ok(())
}

/// `ryntar export`: the same generated data (same seed) as CSV on stdout — for loading into other engines.
/// null is written as `\N`, strings are quoted.
pub fn export(_cfg: &Config, f: &Flags) -> Result<()> {
    use std::io::Write;
    let rows = f.num("rows", 1_000_000)?;
    let doubles = doubles_of(f)?;
    let spec = GenSpec {
        seed: 20_251_201,
        doubles,
        longs: 2,
    };
    let schema = spec.schema()?;
    let out = std::io::stdout();
    let mut w = std::io::BufWriter::with_capacity(4 << 20, out.lock());
    let io = |e| Error::io("write stdout", e);
    if f.has("header") {
        let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        writeln!(w, "{}", names.join(",")).map_err(io)?;
    }
    let chunk = 20_000u64.min(rows.max(1));
    let mut start = 0u64;
    let mut line = String::with_capacity(1 << 16);
    while start < rows {
        let n = chunk.min(rows - start) as usize;
        let b = spec.batch(start, n);
        for r in 0..n {
            line.clear();
            for (ci, def) in schema.columns.iter().enumerate() {
                if ci > 0 {
                    line.push(',');
                }
                match b.value(def.id, r) {
                    Value::Null => line.push_str("\\N"),
                    Value::F64(v) => {
                        use std::fmt::Write as _;
                        let _ = write!(line, "{v}");
                    }
                    Value::I64(v) => {
                        use std::fmt::Write as _;
                        let _ = write!(line, "{v}");
                    }
                    Value::Str(s) => {
                        line.push('"');
                        line.push_str(&String::from_utf8_lossy(&s).replace('"', "\"\""));
                        line.push('"');
                    }
                }
            }
            line.push('\n');
            w.write_all(line.as_bytes()).map_err(io)?;
        }
        start += n as u64;
    }
    w.flush().map_err(io)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_are_read_in_both_forms_and_unknown_ones_refused() {
        let parse = |s: &str| {
            let args: Vec<String> = s.split_whitespace().map(String::from).collect();
            Flags::parse(&args, &["table", "rows"], &["compact"])
        };
        for s in ["--rows=5 --table x --compact", "--compact --rows 5 --table=x"] {
            let f = parse(s).unwrap();
            assert_eq!((f.num("rows", 1).unwrap(), f.get("table")), (5, Some("x")), "{s}");
            assert!(f.has("compact"));
        }
        assert_eq!(parse("").unwrap().num("rows", 1).unwrap(), 1);
        for s in [
            "--row 5",
            "--rows",
            "5",
            "--compact=1",
            "--table a b",
            "--table --compact",
            "--table --rows=5",
        ] {
            assert!(parse(s).is_err(), "{s}");
        }
    }

    /// A configuration over an empty directory of this test.
    fn config(name: &str, memory: &str) -> Config {
        let dir = std::env::temp_dir().join(format!("ryntar-cli-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let args = [
            format!("--data-dir={}", dir.display()),
            format!("--memory-limit={memory}"),
        ];
        Config::load(&rdb_common::config::parse_cli(&args).unwrap(), &[]).unwrap()
    }

    fn flags(s: &str) -> Flags {
        let args: Vec<String> = s.split_whitespace().map(String::from).collect();
        Flags::parse(&args, &["table", "rows", "doubles", "batch-rows", "loaders"], &[]).unwrap()
    }

    #[test]
    fn a_batch_fits_into_the_memory_for_loading() {
        let cfg = config("batches", "256MB");
        // (by itself as many rows as fit, whatever the columns)
        for doubles in [1, 500, 501, 10_000] {
            let spec = GenSpec {
                seed: 1,
                doubles,
                longs: 2,
            };
            let n = batch_rows_of(&flags(""), &spec, 2, &cfg).unwrap();
            let held = spec.batch(0, n.min(1000) as usize).heap_bytes() as u64 * n / n.min(1000);
            assert!(held * 2 * 2 <= cfg.ingest_memory as u64, "{doubles} doubles: {n} rows");
        }
        for bad in [
            "--doubles 10000 --batch-rows 40000",
            "--batch-rows 9223372036854775808",
            "--batch-rows 0",
            "--rows 0",
            "--loaders 257",
        ] {
            let e = gen(&cfg, &flags(bad)).unwrap_err();
            assert!(matches!(e, Error::InvalidArgument(_)), "{bad}: {e}");
            // (refused before the table was made)
            assert!(!cfg.data_dir.join("bench").exists(), "{bad}");
        }
        assert!(e2e(&cfg, &flags("--rows 0")).is_err());
        gen(&cfg, &flags("--rows 1000 --doubles 501")).unwrap();
        let _ = std::fs::remove_dir_all(&cfg.data_dir);
    }

    #[test]
    fn a_table_whose_first_load_fails_goes() {
        let cfg = config("first-load", "64MB");
        let eng = Engine::new(&cfg).unwrap();
        let spec = GenSpec {
            seed: 1,
            doubles: 2,
            longs: 2,
        };
        for _ in 0..2 {
            let opts = TableOptions::default();
            let schema = spec.schema().unwrap();
            // (the second time there is nothing in the way)
            let t = Table::create(eng.storage.clone(), "t", schema, opts, eng.cache(), eng.ctx.clone()).unwrap();
            let r = filled(&eng, "t", t, |t| {
                t.begin().stage(&spec.batch(0, 10))?;
                Err(Error::Unavailable("no".into()))
            });
            assert!(r.is_err());
            assert!(!cfg.data_dir.join("t").exists());
        }
        let _ = std::fs::remove_dir_all(&cfg.data_dir);
    }

    #[test]
    fn the_directory_of_a_running_server_is_left_alone() {
        let cfg = config("server", "64MB");
        drop(lock_of_server(&cfg).unwrap());
        assert!(!cfg.data_dir.join("server").exists());
        let server = LocalFs::new(cfg.data_dir.join("server")).unwrap();
        let held = server.lock_exclusive("node.lock").unwrap();
        for e in [
            gen(&cfg, &flags("")).unwrap_err(),
            e2e(&cfg, &flags("")).unwrap_err(),
            compact(&cfg, &flags("")).unwrap_err(),
            crate::hw::probe(&cfg).unwrap_err(),
        ] {
            assert!(e.to_string().contains("a ryntar-server runs"), "{e}");
        }
        drop(held);
        drop(lock_of_server(&cfg).unwrap());
        let _ = std::fs::remove_dir_all(&cfg.data_dir);
    }
}
