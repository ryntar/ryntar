//! Query execution over a set of segments (of one or many shards): parallel across segments and
//! blocks, with correct merging of top-N, aggregations and the exact total count.
use crate::agg::{self, AggOut, AggSpec, AggState, GroupKey};
use crate::scan::{Pred, SegmentView};
use crate::schema::{TableSchema, Value};
use crate::segbuild::key_f64;
use crate::topn::{segment_topn, Cand, SortBy, SortSpec, NO_CODE};
use rayon::prelude::*;
use rdb_common::log::{Level, Module};
use rdb_common::mem::{MemoryBudget, Pool};
use rdb_common::metrics::METRICS;
use rdb_common::stage::{self, Profile, Stage, STAGES};
use rdb_common::{log, Error, Result};
use rdb_format::ColType;
use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Execution context: thread pool, memory budget, slow-operation log threshold.
#[derive(Clone)]
pub struct ExecCtx {
    pub pool: Arc<rayon::ThreadPool>,
    pub budget: Arc<MemoryBudget>,
    pub slow_threshold: Duration,
    /// Number of queries running right now (used to choose the degree of parallelism).
    active: Arc<std::sync::atomic::AtomicUsize>,
}

/// "Query is running" marker; released on drop.
pub struct ActiveQuery {
    active: Arc<std::sync::atomic::AtomicUsize>,
    /// Whether to split this query into pool tasks.
    pub par: bool,
}
impl Drop for ActiveQuery {
    fn drop(&mut self) {
        self.active.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

impl ExecCtx {
    pub fn new(threads: usize, budget: Arc<MemoryBudget>, slow_ms: u64, pin_threads: bool) -> Result<Self> {
        let cpus = if pin_threads { allowed_cpus() } else { Vec::new() };
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads.max(1))
            .thread_name(|i| format!("rdb-exec-{i}"))
            .stack_size(rdb_common::thread::STACK)
            .start_handler(move |i| {
                // (around again where there are more threads than cores)
                if let Some(cpu) = cpus.get(i % cpus.len().max(1)) {
                    pin_current_thread(*cpu);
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

    /// Start a query and decide whether to parallelize it. While concurrent queries are few (no more than a quarter
    /// of the threads), each uses the whole pool — minimal latency. When there are many, the cores are already busy, and the query
    /// runs entirely on the client thread — maximum throughput with no pool queues.
    pub fn enter(&self) -> ActiveQuery {
        let now = self.active.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let threads = self.pool.current_num_threads();
        ActiveQuery {
            active: self.active.clone(),
            par: threads > 1 && now <= (threads / 4).max(1),
        }
    }

    /// Run a closure in the pool (if the query is parallel) or on the current thread.
    pub fn run<T: Send>(&self, par: bool, f: impl FnOnce() -> T + Send) -> T {
        if par {
            self.pool.install(f)
        } else {
            f()
        }
    }
    /// Context for tests: no memory limits.
    pub fn for_tests(threads: usize) -> Self {
        Self::new(threads, MemoryBudget::unlimited(), u64::MAX / 2_000_000, false).unwrap_or_else(|_| unreachable_ctx())
    }
}

fn unreachable_ctx() -> ExecCtx {
    // a single-thread pool is always created; the branch exists only to avoid panicking
    ExecCtx {
        pool: Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(1)
                .stack_size(rdb_common::thread::STACK)
                .build()
                .expect("thread pool"),
        ),
        budget: MemoryBudget::unlimited(),
        slow_threshold: Duration::MAX,
        active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    }
}

/// The cores this process may run on (Linux), which a container need not number from 0; none on other OSes.
fn allowed_cpus() -> Vec<usize> {
    #[cfg(not(target_os = "linux"))]
    return Vec::new();
    #[cfg(target_os = "linux")]
    {
        // SAFETY: cpu_set_t is POD, zeroed; sched_getaffinity writes at most size_of::<cpu_set_t>() bytes of it, and
        // CPU_ISSET reads within the set (the index is below CPU_SETSIZE).
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
                let e = std::io::Error::last_os_error();
                log!(Module::Exec, Level::Warn, "threads are not pinned: the cores are unknown"; error = &e.to_string());
                return Vec::new();
            }
            (0..libc::CPU_SETSIZE as usize)
                .filter(|i| libc::CPU_ISSET(*i, &set))
                .collect()
        }
    }
}

/// Pin a thread to a core (Linux); does nothing on other OSes.
fn pin_current_thread(cpu: usize) {
    #[cfg(not(target_os = "linux"))]
    let _ = cpu;
    #[cfg(target_os = "linux")]
    {
        // SAFETY: cpu_set_t is POD, zeroed; CPU_SET writes within the set (the index came from one);
        // sched_setaffinity reads a set of size_of::<cpu_set_t>().
        let rc = unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_SET(cpu, &mut set);
            libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set)
        };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            log!(Module::Exec, Level::Warn, "a thread is not pinned to its core"; cpu = cpu, error = &e.to_string());
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TopNQuery {
    pub filter: Pred,
    pub sort: SortSpec,
    pub offset: usize,
    pub limit: usize,
    /// Columns returned for the page rows.
    pub columns: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    /// Document key.
    pub key: Vec<u8>,
    /// Sort value (null → `Value::Null`).
    pub sort_value: Value,
    pub values: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TopNResult {
    /// Exact number of rows that passed the filter.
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
    /// Groups sorted by key (null first).
    pub groups: Vec<(GroupKey, Vec<AggOut>)>,
}

fn slow_log(kind: &'static str, started: Instant, profile: &Profile, ctx: &ExecCtx, segments: usize, total: u64) {
    let el = started.elapsed();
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

/// Query boundary: a panic in any worker task turns into a query error; the process and thread pool live on.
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
    METRICS.queries_total.inc();
    if let Err(e) = &r {
        METRICS.queries_failed_total.inc();
        if matches!(e, Error::MemoryExceeded { .. }) {
            METRICS.queries_rejected_memory_total.inc();
        }
    }
    r
}

/// First phase of a query — the filter over all segments.
///
/// The variant "a heavy query is split into pool tasks even under load" was tried (threshold 400K selected
/// rows). Measurement on 10M rows with 10 clients: top-N without a filter 318 → 638 QPS, but p99 54 → 166 ms;
/// group by: 72 → 64 QPS and p99 172 ms → 2.1 s (pool tasks are handed out unfairly, queries starve).
/// Rejected: under load a query runs on the client thread, fairness is provided by the OS scheduler.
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

/// Filter → sort → page.
pub fn exec_topn(ctx: &ExecCtx, schema: &TableSchema, segs: &[SegmentView], q: &TopNQuery) -> Result<TopNResult> {
    fail(no_panic(|| {
        exec_topn_inner(ctx, schema, segs, q, &Arc::new(Profile::new()))
    }))
}

fn exec_topn_inner(
    ctx: &ExecCtx,
    schema: &TableSchema,
    segs: &[SegmentView],
    q: &TopNQuery,
    profile: &Arc<Profile>,
) -> Result<TopNResult> {
    let started = Instant::now();
    let aq = ctx.enter();
    let par = aq.par;
    let with_profile: Vec<SegmentView> = segs.iter().map(|v| v.for_query(profile.clone(), par)).collect();
    let segs = &with_profile[..];
    let k = q
        .offset
        .checked_add(q.limit)
        .ok_or_else(|| Error::invalid("offset + limit overflows"))?;
    // (more rows than there are take no memory)
    let k = k.min(segs.iter().map(|s| s.reader.num_rows() as usize).sum());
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
    // query memory: candidates + decompression buffers and expression registers per thread
    let block_rows = segs.first().map_or(65536, |s| s.reader.block_rows());
    let filter_regs = q.filter.check(schema, block_rows)?;
    let sort_regs = match &q.sort.by {
        SortBy::Col(_) => 0,
        SortBy::Expr(e) => crate::expr::CompiledExpr::compile_for(e, schema)?.memory_estimate(block_rows),
    };
    let cands: usize = segs.iter().map(|s| k.min(s.reader.num_rows() as usize) * 64).sum();
    let per_thread = filter_regs.max(sort_regs).saturating_add(block_rows * 24);
    let threads = if par { ctx.pool.current_num_threads() } else { 1 };
    let mut res = ctx
        .budget
        .reserve(Pool::Query, cands.saturating_add(per_thread.saturating_mul(threads)))?;

    let shared = AtomicU64::new(0);
    let (sels, par) = filter_phase(ctx, par, segs, &q.filter, profile)?;
    res.grow(sels.iter().map(|s| s.serialized_size()).sum())?;
    let per_seg: Vec<Result<(u64, Vec<Cand>)>> = ctx.run(par, || {
        crate::par::map_range(par, segs.len(), |si| {
            let view = &segs[si];
            let sel = &sels[si];
            let t = Instant::now();
            let work = crate::topn::working_bytes(par, view.reader.num_blocks(), sel.len() as usize, k);
            let _work = ctx.budget.reserve(Pool::Query, work)?;
            let cands = segment_topn(view, sel, &q.sort, k, schema.doc_key, &shared)?;
            // sort time is counted in full: a parallel block walk happens inside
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
        // global order: null group, then value; equal values — by document key string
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
        // late materialization of the page: rows are read in parallel (on cold data each cell is
        // a block read from disk)
        let start = q.offset.min(end);
        let row_bytes = std::mem::size_of::<Row>() + q.columns.len() * std::mem::size_of::<Value>();
        res.grow((end - start).saturating_mul(row_bytes))?;
        let strings = Mutex::new(res.sibling());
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
            // a wide row (hundreds and thousands of columns) is read in parallel by column
            let values = fetch_row_par(ctx, par, &segs[si], c.row, &q.columns)?;
            let long: usize = values.iter().filter_map(|v| v.as_bytes()).map(|s| s.len()).sum();
            strings
                .lock()
                .map_err(|_| Error::Unavailable("budget lock poisoned".into()))?
                .grow(key.len() + long)?;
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
                    // (on a thread of the pool: its times are not those of this one)
                    .map(|(o, k)| profile.scope(|| build(start + o, k)))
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
    slow_log("topn", started, profile, ctx, segs.len(), total);
    Ok(TopNResult { total, rows: page })
}

/// Read a whole row (or a set of columns) by point access, in parallel by column.
pub fn fetch_row(ctx: &ExecCtx, view: &SegmentView, row: u32, cols: &[u32]) -> Result<Vec<Value>> {
    let aq = ctx.enter();
    fetch_row_par(ctx, aq.par, view, row, cols)
}

fn fetch_row_par(ctx: &ExecCtx, par: bool, view: &SegmentView, row: u32, cols: &[u32]) -> Result<Vec<Value>> {
    if cols.len() < 64 || !par {
        return cols.iter().map(|c| view.cell(*c, row)).collect();
    }
    let parts: Vec<Vec<Value>> = ctx.pool.install(|| {
        cols.par_chunks(32)
            .map(|cs| view.scope(|| cs.iter().map(|c| view.cell(*c, row)).collect()))
            .collect::<Result<_>>()
    })?;
    Ok(parts.into_iter().flatten().collect())
}

/// Aggregations with grouping.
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
                expr_mem += crate::expr::CompiledExpr::compile_for(e, schema)?.memory_estimate(block_rows);
                false
            }
            agg::AggArg::Star => false,
        });
    }
    // memory: decompression buffers and expression registers per thread + group table (grows as groups appear)
    let threads = if par { ctx.pool.current_num_threads() } else { 1 };
    let per_thread = expr_mem.max(q.filter.check(schema, block_rows)?) + block_rows * 32;
    let mut res = ctx.budget.reserve(Pool::Query, threads.saturating_mul(per_thread))?;
    let unfiltered = q.filter == Pred::All;

    let (sels, par) = filter_phase(ctx, par, segs, &q.filter, &profile)?;
    res.grow(sels.iter().map(|s| s.serialized_size()).sum())?;
    let res = Mutex::new(res);
    let mut total = 0;
    let mut merged: HashMap<GroupKey, Vec<AggState>> = HashMap::new();
    // A few segments at a time, merged in their order: the groups of a segment wait for the merge, and those of all
    // segments together may be many times the answer.
    let at_once = if par { threads * 2 } else { 1 };
    for from in (0..segs.len()).step_by(at_once) {
        let parts: Vec<Result<(u64, agg::Partial)>> = ctx.run(par, || {
            crate::par::map_range(par, at_once.min(segs.len() - from), |i| {
                let (view, sel) = (&segs[from + i], &sels[from + i]);
                let t = Instant::now();
                let p = agg::segment_agg(view, sel, &q.group_by, &q.aggs, &res, unfiltered)?;
                profile.scope(|| stage::add(Stage::Aggregate, t.elapsed().as_nanos() as u64));
                Ok((sel.len(), p))
            })
        });
        for p in parts {
            let (n, mut part) = p?;
            total += n;
            let of_states = part
                .mem
                .bytes()
                .saturating_sub(part.groups.keys().map(agg::key_bytes).sum());
            let of_group = of_states / part.groups.len().max(1);
            let mut kept = res
                .lock()
                .map_err(|_| Error::Unavailable("budget lock poisoned".into()))?;
            for (k, states) in part.groups {
                match merged.get_mut(&k) {
                    Some(mine) => mine.iter_mut().zip(&states).for_each(|(a, b)| a.merge(b)),
                    None => {
                        kept.take_from(&mut part.mem, of_group + agg::key_bytes(&k));
                        merged.insert(k, states);
                    }
                }
            }
        }
    }
    // without grouping the result is always a single row, even if there are no rows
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

/// Merge of sorted streams (k-way merge) preserving source order on ties.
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
                // strictly less → take it; on ties the earlier stream stays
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

    /// The rows of a page are read on threads of the pool, and what that takes is in the profile of the query.
    #[test]
    fn the_profile_has_the_reading_of_the_page() {
        use crate::batch::{Array, Batch};
        use rdb_format::storage::{FaultyStorage, MemStorage};
        let columns = (0..4)
            .map(|i| crate::schema::col(i, &format!("c{i}"), [ColType::Keyword, ColType::I64][i.min(1) as usize]));
        let schema = TableSchema::new(columns.collect(), 0, vec![]).unwrap();
        let n = 6400i64;
        let keys: Vec<Value> = (0..n).map(|i| Value::str(&format!("{i:06}"))).collect();
        let mut batch = Batch::new(n as usize).with(0, Array::from_values(&keys).unwrap());
        for c in 1..4 {
            batch = batch.with(
                c,
                Array::from_values(&(0..n).map(|i| Value::I64(i * 77 % n)).collect::<Vec<_>>()).unwrap(),
            );
        }
        let st = Arc::new(FaultyStorage::new(Arc::new(MemStorage::new()), i64::MAX / 4));
        let opts = rdb_format::segment::WriteOpts {
            block_rows: 64,
            ..Default::default()
        };
        crate::segbuild::write_segment(&*st, "s", &schema, &batch, opts).unwrap();
        let cache = rdb_format::BlockCache::unbounded(1 << 30);
        let reader = rdb_format::SegmentReader::open(st.clone(), "s", cache).unwrap();
        let ctx = ExecCtx::for_tests(4);
        let mut q = TopNQuery {
            filter: Pred::All,
            sort: SortSpec {
                by: SortBy::Col(1),
                desc: true,
                nulls_first: false,
            },
            offset: 0,
            limit: 50,
            columns: vec![],
        };
        // (now the sort column and the keys are in the cache)
        let segs = [SegmentView::new(reader)];
        exec_topn(&ctx, &schema, &segs, &q).unwrap();
        st.set_read_delay(Duration::from_millis(1));
        q.columns = vec![2, 3];
        let profile = Arc::new(Profile::new());
        exec_topn_inner(&ctx, &schema, &segs, &q, &profile).unwrap();
        // (two columns of 50 blocks; each read waits a millisecond)
        assert!(profile.get(Stage::Read) >= 50_000_000, "{:?}", profile.all());
    }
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
