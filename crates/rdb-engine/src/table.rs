//! Table: shards, atomic version publication, batch loading, deletes, merges, recovery.
//!
//! Write path: batch → text check → routing by document key hash → sorting → segments on disk
//! (not yet visible to readers) → `commit`: old row versions with the same keys are marked deleted,
//! manifests are written, and a single atomic `CURRENT` replacement publishes everything at once. Readers work on a snapshot
//! (`Arc<TableState>`) and always see a whole version.
use crate::batch::{Array, Batch};
use crate::query::{exec_agg, exec_topn, AggQuery, AggResult, ExecCtx, TopNQuery, TopNResult};
use crate::scan::{Bound, Pred, SegmentView};
use crate::schema::{TableSchema, Value};
use crate::segbuild::{sort_permutation, write_segment, write_segment_with};
use crate::text::{clean, sanitize, Utf8Policy};
use rayon::prelude::*;
use rdb_codec::compress::Compression;
use rdb_codec::Bitmap;
use rdb_common::hash::hash_bytes;
use rdb_common::log::{Level, Module};
use rdb_common::mem::{Pool, Reservation};
use rdb_common::metrics::{METRICS, TABLES};
use rdb_common::{log, Error, Result};
use rdb_format::manifest::{self, DeleteFile, SegmentEntry, ShardManifest, TableManifest, MANIFEST_FORMAT};
use rdb_format::segment::WriteOpts;
use rdb_format::storage::Storage;
use rdb_format::{BlockCache, ColType, SegmentReader, StrVec};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableOptions {
    pub shards: u32,
    pub block_rows: u32,
    /// none | lz4 | zstd
    pub compression: String,
    #[serde(default)]
    pub utf8: Utf8Policy,
    /// Background merge threshold: more segments in a shard → merge the smaller ones.
    pub max_segments_per_shard: usize,
    /// Write limit during merges, bytes/s (0 — unlimited).
    #[serde(default)]
    pub merge_max_bytes_per_sec: u64,
}

impl Default for TableOptions {
    fn default() -> Self {
        TableOptions {
            shards: 1,
            block_rows: 8192,
            compression: "lz4".into(),
            utf8: Utf8Policy::Reject,
            max_segments_per_shard: 8,
            merge_max_bytes_per_sec: 0,
        }
    }
}

impl TableOptions {
    fn write_opts(&self) -> Result<WriteOpts> {
        let compression = Compression::parse(&self.compression)
            .ok_or_else(|| Error::invalid(format!("unknown compression '{}'", self.compression)))?;
        if !(16..=1 << 20).contains(&self.block_rows) {
            return Err(Error::invalid(format!(
                "block_rows {} out of range 16..=1048576",
                self.block_rows
            )));
        }
        Ok(WriteOpts {
            block_rows: self.block_rows,
            compression,
        })
    }
}

pub struct ShardState {
    pub manifest: ShardManifest,
    pub segments: Vec<SegmentView>,
}

/// Immutable snapshot of a table version.
pub struct TableState {
    pub manifest: TableManifest,
    /// `None` — the shard is not placed on this node.
    pub shards: Vec<Option<ShardState>>,
}

impl TableState {
    pub fn version(&self) -> u64 {
        self.manifest.version
    }
    /// Segments of the given shards (or all placed ones).
    pub fn segments(&self, shards: Option<&[u32]>) -> Result<Vec<SegmentView>> {
        let mut out = Vec::new();
        match shards {
            None => self
                .shards
                .iter()
                .flatten()
                .for_each(|s| out.extend(s.segments.iter().cloned())),
            Some(ids) => {
                for id in ids {
                    match self.shards.get(*id as usize).and_then(|s| s.as_ref()) {
                        Some(s) => out.extend(s.segments.iter().cloned()),
                        None => return Err(Error::Unavailable(format!("shard {id} is not hosted here"))),
                    }
                }
            }
        }
        Ok(out)
    }
    pub fn live_rows(&self) -> u64 {
        self.shards
            .iter()
            .flatten()
            .flat_map(|s| s.manifest.segments.iter())
            .map(|e| e.live_rows())
            .sum()
    }
    pub fn segment_count(&self) -> usize {
        self.shards.iter().flatten().map(|s| s.segments.len()).sum()
    }
    pub fn disk_bytes(&self) -> u64 {
        self.shards
            .iter()
            .flatten()
            .flat_map(|s| s.manifest.segments.iter())
            .map(|e| e.bytes + e.deletes.as_ref().map_or(0, |d| d.bytes))
            .sum()
    }
}

pub struct Table {
    storage: Arc<dyn Storage>,
    dir: String,
    cache: Arc<BlockCache>,
    ctx: ExecCtx,
    schema: Arc<TableSchema>,
    opts: TableOptions,
    hosted: Option<Vec<u32>>,
    read_only: bool,
    _lock: Option<Lock>,
    state: RwLock<Arc<TableState>>,
    commit_lock: Mutex<()>,
    /// Set when a commit failed in a way that left the durable CURRENT pointer unknowable;
    /// further commits are refused so a published manifest version is never rewritten.
    poisoned: AtomicBool,
    next_seg: AtomicU64,
    retired: Mutex<Vec<(String, Retired)>>,
    /// Files of versions before this one that are not deleted yet: nothing says that the switch to the version after
    /// them would outlive a loss of power.
    unsettled: Mutex<Vec<(String, Option<Retired>)>>,
    results: Mutex<ResultCache>,
    result_hits: AtomicU64,
    /// Keys looked for in segments by commits (a key in two segments counts twice).
    keys_sought: AtomicU64,
}

/// A segment that readers may still hold: its file in the block cache, and its reader.
type Retired = (u64, Weak<SegmentReader>);
type Lock = Box<dyn std::any::Any + Send + Sync>;

/// Query result cache.
#[derive(Default)]
struct ResultCache {
    /// How many answers it may hold; 0 — none are kept.
    entries: usize,
    answers: HashMap<String, (Reservation, Box<dyn std::any::Any + Send + Sync>)>,
}

/// What the answers of the result cache take at most.
const RESULT_CACHE_BYTES: usize = 64 << 20;

/// What a cached answer takes in memory.
trait AnswerBytes {
    fn bytes(&self) -> usize;
}
impl AnswerBytes for TopNResult {
    fn bytes(&self) -> usize {
        let strings = |r: &crate::query::Row| -> usize {
            r.key.len()
                + r.values
                    .iter()
                    .filter_map(|v| v.as_bytes())
                    .map(|s| s.len())
                    .sum::<usize>()
        };
        let row = |r: &crate::query::Row| std::mem::size_of_val(r) + r.values.len() * std::mem::size_of::<Value>();
        self.rows.iter().map(|r| row(r) + strings(r)).sum()
    }
}
impl AnswerBytes for AggResult {
    fn bytes(&self) -> usize {
        let one = |(k, out): &(crate::agg::GroupKey, Vec<crate::agg::AggOut>)| {
            crate::agg::key_bytes(k) + 48 + k.len() * 24 + std::mem::size_of_val(&out[..])
        };
        self.groups.iter().map(one).sum()
    }
}

/// Routing: shard number by document key.
#[inline]
pub fn route(key: &[u8], shards: u32) -> u32 {
    (hash_bytes(key) % shards as u64) as u32
}

fn load_deletes(storage: &dyn Storage, d: &DeleteFile, rows: u64) -> Result<RoaringBitmap> {
    let b = storage.read_all(&d.file)?;
    if crc32fast::hash(&b) != d.crc32 {
        METRICS.checksum_failures_total.inc();
        return Err(Error::corrupt(format!("{}: delete bitmap checksum mismatch", d.file)));
    }
    let bm = RoaringBitmap::deserialize_from(&b[..]).map_err(|e| Error::corrupt(format!("{}: {e}", d.file)))?;
    if bm.len() != d.count || bm.max().is_some_and(|m| m as u64 >= rows) {
        return Err(Error::corrupt(format!(
            "{}: delete bitmap does not match manifest",
            d.file
        )));
    }
    Ok(bm)
}

/// Segment draft while preparing a new shard version.
struct Draft {
    entry: SegmentEntry,
    view: SegmentView,
    /// New deletion map, if it changed.
    new_deletes: Option<RoaringBitmap>,
}

struct Staged {
    seq: u64,
    shard: u32,
    entry: SegmentEntry,
    keys: StrVec,
    /// What the keys take until the commit.
    _mem: Reservation,
}

/// Load transaction: several batches (including from different threads) are published as one version.
pub struct Txn<'a> {
    table: &'a Table,
    staged: Mutex<Vec<Staged>>,
    seq: AtomicU64,
    done: AtomicBool,
}

/// Whether a table in `dir` writes files of the name `path`.
fn is_of_table(dir: &str, path: &str) -> bool {
    let Some(name) = path.strip_prefix(dir).map(|n| n.trim_start_matches('/')) else {
        return false;
    };
    let one = |n: &str, starts: &[&str]| !n.contains('/') && starts.iter().any(|s| n.starts_with(s));
    match name.strip_prefix("shard-").and_then(|n| n.split_once('/')) {
        Some((_, n)) => one(n, &["manifest-", "seg-", "del-"]),
        None => one(name, &["CURRENT", "LOCK", "manifest-"]),
    }
}

/// A table may be created in `dir`: nothing is there, or what an interrupted creation left, which is taken over. A
/// table that lost its CURRENT is not that: its segments would be deleted.
fn check_free(storage: &dyn Storage, dir: &str) -> Result<()> {
    if manifest::read_current(storage, dir)?.is_some() {
        return Err(Error::invalid(format!("table '{dir}' already exists")));
    }
    let first = manifest::table_manifest_path(dir, 1);
    for f in storage.list(dir)? {
        if !is_of_table(dir, &f) {
            return Err(Error::invalid(format!("'{dir}' is not a table: '{f}' is there")));
        }
        let name = f[dir.len()..].trim_start_matches('/');
        let later = name.starts_with("manifest-") && !f.starts_with(&first);
        if later || name.contains("/seg-") || name.contains("/del-") {
            return Err(Error::invalid(format!(
                "'{dir}' holds the data of a table whose CURRENT is missing: '{f}' is there"
            )));
        }
    }
    Ok(())
}

impl Table {
    /// Create a table (publishes an empty version 1).
    pub fn create(
        storage: Arc<dyn Storage>,
        dir: &str,
        schema: TableSchema,
        opts: TableOptions,
        cache: Arc<BlockCache>,
        ctx: ExecCtx,
    ) -> Result<Arc<Table>> {
        schema.validate()?;
        opts.write_opts()?;
        if opts.shards == 0 || opts.shards > 4096 {
            return Err(Error::invalid(format!(
                "shards must be in 1..=4096, got {}",
                opts.shards
            )));
        }
        // (before the lock, which makes a file, and again under it: another process may be creating the same table)
        check_free(&*storage, dir)?;
        let lock = storage.lock_exclusive(&format!("{dir}/LOCK"))?;
        check_free(&*storage, dir)?;
        for s in 0..opts.shards {
            manifest::write_shard_manifest(
                &*storage,
                dir,
                &ShardManifest {
                    format: MANIFEST_FORMAT,
                    shard: s,
                    version: 0,
                    segments: vec![],
                },
            )?;
        }
        let tm = TableManifest {
            format: MANIFEST_FORMAT,
            version: 1,
            num_shards: opts.shards,
            shard_versions: vec![0; opts.shards as usize],
            next_segment_id: 1,
            schema: serde_json::to_value(&schema).map_err(|e| Error::invalid(format!("schema: {e}")))?,
            options: serde_json::to_value(&opts).map_err(|e| Error::invalid(format!("options: {e}")))?,
        };
        manifest::write_json(&*storage, &manifest::table_manifest_path(dir, 1), &tm)?;
        manifest::publish_current(&*storage, dir, 1)?;
        Self::open_once(storage, dir, cache, ctx, None, Some(lock), false)
    }

    pub fn open(storage: Arc<dyn Storage>, dir: &str, cache: Arc<BlockCache>, ctx: ExecCtx) -> Result<Arc<Table>> {
        Self::open_impl(storage, dir, cache, ctx, None, false)
    }

    /// Open a table read-only: without locking the directory and without recovery (deletes nothing),
    /// writing through such an object is forbidden. This is how reader processes open it alongside a writer.
    pub fn open_read_only(
        storage: Arc<dyn Storage>,
        dir: &str,
        cache: Arc<BlockCache>,
        ctx: ExecCtx,
    ) -> Result<Arc<Table>> {
        Self::open_impl(storage, dir, cache, ctx, None, true)
    }

    /// Open a table, loading only the listed shards (a cluster node with a subset of shards).
    /// Opening performs recovery: everything not referenced by the current version is deleted.
    pub fn open_shards(
        storage: Arc<dyn Storage>,
        dir: &str,
        cache: Arc<BlockCache>,
        ctx: ExecCtx,
        hosted: Option<Vec<u32>>,
    ) -> Result<Arc<Table>> {
        Self::open_impl(storage, dir, cache, ctx, hosted, false)
    }

    fn open_impl(
        storage: Arc<dyn Storage>,
        dir: &str,
        cache: Arc<BlockCache>,
        ctx: ExecCtx,
        hosted: Option<Vec<u32>>,
        read_only: bool,
    ) -> Result<Arc<Table>> {
        let Some(mut seen) = manifest::read_current(&*storage, dir)? else {
            return Err(Error::NotFound(format!("table '{dir}'")));
        };
        if !read_only {
            // there is a single writing owner of the directory: a second process (or a second table object) gets a clear
            // error, and does not delete foreign prepared files during "recovery"
            let lock = storage.lock_exclusive(&format!("{dir}/LOCK"))?;
            return Self::open_once(storage, dir, cache, ctx, hosted, Some(lock), false);
        }
        // A writer deletes the files of a version as it publishes the next: a reader that was opening it begins again.
        const TRIES: usize = 100;
        let mut tries = 0;
        loop {
            let (st, c) = (storage.clone(), cache.clone());
            let e = match Self::open_once(st, dir, c, ctx.clone(), hosted.clone(), None, true) {
                Ok(t) => return Ok(t),
                Err(e) => e,
            };
            tries += 1;
            match manifest::read_current(&*storage, dir)? {
                Some(now) if now != seen && tries < TRIES => seen = now,
                _ => return Err(e),
            }
        }
    }

    /// A node of a cluster opens the shards it holds to read them: what older versions need is deleted by
    /// [`Self::sweep`], when nobody reads them.
    pub(crate) fn open_node(
        storage: Arc<dyn Storage>,
        dir: &str,
        cache: Arc<BlockCache>,
        ctx: ExecCtx,
        hosted: Vec<u32>,
    ) -> Result<Arc<Table>> {
        Self::open_impl(storage, dir, cache, ctx, Some(hosted), true)
    }

    fn open_once(
        storage: Arc<dyn Storage>,
        dir: &str,
        cache: Arc<BlockCache>,
        ctx: ExecCtx,
        hosted: Option<Vec<u32>>,
        lock: Option<Lock>,
        read_only: bool,
    ) -> Result<Arc<Table>> {
        let version =
            manifest::read_current(&*storage, dir)?.ok_or_else(|| Error::NotFound(format!("table '{dir}'")))?;
        let tm = manifest::read_table_manifest(&*storage, dir, version)?;
        let schema: TableSchema = serde_json::from_value(tm.schema.clone())
            .map_err(|e| Error::corrupt(format!("table manifest schema: {e}")))?;
        schema.validate()?;
        let opts: TableOptions = serde_json::from_value(tm.options.clone())
            .map_err(|e| Error::corrupt(format!("table manifest options: {e}")))?;
        let table = Table {
            storage,
            dir: dir.to_string(),
            cache,
            ctx,
            schema: Arc::new(schema),
            opts,
            hosted,
            read_only,
            _lock: lock,
            state: RwLock::new(Arc::new(TableState {
                manifest: tm.clone(),
                shards: Vec::new(),
            })),
            commit_lock: Mutex::new(()),
            poisoned: AtomicBool::new(false),
            next_seg: AtomicU64::new(tm.next_segment_id),
            retired: Mutex::new(Vec::new()),
            unsettled: Default::default(),
            results: Default::default(),
            result_hits: Default::default(),
            keys_sought: Default::default(),
        };
        let state = table.load_state(tm, &HashMap::new())?;
        if !read_only {
            table.sweep(&[&state])?;
        }
        *table
            .state
            .write()
            .map_err(|_| Error::Unavailable("state lock poisoned".into()))? = Arc::new(state);
        Ok(Arc::new(table))
    }

    fn is_hosted(&self, shard: u32) -> bool {
        self.hosted.as_ref().is_none_or(|h| h.contains(&shard))
    }

    fn load_state(&self, tm: TableManifest, reuse: &HashMap<String, SegmentView>) -> Result<TableState> {
        let mut shards = Vec::with_capacity(tm.num_shards as usize);
        for s in 0..tm.num_shards {
            if !self.is_hosted(s) {
                shards.push(None);
                continue;
            }
            let sm = manifest::read_shard_manifest(&*self.storage, &self.dir, s, tm.shard_versions[s as usize])?;
            let mut segments = Vec::with_capacity(sm.segments.len());
            for e in &sm.segments {
                // (the next one written would take its file)
                if e.id >= tm.next_segment_id {
                    return Err(Error::corrupt(format!(
                        "{}: the table manifest says the next segment is {}",
                        e.file, tm.next_segment_id
                    )));
                }
                let reader = match reuse.get(&e.file) {
                    Some(v) => v.reader.clone(),
                    None => SegmentReader::open(self.storage.clone(), &e.file, self.cache.clone())?,
                };
                if reader.num_rows() != e.rows {
                    return Err(Error::corrupt(format!(
                        "{}: {} rows, manifest says {}",
                        e.file,
                        reader.num_rows(),
                        e.rows
                    )));
                }
                let deletes = match &e.deletes {
                    Some(d) => Some(Arc::new(load_deletes(&*self.storage, d, e.rows)?)),
                    None => None,
                };
                segments.push(SegmentView {
                    reader,
                    deletes,
                    profile: None,
                    par: true,
                });
            }
            shards.push(Some(ShardState { manifest: sm, segments }));
        }
        Ok(TableState { manifest: tm, shards })
    }

    fn referenced(&self, st: &TableState) -> HashSet<String> {
        let mut r = HashSet::new();
        r.insert(manifest::current_path(&self.dir));
        r.insert(format!("{}/LOCK", self.dir));
        r.insert(manifest::table_manifest_path(&self.dir, st.manifest.version));
        for (s, sh) in st.shards.iter().enumerate() {
            if let Some(sh) = sh {
                r.insert(manifest::shard_manifest_path(&self.dir, s as u32, sh.manifest.version));
                for e in &sh.manifest.segments {
                    r.insert(e.file.clone());
                    if let Some(d) = &e.deletes {
                        r.insert(d.file.clone());
                    }
                }
            }
        }
        r
    }

    /// Crash recovery: delete everything not referenced by the given versions
    /// (partially written segments, manifests of unpublished versions, temporary files).
    pub(crate) fn sweep(&self, kept: &[&TableState]) -> Result<usize> {
        let keep: HashSet<String> = kept.iter().flat_map(|st| self.referenced(st)).collect();
        let shards = self.opts.shards;
        let mut removed = 0;
        for f in self.storage.list(&self.dir)? {
            if keep.contains(&f) {
                continue;
            }
            // foreign shards (not placed on this node) are left alone
            let foreign = (0..shards)
                .any(|s| !self.is_hosted(s) && f.starts_with(&format!("{}/", manifest::shard_dir(&self.dir, s))));
            if foreign {
                continue;
            }
            // (and what no table writes, however it came here)
            if !is_of_table(&self.dir, &f) {
                continue;
            }
            self.storage.delete(&f)?;
            removed += 1;
        }
        if removed > 0 {
            log!(Module::Storage, Level::Info, "recovery removed unreferenced files"; table = &self.dir, files = removed);
        }
        Ok(removed)
    }

    pub fn schema(&self) -> &Arc<TableSchema> {
        &self.schema
    }
    pub fn options(&self) -> &TableOptions {
        &self.opts
    }
    pub fn dir(&self) -> &str {
        &self.dir
    }
    pub fn ctx(&self) -> &ExecCtx {
        &self.ctx
    }
    /// Current snapshot: a reader sees this version in full as long as it holds the `Arc`.
    pub fn snapshot(&self) -> Arc<TableState> {
        match self.state.read() {
            Ok(s) => s.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }
    pub fn version(&self) -> u64 {
        self.snapshot().version()
    }

    pub fn topn(&self, q: &TopNQuery) -> Result<TopNResult> {
        let q = match self.as_stored(&q.filter)? {
            Cow::Borrowed(_) => Cow::Borrowed(q),
            Cow::Owned(filter) => Cow::Owned(TopNQuery { filter, ..q.clone() }),
        };
        let q = &*q;
        let snap = self.snapshot();
        let key = self.result_key('t', snap.version(), q);
        if let Some(hit) = key.as_ref().and_then(|k| self.result_get::<TopNResult>(k)) {
            return Ok(hit);
        }
        let r = exec_topn(&self.ctx, &self.schema, &snap.segments(None)?, q)?;
        if let Some(k) = key {
            if r.rows.len() <= 1000 {
                self.result_put(snap.version(), k, r.clone());
            }
        }
        Ok(r)
    }
    pub fn agg(&self, q: &AggQuery) -> Result<AggResult> {
        let q = match self.as_stored(&q.filter)? {
            Cow::Borrowed(_) => Cow::Borrowed(q),
            Cow::Owned(filter) => Cow::Owned(AggQuery { filter, ..q.clone() }),
        };
        let q = &*q;
        let snap = self.snapshot();
        let key = self.result_key('a', snap.version(), q);
        if let Some(hit) = key.as_ref().and_then(|k| self.result_get::<AggResult>(k)) {
            return Ok(hit);
        }
        let r = exec_agg(&self.ctx, &self.schema, &snap.segments(None)?, q)?;
        if let Some(k) = key {
            if r.groups.len() <= 10_000 {
                self.result_put(snap.version(), k, r.clone());
            }
        }
        Ok(r)
    }

    /// A filter whose strings are what the load makes of them: a table that normalizes its text is asked with the
    /// text that was loaded.
    fn as_stored<'p>(&self, pred: &'p Pred) -> Result<Cow<'p, Pred>> {
        // (it is also written down and walked with recursion below)
        pred.check_depth()?;
        let policy = self.opts.utf8;
        let changed = |c: u32| (self.schema.col(c)).is_some_and(|d| d.nfc || policy == Utf8Policy::Replace);
        if !self.schema.columns.iter().any(|d| changed(d.id)) {
            return Ok(Cow::Borrowed(pred));
        }
        let value = |c: u32, v: &Value| match v {
            Value::Str(s) if changed(c) => Value::Str(self.key_as_stored(c, s).unwrap_or_else(|| s.clone())),
            v => v.clone(),
        };
        let bound = |c: u32, b: &Option<Bound>| {
            b.as_ref().map(|b| Bound {
                value: value(c, &b.value),
                inclusive: b.inclusive,
            })
        };
        fn walk(
            p: &Pred,
            value: &dyn Fn(u32, &Value) -> Value,
            bound: &dyn Fn(u32, &Option<Bound>) -> Option<Bound>,
        ) -> Pred {
            let all = |ps: &[Pred]| ps.iter().map(|p| walk(p, value, bound)).collect();
            match p {
                Pred::Eq(c, v) => Pred::Eq(*c, value(*c, v)),
                Pred::In(c, vs) => Pred::In(*c, vs.iter().map(|v| value(*c, v)).collect()),
                Pred::Range { col, lo, hi } => Pred::Range {
                    col: *col,
                    lo: bound(*col, lo),
                    hi: bound(*col, hi),
                },
                Pred::And(ps) => Pred::And(all(ps)),
                Pred::Or(ps) => Pred::Or(all(ps)),
                Pred::Not(p) => Pred::Not(Box::new(walk(p, value, bound))),
                Pred::All | Pred::Exists(_) | Pred::Expr(_) => p.clone(),
            }
        }
        Ok(Cow::Owned(walk(pred, &value, &bound)))
    }
    /// A string of a column as the load stores it; `None` — it refuses it.
    fn key_as_stored(&self, col: u32, s: &[u8]) -> Option<Vec<u8>> {
        let nfc = self.schema.col(col).is_some_and(|d| d.nfc);
        let text = clean(s, self.opts.utf8, nfc).ok()?;
        Some(text.into_owned().into_bytes())
    }

    /// Answers given from the result cache.
    pub fn result_cache_hits(&self) -> u64 {
        self.result_hits.load(Ordering::Relaxed)
    }
    /// Keys looked for in segments by commits so far (a key in two segments counts twice).
    pub fn keys_sought(&self) -> u64 {
        self.keys_sought.load(Ordering::Relaxed)
    }
    /// Enable the query result cache with `entries` entries (0 — disable; disabled by default).
    /// Version data is immutable, so a repeated query with the same parameters against the same table version
    /// can return a ready answer. The key is the table version and the full query text; the answers go when a new
    /// version is published. What they take comes from the cache pool of the memory budget.
    pub fn set_result_cache(&self, entries: usize) {
        if let Ok(mut c) = self.results.lock() {
            c.entries = entries;
            c.answers.clear();
        }
    }
    fn result_key(&self, kind: char, version: u64, q: &dyn std::fmt::Debug) -> Option<String> {
        if self.results.lock().map(|c| c.entries == 0).unwrap_or(true) {
            return None;
        }
        Some(format!("{kind}{version}:{q:?}"))
    }
    fn result_get<T: Clone + 'static>(&self, key: &str) -> Option<T> {
        let c = self.results.lock().ok()?;
        let found = c.answers.get(key).and_then(|v| v.1.downcast_ref::<T>()).cloned();
        self.result_hits.fetch_add(found.is_some() as u64, Ordering::Relaxed);
        found
    }
    fn result_put<T: AnswerBytes + Send + Sync + 'static>(&self, version: u64, key: String, value: T) {
        let bytes = 2 * key.len() + value.bytes();
        let Ok(mut c) = self.results.lock() else { return };
        // (an answer of a version that is gone by now would stay until the next one)
        if c.entries == 0 || bytes > RESULT_CACHE_BYTES || self.version() != version {
            return;
        }
        let held: usize = c.answers.values().map(|a| a.0.bytes()).sum();
        if c.answers.len() >= c.entries || held + bytes > RESULT_CACHE_BYTES {
            c.answers.clear(); // simple eviction: the cache is small and cheap to fill
        }
        // (no memory for it: it is not kept)
        if let Ok(mem) = self.ctx.budget.reserve(Pool::Cache, bytes) {
            c.answers.insert(key, (mem, Box::new(value)));
        }
    }

    /// Whole document by key: all schema columns (point access, parallel by column).
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<Value>>> {
        let snap = self.snapshot();
        let Some(key) = self.key_as_stored(self.schema.doc_key, key) else {
            return Ok(None);
        };
        let shard = route(&key, snap.manifest.num_shards);
        let pred = Pred::Eq(self.schema.doc_key, Value::Str(key));
        for view in snap.segments(Some(&[shard]))? {
            if let Some(row) = self.select(&view, &pred)?.min() {
                let cols: Vec<u32> = self.schema.columns.iter().map(|c| c.id).collect();
                return Ok(Some(crate::query::fetch_row(&self.ctx, &view, row, &cols)?));
            }
        }
        Ok(None)
    }

    /// The rows of a segment a predicate selects: on the pool, or wholly on this thread.
    fn select(&self, view: &SegmentView, pred: &Pred) -> Result<RoaringBitmap> {
        let query = self.ctx.enter();
        let view = SegmentView {
            par: query.par,
            ..view.clone()
        };
        self.ctx.run(query.par, || view.filter(pred))
    }

    // ------------------------------------------------------------------ write

    pub fn begin(&self) -> Txn<'_> {
        Txn {
            table: self,
            staged: Mutex::new(Vec::new()),
            seq: AtomicU64::new(0),
            done: AtomicBool::new(false),
        }
    }

    /// Load a single batch as its own version.
    pub fn write(&self, batch: &Batch) -> Result<u64> {
        let txn = self.begin();
        txn.stage(batch)?;
        txn.commit()
    }

    /// Validation and normalization of string columns.
    fn sanitize_batch<'b>(&self, batch: &'b Batch) -> Result<Cow<'b, Batch>> {
        let mut out: Option<Batch> = None;
        for (ci, (id, a)) in batch.columns.iter().enumerate() {
            let def = self
                .schema
                .col(*id)
                .ok_or_else(|| Error::invalid(format!("batch column {id} is not in the schema")))?;
            if a.len() != batch.rows {
                return Err(Error::invalid(format!(
                    "column '{}' has {} rows, batch has {}",
                    def.name,
                    a.len(),
                    batch.rows
                )));
            }
            let fixed: Option<Array> = match a {
                Array::Str { values, validity } => {
                    match sanitize(values, validity.as_ref(), self.opts.utf8, def.nfc, &def.name, "row")? {
                        Cow::Owned(v) => Some(Array::Str {
                            values: v,
                            validity: validity.clone(),
                        }),
                        Cow::Borrowed(_) => None,
                    }
                }
                Array::Dict { codes, validity, dict } => {
                    // (an entry no row uses is not stored, whatever is in it)
                    let used = a.used_entries()?;
                    let what = "dictionary entry";
                    match sanitize(dict, used.as_ref(), self.opts.utf8, def.nfc, &def.name, what)? {
                        Cow::Owned(v) => Some(Array::Dict {
                            codes: codes.clone(),
                            validity: validity.clone(),
                            dict: Arc::new(v),
                        }),
                        Cow::Borrowed(_) => None,
                    }
                }
                _ => None,
            };
            if let Some(f) = fixed {
                out.get_or_insert_with(|| batch.clone()).columns[ci].1 = f;
            }
        }
        Ok(match out {
            Some(b) => Cow::Owned(b),
            None => Cow::Borrowed(batch),
        })
    }

    fn alloc_segment(&self, shard: u32) -> (u64, String) {
        let id = self.next_seg.fetch_add(1, Ordering::SeqCst);
        (id, manifest::segment_path(&self.dir, shard, id))
    }

    fn open_view(&self, e: &SegmentEntry) -> Result<SegmentView> {
        Ok(SegmentView::new(SegmentReader::open(
            self.storage.clone(),
            &e.file,
            self.cache.clone(),
        )?))
    }

    /// Refuses a change once it is unknown which version CURRENT names.
    fn in_sync(&self) -> Result<()> {
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(Error::Unavailable(
                "table handle is out of sync with CURRENT after a failed commit; reopen the table".into(),
            ));
        }
        Ok(())
    }

    /// Delete files that were written for a version that is not published, if CURRENT says so (recovery removes them
    /// at the next open otherwise).
    fn discard(&self, files: &[String]) {
        if manifest::read_current(&*self.storage, &self.dir).ok().flatten() == Some(self.version()) {
            for f in files {
                let _ = self.storage.delete(f);
            }
        }
    }

    /// Publish new shard segment lists as one table version. Called under `commit_lock`.
    fn publish(&self, cur: &TableState, lists: HashMap<u32, Vec<Draft>>) -> Result<u64> {
        self.in_sync()?;
        let started = Instant::now();
        let mut old_refs = self.referenced(cur);
        let new_version = cur.manifest.version + 1;
        let mut written = Vec::new();
        let new_state = match self.write_version(cur, lists, &mut old_refs, &mut written) {
            Ok(s) => s,
            Err(e) => {
                self.discard(&written);
                return Err(e);
            }
        };
        // ---- commit point: before it readers see the old version, after it — the new one in full
        let mut durable = true;
        if let Err(e) = manifest::publish_current(&*self.storage, &self.dir, new_version) {
            // The outcome of a failed CURRENT write is unknown (e.g. the rename happened but the
            // directory sync or the object-store response failed). The durable pointer decides:
            // if it names the new version, the commit happened and memory must follow it — otherwise
            // the next commit would reuse `new_version` and overwrite published manifests.
            match manifest::read_current(&*self.storage, &self.dir) {
                Ok(Some(v)) if v == new_version => {
                    // (the same once more syncs the directory)
                    if let Err(e) = manifest::publish_current(&*self.storage, &self.dir, new_version) {
                        durable = false;
                        log!(Module::Storage, Level::Warn, "a version is published, but may not outlive a loss of power: the files of the one before it are kept";
                            table = &self.dir, version = new_version, error = &e.to_string());
                    }
                }
                Ok(_) => {
                    self.discard(&written);
                    return Err(e);
                }
                Err(_) => {
                    // CURRENT is unreadable: neither outcome can be proven, so refuse further commits
                    // from this handle instead of guessing (reopening the table re-reads the truth).
                    self.poisoned.store(true, Ordering::SeqCst);
                    return Err(e);
                }
            }
        }
        // ---- from here on nothing may fail: memory and CURRENT must switch together
        let new_refs = self.referenced(&new_state);
        // a poisoned lock only means some thread panicked while holding it; replacing the Arc is still sound
        *self.state.write().unwrap_or_else(|p| p.into_inner()) = new_state;
        // (no query finds the answers of the version before)
        self.results.lock().unwrap_or_else(|p| p.into_inner()).answers.clear();
        // cleanup: manifests and deletion maps of the previous version — immediately; segments — when readers release them
        let mut gone = self.unsettled.lock().unwrap_or_else(|p| p.into_inner());
        for f in old_refs.difference(&new_refs) {
            let mut views = cur.shards.iter().flatten().flat_map(|s| s.segments.iter());
            let held = views.find(|v| v.reader.path() == f);
            gone.push((f.clone(), held.map(|v| (v.reader.file_id(), Arc::downgrade(&v.reader)))));
        }
        if durable {
            let mut retired = self.retired.lock().unwrap_or_else(|p| p.into_inner());
            for (f, held) in gone.drain(..) {
                match held {
                    Some(v) => retired.push((f, v)),
                    None => {
                        let _ = self.storage.delete(&f);
                    }
                }
            }
        }
        drop(gone);
        self.gc();
        TABLES.ingest_commit_seconds.observe(started.elapsed());
        Ok(new_version)
    }

    /// Write the files of the version after `cur` and read it back; CURRENT does not name it yet. `written` gets the
    /// files, and `old_refs` the segments that no version names.
    fn write_version(
        &self,
        cur: &TableState,
        lists: HashMap<u32, Vec<Draft>>,
        old_refs: &mut HashSet<String>,
        written: &mut Vec<String>,
    ) -> Result<Arc<TableState>> {
        let new_version = cur.manifest.version + 1;
        let mut tm = cur.manifest.clone();
        tm.version = new_version;
        tm.next_segment_id = self.next_seg.load(Ordering::SeqCst);
        let mut reuse: HashMap<String, SegmentView> = HashMap::new();
        for (shard, drafts) in lists {
            let mut entries = Vec::with_capacity(drafts.len());
            for d in drafts {
                let mut e = d.entry;
                if let Some(bm) = d.new_deletes {
                    if bm.len() >= e.rows {
                        old_refs.insert(e.file); // (it may be a new one, which no version names)
                        continue; // all rows deleted — the segment leaves the manifest
                    }
                    if bm.is_empty() {
                        e.deletes = None;
                    } else {
                        let mut bytes = Vec::with_capacity(bm.serialized_size());
                        bm.serialize_into(&mut bytes)
                            .map_err(|e| Error::io("serialize deletes", e))?;
                        let file = manifest::delete_path(&self.dir, shard, e.id, new_version);
                        written.push(file.clone());
                        self.storage.put(&file, &bytes)?;
                        e.deletes = Some(DeleteFile {
                            file,
                            count: bm.len(),
                            crc32: crc32fast::hash(&bytes),
                            bytes: bytes.len() as u64,
                        });
                    }
                }
                reuse.insert(e.file.clone(), d.view);
                entries.push(e);
            }
            let sm = ShardManifest {
                format: MANIFEST_FORMAT,
                shard,
                version: new_version,
                segments: entries,
            };
            let path = manifest::shard_manifest_path(&self.dir, shard, new_version);
            written.extend([format!("{path}.tmp"), path]);
            manifest::write_shard_manifest(&*self.storage, &self.dir, &sm)?;
            tm.shard_versions[shard as usize] = new_version;
        }
        let path = manifest::table_manifest_path(&self.dir, new_version);
        written.push(path.clone());
        manifest::write_json(&*self.storage, &path, &tm)?;
        // The in-memory state of the new version is built BEFORE the commit point: everything that can
        // fail (reading the manifests back, opening new segments, loading deletion maps) fails while
        // CURRENT still names the old version. Such a failure leaves only unreferenced files of
        // `new_version`, which are deleted, and which nobody reads.
        for sh in cur.shards.iter().flatten() {
            for v in &sh.segments {
                reuse.entry(v.reader.path().to_string()).or_insert_with(|| v.clone());
            }
        }
        // (what a failed switch leaves)
        written.push(format!("{}.tmp", manifest::current_path(&self.dir)));
        Ok(Arc::new(self.load_state(tm, &reuse)?))
    }
    /// The segments of a shard after a load: `batches`, in their order, join `drafts`. A row whose key comes again later
    /// is marked deleted (so a load may be repeated).
    fn replaced(&self, mut drafts: Vec<Draft>, batches: Vec<Staged>) -> Result<Vec<Draft>> {
        let dk = self.schema.doc_key;
        let (hits, views) = {
            // key → the last batch that has it
            let mut last: HashMap<&[u8], usize> = HashMap::new();
            for (i, b) in batches.iter().enumerate() {
                last.extend(b.keys.iter().map(|k| (k, i)));
            }
            let mut all: Vec<&[u8]> = last.keys().copied().collect();
            all.sort_unstable();
            // what to look for in each segment: every key in the old ones, in a new one those that come later again
            let old = drafts.len();
            let mut views: Vec<(SegmentView, Vec<&[u8]>)> = Vec::with_capacity(batches.len());
            for (i, b) in batches.iter().enumerate() {
                let mut again: Vec<&[u8]> = b.keys.iter().filter(|k| last.get(k) > Some(&i)).collect();
                again.sort_unstable();
                views.push((self.open_view(&b.entry)?, again));
            }
            let sought = |i: usize| match i.checked_sub(old) {
                None => (&drafts[i].view, &all),
                Some(i) => (&views[i].0, &views[i].1),
            };
            let hits: Vec<Result<RoaringBitmap>> = self.ctx.pool.install(|| {
                let found = |i: usize| {
                    let (view, keys) = sought(i);
                    self.keys_sought.fetch_add(keys.len() as u64, Ordering::Relaxed);
                    view.rows_of_keys(dk, keys)
                };
                (0..old + views.len()).into_par_iter().map(found).collect()
            });
            let views: Vec<SegmentView> = views.into_iter().map(|(v, _)| v).collect();
            (hits, views)
        };
        drafts.extend(batches.into_iter().zip(views).map(|(b, view)| Draft {
            entry: b.entry,
            view,
            new_deletes: None,
        }));
        for (d, rows) in drafts.iter_mut().zip(hits) {
            let mut bm = d.view.deletes.as_deref().cloned().unwrap_or_default();
            let before = bm.len();
            bm |= rows?;
            if bm.len() > before {
                d.new_deletes = Some(bm);
            }
        }
        Ok(drafts)
    }

    /// Delete segment files that are no longer needed by any version or any reader.
    pub fn gc(&self) -> usize {
        let Ok(mut retired) = self.retired.lock() else { return 0 };
        let before = retired.len();
        retired.retain(|(file, (file_id, weak))| {
            if weak.strong_count() == 0 {
                let _ = self.storage.delete(file);
                // blocks of the deleted segment are no longer needed by anyone — free the cache right away, without waiting for eviction
                self.cache.purge_file(*file_id);
                false
            } else {
                true
            }
        });
        before - retired.len()
    }

    fn drafts_of(sh: &ShardState) -> Vec<Draft> {
        sh.manifest
            .segments
            .iter()
            .zip(&sh.segments)
            .map(|(e, v)| Draft {
                entry: e.clone(),
                view: v.clone(),
                new_deletes: None,
            })
            .collect()
    }

    /// Mark rows matching the predicate as deleted. Returns the number of deleted rows.
    pub fn delete(&self, pred: &Pred) -> Result<u64> {
        if self.read_only {
            return Err(Error::invalid("table is opened read-only"));
        }
        pred.check(&self.schema, 0)?;
        let pred = &*self.as_stored(pred)?;
        let _g = self
            .commit_lock
            .lock()
            .map_err(|_| Error::Unavailable("commit lock poisoned".into()))?;
        let cur = self.snapshot();
        let mut lists = HashMap::new();
        let mut total = 0;
        for (s, sh) in cur.shards.iter().enumerate() {
            let Some(sh) = sh else { continue };
            let mut drafts = Self::drafts_of(sh);
            let mut changed = false;
            for d in &mut drafts {
                let sel = self.select(&d.view, pred)?;
                if !sel.is_empty() {
                    total += sel.len();
                    let mut bm = d.view.deletes.as_deref().cloned().unwrap_or_default();
                    bm |= sel;
                    d.new_deletes = Some(bm);
                    changed = true;
                }
            }
            if changed {
                lists.insert(s as u32, drafts);
            }
        }
        if total > 0 {
            self.publish(&cur, lists)?;
        }
        Ok(total)
    }

    // ------------------------------------------------------------------ merges

    /// Merge the shard segments with the listed ids into one (deleted rows are dropped).
    /// Columns are moved one at a time — one column in memory at once.
    pub fn compact(&self, shard: u32, ids: &[u64]) -> Result<bool> {
        self.compact_until(shard, ids, &AtomicBool::new(false))
    }

    /// [`Self::compact`] that ends without a result soon after `stop` is set.
    fn compact_until(&self, shard: u32, ids: &[u64], stop: &AtomicBool) -> Result<bool> {
        if self.read_only {
            return Err(Error::invalid("table is opened read-only"));
        }
        self.in_sync()?;
        let snap = self.snapshot();
        let sh = snap
            .shards
            .get(shard as usize)
            .and_then(|s| s.as_ref())
            .ok_or_else(|| Error::Unavailable(format!("shard {shard} is not hosted here")))?;
        let inputs: Vec<(SegmentEntry, SegmentView)> = sh
            .manifest
            .segments
            .iter()
            .zip(&sh.segments)
            .filter(|(e, _)| ids.contains(&e.id))
            .map(|(e, v)| (e.clone(), v.clone()))
            .collect();
        if inputs.len() < 2 && !(inputs.len() == 1 && inputs[0].0.deletes.is_some()) {
            return Ok(false);
        }
        let started = Instant::now();
        let total: usize = inputs.iter().map(|(_, v)| v.live_count() as usize).sum();
        if total > u32::MAX as usize {
            return Err(Error::invalid("the segments have more rows together than one may hold"));
        }
        let mem = self.ctx.budget.reserve(Pool::Ingest, total * 28 + (1 << 16))?;
        // live rows of the inputs in (segment, row) order
        let live: Vec<Vec<u32>> = inputs.iter().map(|(_, v)| v.live().iter().collect()).collect();
        // The strings of the columns in memory (`total * 28` covers what a row takes otherwise): how long they are
        // is known only as they are read.
        let strings = std::cell::RefCell::new(self.ctx.budget.reserve(Pool::Ingest, 0)?);
        let materialize = |col: u32| -> Result<Option<Array>> {
            let ty = self.schema.ty(col)?;
            let before = strings.borrow().bytes();
            let mut valid = Bitmap::new(total, true);
            let mut any = false;
            let mut pos = 0usize;
            let (mut f, mut i, mut s) = (Vec::new(), Vec::new(), StrVec::new());
            match ty {
                ColType::F64 => f.reserve(total),
                ColType::I64 => i.reserve(total),
                ColType::Keyword => s = StrVec::with_capacity(total, 0),
            }
            for ((_, view), rows) in inputs.iter().zip(&live) {
                let meta = view.reader.column(col)?;
                let dict = match (&meta, ty) {
                    (Some(m), ColType::Keyword) => {
                        // (chunk by chunk: how long the strings are is known as they are read)
                        let mut all = StrVec::new();
                        for c in 0..view.reader.dict_chunks(m)? {
                            let chunk = view.reader.dict_chunk_at(m, c)?;
                            strings.borrow_mut().grow(chunk.data_len() + 4 * chunk.len())?;
                            for s in chunk.iter() {
                                all.try_push(s)?;
                            }
                        }
                        Some(all)
                    }
                    _ => None,
                };
                let dict_bytes = dict.as_ref().map_or(0, |d| d.data_len() + 4 * d.len());
                let br = view.reader.block_rows();
                let (mut cur_block, mut fv, mut iv, mut bv) = (usize::MAX, Vec::new(), Vec::new(), None);
                for &row in rows {
                    let mut is_valid = false;
                    if let Some(m) = &meta {
                        let b = row as usize / br;
                        if b != cur_block {
                            // twice: the column is put in the order of the sort key in a copy
                            let held = before + dict_bytes + 2 * s.data_len();
                            let mut mem = strings.borrow_mut();
                            let more = held.saturating_sub(mem.bytes());
                            mem.grow(more)?;
                            drop(mem);
                            let blk = view.reader.block(m, b)?;
                            if ty == ColType::F64 {
                                blk.decode_f64(&mut fv)?;
                            } else {
                                blk.decode_i64(&mut iv)?;
                            }
                            bv = blk.validity();
                            cur_block = b;
                        }
                        let r = row as usize % br;
                        is_valid = bv.as_ref().is_none_or(|v: &Bitmap| v.get(r));
                        match ty {
                            ColType::F64 => f.push(if is_valid { fv[r] } else { 0.0 }),
                            ColType::I64 => i.push(if is_valid { iv[r] } else { 0 }),
                            ColType::Keyword => s.try_push(if is_valid {
                                dict.as_ref().map_or(&[][..], |d| d.get(iv[r] as usize))
                            } else {
                                b""
                            })?,
                        }
                    } else {
                        match ty {
                            ColType::F64 => f.push(0.0),
                            ColType::I64 => i.push(0),
                            ColType::Keyword => s.push(b""),
                        }
                    }
                    if is_valid {
                        any = true;
                    } else {
                        valid.clear(pos);
                    }
                    pos += 1;
                }
                let held = before + 2 * s.data_len();
                let mut mem = strings.borrow_mut();
                let more = held.saturating_sub(mem.bytes());
                mem.grow(more)?;
                mem.shrink_to(held);
            }
            if !any {
                strings.borrow_mut().shrink_to(before);
                return Ok(None);
            }
            let validity = (!valid.all()).then_some(valid);
            Ok(Some(match ty {
                ColType::F64 => Array::F64 { values: f, validity },
                ColType::I64 => Array::I64 { values: i, validity },
                ColType::Keyword => Array::Str { values: s, validity },
            }))
        };
        // result row order — by sort key
        let mut key_batch = Batch::new(total);
        for k in &self.schema.sort_key {
            if let Some(a) = materialize(*k)? {
                key_batch.columns.push((*k, a));
            }
        }
        let perm = sort_permutation(&self.schema, &key_batch);
        drop(key_batch);

        let (id, path) = self.alloc_segment(shard);
        let rate = self.opts.merge_max_bytes_per_sec;
        let t0 = Instant::now();
        let summary = write_segment_with(
            &*self.storage,
            &path,
            &self.schema,
            perm.as_deref(),
            self.opts.write_opts()?,
            &mut |def| {
                // (the column before is written)
                strings.borrow_mut().shrink_to(0);
                Ok(materialize(def.id)?.map(Cow::Owned))
            },
            &mut |written| {
                // I/O limit: not faster than `rate` bytes/s
                let due = match rate {
                    0 => Duration::ZERO,
                    _ => Duration::try_from_secs_f64(written as f64 / rate as f64).unwrap_or(Duration::MAX),
                };
                while !stop.load(Ordering::Relaxed) {
                    let Some(wait) = due.checked_sub(t0.elapsed()).filter(|w| !w.is_zero()) else {
                        return Ok(());
                    };
                    std::thread::sleep(wait.min(Duration::from_millis(20)));
                }
                Err(Error::Unavailable("the merge is stopped".into()))
            },
        );
        drop((mem, strings));
        let summary = match summary {
            Ok(s) => s,
            Err(e) => {
                let _ = self.storage.delete(&path);
                return if stop.load(Ordering::Relaxed) {
                    Ok(false)
                } else {
                    Err(e)
                };
            }
        };
        let merged = SegmentEntry {
            id,
            file: path.clone(),
            rows: summary.rows,
            bytes: summary.bytes,
            crc32: summary.crc32,
            deletes: None,
        };

        // publication: inputs may have received new deletions while the merge ran — carry them over
        let _g = self
            .commit_lock
            .lock()
            .map_err(|_| Error::Unavailable("commit lock poisoned".into()))?;
        let cur = self.snapshot();
        let Some(csh) = cur.shards.get(shard as usize).and_then(|s| s.as_ref()) else {
            let _ = self.storage.delete(&path);
            return Ok(false);
        };
        let mut late = RoaringBitmap::new();
        let mut offset = 0u32;
        // row position (segment, row) in the merged segment
        let inv: Option<Vec<u32>> = perm.as_ref().map(|p| {
            let mut inv = vec![0u32; p.len()];
            for (new, old) in p.iter().enumerate() {
                inv[*old as usize] = new as u32;
            }
            inv
        });
        for ((e, old_view), rows) in inputs.iter().zip(&live) {
            let Some(pos) = csh.manifest.segments.iter().position(|x| x.id == e.id) else {
                // an input disappeared (someone else merged or fully deleted it) — cancel the merge
                let _ = self.storage.delete(&path);
                return Ok(false);
            };
            let now = csh.segments[pos].deletes.as_deref().cloned().unwrap_or_default();
            let then = old_view.deletes.as_deref().cloned().unwrap_or_default();
            for row in (&now - &then).iter() {
                if let Ok(i) = rows.binary_search(&row) {
                    let concat = offset + i as u32;
                    late.insert(inv.as_ref().map_or(concat, |inv| inv[concat as usize]));
                }
            }
            offset += rows.len() as u32;
        }
        let mut drafts: Vec<Draft> = Self::drafts_of(csh)
            .into_iter()
            .filter(|d| !inputs.iter().any(|(e, _)| e.id == d.entry.id))
            .collect();
        let published = (|| {
            if summary.rows > 0 {
                let view = self.open_view(&merged)?;
                drafts.push(Draft {
                    entry: merged,
                    view,
                    new_deletes: (!late.is_empty()).then_some(late),
                });
            } else {
                let _ = self.storage.delete(&path);
            }
            self.publish(&cur, HashMap::from([(shard, drafts)]))
        })();
        if let Err(e) = published {
            self.discard(&[path]);
            return Err(e);
        }
        TABLES.merges_total.inc();
        log!(Module::Merge, Level::Info, "segments merged"; table = &self.dir, shard = shard, inputs = inputs.len(), rows = summary.rows, ms = started.elapsed().as_secs_f64() * 1e3);
        Ok(true)
    }

    /// Merge policy: if a shard has more segments than the threshold — merge the smaller half.
    /// Returns the number of merges performed.
    pub fn maybe_compact(&self) -> Result<usize> {
        self.maybe_compact_until(&AtomicBool::new(false))
    }

    fn maybe_compact_until(&self, stop: &AtomicBool) -> Result<usize> {
        self.compact_shards(stop, |sh| {
            if sh.manifest.segments.len() <= self.opts.max_segments_per_shard.max(1) {
                return Vec::new();
            }
            let mut by_size: Vec<&SegmentEntry> = sh.manifest.segments.iter().collect();
            by_size.sort_by_key(|e| e.live_rows());
            let take = (by_size.len() / 2).max(2);
            // (a segment numbers its rows with 32 bits)
            let mut rows = 0;
            let fits = |e: &&&SegmentEntry| {
                rows += e.live_rows();
                rows <= u32::MAX as u64
            };
            by_size.iter().take(take).take_while(fits).map(|e| e.id).collect()
        })
    }

    /// Merges the segments `choose` names in each shard. A shard whose merge fails does not keep the others from
    /// theirs; the first error is returned at the end.
    fn compact_shards(&self, stop: &AtomicBool, mut choose: impl FnMut(&ShardState) -> Vec<u64>) -> Result<usize> {
        let snap = self.snapshot();
        let (mut done, mut failed) = (0, None);
        for (s, sh) in snap.shards.iter().enumerate() {
            let Some(sh) = sh else { continue };
            match self.compact_until(s as u32, &choose(sh), stop) {
                Ok(merged) => done += merged as usize,
                Err(e) => failed = failed.or(Some(e)),
            }
        }
        match failed {
            Some(e) => Err(e),
            None => Ok(done),
        }
    }

    /// Merge all segments of each shard into one.
    pub fn compact_all(&self) -> Result<usize> {
        self.compact_shards(&AtomicBool::new(false), |sh| {
            sh.manifest.segments.iter().map(|e| e.id).collect()
        })
    }

    /// Background merge in a separate thread (CPU limit — one thread; I/O limit — `merge_max_bytes_per_sec`).
    pub fn spawn_merger(self: &Arc<Self>, interval: Duration) -> MergerHandle {
        let stop = Arc::new(AtomicBool::new(false));
        let (table, flag) = (Arc::downgrade(self), stop.clone());
        let thread = rdb_common::thread::Builder::new()
            .name("rdb-merge".into())
            .spawn(move || {
                let mut failures = 0u32;
                while !flag.load(Ordering::Relaxed) {
                    let Some(t) = table.upgrade() else { break };
                    let merged = t.maybe_compact_until(&flag);
                    failures = if merged.is_err() { failures + 1 } else { 0 };
                    if let Err(e) = merged {
                        log!(Module::Merge, Level::Warn, "background merge failed"; error = &e.to_string());
                    }
                    // (the segments merged before, when their last reader is gone: nobody may write again)
                    t.gc();
                    drop(t);
                    // (what fails again and again is tried more and more seldom)
                    let until = Instant::now() + interval * (1 << failures.min(8));
                    while Instant::now() < until && !flag.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(5).min(interval));
                    }
                }
            });
        if let Err(e) = &thread {
            log!(Module::Merge, Level::Error, "the background merge has not started"; error = &e.to_string());
        }
        MergerHandle {
            stop,
            thread: thread.ok(),
        }
    }
}

/// Stops the background merge on drop.
pub struct MergerHandle {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Drop for MergerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Txn<'_> {
    /// Prepare a batch: write its segments to disk. Readers do not see them until `commit`.
    /// Can be called from several threads at once.
    pub fn stage(&self, batch: &Batch) -> Result<()> {
        let t = self.table;
        if t.read_only {
            return Err(Error::invalid("table is opened read-only"));
        }
        if batch.rows == 0 {
            return Ok(());
        }
        let seq = self.seq.fetch_add(1, Ordering::SeqCst);
        // load memory: copies during routing and sorting; on shortage — refuse, do not crash
        // (and the strings of a dictionary column, which is written out row by row: one column at a time for a shard)
        let out = batch.columns.iter().map(|(_, a)| a.written_out());
        let out = if t.opts.shards == 1 {
            out.max().unwrap_or(0)
        } else {
            out.sum()
        };
        let _mem = t
            .ctx
            .budget
            .reserve(Pool::Ingest, batch.heap_bytes().saturating_mul(2).saturating_add(out))?;
        let batch = t.sanitize_batch(batch)?;
        let keys = batch
            .column(t.schema.doc_key)
            .ok_or_else(|| Error::invalid("batch has no document key column"))?;
        if !matches!(keys, Array::Str { .. } | Array::Dict { .. }) {
            return Err(Error::invalid("document key column must contain strings"));
        }
        // within a batch the last row with a given key wins
        let mut last: HashMap<&[u8], u32> = HashMap::with_capacity(batch.rows);
        for i in 0..batch.rows {
            let k = keys
                .str_at(i)
                .ok_or_else(|| Error::invalid(format!("row {i}: document key is null")))?;
            last.insert(k, i as u32);
        }
        let n_shards = t.opts.shards;
        let mut per_shard: Vec<Vec<u32>> = vec![Vec::new(); n_shards as usize];
        for i in 0..batch.rows {
            let k = keys.str_at(i).unwrap_or(&[]);
            if last.get(k) == Some(&(i as u32)) {
                per_shard[route(k, n_shards) as usize].push(i as u32);
            }
        }
        let dedup = last.len() != batch.rows;
        drop(last);
        let opts = t.opts.write_opts()?;
        let jobs: Vec<(u32, &Vec<u32>)> = per_shard
            .iter()
            .enumerate()
            .filter(|(_, r)| !r.is_empty())
            .map(|(s, r)| (s as u32, r))
            .collect();
        let results: Vec<Result<Staged>> = t.ctx.pool.install(|| {
            jobs.par_iter()
                .map(|(shard, rows)| {
                    let (id, path) = t.alloc_segment(*shard);
                    let sub: Cow<'_, Batch> = if n_shards == 1 && !dedup {
                        Cow::Borrowed(&*batch)
                    } else {
                        Cow::Owned(batch.take(rows))
                    };
                    let key = |r: &u32| keys.str_at(*r as usize).unwrap_or(&[]);
                    let key_bytes = rows.iter().map(|r| key(r).len() + 4).sum();
                    let mem = t.ctx.budget.reserve(Pool::Ingest, key_bytes)?;
                    let summary = write_segment(&*t.storage, &path, &t.schema, &sub, opts)?;
                    let mut ks = StrVec::with_capacity(rows.len(), 0);
                    for r in rows.iter() {
                        ks.push(key(r));
                    }
                    Ok(Staged {
                        seq,
                        shard: *shard,
                        entry: SegmentEntry {
                            id,
                            file: path,
                            rows: summary.rows,
                            bytes: summary.bytes,
                            crc32: summary.crc32,
                            deletes: None,
                        },
                        keys: ks,
                        _mem: mem,
                    })
                })
                .collect()
        });
        // all or nothing: when one shard's segment failed, the segments of the other shards are dropped
        // (never staged), so a later commit cannot publish part of the batch
        let mut ok = Vec::with_capacity(results.len());
        let mut first_err = None;
        for r in results {
            match r {
                Ok(s) => ok.push(s),
                Err(e) => first_err = first_err.or(Some(e)),
            }
        }
        if let Some(e) = first_err {
            for s in ok {
                let _ = t.storage.delete(&s.entry.file);
            }
            return Err(e);
        }
        let mut staged = self
            .staged
            .lock()
            .map_err(|_| Error::Unavailable("txn lock poisoned".into()))?;
        staged.extend(ok);
        TABLES.ingest_rows_total.add(batch.rows as u64);
        Ok(())
    }

    /// Publish all prepared batches as one atomic version. Returns the version number.
    pub fn commit(self) -> Result<u64> {
        let t = self.table;
        let mut staged = std::mem::take(
            &mut *self
                .staged
                .lock()
                .map_err(|_| Error::Unavailable("txn lock poisoned".into()))?,
        );
        self.done.store(true, Ordering::SeqCst);
        if staged.is_empty() {
            return Ok(t.version());
        }
        staged.sort_by_key(|s| (s.shard, s.seq, s.entry.id));
        let files: Vec<String> = staged.iter().map(|s| s.entry.file.clone()).collect();
        let result = (|| -> Result<u64> {
            let _g = t
                .commit_lock
                .lock()
                .map_err(|_| Error::Unavailable("commit lock poisoned".into()))?;
            let cur = t.snapshot();
            let mut lists: HashMap<u32, Vec<Draft>> = HashMap::new();
            let mut staged = staged.into_iter().peekable();
            while let Some(shard) = staged.peek().map(|s| s.shard) {
                let sh = cur
                    .shards
                    .get(shard as usize)
                    .and_then(|s| s.as_ref())
                    .ok_or_else(|| Error::Unavailable(format!("shard {shard} is not hosted here")))?;
                let batches: Vec<Staged> = std::iter::from_fn(|| staged.next_if(|s| s.shard == shard)).collect();
                lists.insert(shard, t.replaced(Table::drafts_of(sh), batches)?);
            }
            t.publish(&cur, lists)
        })();
        match result {
            Ok(v) => {
                TABLES.ingest_batches_total.inc();
                Ok(v)
            }
            Err(e) => {
                // failed publication: prepared files are garbage
                t.discard(&files);
                Err(e)
            }
        }
    }
}

impl Drop for Txn<'_> {
    fn drop(&mut self) {
        if !self.done.load(Ordering::SeqCst) {
            // cancel: prepared segments are visible to no one — delete them
            if let Ok(staged) = self.staged.lock() {
                for s in staged.iter() {
                    let _ = self.table.storage.delete(&s.entry.file);
                }
            }
        }
    }
}
