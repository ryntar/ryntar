//! Table: shards, atomic version publication, batch loading, deletes, merges, recovery.
//!
//! Write path: batch → text check → routing by document key hash → sorting → segments on disk
//! (not yet visible to readers) → `commit`: old row versions with the same keys are marked deleted,
//! manifests are written, and a single atomic `CURRENT` replacement publishes everything at once. Readers work on a snapshot
//! (`Arc<TableState>`) and always see a whole version.
use crate::batch::{Array, Batch};
use crate::query::{exec_agg, exec_topn, AggQuery, AggResult, ExecCtx, TopNQuery, TopNResult};
use crate::scan::{Pred, SegmentView};
use crate::schema::{TableSchema, Value};
use crate::segbuild::{sort_permutation, write_segment, write_segment_with};
use crate::text::{sanitize, Utf8Policy};
use rayon::prelude::*;
use rdb_codec::compress::Compression;
use rdb_codec::Bitmap;
use rdb_common::hash::hash_bytes;
use rdb_common::log::{Level, Module};
use rdb_common::mem::Pool;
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
    _lock: Option<Box<dyn std::any::Any + Send + Sync>>,
    state: RwLock<Arc<TableState>>,
    commit_lock: Mutex<()>,
    /// Set when a commit failed in a way that left the durable CURRENT pointer unknowable;
    /// further commits are refused so a published manifest version is never rewritten.
    poisoned: AtomicBool,
    next_seg: AtomicU64,
    retired: Mutex<Vec<(String, u64, Weak<SegmentReader>)>>,
    /// Query result cache: (capacity, key → result).
    results: Mutex<ResultCache>,
    result_hits: AtomicU64,
}

type ResultCache = (usize, HashMap<String, Box<dyn std::any::Any + Send + Sync>>);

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
        if manifest::read_current(&*storage, dir)?.is_some() {
            return Err(Error::invalid(format!("table '{dir}' already exists")));
        }
        // (what an interrupted creation left is taken over)
        if let Some(f) = storage.list(dir)?.iter().find(|f| !is_of_table(dir, f)) {
            return Err(Error::invalid(format!("'{dir}' is not a table: '{f}' is there")));
        }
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
        Self::open(storage, dir, cache, ctx)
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
        if manifest::read_current(&*storage, dir)?.is_none() {
            return Err(Error::NotFound(format!("table '{dir}'")));
        }
        // there is a single writing owner of the directory: a second process (or a second table object) gets a clear error,
        // and does not delete foreign prepared files during "recovery"
        let lock = if read_only {
            None
        } else {
            Some(storage.lock_exclusive(&format!("{dir}/LOCK"))?)
        };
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
            results: Mutex::new((0, HashMap::new())),
            result_hits: Default::default(),
        };
        let state = table.load_state(tm, &HashMap::new())?;
        if !read_only {
            table.recover(&state)?;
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

    /// Crash recovery: delete everything not referenced by the current version
    /// (partially written segments, manifests of unpublished versions, temporary files).
    fn recover(&self, st: &TableState) -> Result<usize> {
        let keep = self.referenced(st);
        let mut removed = 0;
        for f in self.storage.list(&self.dir)? {
            if keep.contains(&f) {
                continue;
            }
            // foreign shards (not placed on this node) are left alone
            let foreign = (0..st.manifest.num_shards)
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
        let snap = self.snapshot();
        let key = self.result_key('t', snap.version(), q);
        if let Some(hit) = key.as_ref().and_then(|k| self.result_get::<TopNResult>(k)) {
            return Ok(hit);
        }
        let r = exec_topn(&self.ctx, &self.schema, &snap.segments(None)?, q)?;
        if let Some(k) = key {
            if r.rows.len() <= 1000 {
                self.result_put(k, r.clone());
            }
        }
        Ok(r)
    }
    pub fn agg(&self, q: &AggQuery) -> Result<AggResult> {
        let snap = self.snapshot();
        let key = self.result_key('a', snap.version(), q);
        if let Some(hit) = key.as_ref().and_then(|k| self.result_get::<AggResult>(k)) {
            return Ok(hit);
        }
        let r = exec_agg(&self.ctx, &self.schema, &snap.segments(None)?, q)?;
        if let Some(k) = key {
            if r.groups.len() <= 10_000 {
                self.result_put(k, r.clone());
            }
        }
        Ok(r)
    }

    /// Enable the query result cache with `entries` entries (0 — disable; disabled by default).
    /// Version data is immutable, so a repeated query with the same parameters against the same table version
    /// can return a ready answer. The key is the table version and the full query text; when a new
    /// version is published, old entries are no longer found and get evicted.
    /// Answers given from the result cache.
    pub fn result_cache_hits(&self) -> u64 {
        self.result_hits.load(Ordering::Relaxed)
    }
    pub fn set_result_cache(&self, entries: usize) {
        if let Ok(mut c) = self.results.lock() {
            c.0 = entries;
            c.1.clear();
        }
    }
    fn result_key(&self, kind: char, version: u64, q: &dyn std::fmt::Debug) -> Option<String> {
        if self.results.lock().map(|c| c.0 == 0).unwrap_or(true) {
            return None;
        }
        Some(format!("{kind}{version}:{q:?}"))
    }
    fn result_get<T: Clone + 'static>(&self, key: &str) -> Option<T> {
        let c = self.results.lock().ok()?;
        let found = c.1.get(key).and_then(|v| v.downcast_ref::<T>()).cloned();
        self.result_hits.fetch_add(found.is_some() as u64, Ordering::Relaxed);
        found
    }
    fn result_put<T: Send + Sync + 'static>(&self, key: String, value: T) {
        if let Ok(mut c) = self.results.lock() {
            if c.1.len() >= c.0 {
                c.1.clear(); // simple eviction: the cache is small and cheap to fill
            }
            c.1.insert(key, Box::new(value));
        }
    }

    /// Whole document by key: all schema columns (point access, parallel by column).
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<Value>>> {
        let snap = self.snapshot();
        let shard = route(key, snap.manifest.num_shards);
        let pred = Pred::Eq(self.schema.doc_key, Value::Str(key.to_vec()));
        for view in snap.segments(Some(&[shard]))? {
            if let Some(row) = view.filter(&pred)?.min() {
                let cols: Vec<u32> = self.schema.columns.iter().map(|c| c.id).collect();
                return Ok(Some(crate::query::fetch_row(&self.ctx, &view, row, &cols)?));
            }
        }
        Ok(None)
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
                    match sanitize(values, validity.as_ref(), self.opts.utf8, def.nfc, &def.name)? {
                        Cow::Owned(v) => Some(Array::Str {
                            values: v,
                            validity: validity.clone(),
                        }),
                        Cow::Borrowed(_) => None,
                    }
                }
                Array::Dict { codes, validity, dict } => {
                    match sanitize(dict, None, self.opts.utf8, def.nfc, &def.name)? {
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

    /// Publish new shard segment lists as one table version. Called under `commit_lock`.
    fn publish(&self, cur: &TableState, lists: HashMap<u32, Vec<Draft>>) -> Result<u64> {
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(Error::Unavailable(
                "table handle is out of sync with CURRENT after a failed commit; reopen the table".into(),
            ));
        }
        let started = Instant::now();
        let mut old_refs = self.referenced(cur);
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
            manifest::write_shard_manifest(&*self.storage, &self.dir, &sm)?;
            tm.shard_versions[shard as usize] = new_version;
        }
        manifest::write_json(
            &*self.storage,
            &manifest::table_manifest_path(&self.dir, new_version),
            &tm,
        )?;
        // The in-memory state of the new version is built BEFORE the commit point: everything that can
        // fail (reading the manifests back, opening new segments, loading deletion maps) fails while
        // CURRENT still names the old version. Such a failure leaves only unreferenced files of
        // `new_version`, which the retry (same version number, same paths) rewrites and nobody reads.
        for sh in cur.shards.iter().flatten() {
            for v in &sh.segments {
                reuse.entry(v.reader.path().to_string()).or_insert_with(|| v.clone());
            }
        }
        let new_state = Arc::new(self.load_state(tm, &reuse)?);
        // ---- commit point: before it readers see the old version, after it — the new one in full
        if let Err(e) = manifest::publish_current(&*self.storage, &self.dir, new_version) {
            // The outcome of a failed CURRENT write is unknown (e.g. the rename happened but the
            // directory sync or the object-store response failed). The durable pointer decides:
            // if it names the new version, the commit happened and memory must follow it — otherwise
            // the next commit would reuse `new_version` and overwrite published manifests.
            match manifest::read_current(&*self.storage, &self.dir) {
                Ok(Some(v)) if v == new_version => {}
                Ok(_) => return Err(e),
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
        // cleanup: manifests and deletion maps of the previous version — immediately; segments — when readers release them
        let mut retired = self.retired.lock().unwrap_or_else(|p| p.into_inner());
        for f in old_refs.difference(&new_refs) {
            match cur
                .shards
                .iter()
                .flatten()
                .flat_map(|s| s.segments.iter())
                .find(|v| v.reader.path() == f)
            {
                Some(v) => retired.push((f.clone(), v.reader.file_id(), Arc::downgrade(&v.reader))),
                None => {
                    let _ = self.storage.delete(f);
                }
            }
        }
        drop(retired);
        drop(reuse);
        self.gc();
        TABLES.ingest_commit_seconds.observe(started.elapsed());
        Ok(new_version)
    }

    /// Delete segment files that are no longer needed by any version or any reader.
    pub fn gc(&self) -> usize {
        let Ok(mut retired) = self.retired.lock() else { return 0 };
        let before = retired.len();
        retired.retain(|(file, file_id, weak)| {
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
                let sel = d.view.filter(pred)?;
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
        if self.read_only {
            return Err(Error::invalid("table is opened read-only"));
        }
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
        // live rows of the inputs in (segment, row) order
        let live: Vec<Vec<u32>> = inputs.iter().map(|(_, v)| v.live().iter().collect()).collect();
        let total: usize = live.iter().map(|l| l.len()).sum();
        let mem = self.ctx.budget.reserve(Pool::Ingest, total * 24 + (1 << 16))?;
        // The strings of the columns in memory (`total * 24` covers what a row takes otherwise): how long they are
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
                    (Some(m), ColType::Keyword) => Some(view.reader.dict_all(m)?),
                    _ => None,
                };
                let dict_bytes = dict.as_ref().map_or(0, |d| d.heap_bytes());
                strings.borrow_mut().grow(dict_bytes)?;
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
                if rate > 0 {
                    let due = Duration::from_secs_f64(written as f64 / rate as f64);
                    if let Some(wait) = due.checked_sub(t0.elapsed()) {
                        std::thread::sleep(wait.min(Duration::from_secs(5)));
                    }
                }
            },
        );
        drop((mem, strings));
        let summary = match summary {
            Ok(s) => s,
            Err(e) => {
                let _ = self.storage.delete(&path);
                return Err(e);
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
        let mut lists = HashMap::new();
        lists.insert(shard, drafts);
        self.publish(&cur, lists)?;
        TABLES.merges_total.inc();
        log!(Module::Merge, Level::Info, "segments merged"; table = &self.dir, shard = shard, inputs = inputs.len(), rows = summary.rows, ms = started.elapsed().as_secs_f64() * 1e3);
        Ok(true)
    }

    /// Merge policy: if a shard has more segments than the threshold — merge the smaller half.
    /// Returns the number of merges performed.
    pub fn maybe_compact(&self) -> Result<usize> {
        let snap = self.snapshot();
        let mut done = 0;
        for (s, sh) in snap.shards.iter().enumerate() {
            let Some(sh) = sh else { continue };
            if sh.manifest.segments.len() > self.opts.max_segments_per_shard.max(1) {
                let mut by_size: Vec<&SegmentEntry> = sh.manifest.segments.iter().collect();
                by_size.sort_by_key(|e| e.live_rows());
                let take = (by_size.len() / 2).max(2);
                let ids: Vec<u64> = by_size.iter().take(take).map(|e| e.id).collect();
                if self.compact(s as u32, &ids)? {
                    done += 1;
                }
            }
        }
        Ok(done)
    }

    /// Merge all segments of each shard into one.
    pub fn compact_all(&self) -> Result<usize> {
        let snap = self.snapshot();
        let mut done = 0;
        for (s, sh) in snap.shards.iter().enumerate() {
            if let Some(sh) = sh {
                let ids: Vec<u64> = sh.manifest.segments.iter().map(|e| e.id).collect();
                if self.compact(s as u32, &ids)? {
                    done += 1;
                }
            }
        }
        Ok(done)
    }

    /// Background merge in a separate thread (CPU limit — one thread; I/O limit — `merge_max_bytes_per_sec`).
    pub fn spawn_merger(self: &Arc<Self>, interval: Duration) -> MergerHandle {
        let stop = Arc::new(AtomicBool::new(false));
        let (table, flag) = (Arc::downgrade(self), stop.clone());
        let thread = rdb_common::thread::Builder::new()
            .name("rdb-merge".into())
            .spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    let Some(t) = table.upgrade() else { break };
                    if let Err(e) = t.maybe_compact() {
                        log!(Module::Merge, Level::Warn, "background merge failed"; error = &e.to_string());
                    }
                    // (the segments merged before, when their last reader is gone: nobody may write again)
                    t.gc();
                    drop(t);
                    let until = Instant::now() + interval;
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
        let _mem = t
            .ctx
            .budget
            .reserve(Pool::Ingest, batch.heap_bytes().saturating_mul(2))?;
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
                    let summary = write_segment(&*t.storage, &path, &t.schema, &sub, opts)?;
                    let mut ks = StrVec::with_capacity(rows.len(), 0);
                    for r in rows.iter() {
                        ks.push(keys.str_at(*r as usize).unwrap_or(&[]));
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
            for st in staged {
                let sh = cur
                    .shards
                    .get(st.shard as usize)
                    .and_then(|s| s.as_ref())
                    .ok_or_else(|| Error::Unavailable(format!("shard {} is not hosted here", st.shard)))?;
                let drafts = lists.entry(st.shard).or_insert_with(|| Table::drafts_of(sh));
                // idempotency: previous versions of rows with the same keys are marked deleted
                let dk = t.schema.doc_key;
                let hits: Vec<Result<Option<RoaringBitmap>>> = t.ctx.pool.install(|| {
                    drafts
                        .par_iter()
                        .map(|d| {
                            let Some(meta) = d.view.reader.column(dk)? else {
                                return Ok(None);
                            };
                            let mut codes: Vec<i64> = Vec::new();
                            for k in st.keys.iter() {
                                if let Some(c) = d.view.reader.dict_lookup(&meta, k)? {
                                    codes.push(c as i64);
                                }
                            }
                            if codes.is_empty() {
                                return Ok(None);
                            }
                            let in_values: Vec<Value> = codes
                                .iter()
                                .map(|c| d.view.reader.dict_get(&meta, *c as u32).map(Value::Str))
                                .collect::<Result<_>>()?;
                            let mut view = d.view.clone();
                            view.deletes = None;
                            Ok(Some(view.filter(&Pred::In(dk, in_values))?))
                        })
                        .collect()
                });
                for (d, hit) in drafts.iter_mut().zip(hits) {
                    if let Some(rows) = hit? {
                        let mut bm = match d.new_deletes.take() {
                            Some(b) => b,
                            None => d.view.deletes.as_deref().cloned().unwrap_or_default(),
                        };
                        bm |= rows;
                        d.new_deletes = Some(bm);
                    }
                }
                let view = t.open_view(&st.entry)?;
                drafts.push(Draft {
                    entry: st.entry,
                    view,
                    new_deletes: None,
                });
            }
            t.publish(&cur, lists)
        })();
        match result {
            Ok(v) => {
                TABLES.ingest_batches_total.inc();
                Ok(v)
            }
            Err(e) => {
                // failed publication: prepared files are garbage; clean up what we can
                // (recovery will remove the rest on the next open)
                if manifest::read_current(&*t.storage, &t.dir).ok().flatten() == Some(t.version()) {
                    for f in files {
                        let _ = t.storage.delete(&f);
                    }
                }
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
