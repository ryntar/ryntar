//! Таблица: шарды, атомарная публикация версий, пакетная загрузка, удаления, слияния, восстановление.
//!
//! Запись: батч → проверка текста → маршрутизация по хешу ключа документа → сортировка → сегменты на диске
//! (ещё не видны читателям) → `commit`: старые версии строк с теми же ключами помечаются удалёнными,
//! пишутся манифесты, и одна атомарная замена `CURRENT` публикует всё сразу. Читатели работают со снимком
//! (`Arc<TableState>`) и всегда видят целую версию.
use crate::batch::{Array, Batch};
use crate::query::{exec_agg, exec_topn, AggQuery, AggResult, ExecCtx, TopNQuery, TopNResult};
use crate::scan::{Pred, SegmentView};
use crate::schema::{TableSchema, Value};
use crate::segbuild::{sort_permutation, write_segment, write_segment_with};
use crate::text::{sanitize, Utf8Policy};
use cdb_codec::compress::Compression;
use cdb_codec::Bitmap;
use cdb_common::hash::hash_bytes;
use cdb_common::log::{Level, Module};
use cdb_common::mem::Pool;
use cdb_common::metrics::METRICS;
use cdb_common::{log, Error, Result};
use cdb_format::manifest::{self, DeleteFile, SegmentEntry, ShardManifest, TableManifest, MANIFEST_FORMAT};
use cdb_format::segment::WriteOpts;
use cdb_format::storage::Storage;
use cdb_format::{BlockCache, ColType, SegmentReader, StrVec};
use rayon::prelude::*;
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
    /// Порог фонового слияния: больше сегментов в шарде → сливаем меньшие.
    pub max_segments_per_shard: usize,
    /// Ограничение записи при слиянии, байт/с (0 — без ограничения).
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

/// Неизменяемый снимок версии таблицы.
pub struct TableState {
    pub manifest: TableManifest,
    /// `None` — шард не размещён на этом узле.
    pub shards: Vec<Option<ShardState>>,
}

impl TableState {
    pub fn version(&self) -> u64 {
        self.manifest.version
    }
    /// Сегменты указанных шардов (или всех размещённых).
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
    next_seg: AtomicU64,
    retired: Mutex<Vec<(String, u64, Weak<SegmentReader>)>>,
    /// Кэш результатов запросов: (вместимость, ключ → результат).
    results: Mutex<ResultCache>,
}

type ResultCache = (usize, HashMap<String, Box<dyn std::any::Any + Send + Sync>>);

/// Маршрутизация: номер шарда по ключу документа.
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

/// Черновик сегмента при подготовке новой версии шарда.
struct Draft {
    entry: SegmentEntry,
    view: SegmentView,
    /// Новая карта удалений, если она изменилась.
    new_deletes: Option<RoaringBitmap>,
}

struct Staged {
    seq: u64,
    shard: u32,
    entry: SegmentEntry,
    keys: StrVec,
}

/// Транзакция загрузки: несколько батчей (в том числе из разных потоков) публикуются одной версией.
pub struct Txn<'a> {
    table: &'a Table,
    staged: Mutex<Vec<Staged>>,
    seq: AtomicU64,
    done: AtomicBool,
}

impl Table {
    /// Создать таблицу (публикует пустую версию 1).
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
        for s in 0..opts.shards {
            manifest::write_json(
                &*storage,
                &manifest::shard_manifest_path(dir, s, 0),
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

    /// Открыть таблицу только для чтения: без блокировки каталога и без восстановления (ничего не удаляет),
    /// запись через такой объект запрещена. Так открываются читающие процессы рядом с пишущим.
    pub fn open_read_only(
        storage: Arc<dyn Storage>,
        dir: &str,
        cache: Arc<BlockCache>,
        ctx: ExecCtx,
    ) -> Result<Arc<Table>> {
        Self::open_impl(storage, dir, cache, ctx, None, true)
    }

    /// Открыть таблицу, загрузив только перечисленные шарды (узел кластера с частью шардов).
    /// При открытии выполняется восстановление: всё, на что не ссылается текущая версия, удаляется.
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
        // пишущий владелец каталога один: второй процесс (или второй объект таблицы) получит понятную ошибку,
        // а не удалит чужие подготовленные файлы при «восстановлении»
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
            next_seg: AtomicU64::new(tm.next_segment_id),
            retired: Mutex::new(Vec::new()),
            results: Mutex::new((0, HashMap::new())),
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

    /// Восстановление после сбоя: удалить всё, на что не ссылается текущая версия
    /// (недописанные сегменты, манифесты неопубликованных версий, временные файлы).
    fn recover(&self, st: &TableState) -> Result<usize> {
        let keep = self.referenced(st);
        let mut removed = 0;
        for f in self.storage.list(&self.dir)? {
            if keep.contains(&f) {
                continue;
            }
            // чужие шарды (не размещённые на узле) не трогаем
            let foreign = (0..st.manifest.num_shards)
                .any(|s| !self.is_hosted(s) && f.starts_with(&format!("{}/", manifest::shard_dir(&self.dir, s))));
            if foreign {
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
    /// Текущий снимок: читатель видит эту версию целиком, пока держит `Arc`.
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

    /// Включить кэш результатов запросов на `entries` записей (0 — выключить; по умолчанию выключен).
    /// Данные версии неизменяемы, поэтому повторный запрос с теми же параметрами к той же версии таблицы
    /// может вернуть готовый ответ. Ключ — версия таблицы и полный текст запроса; при публикации новой
    /// версии старые записи перестают находиться и вытесняются.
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
        c.1.get(key).and_then(|v| v.downcast_ref::<T>()).cloned()
    }
    fn result_put<T: Send + Sync + 'static>(&self, key: String, value: T) {
        if let Ok(mut c) = self.results.lock() {
            if c.1.len() >= c.0 {
                c.1.clear(); // простое вытеснение: кэш маленький и дешёвый в наполнении
            }
            c.1.insert(key, Box::new(value));
        }
    }

    /// Документ целиком по ключу: все колонки схемы (точечный доступ, параллельно по колонкам).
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

    // ------------------------------------------------------------------ запись

    pub fn begin(&self) -> Txn<'_> {
        Txn {
            table: self,
            staged: Mutex::new(Vec::new()),
            seq: AtomicU64::new(0),
            done: AtomicBool::new(false),
        }
    }

    /// Загрузить один батч отдельной версией.
    pub fn write(&self, batch: &Batch) -> Result<u64> {
        let txn = self.begin();
        txn.stage(batch)?;
        txn.commit()
    }

    /// Проверка и нормализация строковых колонок.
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

    /// Опубликовать новые списки сегментов шардов одной версией таблицы. Вызывается под `commit_lock`.
    fn publish(&self, cur: &TableState, lists: HashMap<u32, Vec<Draft>>) -> Result<u64> {
        let started = Instant::now();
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
                        continue; // удалены все строки — сегмент уходит из манифеста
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
            manifest::write_json(
                &*self.storage,
                &manifest::shard_manifest_path(&self.dir, shard, new_version),
                &sm,
            )?;
            tm.shard_versions[shard as usize] = new_version;
        }
        manifest::write_json(
            &*self.storage,
            &manifest::table_manifest_path(&self.dir, new_version),
            &tm,
        )?;
        // ---- точка фиксации: до неё читатели видят старую версию, после — новую целиком
        manifest::publish_current(&*self.storage, &self.dir, new_version)?;

        for sh in cur.shards.iter().flatten() {
            for v in &sh.segments {
                reuse.entry(v.reader.path().to_string()).or_insert_with(|| v.clone());
            }
        }
        let new_state = Arc::new(self.load_state(tm, &reuse)?);
        let old_refs = self.referenced(cur);
        let new_refs = self.referenced(&new_state);
        *self
            .state
            .write()
            .map_err(|_| Error::Unavailable("state lock poisoned".into()))? = new_state;
        // уборка: манифесты и карты удалений прежней версии — сразу; сегменты — когда их отпустят читатели
        let mut retired = self
            .retired
            .lock()
            .map_err(|_| Error::Unavailable("retired lock poisoned".into()))?;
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
        METRICS.ingest_commit_seconds.observe(started.elapsed());
        Ok(new_version)
    }

    /// Удалить файлы сегментов, которые больше не нужны ни одной версии и ни одному читателю.
    pub fn gc(&self) -> usize {
        let Ok(mut retired) = self.retired.lock() else { return 0 };
        let before = retired.len();
        retired.retain(|(file, file_id, weak)| {
            if weak.strong_count() == 0 {
                let _ = self.storage.delete(file);
                // блоки удалённого сегмента больше никому не нужны — освобождаем кэш сразу, не дожидаясь вытеснения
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

    /// Пометить удалёнными строки, подходящие под предикат. Возвращает число удалённых строк.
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

    // ------------------------------------------------------------------ слияния

    /// Слить сегменты шарда с перечисленными id в один (удалённые строки отбрасываются).
    /// Колонки переносятся по одной — в памяти одновременно одна колонка.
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
        // живые строки входов в порядке (сегмент, строка)
        let live: Vec<Vec<u32>> = inputs.iter().map(|(_, v)| v.live().iter().collect()).collect();
        let total: usize = live.iter().map(|l| l.len()).sum();
        let mem = self.ctx.budget.reserve(Pool::Ingest, total * 24 + (1 << 16))?;
        let materialize = |col: u32| -> Result<Option<Array>> {
            let ty = self.schema.ty(col)?;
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
                let br = view.reader.block_rows();
                let (mut cur_block, mut fv, mut iv, mut bv) = (usize::MAX, Vec::new(), Vec::new(), None);
                for &row in rows {
                    let mut is_valid = false;
                    if let Some(m) = &meta {
                        let b = row as usize / br;
                        if b != cur_block {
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
                            ColType::Keyword => s.push(if is_valid {
                                dict.as_ref().map_or(&[][..], |d| d.get(iv[r] as usize))
                            } else {
                                b""
                            }),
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
            }
            if !any {
                return Ok(None);
            }
            let validity = (!valid.all()).then_some(valid);
            Ok(Some(match ty {
                ColType::F64 => Array::F64 { values: f, validity },
                ColType::I64 => Array::I64 { values: i, validity },
                ColType::Keyword => Array::Str { values: s, validity },
            }))
        };
        // порядок строк результата — по ключу сортировки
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
            &mut |def| Ok(materialize(def.id)?.map(Cow::Owned)),
            &mut |written| {
                // ограничение ввода-вывода: не быстрее `rate` байт/с
                if rate > 0 {
                    let due = Duration::from_secs_f64(written as f64 / rate as f64);
                    if let Some(wait) = due.checked_sub(t0.elapsed()) {
                        std::thread::sleep(wait.min(Duration::from_secs(5)));
                    }
                }
            },
        );
        drop(mem);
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

        // публикация: входы могли получить новые удаления, пока шло слияние, — переносим их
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
        // позиция строки (сегмент, строка) в слитом сегменте
        let inv: Option<Vec<u32>> = perm.as_ref().map(|p| {
            let mut inv = vec![0u32; p.len()];
            for (new, old) in p.iter().enumerate() {
                inv[*old as usize] = new as u32;
            }
            inv
        });
        for ((e, old_view), rows) in inputs.iter().zip(&live) {
            let Some(pos) = csh.manifest.segments.iter().position(|x| x.id == e.id) else {
                // вход исчез (его слил или целиком удалил кто-то другой) — отменяем слияние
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
            .filter(|d| !ids.contains(&d.entry.id))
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
        METRICS.merges_total.inc();
        log!(Module::Merge, Level::Info, "segments merged"; table = &self.dir, shard = shard, inputs = inputs.len(), rows = summary.rows, ms = started.elapsed().as_secs_f64() * 1e3);
        Ok(true)
    }

    /// Политика слияния: если сегментов в шарде больше порога — слить меньшую половину.
    /// Возвращает число выполненных слияний.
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

    /// Слить все сегменты каждого шарда в один.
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

    /// Фоновое слияние в отдельном потоке (ограничение CPU — один поток; ввода-вывода — `merge_max_bytes_per_sec`).
    pub fn spawn_merger(self: &Arc<Self>, interval: Duration) -> MergerHandle {
        let stop = Arc::new(AtomicBool::new(false));
        let (table, flag) = (Arc::downgrade(self), stop.clone());
        let thread = std::thread::Builder::new().name("cdb-merge".into()).spawn(move || {
            while !flag.load(Ordering::Relaxed) {
                let Some(t) = table.upgrade() else { break };
                if let Err(e) = t.maybe_compact() {
                    log!(Module::Merge, Level::Warn, "background merge failed"; error = &e.to_string());
                }
                drop(t);
                let until = Instant::now() + interval;
                while Instant::now() < until && !flag.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(5).min(interval));
                }
            }
        });
        MergerHandle {
            stop,
            thread: thread.ok(),
        }
    }
}

/// Останавливает фоновое слияние при уничтожении.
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
    /// Подготовить батч: записать его сегменты на диск. Читатели их не видят до `commit`.
    /// Можно вызывать из нескольких потоков одновременно.
    pub fn stage(&self, batch: &Batch) -> Result<()> {
        let t = self.table;
        if t.read_only {
            return Err(Error::invalid("table is opened read-only"));
        }
        if batch.rows == 0 {
            return Ok(());
        }
        let seq = self.seq.fetch_add(1, Ordering::SeqCst);
        // память загрузки: копии при маршрутизации и сортировке; при нехватке — отказ, а не падение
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
        // внутри батча побеждает последняя строка с данным ключом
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
        let mut staged = self
            .staged
            .lock()
            .map_err(|_| Error::Unavailable("txn lock poisoned".into()))?;
        let mut first_err = None;
        for r in results {
            match r {
                Ok(s) => staged.push(s),
                Err(e) => first_err = first_err.or(Some(e)),
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => {
                METRICS.ingest_rows_total.add(batch.rows as u64);
                Ok(())
            }
        }
    }

    /// Опубликовать все подготовленные батчи одной атомарной версией. Возвращает номер версии.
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
                // идемпотентность: прежние версии строк с теми же ключами помечаются удалёнными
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
                                .filter_map(|c| d.view.reader.dict_get(&meta, *c as u32).ok())
                                .map(Value::Str)
                                .collect();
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
                METRICS.ingest_batches_total.inc();
                Ok(v)
            }
            Err(e) => {
                // неудачная публикация: подготовленные файлы — мусор; убираем, что получится
                // (остальное удалит восстановление при следующем открытии)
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
            // отмена: подготовленные сегменты никому не видны — удаляем
            if let Ok(staged) = self.staged.lock() {
                for s in staged.iter() {
                    let _ = self.table.storage.delete(&s.entry.file);
                }
            }
        }
    }
}
