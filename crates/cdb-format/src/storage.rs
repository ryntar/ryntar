//! Хранилище за trait: локальный диск (pread или mmap), память (тесты), обёртка со сбоями.
//! Объектное хранилище (S3/GCS) реализует тот же trait: все операции — чтение диапазона,
//! запись целого объекта, атомарная замена указателя.
use cdb_common::metrics::METRICS;
use cdb_common::{io_ctx, Error, Result};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

pub trait StorageWrite: Send {
    fn write_all(&mut self, buf: &[u8]) -> Result<()>;
    /// Завершить запись (с fsync, если хранилище долговечное); возвращает размер.
    fn finish(self: Box<Self>) -> Result<u64>;
}

/// Открытый на чтение файл: позиционное чтение без поиска по пути и без общих блокировок.
pub trait ReadAt: Send + Sync {
    fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>>;
}

pub trait Storage: Send + Sync + 'static {
    /// Открыть неизменяемый файл для многократного чтения. `None` — хранилище не даёт отдельного описателя,
    /// читатель будет вызывать `read_at(path, ..)`.
    fn open_read(&self, _path: &str) -> Result<Option<Arc<dyn ReadAt>>> {
        Ok(None)
    }
    fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>>;
    fn read_all(&self, path: &str) -> Result<Vec<u8>> {
        let n = self.size(path)?;
        self.read_at(path, 0, n as usize)
    }
    fn size(&self, path: &str) -> Result<u64>;
    fn exists(&self, path: &str) -> Result<bool>;
    /// Создать (перезаписать) файл.
    fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>>;
    /// Атомарно переименовать с заменой.
    fn rename(&self, from: &str, to: &str) -> Result<()>;
    fn delete(&self, path: &str) -> Result<()>;
    /// Все файлы под префиксом-каталогом (рекурсивно), пути относительно корня хранилища.
    fn list(&self, dir: &str) -> Result<Vec<String>>;

    /// Эксклюзивная блокировка (файл-замок): защищает каталог таблицы от второго пишущего процесса.
    /// Возвращённый объект держит блокировку до уничтожения. По умолчанию — пустая операция.
    fn lock_exclusive(&self, _path: &str) -> Result<Box<dyn std::any::Any + Send + Sync>> {
        Ok(Box::new(()))
    }

    /// Записать файл целиком.
    fn put(&self, path: &str, data: &[u8]) -> Result<()> {
        let mut w = self.create(path)?;
        w.write_all(data)?;
        w.finish()?;
        Ok(())
    }
    /// Атомарная запись: во временный файл + rename.
    fn put_atomic(&self, path: &str, data: &[u8]) -> Result<()> {
        let tmp = format!("{path}.tmp");
        self.put(&tmp, data)?;
        self.rename(&tmp, path)
    }
}

// ---------------------------------------------------------------- локальный диск

struct Mapping {
    ptr: *mut libc::c_void,
    len: usize,
}
// SAFETY: отображение только для чтения (PROT_READ), указатель не изменяется после создания,
// доступ из разных потоков — только чтение.
unsafe impl Send for Mapping {}
unsafe impl Sync for Mapping {}
impl Drop for Mapping {
    fn drop(&mut self) {
        if self.len > 0 {
            // SAFETY: ptr/len получены от успешного mmap и больше нигде не освобождаются.
            unsafe { libc::munmap(self.ptr, self.len) };
        }
    }
}

enum Handle {
    File(File),
    Map(Mapping),
}

pub struct LocalFs {
    root: PathBuf,
    mmap: bool,
    durable: bool,
    handles: RwLock<HashMap<String, Arc<Handle>>>,
}

impl LocalFs {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        Self::with_options(root, false, true)
    }
    /// `mmap` — читать через отображение файла; `durable` — fsync при завершении записи и rename.
    pub fn with_options(root: impl Into<PathBuf>, mmap: bool, durable: bool) -> Result<Self> {
        let root = root.into();
        io_ctx!(std::fs::create_dir_all(&root), "create data dir {}", root.display())?;
        Ok(LocalFs {
            root,
            mmap,
            durable,
            handles: RwLock::new(HashMap::new()),
        })
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    fn full(&self, path: &str) -> Result<PathBuf> {
        if path.split('/').any(|c| c == "..") || path.starts_with('/') {
            return Err(Error::invalid(format!("path escapes storage root: {path}")));
        }
        Ok(self.root.join(path))
    }
    fn forget(&self, path: &str) {
        if let Ok(mut h) = self.handles.write() {
            h.remove(path);
        }
    }
    fn handle(&self, path: &str) -> Result<Arc<Handle>> {
        if let Some(h) = self.handles.read().ok().and_then(|m| m.get(path).cloned()) {
            return Ok(h);
        }
        let h = Arc::new(self.open_handle(path)?);
        if let Ok(mut m) = self.handles.write() {
            m.insert(path.to_string(), h.clone());
        }
        Ok(h)
    }

    fn open_handle(&self, path: &str) -> Result<Handle> {
        let full = self.full(path)?;
        let file = File::open(&full).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                Error::NotFound(format!("file {path}"))
            } else {
                Error::io(format!("open {}", full.display()), e)
            }
        })?;
        let h = if self.mmap {
            let len = io_ctx!(file.metadata(), "stat {}", full.display())?.len() as usize;
            if len == 0 {
                Handle::Map(Mapping {
                    ptr: std::ptr::null_mut(),
                    len: 0,
                })
            } else {
                use std::os::fd::AsRawFd;
                // SAFETY: fd валиден на время вызова; отображаем len байт существующего файла только для чтения.
                // Файлы сегментов неизменяемы после публикации, поэтому содержимое под отображением не меняется.
                let ptr = unsafe {
                    libc::mmap(
                        std::ptr::null_mut(),
                        len,
                        libc::PROT_READ,
                        libc::MAP_PRIVATE,
                        file.as_raw_fd(),
                        0,
                    )
                };
                if ptr == libc::MAP_FAILED {
                    return Err(Error::io(
                        format!("mmap {}", full.display()),
                        std::io::Error::last_os_error(),
                    ));
                }
                Handle::Map(Mapping { ptr, len })
            }
        } else {
            Handle::File(file)
        };
        Ok(h)
    }
}

struct LocalWriter {
    file: std::io::BufWriter<File>,
    path: PathBuf,
    written: u64,
    durable: bool,
}
impl StorageWrite for LocalWriter {
    fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        io_ctx!(self.file.write_all(buf), "write {}", self.path.display())?;
        self.written += buf.len() as u64;
        METRICS.bytes_written_total.add(buf.len() as u64);
        Ok(())
    }
    fn finish(mut self: Box<Self>) -> Result<u64> {
        io_ctx!(self.file.flush(), "flush {}", self.path.display())?;
        if self.durable {
            io_ctx!(self.file.get_ref().sync_all(), "fsync {}", self.path.display())?;
        }
        Ok(self.written)
    }
}

struct LocalFile {
    handle: Arc<Handle>,
    path: String,
}
impl LocalFile {
    fn read(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        let path = &self.path;
        let mut buf = vec![0u8; len];
        match &*self.handle {
            Handle::File(f) => {
                use std::os::unix::fs::FileExt;
                f.read_exact_at(&mut buf, offset).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::UnexpectedEof {
                        Error::corrupt(format!("{path}: read past end ({offset}+{len})"))
                    } else {
                        Error::io(format!("read {path}"), e)
                    }
                })?;
            }
            Handle::Map(m) => {
                let end = (offset as usize).checked_add(len).filter(|e| *e <= m.len);
                let Some(_) = end else {
                    return Err(Error::corrupt(format!("{path}: read past end ({offset}+{len})")));
                };
                if len > 0 {
                    // SAFETY: [offset, offset+len) проверен на принадлежность отображению длиной m.len;
                    // отображение живо, пока жив Arc<Handle>.
                    let src = unsafe { std::slice::from_raw_parts((m.ptr as *const u8).add(offset as usize), len) };
                    buf.copy_from_slice(src);
                }
            }
        }
        METRICS.bytes_read_total.add(len as u64);
        Ok(buf)
    }
}
impl ReadAt for LocalFile {
    fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.read(offset, len)
    }
}

impl Storage for LocalFs {
    fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        LocalFile {
            handle: self.handle(path)?,
            path: path.to_string(),
        }
        .read(offset, len)
    }
    /// Собственный дескриптор (или отображение) для читателя сегмента: закрывается вместе с читателем,
    /// в общую карту дескрипторов не попадает.
    fn open_read(&self, path: &str) -> Result<Option<Arc<dyn ReadAt>>> {
        // отображение файла в память дорого создавать (сотни микросекунд на большой файл) — оно общее и
        // кэшируется; обычный дескриптор дёшев и у каждого читателя свой
        let handle = if self.mmap {
            self.handle(path)?
        } else {
            Arc::new(self.open_handle(path)?)
        };
        Ok(Some(Arc::new(LocalFile {
            handle,
            path: path.to_string(),
        })))
    }
    /// Файлы, которые читаются целиком (CURRENT, манифесты, карты удалений), могут быть заменены переименованием —
    /// в том числе другим процессом. Поэтому они читаются свежим открытием, мимо кэша дескрипторов:
    /// кэшируются только неизменяемые сегменты, которые читаются через `read_at`.
    fn read_all(&self, path: &str) -> Result<Vec<u8>> {
        let full = self.full(path)?;
        match std::fs::read(&full) {
            Ok(b) => {
                METRICS.bytes_read_total.add(b.len() as u64);
                Ok(b)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(Error::NotFound(format!("file {path}"))),
            Err(e) => Err(Error::io(format!("read {}", full.display()), e)),
        }
    }
    fn size(&self, path: &str) -> Result<u64> {
        let full = self.full(path)?;
        match std::fs::metadata(&full) {
            Ok(m) => Ok(m.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(Error::NotFound(format!("file {path}"))),
            Err(e) => Err(Error::io(format!("stat {}", full.display()), e)),
        }
    }
    fn exists(&self, path: &str) -> Result<bool> {
        Ok(self.full(path)?.exists())
    }
    fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        let full = self.full(path)?;
        if let Some(p) = full.parent() {
            io_ctx!(std::fs::create_dir_all(p), "mkdir {}", p.display())?;
        }
        self.forget(path);
        let file = io_ctx!(File::create(&full), "create {}", full.display())?;
        Ok(Box::new(LocalWriter {
            file: std::io::BufWriter::with_capacity(1 << 20, file),
            path: full,
            written: 0,
            durable: self.durable,
        }))
    }
    fn rename(&self, from: &str, to: &str) -> Result<()> {
        let (f, t) = (self.full(from)?, self.full(to)?);
        if let Some(p) = t.parent() {
            io_ctx!(std::fs::create_dir_all(p), "mkdir {}", p.display())?;
        }
        self.forget(from);
        self.forget(to);
        io_ctx!(std::fs::rename(&f, &t), "rename {} -> {}", f.display(), t.display())?;
        if self.durable {
            if let Some(p) = t.parent() {
                if let Ok(d) = File::open(p) {
                    let _ = d.sync_all();
                }
            }
        }
        Ok(())
    }
    fn delete(&self, path: &str) -> Result<()> {
        self.forget(path);
        let full = self.full(path)?;
        match std::fs::remove_file(&full) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::io(format!("delete {}", full.display()), e)),
        }
    }
    fn lock_exclusive(&self, path: &str) -> Result<Box<dyn std::any::Any + Send + Sync>> {
        use std::os::fd::AsRawFd;
        let full = self.full(path)?;
        if let Some(p) = full.parent() {
            io_ctx!(std::fs::create_dir_all(p), "mkdir {}", p.display())?;
        }
        let f = io_ctx!(
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&full),
            "open lock file {}",
            full.display()
        )?;
        // SAFETY: flock вызывается с валидным открытым дескриптором и не работает с памятью процесса.
        let rc = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(Error::Unavailable(format!(
                "{} is locked by another writer (process or table handle)",
                full.display()
            )));
        }
        Ok(Box::new(f)) // блокировка снимается при закрытии файла
    }
    fn list(&self, dir: &str) -> Result<Vec<String>> {
        let base = self.full(dir)?;
        let mut out = Vec::new();
        let mut stack = vec![base];
        while let Some(d) = stack.pop() {
            let rd = match std::fs::read_dir(&d) {
                Ok(r) => r,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(Error::io(format!("list {}", d.display()), e)),
            };
            for ent in rd {
                let ent = io_ctx!(ent, "list {}", d.display())?;
                let p = ent.path();
                if p.is_dir() {
                    stack.push(p);
                } else if let Ok(rel) = p.strip_prefix(&self.root) {
                    out.push(rel.to_string_lossy().replace('\\', "/"));
                }
            }
        }
        out.sort();
        Ok(out)
    }
}

// ---------------------------------------------------------------- память (тесты, бенчмарки кодеков)

#[derive(Default)]
pub struct MemStorage {
    files: Arc<RwLock<BTreeMap<String, Arc<Vec<u8>>>>>,
}
impl MemStorage {
    pub fn new() -> Self {
        Self::default()
    }
}
struct MemWriter {
    files: Arc<RwLock<BTreeMap<String, Arc<Vec<u8>>>>>,
    path: String,
    buf: Vec<u8>,
}
impl StorageWrite for MemWriter {
    fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        self.buf.extend_from_slice(buf);
        Ok(())
    }
    fn finish(self: Box<Self>) -> Result<u64> {
        let n = self.buf.len() as u64;
        let mut f = self
            .files
            .write()
            .map_err(|_| Error::Unavailable("storage lock poisoned".into()))?;
        f.insert(self.path, Arc::new(self.buf));
        Ok(n)
    }
}
impl MemStorage {
    fn get(&self, path: &str) -> Result<Arc<Vec<u8>>> {
        let f = self
            .files
            .read()
            .map_err(|_| Error::Unavailable("storage lock poisoned".into()))?;
        f.get(path)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("file {path}")))
    }
}
impl Storage for MemStorage {
    fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let f = self.get(path)?;
        let end = (offset as usize).checked_add(len).filter(|e| *e <= f.len());
        match end {
            Some(e) => Ok(f[offset as usize..e].to_vec()),
            None => Err(Error::corrupt(format!("{path}: read past end ({offset}+{len})"))),
        }
    }
    fn size(&self, path: &str) -> Result<u64> {
        Ok(self.get(path)?.len() as u64)
    }
    fn exists(&self, path: &str) -> Result<bool> {
        Ok(self.get(path).is_ok())
    }
    fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        Ok(Box::new(MemWriter {
            files: self.files.clone(),
            path: path.to_string(),
            buf: Vec::new(),
        }))
    }
    fn rename(&self, from: &str, to: &str) -> Result<()> {
        let mut f = self
            .files
            .write()
            .map_err(|_| Error::Unavailable("storage lock poisoned".into()))?;
        let v = f.remove(from).ok_or_else(|| Error::NotFound(format!("file {from}")))?;
        f.insert(to.to_string(), v);
        Ok(())
    }
    fn delete(&self, path: &str) -> Result<()> {
        let mut f = self
            .files
            .write()
            .map_err(|_| Error::Unavailable("storage lock poisoned".into()))?;
        f.remove(path);
        Ok(())
    }
    fn list(&self, dir: &str) -> Result<Vec<String>> {
        let f = self
            .files
            .read()
            .map_err(|_| Error::Unavailable("storage lock poisoned".into()))?;
        let prefix = if dir.is_empty() || dir.ends_with('/') {
            dir.to_string()
        } else {
            format!("{dir}/")
        };
        Ok(f.keys().filter(|k| k.starts_with(&prefix)).cloned().collect())
    }
}

// ---------------------------------------------------------------- сбои (тесты восстановления)

/// Обёртка: после исчерпания «бюджета» байт записи обрывает текущую запись на середине
/// и отказывает во всех следующих изменяющих операциях — имитация падения процесса.
pub struct FaultyStorage {
    inner: Arc<dyn Storage>,
    budget: Arc<AtomicI64>,
    crashed: Arc<AtomicBool>,
    ops: Mutex<u64>,
    /// Сколько чтений ещё пройдёт успешно (отрицательное — без ограничения).
    reads_left: AtomicI64,
    /// Портить каждое N-е чтение (0 — не портить): переворачивается один бит.
    corrupt_every: AtomicI64,
    read_counter: AtomicI64,
    /// Задержка каждого чтения, микросекунды («медленный диск»).
    read_delay_us: AtomicI64,
    /// Вместо «падения» возвращать ошибку «диск полон» и продолжать работать.
    disk_full: AtomicBool,
}
impl FaultyStorage {
    pub fn new(inner: Arc<dyn Storage>, write_budget_bytes: i64) -> Self {
        FaultyStorage {
            inner,
            budget: Arc::new(AtomicI64::new(write_budget_bytes)),
            crashed: Arc::new(AtomicBool::new(false)),
            ops: Mutex::new(0),
            reads_left: AtomicI64::new(-1),
            corrupt_every: AtomicI64::new(0),
            read_counter: AtomicI64::new(0),
            read_delay_us: AtomicI64::new(0),
            disk_full: AtomicBool::new(false),
        }
    }
    pub fn crashed(&self) -> bool {
        self.crashed.load(Ordering::SeqCst)
    }
    /// После `n` успешных чтений каждое следующее возвращает ошибку ввода-вывода (-1 — снять ограничение).
    pub fn fail_reads_after(&self, n: i64) {
        self.reads_left.store(n, Ordering::SeqCst);
    }
    /// Портить каждое `n`-е чтение (0 — выключить).
    pub fn corrupt_every(&self, n: i64) {
        self.corrupt_every.store(n, Ordering::SeqCst);
    }
    pub fn set_read_delay(&self, d: std::time::Duration) {
        self.read_delay_us.store(d.as_micros() as i64, Ordering::SeqCst);
    }
    /// Режим «диск полон»: запись сверх бюджета даёт ошибку ENOSPC, но хранилище остаётся рабочим
    /// (чтение, удаление и запись после освобождения места продолжают работать).
    pub fn set_disk_full_mode(&self, on: bool, budget: i64) {
        self.disk_full.store(on, Ordering::SeqCst);
        self.budget.store(budget, Ordering::SeqCst);
        self.crashed.store(false, Ordering::SeqCst);
    }
    /// Остаток «бюджета» записи (для измерения объёма записи операции).
    pub fn remaining(&self) -> i64 {
        self.budget.load(Ordering::SeqCst)
    }
    fn check(&self, cost: i64) -> Result<()> {
        if let Ok(mut o) = self.ops.lock() {
            *o += 1;
        }
        if self.crashed() || self.budget.fetch_sub(cost, Ordering::SeqCst) < cost {
            self.crashed.store(true, Ordering::SeqCst);
            return Err(Error::Injected("storage crashed".into()));
        }
        Ok(())
    }
}
struct FaultyWriter {
    inner: Option<Box<dyn StorageWrite>>,
    budget: Arc<AtomicI64>,
    crashed: Arc<AtomicBool>,
}
impl StorageWrite for FaultyWriter {
    fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        if self.crashed.load(Ordering::SeqCst) {
            return Err(Error::Injected("storage crashed".into()));
        }
        let left = self.budget.fetch_sub(buf.len() as i64, Ordering::SeqCst);
        let Some(w) = self.inner.as_mut() else {
            return Err(Error::Injected("writer closed".into()));
        };
        if left < buf.len() as i64 {
            // частичная запись и «падение»: данные остаются на диске недописанными
            let keep = left.max(0) as usize;
            let _ = w.write_all(&buf[..keep.min(buf.len())]);
            self.crashed.store(true, Ordering::SeqCst);
            if let Some(w) = self.inner.take() {
                let _ = w.finish();
            }
            return Err(Error::Injected("storage crashed during write".into()));
        }
        w.write_all(buf)
    }
    fn finish(mut self: Box<Self>) -> Result<u64> {
        if self.crashed.load(Ordering::SeqCst) {
            return Err(Error::Injected("storage crashed".into()));
        }
        match self.inner.take() {
            Some(w) => w.finish(),
            None => Err(Error::Injected("writer closed".into())),
        }
    }
}
/// Писатель режима «диск полон»: при нехватке места — ошибка ENOSPC, недописанный файл удаляется.
struct FullWriter {
    inner: Option<Box<dyn StorageWrite>>,
    budget: Arc<AtomicI64>,
    path: String,
    storage: Arc<dyn Storage>,
}
impl StorageWrite for FullWriter {
    fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        if self.budget.fetch_sub(buf.len() as i64, Ordering::SeqCst) < buf.len() as i64 {
            self.budget.fetch_add(buf.len() as i64, Ordering::SeqCst);
            if let Some(w) = self.inner.take() {
                let _ = w.finish();
            }
            let _ = self.storage.delete(&self.path);
            return Err(Error::io(
                format!("write {}", self.path),
                std::io::Error::other("no space left on device (ENOSPC, injected)"),
            ));
        }
        match self.inner.as_mut() {
            Some(w) => w.write_all(buf),
            None => Err(Error::io(
                format!("write {}", self.path),
                std::io::Error::other("no space left on device (ENOSPC, injected)"),
            )),
        }
    }
    fn finish(mut self: Box<Self>) -> Result<u64> {
        match self.inner.take() {
            Some(w) => w.finish(),
            None => Err(Error::io(
                format!("finish {}", self.path),
                std::io::Error::other("no space left on device (ENOSPC, injected)"),
            )),
        }
    }
}

impl Storage for FaultyStorage {
    fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let delay = self.read_delay_us.load(Ordering::Relaxed);
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_micros(delay as u64));
        }
        let left = self.reads_left.load(Ordering::SeqCst);
        if left == 0 {
            return Err(Error::io(
                format!("read {path}"),
                std::io::Error::other("injected read error (EIO)"),
            ));
        }
        if left > 0 {
            self.reads_left.fetch_sub(1, Ordering::SeqCst);
        }
        let mut b = self.inner.read_at(path, offset, len)?;
        let every = self.corrupt_every.load(Ordering::Relaxed);
        if every > 0 && !b.is_empty() && self.read_counter.fetch_add(1, Ordering::Relaxed) % every == every - 1 {
            let i = b.len() / 2;
            b[i] ^= 0x10;
        }
        Ok(b)
    }
    fn size(&self, path: &str) -> Result<u64> {
        self.inner.size(path)
    }
    fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path)
    }
    fn lock_exclusive(&self, path: &str) -> Result<Box<dyn std::any::Any + Send + Sync>> {
        self.inner.lock_exclusive(path)
    }
    fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        if self.disk_full.load(Ordering::SeqCst) {
            let w = self.inner.create(path)?;
            return Ok(Box::new(FullWriter {
                inner: Some(w),
                budget: self.budget.clone(),
                path: path.to_string(),
                storage: self.inner.clone(),
            }));
        }
        self.check(1)?;
        Ok(Box::new(FaultyWriter {
            inner: Some(self.inner.create(path)?),
            budget: self.budget.clone(),
            crashed: self.crashed.clone(),
        }))
    }
    fn rename(&self, from: &str, to: &str) -> Result<()> {
        if !self.disk_full.load(Ordering::SeqCst) {
            self.check(1)?;
        }
        self.inner.rename(from, to)
    }
    fn delete(&self, path: &str) -> Result<()> {
        if !self.disk_full.load(Ordering::SeqCst) {
            self.check(1)?;
        }
        self.inner.delete(path)
    }
    fn list(&self, dir: &str) -> Result<Vec<String>> {
        self.inner.list(dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exercise(s: &dyn Storage) {
        s.put("a/b/x.bin", b"hello world").unwrap();
        assert_eq!(s.read_at("a/b/x.bin", 6, 5).unwrap(), b"world");
        assert_eq!(s.size("a/b/x.bin").unwrap(), 11);
        assert!(matches!(s.read_at("a/b/x.bin", 6, 50), Err(Error::Corrupt(_))));
        assert!(matches!(s.read_at("nope", 0, 1), Err(Error::NotFound(_))));
        s.put_atomic("a/cur", b"1").unwrap();
        s.put_atomic("a/cur", b"22").unwrap();
        assert_eq!(s.read_all("a/cur").unwrap(), b"22");
        assert_eq!(s.list("a").unwrap(), vec!["a/b/x.bin".to_string(), "a/cur".to_string()]);
        s.delete("a/b/x.bin").unwrap();
        s.delete("a/b/x.bin").unwrap(); // повторное удаление — не ошибка
        assert!(!s.exists("a/b/x.bin").unwrap());
        assert_eq!(s.list("zzz").unwrap(), Vec::<String>::new());
    }

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("cdb-st-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn all_backends() {
        exercise(&MemStorage::new());
        for mmap in [false, true] {
            let d = tmp(if mmap { "mmap" } else { "pread" });
            let fs = LocalFs::with_options(&d, mmap, false).unwrap();
            exercise(&fs);
            assert!(fs.read_at("../etc/passwd", 0, 1).is_err());
            fs.put("empty", b"").unwrap();
            assert_eq!(fs.read_all("empty").unwrap(), b"");
            std::fs::remove_dir_all(&d).unwrap();
        }
    }

    #[test]
    fn faulty_storage_crashes_mid_write() {
        let mem = Arc::new(MemStorage::new());
        let f = FaultyStorage::new(mem.clone(), 10);
        f.put("ok", b"12345").unwrap();
        let mut w = f.create("partial").unwrap();
        assert!(w.write_all(b"0123456789").is_err());
        assert!(f.crashed());
        assert!(f.put("later", b"x").is_err());
        assert!(f.rename("ok", "ok2").is_err());
        assert_eq!(mem.read_all("ok").unwrap(), b"12345");
        assert_eq!(mem.read_all("partial").unwrap(), b"012", "недописанный файл остался");
    }
}
