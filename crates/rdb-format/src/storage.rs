//! Storage behind a trait: local disk (pread or mmap), memory (tests), a failure-injecting wrapper.
//! Object storage (S3/GCS) implements the same trait: all operations are range reads,
//! whole-object writes, atomic pointer replacement.
use rdb_common::metrics::METRICS;
use rdb_common::sync::{Arc, Mutex, RwLock, Weak};
use rdb_common::{io_ctx, Error, Result};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

pub trait StorageWrite: Send {
    fn write_all(&mut self, buf: &[u8]) -> Result<()>;
    /// Finish writing (with fsync if the storage is durable); returns the size.
    fn finish(self: Box<Self>) -> Result<u64>;
}

/// A file opened for reading: positional reads without path lookup and without shared locks.
pub trait ReadAt: Send + Sync {
    fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>>;
}

/// Read-only view of a whole immutable file: either a real file mapping (`LocalFs`) or an owned buffer.
/// The bytes stay valid while the `Arc` is alive, even after the path is renamed or deleted.
pub trait Mapped: Send + Sync {
    fn bytes(&self) -> &[u8];
    /// Hint that bytes `off..off + len` will be read soon (a mapping starts reading them in); a no-op by default.
    fn will_need(&self, _off: usize, _len: usize) {}
    /// Whether a part of it could not be read and came as zeros: see [`crate::faults`].
    fn failed(&self) -> bool {
        false
    }
}
impl Mapped for Vec<u8> {
    fn bytes(&self) -> &[u8] {
        self
    }
}

/// Access pattern hint for a file mapping (`madvise`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Advice {
    #[default]
    Random,
    Sequential,
}

/// A file that grows at its end: a journal.
pub trait Append: Send {
    fn write_all(&mut self, buf: &[u8]) -> Result<()>;
    /// What was written so far outlives a loss of power (if the storage is durable).
    fn sync(&mut self) -> Result<()>;
}

pub trait Storage: Send + Sync + 'static {
    /// Creates (overwrites) a file to append to. It is there after a restart, with what was synced of it.
    fn append(&self, path: &str) -> Result<Box<dyn Append>> {
        Err(Error::Unavailable(format!(
            "{path}: this storage has no files to append to"
        )))
    }
    /// What a file holds, written by whom it may be, outlives a loss of power after this (if the storage is durable).
    fn sync(&self, _path: &str) -> Result<()> {
        Ok(())
    }
    /// Open an immutable file for repeated reads. `None` — the storage provides no separate handle,
    /// the reader will call `read_at(path, ..)`.
    fn open_read(&self, _path: &str) -> Result<Option<Arc<dyn ReadAt>>> {
        Ok(None)
    }
    fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>>;
    fn read_all(&self, path: &str) -> Result<Vec<u8>> {
        let n = self.size(path)?;
        self.read_at(path, 0, n as usize)
    }
    /// Map a whole immutable file for zero-copy reads. The default reads the file into an owned buffer
    /// (through `read_all`, so wrappers such as `FaultyStorage` still inject their faults).
    fn map(&self, path: &str) -> Result<Arc<dyn Mapped>> {
        Ok(Arc::new(self.read_all(path)?))
    }
    fn size(&self, path: &str) -> Result<u64>;
    fn exists(&self, path: &str) -> Result<bool>;
    /// Create (overwrite) a file.
    fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>>;
    /// Create (overwrite) a scratch file: read back and deleted by the process that writes it, never reachable
    /// after a restart, so finishing it needs no fsync (on macOS a full flush of the drive cache per file).
    /// The default is [`Storage::create`].
    fn create_scratch(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        self.create(path)
    }
    /// [`Storage::create`] for a file that is small, or comes in large pieces: nothing to speak of is taken to gather
    /// what is written. (A manifest is written where nothing can be refused any more.)
    fn create_small(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        self.create(path)
    }
    /// Atomically rename with replacement.
    fn rename(&self, from: &str, to: &str) -> Result<()>;
    /// Like [`Storage::rename`], without making the new directory entry durable by itself: for files that only
    /// become reachable through a later durable rename in the same directory (the files of a segment, published
    /// by the shard manifest), which syncs the directory for all of them at once.
    fn rename_unsynced(&self, from: &str, to: &str) -> Result<()> {
        self.rename(from, to)
    }
    fn delete(&self, path: &str) -> Result<()>;
    /// All files under a directory prefix (recursively), paths relative to the storage root.
    fn list(&self, dir: &str) -> Result<Vec<String>>;
    /// Removes `dir` with the directories in it, as far as no file is left there.
    fn remove_empty(&self, _dir: &str) {}
    /// Reads the members of packs as files (`pack::PackFs`): segments may be written packed.
    fn packs(&self) -> bool {
        false
    }
    /// The suffixes of the members of the pack of `base`, which [`Storage::list`] does not name.
    fn packed(&self, _base: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// Exclusive lock (lock file): protects the table directory from a second writing process.
    /// The returned object holds the lock until it is dropped. The default is a no-op.
    fn lock_exclusive(&self, _path: &str) -> Result<Box<dyn std::any::Any + Send + Sync>> {
        Ok(Box::new(()))
    }

    /// Write a whole file.
    fn put(&self, path: &str, data: &[u8]) -> Result<()> {
        let mut w = self.create(path)?;
        w.write_all(data)?;
        w.finish()?;
        Ok(())
    }
    /// Atomic write: into a temporary file + rename.
    fn put_atomic(&self, path: &str, data: &[u8]) -> Result<()> {
        let tmp = format!("{path}.tmp");
        self.put(&tmp, data)?;
        self.rename(&tmp, path)
    }
}

// ---------------------------------------------------------------- local disk

struct Mapping {
    ptr: *mut libc::c_void,
    len: usize,
    /// where the handler of unreadable pages finds it
    slot: Option<&'static crate::faults::Slot>,
}
// SAFETY: the mapping is read-only (PROT_READ), the pointer does not change after creation,
// access from different threads is read-only.
unsafe impl Send for Mapping {}
unsafe impl Sync for Mapping {}
impl Mapping {
    /// Map `len` bytes of `file` read-only (`flags`: MAP_SHARED or MAP_PRIVATE); a zero-length file gets an empty
    /// mapping without `mmap`.
    fn new(file: &File, len: usize, flags: libc::c_int, what: &Path) -> Result<Mapping> {
        if len == 0 {
            return Ok(Mapping {
                ptr: std::ptr::null_mut(),
                len: 0,
                slot: None,
            });
        }
        use std::os::fd::AsRawFd;
        // SAFETY: fd is valid for the duration of the call; we map len bytes of an existing file read-only.
        // Segment files are immutable after publication, so the content under the mapping does not change.
        let ptr = unsafe { libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, flags, file.as_raw_fd(), 0) };
        if ptr == libc::MAP_FAILED {
            return Err(Error::io(
                format!("mmap {}", what.display()),
                std::io::Error::last_os_error(),
            ));
        }
        let slot = Some(crate::faults::Slot::take(ptr as usize, len, what));
        Ok(Mapping { ptr, len, slot })
    }
    fn advise(&self, advice: Advice) {
        if self.len == 0 {
            return;
        }
        let a = match advice {
            Advice::Random => libc::MADV_RANDOM,
            Advice::Sequential => libc::MADV_SEQUENTIAL,
        };
        // SAFETY: ptr/len describe a live mapping owned by self; madvise is only a hint and does not
        // change its contents or validity. A failure is ignored.
        unsafe { libc::madvise(self.ptr, self.len, a) };
    }
}
impl Mapped for Mapping {
    fn failed(&self) -> bool {
        self.slot.is_some_and(|s| s.failed())
    }
    fn bytes(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: ptr/len come from a successful PROT_READ mmap that stays mapped until self is dropped;
        // the returned slice borrows self, and the underlying file is never modified in place.
        unsafe { std::slice::from_raw_parts(self.ptr as *const u8, self.len) }
    }
    fn will_need(&self, off: usize, len: usize) {
        let end = off.saturating_add(len).min(self.len);
        if off >= end {
            return;
        }
        // SAFETY: sysconf has no preconditions.
        let page = (unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).max(1) as usize;
        let start = off / page * page;
        // SAFETY: start..end lies inside the live mapping owned by self (start is rounded down to a page
        // boundary of a page-aligned mapping); MADV_WILLNEED is only a hint, a failure is ignored.
        unsafe {
            libc::madvise(
                (self.ptr as *mut u8).add(start) as *mut libc::c_void,
                end - start,
                libc::MADV_WILLNEED,
            )
        };
    }
}
impl Drop for Mapping {
    fn drop(&mut self) {
        if self.len > 0 {
            if let Some(s) = self.slot.take() {
                s.release();
            }
            // SAFETY: ptr/len come from a successful mmap and are not freed anywhere else.
            unsafe { libc::munmap(self.ptr, self.len) };
        }
    }
}

enum Handle {
    File(File),
    Map(Arc<Mapping>),
}

pub struct LocalFs {
    root: PathBuf,
    mmap: bool,
    durable: bool,
    /// Held while a directory is looked for, made and its entry synced: nobody may find a directory there and
    /// rely on it before its entry is durable.
    dirs: Mutex<()>,
    /// Mappings handed out by `map`, shared per path while any `Arc` is alive.
    maps: Mutex<MapCache>,
}

#[derive(Default)]
struct MapCache {
    live: HashMap<String, Weak<Mapping>>,
    /// Counts the changes of files: what was opened before one is not kept after it.
    forgotten: u64,
    /// Size at which dead entries are pruned next.
    prune_at: usize,
}

/// What is gathered of a file before it is written.
const GATHER: usize = 1 << 20;

impl LocalFs {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        Self::with_options(root, false, true)
    }
    /// `mmap` — read through a file mapping; `durable` — fsync when finishing a write and on rename.
    pub fn with_options(root: impl Into<PathBuf>, mmap: bool, durable: bool) -> Result<Self> {
        let root = root.into();
        rdb_common::dirs::make(&root, durable, Some(0o700))
            .map_err(|e| Error::io(format!("create data dir {}", root.display()), e))?;
        Ok(LocalFs {
            root,
            mmap,
            durable,
            dirs: Mutex::new(()),
            maps: Mutex::new(MapCache::default()),
        })
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    fn create_with(&self, path: &str, durable: bool, gather: usize) -> Result<Box<dyn StorageWrite>> {
        let full = self.full(path)?;
        self.make_dir_of(&full)?;
        self.forget(path);
        let file = io_ctx!(File::create(&full), "create {}", full.display())?;
        Ok(Box::new(LocalWriter {
            file: std::io::BufWriter::with_capacity(gather, file),
            path: full,
            written: 0,
            durable,
            done: false,
        }))
    }
    fn full(&self, path: &str) -> Result<PathBuf> {
        if path.split('/').any(|c| c == "..") || path.starts_with('/') {
            return Err(Error::invalid(format!("path escapes storage root: {path}")));
        }
        Ok(self.root.join(path))
    }
    /// Makes the directory `file` is in, with those above it, and their entries durable: an fsync of the file, or
    /// of its directory, need not cover them.
    fn make_dir_of(&self, file: &Path) -> Result<()> {
        let dir = file.parent().unwrap_or(&self.root);
        let _one = self.dirs.lock().unwrap_or_else(|p| p.into_inner());
        io_ctx!(
            rdb_common::dirs::make(dir, self.durable, None),
            "mkdir {}",
            dir.display()
        )
    }
    fn forget(&self, path: &str) {
        if let Ok(mut m) = self.maps.lock() {
            m.live.remove(path);
            m.forgotten += 1;
        }
    }
    /// Forgets the mappings of `paths` before they change, and after it those of who opened a file in between.
    fn changing<R>(&self, paths: &[&str], change: impl FnOnce() -> R) -> R {
        paths.iter().for_each(|p| self.forget(p));
        let r = change();
        paths.iter().for_each(|p| self.forget(p));
        r
    }

    /// `Storage::map` with an access pattern hint. The hint is applied when the mapping is created; a mapping
    /// already shared for this path is returned as is.
    pub fn map_with(&self, path: &str, advice: Advice) -> Result<Arc<dyn Mapped>> {
        Ok(self.mapping(path, advice)?)
    }

    fn mapping(&self, path: &str, advice: Advice) -> Result<Arc<Mapping>> {
        let lock = || {
            self.maps
                .lock()
                .map_err(|_| Error::Unavailable("map cache lock poisoned".into()))
        };
        let forgotten = {
            let c = lock()?;
            if let Some(m) = c.live.get(path).and_then(Weak::upgrade) {
                return Ok(m);
            }
            c.forgotten
        };
        // created outside the lock: mmap of a large file is slow
        let full = self.full(path)?;
        let file = self.open_file(path)?;
        let len = io_ctx!(file.metadata(), "stat {}", full.display())?.len();
        let len = usize::try_from(len).map_err(|_| Error::corrupt(format!("{path}: too large to map ({len})")))?;
        let m = Arc::new(Mapping::new(&file, len, libc::MAP_SHARED, &full)?);
        m.advise(advice);
        let mut c = lock()?;
        if let Some(other) = c.live.get(path).and_then(Weak::upgrade) {
            return Ok(other); // a concurrent caller won; ours is unmapped on drop
        }
        if c.forgotten != forgotten {
            return Ok(m); // (of a file that may have been replaced since: for this caller alone)
        }
        c.live.insert(path.to_string(), Arc::downgrade(&m));
        if c.live.len() >= c.prune_at {
            c.live.retain(|_, w| w.strong_count() > 0);
            c.prune_at = (c.live.len() * 2).max(64);
        }
        Ok(m)
    }
    fn open_file(&self, path: &str) -> Result<File> {
        let full = self.full(path)?;
        File::open(&full).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                Error::NotFound(format!("file {path}"))
            } else {
                Error::io(format!("open {}", full.display()), e)
            }
        })
    }
}

struct LocalWriter {
    file: std::io::BufWriter<File>,
    path: PathBuf,
    written: u64,
    durable: bool,
    done: bool,
}
/// A file that was not finished is of no use to anyone, and takes the room the next attempt needs.
impl Drop for LocalWriter {
    fn drop(&mut self) {
        if !self.done {
            let _ = std::fs::remove_file(&self.path);
        }
    }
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
        self.done = true;
        Ok(self.written)
    }
}

struct LocalAppend {
    file: File,
    path: PathBuf,
    durable: bool,
}
impl Append for LocalAppend {
    fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        io_ctx!(self.file.write_all(buf), "write {}", self.path.display())?;
        METRICS.bytes_written_total.add(buf.len() as u64);
        Ok(())
    }
    fn sync(&mut self) -> Result<()> {
        if self.durable {
            io_ctx!(self.file.sync_data(), "fsync {}", self.path.display())?;
        }
        Ok(())
    }
}

/// Makes the entries of a directory durable, where the filesystem can.
fn sync_dir(p: &Path) -> Result<()> {
    io_ctx!(rdb_common::dirs::sync(p), "fsync dir {}", p.display())
}

struct LocalFile {
    handle: Handle,
    path: String,
}
impl LocalFile {
    fn read(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        let path = &self.path;
        let mut buf = vec![0u8; len];
        match &self.handle {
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
                let Some(end) = end else {
                    return Err(Error::corrupt(format!("{path}: read past end ({offset}+{len})")));
                };
                buf.copy_from_slice(&m.bytes()[offset as usize..end]);
                if m.failed() {
                    return Err(Error::corrupt(format!(
                        "{path}: a part of it cannot be read from the disk"
                    )));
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
    fn sync(&self, path: &str) -> Result<()> {
        if !self.durable {
            return Ok(());
        }
        let full = self.full(path)?;
        let file = io_ctx!(File::open(&full), "open {}", full.display())?;
        io_ctx!(file.sync_all(), "fsync {}", full.display())
    }
    fn append(&self, path: &str) -> Result<Box<dyn Append>> {
        let full = self.full(path)?;
        self.make_dir_of(&full)?;
        self.forget(path);
        let file = io_ctx!(File::create(&full), "create {}", full.display())?;
        if self.durable {
            sync_dir(full.parent().unwrap_or(&self.root))?;
        }
        Ok(Box::new(LocalAppend {
            file,
            path: full,
            durable: self.durable,
        }))
    }
    /// Through a descriptor for this read alone: one kept per path would stay open as long as the server runs.
    /// Whoever reads a file many times has its own ([`Storage::open_read`]).
    fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        LocalFile {
            handle: Handle::File(self.open_file(path)?),
            path: path.to_string(),
        }
        .read(offset, len)
    }
    /// Own descriptor for the segment reader, closed together with the reader; a mapping is shared while anyone
    /// has it, as creating one is expensive (hundreds of microseconds for a large file).
    fn open_read(&self, path: &str) -> Result<Option<Arc<dyn ReadAt>>> {
        let handle = if self.mmap {
            Handle::Map(self.mapping(path, Advice::Random)?)
        } else {
            Handle::File(self.open_file(path)?)
        };
        Ok(Some(Arc::new(LocalFile {
            handle,
            path: path.to_string(),
        })))
    }
    /// Files read whole (CURRENT, manifests, deletion maps) may be replaced by rename —
    /// including by another process: a fresh open reads the file of that moment.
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
    /// A real read-only mapping (independent of the `mmap` read mode), `MADV_RANDOM`; see `map_with`.
    fn map(&self, path: &str) -> Result<Arc<dyn Mapped>> {
        self.map_with(path, Advice::Random)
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
        // (a disk that cannot be read is not one without the file)
        let p = self.full(path)?;
        io_ctx!(p.try_exists(), "look for {}", p.display())
    }
    fn create(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        self.create_with(path, self.durable, GATHER)
    }
    fn create_scratch(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        self.create_with(path, false, GATHER)
    }
    fn create_small(&self, path: &str) -> Result<Box<dyn StorageWrite>> {
        self.create_with(path, self.durable, 4 << 10)
    }
    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.rename_unsynced(from, to)?;
        if let Some(p) = self.full(to)?.parent().filter(|_| self.durable) {
            sync_dir(p)?;
        }
        Ok(())
    }
    fn rename_unsynced(&self, from: &str, to: &str) -> Result<()> {
        let (f, t) = (self.full(from)?, self.full(to)?);
        self.make_dir_of(&t)?;
        let done = self.changing(&[from, to], || std::fs::rename(&f, &t));
        io_ctx!(done, "rename {} -> {}", f.display(), t.display())
    }
    fn delete(&self, path: &str) -> Result<()> {
        let full = self.full(path)?;
        match self.changing(&[path], || std::fs::remove_file(&full)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::io(format!("delete {}", full.display()), e)),
        }
    }
    fn remove_empty(&self, dir: &str) {
        fn all(dir: &Path) {
            for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                if e.file_type().is_ok_and(|t| t.is_dir()) {
                    all(&e.path());
                }
            }
            // (one that has something in it stays)
            let _ = std::fs::remove_dir(dir);
        }
        if let Some(full) = self.full(dir).ok().filter(|_| !dir.is_empty()) {
            // (not while one of them is being made: see `make_dir_of`)
            let _one = self.dirs.lock().unwrap_or_else(|p| p.into_inner());
            all(&full);
        }
    }
    fn lock_exclusive(&self, path: &str) -> Result<Box<dyn std::any::Any + Send + Sync>> {
        use std::os::fd::AsRawFd;
        let full = self.full(path)?;
        self.make_dir_of(&full)?;
        let f = io_ctx!(
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&full),
            "open lock file {}",
            full.display()
        )?;
        // SAFETY: flock is called with a valid open descriptor and does not touch process memory.
        while unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            let e = std::io::Error::last_os_error();
            match e.kind() {
                std::io::ErrorKind::Interrupted => {}
                std::io::ErrorKind::WouldBlock => {
                    return Err(Error::Unavailable(format!(
                        "{} is locked by another writer (process or table handle)",
                        full.display()
                    )))
                }
                // (a filesystem without locks is not one that somebody else uses)
                _ => return Err(Error::io(format!("lock {}", full.display()), e)),
            }
        }
        Ok(Box::new(f)) // the lock is released when the file is closed
    }
    fn list(&self, dir: &str) -> Result<Vec<String>> {
        let base = self.full(dir)?;
        let mut out = Vec::new();
        // (with the real directories links led to on the way there)
        let mut stack = vec![(base, Arc::new(Vec::<PathBuf>::new()))];
        while let Some((d, linked)) = stack.pop() {
            let rd = match std::fs::read_dir(&d) {
                Ok(r) => r,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(Error::io(format!("list {}", d.display()), e)),
            };
            for ent in rd {
                let ent = io_ctx!(ent, "list {}", d.display())?;
                let p = ent.path();
                // (the entry's type comes with the directory listing; a stat per file only for a link)
                let (link, dir) = match ent.file_type() {
                    Ok(t) if !t.is_symlink() => (false, t.is_dir()),
                    _ => (true, p.is_dir()),
                };
                let mut linked = linked.clone();
                if link && dir {
                    let real = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
                    let to = real(&p);
                    // (a link to a directory this one is in, or was reached through, would never end)
                    if real(&d).starts_with(&to) || linked.contains(&to) {
                        continue;
                    }
                    Arc::make_mut(&mut linked).push(to);
                }
                if dir {
                    stack.push((p, linked));
                } else if let Ok(rel) = p.strip_prefix(&self.root) {
                    out.push(rel.to_string_lossy().replace('\\', "/"));
                }
            }
        }
        out.sort();
        Ok(out)
    }
}

// ---------------------------------------------------------------- memory (tests, codec benchmarks)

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
struct MemAppend {
    files: Arc<RwLock<BTreeMap<String, Arc<Vec<u8>>>>>,
    path: String,
}
impl Append for MemAppend {
    fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        let mut f = self
            .files
            .write()
            .map_err(|_| Error::Unavailable("storage lock poisoned".into()))?;
        // (a deleted file goes on taking what is written, as an open one of a disk does)
        if let Some(b) = f.get_mut(&self.path) {
            Arc::make_mut(b).extend_from_slice(buf);
        }
        Ok(())
    }
    fn sync(&mut self) -> Result<()> {
        Ok(())
    }
}
impl Storage for MemStorage {
    fn append(&self, path: &str) -> Result<Box<dyn Append>> {
        self.put(path, b"")?;
        Ok(Box::new(MemAppend {
            files: self.files.clone(),
            path: path.to_string(),
        }))
    }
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

// ---------------------------------------------------------------- failures (recovery tests)

/// Wrapper: once the write "budget" of bytes is exhausted, it cuts the current write in the middle
/// and refuses all subsequent mutating operations — simulating a process crash.
pub struct FaultyStorage {
    inner: Arc<dyn Storage>,
    budget: Arc<AtomicI64>,
    crashed: Arc<AtomicBool>,
    ops: Mutex<u64>,
    /// How many reads will still succeed (negative — unlimited).
    reads_left: AtomicI64,
    /// Corrupt every N-th read (0 — do not corrupt): one bit is flipped.
    corrupt_every: AtomicI64,
    read_counter: AtomicI64,
    /// Delay of each read, microseconds ("slow disk").
    read_delay_us: AtomicI64,
    /// Instead of a "crash", return a "disk full" error and keep working.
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
    /// After `n` successful reads every following one returns an I/O error (-1 — remove the limit).
    pub fn fail_reads_after(&self, n: i64) {
        self.reads_left.store(n, Ordering::SeqCst);
    }
    /// Reads counted so far while corruption injection is on (lets a test measure reads per operation).
    pub fn reads_counted(&self) -> i64 {
        self.read_counter.load(Ordering::Relaxed)
    }
    /// Corrupt every `n`-th read (0 — turn off).
    pub fn corrupt_every(&self, n: i64) {
        self.corrupt_every.store(n, Ordering::SeqCst);
    }
    pub fn set_read_delay(&self, d: std::time::Duration) {
        self.read_delay_us.store(d.as_micros() as i64, Ordering::SeqCst);
    }
    /// "Disk full" mode: writing beyond the budget gives an ENOSPC error, but the storage stays usable
    /// (reads, deletes and writes after space is freed keep working).
    pub fn set_disk_full_mode(&self, on: bool, budget: i64) {
        self.disk_full.store(on, Ordering::SeqCst);
        self.budget.store(budget, Ordering::SeqCst);
        self.crashed.store(false, Ordering::SeqCst);
    }
    /// Remainder of the write "budget" (for measuring the write volume of an operation).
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
/// An append of a [`FaultyStorage`]: beyond the budget it stops in the middle of a write.
struct FaultyAppend {
    inner: Box<dyn Append>,
    budget: Arc<AtomicI64>,
    crashed: Arc<AtomicBool>,
    /// A full disk refuses what has no room, and goes on.
    full: bool,
}
impl Append for FaultyAppend {
    fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        let refused = || Error::Injected("storage crashed or full".into());
        if self.crashed.load(Ordering::SeqCst) {
            return Err(refused());
        }
        let n = buf.len() as i64;
        let left = self.budget.fetch_sub(n, Ordering::SeqCst);
        if left < n {
            let fits = left.max(0);
            match self.full {
                // (what was written of it has its room)
                true => drop(self.budget.fetch_add(n - fits, Ordering::SeqCst)),
                false => self.crashed.store(true, Ordering::SeqCst),
            }
            self.inner.write_all(&buf[..fits as usize])?;
            return Err(refused());
        }
        self.inner.write_all(buf)
    }
    fn sync(&mut self) -> Result<()> {
        if self.crashed.load(Ordering::SeqCst) {
            return Err(Error::Injected("storage crashed".into()));
        }
        self.inner.sync()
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
            // partial write and "crash": data stays on disk incompletely written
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
/// "Disk full" mode writer: on lack of space — ENOSPC error, the partially written file is deleted.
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
    fn sync(&self, path: &str) -> Result<()> {
        self.inner.sync(path)
    }
    fn append(&self, path: &str) -> Result<Box<dyn Append>> {
        if !self.disk_full.load(Ordering::SeqCst) {
            self.check(1)?;
        }
        Ok(Box::new(FaultyAppend {
            inner: self.inner.append(path)?,
            budget: self.budget.clone(),
            crashed: self.crashed.clone(),
            full: self.disk_full.load(Ordering::SeqCst),
        }))
    }
    fn read_at(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let delay = self.read_delay_us.load(Ordering::Relaxed);
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_micros(delay as u64));
        }
        // (many read at a time: the last one that is left is for one of them)
        let one_less = |n: i64| (n > 0).then_some(n - 1);
        let left = self.reads_left.try_update(Ordering::SeqCst, Ordering::SeqCst, one_less);
        if left == Err(0) {
            return Err(Error::io(
                format!("read {path}"),
                std::io::Error::other("injected read error (EIO)"),
            ));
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
    fn remove_empty(&self, dir: &str) {
        self.inner.remove_empty(dir)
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
        s.delete("a/b/x.bin").unwrap(); // repeated delete is not an error
        assert!(!s.exists("a/b/x.bin").unwrap());
        assert_eq!(s.list("zzz").unwrap(), Vec::<String>::new());
    }

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("rdb-st-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    /// A page of a mapped file that the disk does not give is zeros and a mark, not the end of the process.
    #[test]
    #[cfg_attr(miri, ignore = "Miri maps no files")]
    fn a_page_that_cannot_be_read_is_reported() {
        let d = tmp("bus");
        let page = 1 << 16;
        for mmap in [false, true] {
            let fs = LocalFs::with_options(&d, mmap, false).unwrap();
            fs.put("a/good", &vec![7u8; 2 * page]).unwrap();
            fs.put("a/bad", &vec![7u8; 4 * page]).unwrap();
            let (good, bad) = (fs.map("a/good").unwrap(), fs.map("a/bad").unwrap());
            let reader = fs.open_read("a/bad").unwrap().unwrap();
            assert_eq!(reader.read_at(0, 3).unwrap(), [7; 3]);
            let cut = File::options().write(true).open(d.join("a/bad")).unwrap();
            cut.set_len(page as u64).unwrap();
            let before = crate::faults::count();
            assert_eq!((bad.bytes()[page - 1], good.bytes()[page]), (7, 7));
            assert!(!crate::faults::files().contains(&d.join("a/bad")));
            assert_eq!(bad.bytes()[3 * page], 0);
            assert!(crate::faults::count() > before);
            let failed = crate::faults::files();
            assert!(failed.contains(&d.join("a/bad")) && !failed.contains(&d.join("a/good")));
            if mmap {
                // (a page this mapping still has is as it was)
                let r = reader.read_at(2 * page as u64, 10);
                assert!(r.is_err() || r.unwrap() == [7; 10]);
            }
            assert_eq!(good.bytes()[page], 7);
            drop((bad, reader, fs));
            assert!(!crate::faults::files().contains(&d.join("a/bad")));
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Files read by path are not kept open.
    #[test]
    fn reading_by_path_leaves_no_descriptor() {
        let d = tmp("open");
        for mmap in [false, true] {
            let fs = LocalFs::with_options(&d, mmap, false).unwrap();
            fs.put("f", b"0123456789").unwrap();
            assert_eq!(fs.read_at("f", 2, 3).unwrap(), b"234");
            let open = || {
                (0..1024).any(|fd| {
                    // SAFETY: a zeroed stat is a valid value to be filled in; a number that is no descriptor is an error.
                    let mut st: libc::stat = unsafe { std::mem::zeroed() };
                    // SAFETY: as above.
                    let ok = unsafe { libc::fstat(fd, &mut st) } == 0;
                    let same = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(d.join("f")).unwrap());
                    ok && st.st_ino as u64 == same
                })
            };
            assert!(!open());
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A new directory is there with its entry, or not at all.
    #[test]
    #[cfg_attr(miri, ignore = "Miri syncs no directories")]
    fn new_directories_are_made_for_every_kind_of_write() {
        let d = tmp("dirs");
        let fs = LocalFs::new(&d).unwrap();
        fs.put("a/b/c/f", b"1").unwrap();
        fs.rename("a/b/c/f", "d/e/f").unwrap();
        fs.rename_unsynced("d/e/f", "g/h/f").unwrap();
        fs.append("i/j/f").unwrap();
        assert_eq!(fs.read_all("g/h/f").unwrap(), b"1");
        // a directory that cannot be made: nothing is left of those above it that were new
        fs.put("file", b"1").unwrap();
        assert!(fs.put("file/x/f", b"1").is_err());
        assert!(!d.join("file/x").exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn an_unfinished_file_is_removed() {
        let d = tmp("unfinished");
        let fs = LocalFs::with_options(&d, false, false).unwrap();
        let mut w = fs.create("x/f").unwrap();
        w.write_all(&[1; 10]).unwrap();
        drop(w);
        assert!(!fs.exists("x/f").unwrap());
        fs.put("x/f", b"whole").unwrap();
        assert_eq!(fs.size("x/f").unwrap(), 5);
        let _ = std::fs::remove_dir_all(&d);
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

    /// A scratch file of a durable local storage reads back as written (it is only not fsynced).
    #[test]
    #[cfg_attr(miri, ignore = "Miri syncs no directories")]
    fn scratch_files_read_back() {
        let d = tmp("scratch");
        let fs = LocalFs::new(&d).unwrap();
        let mem = MemStorage::new();
        for s in [&fs as &dyn Storage, &mem] {
            let mut w = s.create_scratch("x/run.tmp").unwrap();
            w.write_all(b"abc").unwrap();
            w.write_all(b"def").unwrap();
            assert_eq!(w.finish().unwrap(), 6);
            assert_eq!(s.read_all("x/run.tmp").unwrap(), b"abcdef");
            s.delete("x/run.tmp").unwrap();
            assert!(!s.exists("x/run.tmp").unwrap());
        }
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri maps no files")]
    fn map_equals_read_all() {
        let data: Vec<u8> = (0..100_000u32).map(|i| (i * 31 % 251) as u8).collect();
        let mem = MemStorage::new();
        mem.put("f", &data).unwrap();
        assert_eq!(mem.map("f").unwrap().bytes(), &data[..]);
        assert!(matches!(mem.map("nope"), Err(Error::NotFound(_))));
        for mmap in [false, true] {
            let d = tmp(if mmap { "map-mmap" } else { "map-pread" });
            let fs = LocalFs::with_options(&d, mmap, false).unwrap();
            fs.put("a/f", &data).unwrap();
            assert_eq!(fs.map("a/f").unwrap().bytes(), &fs.read_all("a/f").unwrap()[..]);
            let seq = fs.map_with("a/f", Advice::Sequential).unwrap();
            assert_eq!(seq.bytes(), &data[..]);
            assert!(matches!(fs.map("a/nope"), Err(Error::NotFound(_))));
            assert!(fs.map("../etc/passwd").is_err());
            fs.put("empty", b"").unwrap();
            assert_eq!(fs.map("empty").unwrap().bytes(), b"");
            assert_eq!(mem.map("f").unwrap().bytes().len(), data.len());
            std::fs::remove_dir_all(&d).unwrap();
        }
        mem.put("empty", b"").unwrap();
        assert_eq!(mem.map("empty").unwrap().bytes(), b"");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri maps no files")]
    fn map_survives_rename_and_delete() {
        let d = tmp("map-survive");
        let fs = LocalFs::with_options(&d, false, false).unwrap();
        fs.put_atomic("seg", b"immutable bytes").unwrap();
        let m = fs.map("seg").unwrap();
        fs.rename("seg", "seg2").unwrap();
        assert_eq!(m.bytes(), b"immutable bytes");
        // the old path is gone; the new path maps the same content
        assert!(fs.map("seg").is_err());
        assert_eq!(fs.map("seg2").unwrap().bytes(), b"immutable bytes");
        fs.delete("seg2").unwrap();
        assert_eq!(m.bytes(), b"immutable bytes");
        // a new file at a path whose mapping was forgotten is mapped afresh
        fs.put("seg2", b"other").unwrap();
        assert_eq!(fs.map("seg2").unwrap().bytes(), b"other");
        assert_eq!(m.bytes(), b"immutable bytes");
        drop(m);
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri maps no files")]
    fn map_is_shared_per_path() {
        let d = tmp("map-shared");
        let fs = LocalFs::with_options(&d, false, false).unwrap();
        fs.put("x", b"0123456789").unwrap();
        let a = fs.map("x").unwrap();
        let b = fs.map_with("x", Advice::Sequential).unwrap();
        assert!(
            std::ptr::eq(a.bytes().as_ptr(), b.bytes().as_ptr()),
            "one mapping per path"
        );
        assert!(Arc::ptr_eq(
            &fs.mapping("x", Advice::Random).unwrap(),
            &fs.mapping("x", Advice::Random).unwrap()
        ));
        drop((a, b));
        // all Arcs dropped: the cache entry is dead and a new mapping is created
        assert!(fs.maps.lock().unwrap().live.get("x").unwrap().upgrade().is_none());
        assert_eq!(fs.map("x").unwrap().bytes(), b"0123456789");
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn faulty_storage_map_injects_faults() {
        let mem = Arc::new(MemStorage::new());
        mem.put("f", b"0123456789").unwrap();
        let f = FaultyStorage::new(mem, 1 << 20);
        assert_eq!(f.map("f").unwrap().bytes(), b"0123456789");
        f.corrupt_every(1);
        assert_ne!(f.map("f").unwrap().bytes(), b"0123456789");
        f.corrupt_every(0);
        f.fail_reads_after(0);
        assert!(matches!(f.map("f"), Err(Error::Io { .. })));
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
        assert_eq!(
            mem.read_all("partial").unwrap(),
            b"012",
            "the partially written file remained"
        );
    }
}
