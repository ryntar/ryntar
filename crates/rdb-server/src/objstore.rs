//! Object storage behind a trait: a local directory, GCS (JSON API; locally — fake-gcs-server) and S3 (`s3.rs`,
//! snapshot repositories only).
//! Failures: timeouts, retries with exponential backoff; errors — `EsError` 503 `storage_exception`.
use crate::error::{EsError, EsResult};
use rdb_common::sync::{Arc, Mutex, RwLock};
use std::collections::HashSet;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub trait ObjectStore: Send + Sync {
    fn put(&self, name: &str, data: &[u8]) -> EsResult<()>;
    fn get(&self, name: &str) -> EsResult<Option<Vec<u8>>>;
    fn list(&self, prefix: &str) -> EsResult<Vec<String>>;
    /// [`ObjectStore::list`] for objects that are written again and again under one name (markers with a heartbeat):
    /// every object that is there the whole time is listed, also when it is replaced meanwhile.
    fn list_replaced(&self, prefix: &str) -> EsResult<Vec<String>> {
        self.list(prefix)
    }
    fn delete(&self, name: &str) -> EsResult<()>;
    fn describe(&self) -> String;
    /// Atomically creates the object only if it does not exist yet; `false` — it already exists (nothing is written).
    /// This is the primitive behind repository-level locks and exclusive snapshot names.
    fn put_if_absent(&self, name: &str, data: &[u8]) -> EsResult<bool>;
    /// Object size without reading it; None — no such object.
    fn head(&self, name: &str) -> EsResult<Option<u64>>;
    /// Streaming object read (size, stream); None — no such object. By default — via `get`.
    fn open(&self, name: &str) -> EsResult<Option<(u64, Box<dyn Read + Send>)>> {
        Ok(self.get(name)?.map(|b| {
            (
                b.len() as u64,
                Box::new(std::io::Cursor::new(b)) as Box<dyn Read + Send>,
            )
        }))
    }
    /// `len` bytes of an object from byte `from` on (the object has them); None — no such object.
    fn open_part(&self, name: &str, from: u64, len: u64) -> EsResult<Option<Box<dyn Read + Send>>> {
        let Some((_, mut r)) = self.open(name)? else {
            return Ok(None);
        };
        std::io::copy(&mut r.by_ref().take(from), &mut std::io::sink()).map_err(|e| unavailable(e.to_string()))?;
        Ok(Some(Box::new(r.take(len))))
    }
    /// What is free where the objects are, if that is known.
    fn free_bytes(&self) -> Option<u64> {
        None
    }
    /// Streaming write of `len` bytes from `r` (a single attempt: the stream cannot be rewound; the caller retries).
    fn put_stream(&self, name: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        // `len` comes from the caller's metadata: never pre-allocate from it unchecked
        let mut b = Vec::with_capacity(len.min(1 << 20) as usize);
        r.read_to_end(&mut b).map_err(|e| unavailable(e.to_string()))?;
        self.put(name, &b)
    }
    /// The objects under a prefix with their sizes, sorted by name.
    fn list_sized(&self, prefix: &str) -> EsResult<Vec<(String, u64)>> {
        let mut out = Vec::new();
        for n in self.list(prefix)? {
            // (an object deleted since the listing is left out)
            if let Some(size) = self.head(&n)? {
                out.push((n, size));
            }
        }
        Ok(out)
    }
    /// Memory one `put_stream` holds (for the memory budget).
    fn buffer_bytes(&self) -> usize {
        64 << 10
    }
    /// The objects under `dir` are deleted for good: where a name is a path, its empty directories go as well.
    fn tidy(&self, _dir: &str) {}
    /// Frees what writers that died left under `dir`, where nobody writes any more.
    fn sweep_under(&self, _dir: &str) {}
    /// Frees what uploads broken off more than `older` ago left in the storage outside of any object; returns how
    /// many there were.
    fn sweep_abandoned(&self, _older: Duration) -> EsResult<u64> {
        Ok(0)
    }
}

/// What a file that is open for reading holds. (Who copies one reads more at once, past it.)
pub(crate) const OPEN_BUFFER: usize = 64 << 10;

/// Longest accepted object name (GCS allows 1024 bytes).
const MAX_NAME: usize = 1024;

fn bad_name(name: &str, why: &str) -> EsError {
    EsError::illegal(format!("invalid object name [{}]: {why}", name.escape_debug()))
}

fn check_component(name: &str, c: &str) -> EsResult<()> {
    if c.is_empty() {
        return Err(bad_name(name, "empty path component"));
    }
    if c == "." || c == ".." {
        return Err(bad_name(name, "relative path component"));
    }
    if c.starts_with(TMP_PREFIX) {
        return Err(bad_name(name, "reserved temporary-file prefix"));
    }
    Ok(())
}

fn check_chars(name: &str) -> EsResult<()> {
    if name.len() > MAX_NAME {
        return Err(bad_name(name, "too long"));
    }
    if name.bytes().any(|b| b < 0x20 || b == 0x7f || b == b'\\') {
        return Err(bad_name(name, "control character or backslash"));
    }
    Ok(())
}

/// The header for `len` bytes from `from` on.
pub(crate) fn part_range(from: u64, len: u64) -> String {
    format!("bytes={from}-{}", from + len.max(1) - 1)
}

/// The single validator of object names for every store: a relative `/`-separated path whose components
/// are non-empty and are not `.`/`..`. Names come from cluster state, manifests and snapshot metadata,
/// i.e. from data that may be forged — nothing reaches the file system or a URL without passing here.
pub fn validate_name(name: &str) -> EsResult<()> {
    check_chars(name)?;
    if name.is_empty() {
        return Err(bad_name(name, "empty"));
    }
    name.split('/').try_for_each(|c| check_component(name, c))
}

/// Listing prefix: complete components obey `validate_name`; the last one may be partial or empty.
pub(crate) fn validate_prefix(prefix: &str) -> EsResult<()> {
    check_chars(prefix)?;
    let (dir, last) = prefix.rsplit_once('/').unwrap_or(("", prefix));
    if !dir.is_empty() || prefix.starts_with('/') {
        dir.split('/').try_for_each(|c| check_component(prefix, c))?;
    }
    if last == ".." {
        return Err(bad_name(prefix, "relative path component"));
    }
    Ok(())
}

/// Stream that counts crc32 and the length of what was read.
pub struct CrcReader<R> {
    pub inner: R,
    pub hasher: crc32fast::Hasher,
    pub len: u64,
}

impl<R: Read> Read for CrcReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        self.len += n as u64;
        Ok(n)
    }
}

/// Statistics for metrics.
#[derive(Default)]
pub struct StoreStats {
    pub puts: AtomicU64,
    pub gets: AtomicU64,
    pub bytes_up: AtomicU64,
    pub bytes_down: AtomicU64,
    pub errors: AtomicU64,
    pub retries: AtomicU64,
    pub healthy: AtomicBool,
}

pub static STATS: rdb_common::sync::LazyLock<StoreStats> = rdb_common::sync::LazyLock::new(|| {
    let s = StoreStats::default();
    s.healthy.store(true, Ordering::Relaxed);
    s
});

fn unavailable(msg: impl Into<String>) -> EsError {
    EsError::new(503, "storage_exception", msg)
}

// ------------------------------------------------------------------ local directory

/// Temporary files live next to their target as `.tmp-<id>`; names with this prefix are reserved and never listed.
const TMP_PREFIX: &str = ".tmp-";

fn io_err(e: std::io::Error) -> EsError {
    unavailable(e.to_string())
}

#[cfg(test)]
thread_local! {
    /// the directories [`FsStore`] has synced on the way to a new one
    static SYNCED: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}

pub struct FsStore {
    root: PathBuf,
    /// fsync the file before the rename and the directory after it: an acknowledged `put` survives power loss.
    durable: bool,
    /// Directories known to exist (and to be durable): saves `mkdir -p` and directory fsyncs on every put.
    dirs: Mutex<HashSet<PathBuf>>,
}

impl FsStore {
    /// Durable store. `RYNTAR_STORE_FSYNC=0` turns fsync off (benchmarks on throwaway data);
    /// unit tests default to non-durable so that the suite does not wait on the disk.
    pub fn new(root: impl Into<PathBuf>) -> EsResult<Self> {
        let durable = !cfg!(test) && std::env::var("RYNTAR_STORE_FSYNC").map_or(true, |v| v != "0" && v != "off");
        Self::with_durability(root, durable)
    }

    pub fn with_durability(root: impl Into<PathBuf>, durable: bool) -> EsResult<Self> {
        let root = root.into();
        rdb_common::dirs::make(&root, durable, None).map_err(io_err)?;
        Ok(FsStore {
            root,
            durable,
            dirs: Mutex::new(HashSet::new()),
        })
    }

    fn path(&self, name: &str) -> EsResult<PathBuf> {
        validate_name(name)?;
        Ok(self.root.join(name))
    }

    /// The file of an object that is there. Links are not followed, neither to the file nor to a directory on the way, as
    /// in a list; what is no file (a pipe would be waited for) is none.
    fn file(&self, name: &str) -> EsResult<Option<std::fs::File>> {
        let p = self.path(name)?;
        let mut how = std::fs::OpenOptions::new();
        how.read(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::custom_flags(&mut how, libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let f = match how.open(&p) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            #[cfg(unix)]
            Err(e) if e.raw_os_error() == Some(libc::ELOOP) => return Ok(None),
            Err(e) => return Err(io_err(e)),
        };
        if !f.metadata().map_err(io_err)?.is_file() {
            return Ok(None);
        }
        let mut dirs = name.split('/').rev().skip(1).collect::<Vec<_>>();
        let mut at = self.root.clone();
        while let Some(d) = dirs.pop() {
            at.push(d);
            if std::fs::symlink_metadata(&at).is_ok_and(|m| m.file_type().is_symlink()) {
                return Ok(None);
            }
        }
        Ok(Some(f))
    }

    /// Creates the directory chain. In durable mode every directory on the way is known to be in its parent after that,
    /// whoever created it: it may be there and not on the disk yet.
    fn ensure_dir(&self, d: &Path) -> std::io::Result<()> {
        if self.dirs.lock().unwrap_or_else(|p| p.into_inner()).contains(d) {
            return Ok(());
        }
        std::fs::create_dir_all(d)?;
        let known = self.dirs.lock().unwrap_or_else(|p| p.into_inner()).clone();
        let way: Vec<&Path> = d
            .ancestors()
            .take_while(|a| *a != self.root && !known.contains(*a))
            .collect();
        for p in way.iter().rev().filter(|_| self.durable).filter_map(|a| a.parent()) {
            #[cfg(test)]
            SYNCED.with(|s| s.borrow_mut().push(p.to_path_buf()));
            rdb_common::dirs::sync(p)?;
        }
        let mut dirs = self.dirs.lock().unwrap_or_else(|p| p.into_inner());
        dirs.extend(way.iter().map(|a| a.to_path_buf()));
        dirs.insert(d.to_path_buf());
        Ok(())
    }

    /// Writes the data into a temp file next to the target (fsynced in durable mode) and returns its path.
    fn write_tmp(
        &self,
        dir: &Path,
        fill: &mut dyn FnMut(&mut std::fs::File) -> std::io::Result<()>,
    ) -> std::io::Result<PathBuf> {
        let tmp = dir.join(format!("{TMP_PREFIX}{}", crate::util::new_id()));
        let res = (|| {
            let mut f = std::fs::File::create(&tmp)?;
            fill(&mut f)?;
            if self.durable {
                f.sync_data()?;
            }
            Ok(())
        })();
        match res {
            Ok(()) => Ok(tmp),
            Err(e) => {
                let _ = std::fs::remove_file(&tmp);
                Err(e)
            }
        }
    }

    /// The whole write protocol: temp file → fsync → `publish` (rename or link) → fsync of the directory.
    /// `publish` returns false when the target already exists and must stay untouched.
    fn write_with(
        &self,
        name: &str,
        fill: &mut dyn FnMut(&mut std::fs::File) -> std::io::Result<()>,
        publish: &dyn Fn(&Path, &Path) -> std::io::Result<bool>,
    ) -> EsResult<bool> {
        let p = self.path(name)?;
        let dir = p.parent().unwrap_or(&self.root).to_path_buf();
        let mut attempt = 0;
        let tmp = loop {
            self.ensure_dir(&dir).map_err(io_err)?;
            match self.write_tmp(&dir, fill) {
                Ok(t) => break t,
                // the directory was removed behind our back (index deletion, `tidy`): forget it, and those on the way to
                // it, and recreate
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && attempt < 5 => {
                    attempt += 1;
                    let mut dirs = self.dirs.lock().unwrap_or_else(|p| p.into_inner());
                    dirs.retain(|d| !dir.starts_with(d));
                }
                Err(e) => return Err(io_err(e)),
            }
        };
        let done = publish(&tmp, &p);
        if !matches!(done, Ok(true)) {
            let _ = std::fs::remove_file(&tmp);
        }
        let done = done.map_err(io_err)?;
        if done && self.durable {
            rdb_common::dirs::sync(&dir).map_err(io_err)?;
        }
        Ok(done)
    }
}

fn publish_rename(tmp: &Path, dst: &Path) -> std::io::Result<bool> {
    std::fs::rename(tmp, dst).map(|()| true)
}

/// `link(2)` fails if the target exists — an atomic create-if-absent that never exposes a partial file.
fn publish_exclusive(tmp: &Path, dst: &Path) -> std::io::Result<bool> {
    match std::fs::hard_link(tmp, dst) {
        Ok(()) => {
            let _ = std::fs::remove_file(tmp);
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e),
    }
}

impl ObjectStore for FsStore {
    fn put(&self, name: &str, data: &[u8]) -> EsResult<()> {
        self.write_with(name, &mut |f| f.write_all(data), &publish_rename)?;
        STATS.puts.fetch_add(1, Ordering::Relaxed);
        STATS.bytes_up.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(())
    }
    fn put_if_absent(&self, name: &str, data: &[u8]) -> EsResult<bool> {
        let created = self.write_with(name, &mut |f| f.write_all(data), &publish_exclusive)?;
        if created {
            STATS.puts.fetch_add(1, Ordering::Relaxed);
            STATS.bytes_up.fetch_add(data.len() as u64, Ordering::Relaxed);
        }
        Ok(created)
    }
    fn head(&self, name: &str) -> EsResult<Option<u64>> {
        match std::fs::symlink_metadata(self.path(name)?) {
            Ok(m) if m.is_file() => Ok(Some(m.len())),
            Ok(_) => Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io_err(e)),
        }
    }
    fn get(&self, name: &str) -> EsResult<Option<Vec<u8>>> {
        let Some(mut f) = self.file(name)? else { return Ok(None) };
        let mut b = Vec::new();
        f.read_to_end(&mut b).map_err(io_err)?;
        STATS.gets.fetch_add(1, Ordering::Relaxed);
        STATS.bytes_down.fetch_add(b.len() as u64, Ordering::Relaxed);
        Ok(Some(b))
    }
    /// Walks only the directory the prefix points into (never the whole root) and never follows symlinks.
    fn list(&self, prefix: &str) -> EsResult<Vec<String>> {
        validate_prefix(prefix)?;
        let (dir, last) = match prefix.rsplit_once('/') {
            Some((d, l)) => (format!("{d}/"), l),
            None => (String::new(), prefix),
        };
        let mut out = Vec::new();
        // (directory, its name relative to the root with a trailing slash, name filter for its direct entries)
        let mut stack = vec![(self.root.join(&dir), dir, last)];
        while let Some((path, rel, filter)) = stack.pop() {
            let rd = match std::fs::read_dir(&path) {
                Ok(rd) => rd,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                    ) =>
                {
                    continue
                }
                Err(e) => return Err(io_err(e)),
            };
            for e in rd {
                let e = e.map_err(io_err)?;
                let Some(name) = e.file_name().to_str().map(String::from) else {
                    continue;
                };
                if !name.starts_with(filter) || name.starts_with(TMP_PREFIX) {
                    continue;
                }
                // `file_type` does not follow symlinks: links are neither listed nor descended into
                // (some file systems do not tell it with the name: it is asked for then, and the file may have gone)
                let ft = match e.file_type() {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    ft => ft.map_err(io_err)?,
                };
                if ft.is_dir() {
                    stack.push((e.path(), format!("{rel}{name}/"), ""));
                } else if ft.is_file() {
                    out.push(format!("{rel}{name}"));
                }
            }
        }
        out.sort();
        Ok(out)
    }
    /// A file replaced by a rename while the directory is read can be missing in the result (btrfs gives the name a
    /// new place, behind the end that the reader goes to). One pass misses it only if it is replaced during that
    /// pass. A marker is replaced at most three times in a row (a heartbeat, the last one, the description), and
    /// then not for a whole heartbeat, so one of five passes sees it.
    fn list_replaced(&self, prefix: &str) -> EsResult<Vec<String>> {
        let mut all = crate::btree::BTreeSet::new();
        for _ in 0..5 {
            all.extend(self.list(prefix)?);
        }
        Ok(all.into_iter().collect())
    }
    fn delete(&self, name: &str) -> EsResult<()> {
        match std::fs::remove_file(self.path(name)?) {
            // (the objects in the root tell of others, such as a snapshot of its files: after a crash one must not be back
            // without them, which are deleted next)
            Ok(()) if self.durable && !name.contains('/') => rdb_common::dirs::sync(&self.root).map_err(io_err),
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_err(e)),
        }
    }
    fn sweep_under(&self, dir: &str) {
        let Ok(at) = self.path(dir.trim_end_matches('/')) else {
            return;
        };
        let mut stack = vec![at];
        while let Some(dir) = stack.pop() {
            for e in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                match e.file_type() {
                    Ok(t) if t.is_dir() => stack.push(e.path()),
                    Ok(t) if t.is_file() && e.file_name().to_string_lossy().starts_with(TMP_PREFIX) => {
                        let _ = std::fs::remove_file(e.path());
                    }
                    _ => {}
                }
            }
        }
    }
    fn tidy(&self, dir: &str) {
        fn empty(d: &Path) {
            for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
                if e.file_type().is_ok_and(|t| t.is_dir()) {
                    empty(&e.path());
                }
            }
            // (one that is not empty stays)
            let _ = std::fs::remove_dir(d);
        }
        if let Ok(d) = self.path(dir.trim_end_matches('/')) {
            empty(&d);
            if !d.exists() {
                self.dirs
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .retain(|k| !k.starts_with(&d));
            }
        }
    }
    fn describe(&self) -> String {
        format!("fs:{}", self.root.display())
    }
    fn open(&self, name: &str) -> EsResult<Option<(u64, Box<dyn Read + Send>)>> {
        let Some(f) = self.file(name)? else { return Ok(None) };
        let len = f.metadata().map_err(io_err)?.len();
        STATS.gets.fetch_add(1, Ordering::Relaxed);
        Ok(Some((len, Box::new(std::io::BufReader::with_capacity(OPEN_BUFFER, f)))))
    }
    fn open_part(&self, name: &str, from: u64, len: u64) -> EsResult<Option<Box<dyn Read + Send>>> {
        use std::io::Seek;
        let Some(mut f) = self.file(name)? else { return Ok(None) };
        f.seek(std::io::SeekFrom::Start(from)).map_err(io_err)?;
        STATS.gets.fetch_add(1, Ordering::Relaxed);
        Ok(Some(Box::new(f.take(len))))
    }
    fn free_bytes(&self) -> Option<u64> {
        crate::obs::space_at(&self.root).map(|s| s.1)
    }
    /// The temporary files of writers that died (a live one touches its file all the time).
    fn sweep_abandoned(&self, older: Duration) -> EsResult<u64> {
        let mut n = 0;
        let mut stack = vec![self.root.clone()];
        while let Some(dir) = stack.pop() {
            let Ok(rd) = std::fs::read_dir(&dir) else { continue };
            for e in rd.flatten() {
                let Ok(ft) = e.file_type() else { continue };
                if ft.is_dir() {
                    stack.push(e.path());
                } else if ft.is_file() && e.file_name().to_string_lossy().starts_with(TMP_PREFIX) {
                    let age = e
                        .metadata()
                        .and_then(|m| m.modified())
                        .ok()
                        .and_then(|t| t.elapsed().ok());
                    if age.is_some_and(|a| a > older) && std::fs::remove_file(e.path()).is_ok() {
                        n += 1;
                    }
                }
            }
        }
        Ok(n)
    }
    fn put_stream(&self, name: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        let mut n = 0;
        self.write_with(
            name,
            &mut |f| {
                n = std::io::copy(r, f)?;
                if n != len {
                    return Err(std::io::Error::other(format!(
                        "short write of {name}: {n} of {len} bytes"
                    )));
                }
                Ok(())
            },
            &publish_rename,
        )?;
        STATS.puts.fetch_add(1, Ordering::Relaxed);
        STATS.bytes_up.fetch_add(n, Ordering::Relaxed);
        Ok(())
    }
}

// ------------------------------------------------------------------ GCS (JSON API)

thread_local! {
    static UNTIL: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) };
}

/// Runs `f`, whose requests are not tried again after `time`: a marker written late may replace that of another
/// server.
pub(crate) fn in_time<T>(time: Duration, f: impl FnOnce() -> T) -> T {
    struct Back(Option<std::time::Instant>);
    impl Drop for Back {
        fn drop(&mut self) {
            UNTIL.with(|u| u.set(self.0));
        }
    }
    let _back = Back(UNTIL.with(|u| u.replace(std::time::Instant::now().checked_add(time))));
    f()
}

/// Whether the time of [`in_time`] is over.
pub(crate) fn too_late() -> bool {
    UNTIL.with(|u| u.get()).is_some_and(|u| std::time::Instant::now() >= u)
}

/// A request with a body of `len` bytes and a short answer. It is given up when it stands still, and within [`in_time`] at
/// the end of that time, however slowly its bytes go. (The limit of the whole request takes the place of `step`, that of a
/// single read or write, so it is that, and a second more for every 64 KB. It is needed: ureq takes the timeouts off a
/// connection it keeps, and a storage that said nothing any more was waited for without end.)
pub(crate) fn ending(r: ureq::Request, step: Duration, len: usize) -> ureq::Request {
    let enough = step.saturating_add(Duration::from_secs(len as u64 >> 16));
    let left = UNTIL
        .with(|u| u.get())
        .map(|end| end.saturating_duration_since(std::time::Instant::now()));
    r.timeout(left.map_or(enough, |l| l.min(enough)).max(Duration::from_millis(1)))
}

/// Whether nothing but the timeouts of a single read ends a request. They hold on a new connection only (see
/// [`ending`]): an object, whose size nobody knows, is read over one.
pub(crate) fn has_no_end() -> bool {
    UNTIL.with(|u| u.get()).is_none()
}

/// The time before the end of a token in which another one is asked for.
const RENEW: Duration = Duration::from_secs(60);

/// Outcome of an attempt: retry (network, 429, 5xx) or not.
enum Fail {
    Retry(String),
    Fatal(String),
    /// 401: the token is not valid (any more)
    Token(String),
}

impl From<ureq::Error> for Fail {
    fn from(e: ureq::Error) -> Self {
        match e {
            ureq::Error::Status(401, resp) => {
                Fail::Token(format!("HTTP 401: {}", resp.into_string().unwrap_or_default()))
            }
            ureq::Error::Status(code, resp) if !matches!(code, 408 | 429) && code < 500 => {
                Fail::Fatal(format!("HTTP {code}: {}", resp.into_string().unwrap_or_default()))
            }
            other => Fail::Retry(other.to_string()),
        }
    }
}

/// Whether the store did not take who asks.
fn refused(why: &str) -> bool {
    why.starts_with("HTTP 401") || why.starts_with("HTTP 403")
}

fn json_body(r: ureq::Response) -> Result<serde_json::Value, Fail> {
    let s = r.into_string().map_err(|e| Fail::Retry(e.to_string()))?;
    crate::jsonin::from_str(&s).map_err(|e| Fail::Retry(e.to_string()))
}

pub struct GcsStore {
    base: String,
    /// where tokens come from
    metadata: String,
    bucket: String,
    prefix: String,
    agent: ureq::Agent,
    /// for objects that are read, see [`has_no_end`]
    fresh: ureq::Agent,
    /// a storage that says nothing for so long has gone
    step: Duration,
    token: Mutex<Option<(String, Instant)>>,
    emulator: bool,
    attempts: u32,
    bucket_ok: AtomicBool,
    /// The storage of the node, whose state it tells: a repository of snapshots says nothing of that.
    of_node: bool,
}

fn enc(s: &str) -> String {
    let mut o = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            o.push(b as char);
        } else {
            o.push_str(&format!("%{b:02X}"));
        }
    }
    o
}

/// The longest single read or write of a connection.
const GCS_STEP: Duration = Duration::from_secs(30);

/// The only origin that ever receives the service-account token.
const GOOGLE_HOST: &str = "storage.googleapis.com";

/// A parsed GCS endpoint: `scheme://host[:port]`, nothing else.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    /// Normalized origin: lower-case scheme and host, the port only when given.
    pub origin: String,
    /// The real Google endpoint (https, exact host, default port).
    pub google: bool,
}

/// Strict endpoint parser: `http(s)://host[:port]` with an optional trailing slash. Credentials, paths, queries
/// and fragments are rejected, and the host is compared exactly — no substring matching anywhere.
pub fn parse_endpoint(s: &str) -> EsResult<Endpoint> {
    parse_endpoint_of("gcs", s)
}

/// [`parse_endpoint`] for a storage service `kind` (`gcs`, `s3`), which errors name.
pub fn parse_endpoint_of(kind: &str, s: &str) -> EsResult<Endpoint> {
    let bad = |why: &str| EsError::illegal(format!("invalid {kind} endpoint [{}]: {why}", s.escape_debug()));
    let (scheme, rest) = s
        .split_once("://")
        .ok_or_else(|| bad("expected http(s)://host[:port]"))?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return Err(bad("scheme must be http or https"));
    }
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    if authority.is_empty() || authority.contains(['/', '?', '#', '@', '\\']) {
        return Err(bad("only scheme://host[:port] is allowed"));
    }
    let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
        let (h, tail) = v6.split_once(']').ok_or_else(|| bad("unterminated IPv6 literal"))?;
        if h.is_empty() || !h.bytes().all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.') {
            return Err(bad("invalid IPv6 literal"));
        }
        let port = match tail {
            "" => None,
            t => Some(t.strip_prefix(':').ok_or_else(|| bad("invalid port"))?),
        };
        (format!("[{}]", h.to_ascii_lowercase()), port)
    } else {
        let (h, p) = match authority.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        };
        let ok = !h.is_empty()
            && !h.starts_with(['.', '-'])
            && !h.ends_with(['.', '-'])
            && !h.contains("..")
            && h.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-');
        if !ok {
            return Err(bad("invalid host"));
        }
        (h.to_ascii_lowercase(), p)
    };
    let port = match port {
        Some(p) => Some(
            p.parse::<u16>()
                .ok()
                .filter(|n| *n != 0)
                .ok_or_else(|| bad("invalid port"))?,
        ),
        None => None,
    };
    let google_host = host == GOOGLE_HOST;
    if google_host && (scheme != "https" || port.is_some_and(|p| p != 443)) {
        return Err(bad("the Google endpoint must be https://storage.googleapis.com"));
    }
    // (the port of the scheme says nothing: the addresses are compared)
    let usual = if scheme == "https" { 443 } else { 80 };
    let origin = match port.filter(|p| *p != usual) {
        Some(p) if !google_host => format!("{scheme}://{host}:{p}"),
        _ => format!("{scheme}://{host}"),
    };
    Ok(Endpoint {
        origin,
        google: google_host,
    })
}

fn valid_bucket(b: &str) -> bool {
    (3..=222).contains(&b.len())
        && b.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"-_.".contains(&c))
        && b.as_bytes()[0].is_ascii_alphanumeric()
        && b.as_bytes()[b.len() - 1].is_ascii_alphanumeric()
}

impl GcsStore {
    /// `base` — `https://storage.googleapis.com` or an emulator address (`http://fake-gcs:4443`).
    /// The token is attached only when `base` is exactly the Google endpoint.
    pub fn new(base: &str, bucket: &str, prefix: &str) -> EsResult<Self> {
        let ep = parse_endpoint(base)?;
        if !valid_bucket(bucket) {
            return Err(EsError::illegal(format!(
                "invalid gcs bucket name [{}]",
                bucket.escape_debug()
            )));
        }
        let prefix = prefix.trim_matches('/');
        if !prefix.is_empty() {
            validate_name(prefix)?;
        }
        let client = || {
            ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(2))
                .timeout_read(GCS_STEP)
                .timeout_write(GCS_STEP)
        };
        let emulator = !ep.google;
        let s = GcsStore {
            base: ep.origin,
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            agent: client().max_idle_connections_per_host(16).build(),
            fresh: client().max_idle_connections(0).build(),
            step: GCS_STEP,
            token: Mutex::new(None),
            metadata: "http://metadata.google.internal".into(),
            emulator,
            attempts: 6,
            bucket_ok: AtomicBool::new(!emulator),
            of_node: false,
        };
        Ok(s)
    }

    /// The client an object is read with.
    fn for_objects(&self) -> &ureq::Agent {
        if has_no_end() {
            &self.fresh
        } else {
            &self.agent
        }
    }

    /// For the emulator the bucket is created explicitly and lazily (the emulator may come up later than the nodes); 409 — already exists.
    fn ensure_bucket(&self) {
        if self.bucket_ok.load(Ordering::Relaxed) {
            return;
        }
        match ending(
            self.agent.post(&format!("{}/storage/v1/b?project=local", self.base)),
            self.step,
            0,
        )
        .send_string(&format!("{{\"name\":\"{}\"}}", self.bucket))
        {
            Ok(_) | Err(ureq::Error::Status(409, _)) => self.bucket_ok.store(true, Ordering::Relaxed),
            Err(_) => {}
        }
    }

    fn full(&self, name: &str) -> String {
        if self.prefix.is_empty() {
            name.to_string()
        } else {
            format!("{}/{name}", self.prefix)
        }
    }

    /// Token: the file GCS_TOKEN_FILE, GCS_TOKEN or the GKE metadata server (Workload Identity). Not needed for the emulator.
    ///
    /// Without a token nothing is sent: the storage would refuse it for good, where the metadata server may be back soon.
    fn auth(&self, r: ureq::Request) -> Result<ureq::Request, Fail> {
        if self.emulator {
            return Ok(r);
        }
        let with = |k: &str| r.clone().set("Authorization", &format!("Bearer {k}"));
        let now = Instant::now();
        let held = self.token.lock().unwrap_or_else(|p| p.into_inner()).clone();
        // (a new one is asked for in the last minutes of the old one, which serves until it is there)
        if let Some((k, _)) = held.as_ref().filter(|(_, exp)| now + RENEW < *exp) {
            return Ok(with(k));
        }
        match self.new_token() {
            Ok((k, keep)) => {
                let r = with(&k);
                *self.token.lock().unwrap_or_else(|p| p.into_inner()) = Some((k, now + keep));
                Ok(r)
            }
            Err(e) => match held.filter(|(_, exp)| now < *exp) {
                Some((k, _)) => Ok(with(&k)),
                None => Err(Fail::Retry(format!("no access token: {e}"))),
            },
        }
    }

    fn is_healthy(&self, now: bool) {
        if self.of_node {
            STATS.healthy.store(now, Ordering::Relaxed);
        }
    }

    /// A token and how long it holds.
    fn new_token(&self) -> Result<(String, Duration), String> {
        const KEEP: u64 = 1800;
        // (a token of Google lives an hour: only a file that something renews keeps the storage open)
        let set = |k: &str| Some(std::env::var(k).ok()?.trim().to_string()).filter(|v| !v.is_empty());
        if let Some(f) = set("GCS_TOKEN_FILE") {
            return token_of(&f).map(|k| (k, Duration::from_secs(300)));
        }
        if let Some(k) = set("GCS_TOKEN") {
            return token_in(&k, "GCS_TOKEN").map(|k| (k, Duration::from_secs(KEEP)));
        }
        let url = format!(
            "{}/computeMetadata/v1/instance/service-accounts/default/token",
            self.metadata
        );
        let r = self
            .agent
            .get(&url)
            .timeout(Duration::from_secs(10))
            .set("Metadata-Flavor", "Google")
            .call();
        let v = json_body(r.map_err(|e| e.to_string())?).map_err(|e| match e {
            Fail::Retry(m) | Fail::Fatal(m) | Fail::Token(m) => m,
        })?;
        // (the server gives out a token of its own cache, which may end soon)
        let left = v["expires_in"].as_u64().unwrap_or(KEEP).min(KEEP);
        let token = v["access_token"].as_str().ok_or("the metadata server gave none")?;
        let token = token_in(token, "the answer of the metadata server")?;
        Ok((token, Duration::from_secs(left)))
    }

    /// Retries: network errors, 429 and 5xx; backoff 100 ms × 2^n (up to 3.2 s).
    fn retry<T>(&self, what: &'static str, mut f: impl FnMut() -> Result<T, Fail>) -> EsResult<T> {
        let mut last = String::new();
        let mut renewed = false;
        let t0 = std::time::Instant::now();
        let mut done = 0;
        for n in 0..self.attempts {
            done = n + 1;
            self.ensure_bucket();
            match f() {
                Ok(v) => {
                    self.is_healthy(true);
                    crate::obs::count("storage_ops_total", &[("op", what), ("result", "ok")], 1);
                    crate::obs::observe("storage_op_seconds", &[("op", what)], t0.elapsed());
                    return Ok(v);
                }
                // (once, with a new token)
                Err(Fail::Token(m)) if !renewed => {
                    renewed = true;
                    *self.token.lock().unwrap_or_else(|p| p.into_inner()) = None;
                    last = m;
                }
                Err(Fail::Fatal(m) | Fail::Token(m)) => {
                    // (a key that is no longer good stands in the way of everything; other refusals are about one object)
                    if refused(&m) {
                        self.is_healthy(false);
                    }
                    STATS.errors.fetch_add(1, Ordering::Relaxed);
                    crate::obs::count("storage_ops_total", &[("op", what), ("result", "error")], 1);
                    return Err(unavailable(format!("{what}: {m}")));
                }
                Err(Fail::Retry(e)) => {
                    last = e;
                    STATS.retries.fetch_add(1, Ordering::Relaxed);
                    crate::obs::count("storage_retries_total", &[("op", what)], 1);
                    if done == self.attempts || too_late() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(100 << n.min(5)));
                    if too_late() {
                        break;
                    }
                }
            }
        }
        STATS.errors.fetch_add(1, Ordering::Relaxed);
        self.is_healthy(false);
        crate::obs::count("storage_ops_total", &[("op", what), ("result", "unavailable")], 1);
        Err(unavailable(format!(
            "{what}: object storage unavailable after {done} attempts: {last}"
        )))
    }
}

fn token_of(file: &str) -> Result<String, String> {
    let text = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    token_in(&text, file)
}

/// The token in `text`, which `from` has given. What cannot be in a header is refused here: the client would put the whole
/// line, with the token, into its error.
fn token_in(text: &str, from: &str) -> Result<String, String> {
    match text.trim() {
        "" => Err(format!("{from} is empty")),
        k if !k.bytes().all(|b| b.is_ascii_graphic()) => Err(format!(
            "{from} is no token: one is of letters, digits and signs, without blanks"
        )),
        k => Ok(k.to_string()),
    }
}

impl ObjectStore for GcsStore {
    fn put(&self, name: &str, data: &[u8]) -> EsResult<()> {
        validate_name(name)?;
        let url = format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=media&name={}",
            self.base,
            self.bucket,
            enc(&self.full(name))
        );
        self.retry("put", || {
            ending(self.auth(self.agent.post(&url))?, self.step, data.len())
                .set("Content-Type", "application/octet-stream")
                .send_bytes(data)
                .map_err(Fail::from)
        })?;
        STATS.puts.fetch_add(1, Ordering::Relaxed);
        STATS.bytes_up.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(())
    }
    /// `ifGenerationMatch=0`: the upload succeeds only if no live object has this name (412 otherwise).
    /// A multipart upload (metadata, then the bytes): fake-gcs-server ignores the condition on a media upload
    /// and overwrites the object, GCS honours it on both.
    fn put_if_absent(&self, name: &str, data: &[u8]) -> EsResult<bool> {
        validate_name(name)?;
        let url = format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=multipart&ifGenerationMatch=0",
            self.base, self.bucket
        );
        let (ctype, body) = gcs_multipart(&self.full(name), data);
        let mut calls = 0u32;
        let created = self.retry("put", || {
            calls += 1;
            match ending(self.auth(self.agent.post(&url))?, self.step, body.len())
                .set("Content-Type", &ctype)
                .send_bytes(&body)
            {
                Ok(_) => Ok(true),
                Err(ureq::Error::Status(412, _)) => Ok(false),
                Err(e) => Err(Fail::from(e)),
            }
        })?;
        if created {
            STATS.puts.fetch_add(1, Ordering::Relaxed);
            STATS.bytes_up.fetch_add(data.len() as u64, Ordering::Relaxed);
            return Ok(true);
        }
        // A retried upload whose first attempt was applied but whose response was lost also ends in 412:
        // the object is ours if it holds exactly what we sent.
        Ok(calls > 1 && self.get(name)?.as_deref() == Some(data))
    }
    fn head(&self, name: &str) -> EsResult<Option<u64>> {
        validate_name(name)?;
        let url = format!(
            "{}/storage/v1/b/{}/o/{}?fields=size",
            self.base,
            self.bucket,
            enc(&self.full(name))
        );
        self.retry("head", || {
            match ending(self.auth(self.agent.get(&url))?, self.step, 0).call() {
                Err(ureq::Error::Status(404, _)) => Ok(None),
                Ok(resp) => {
                    let v = json_body(resp)?;
                    let size = v["size"]
                        .as_str()
                        .and_then(|s| s.parse::<u64>().ok())
                        .or_else(|| v["size"].as_u64());
                    size.map(Some)
                        .ok_or_else(|| Fail::Fatal("object metadata without size".into()))
                }
                Err(e) => Err(Fail::from(e)),
            }
        })
    }
    fn open(&self, name: &str) -> EsResult<Option<(u64, Box<dyn Read + Send>)>> {
        validate_name(name)?;
        let url = format!(
            "{}/storage/v1/b/{}/o/{}?alt=media",
            self.base,
            self.bucket,
            enc(&self.full(name))
        );
        let r = self.retry("get", || match self.auth(self.for_objects().get(&url))?.call() {
            Err(ureq::Error::Status(404, _)) => Ok(None),
            Ok(resp) => {
                let len = resp
                    .header("content-length")
                    .and_then(|v| v.parse::<u64>().ok())
                    .ok_or_else(|| Fail::Retry("no Content-Length in the answer".into()))?;
                Ok(Some((len, Box::new(resp.into_reader()) as Box<dyn Read + Send>)))
            }
            Err(e) => Err(Fail::from(e)),
        })?;
        if r.is_some() {
            STATS.gets.fetch_add(1, Ordering::Relaxed);
        }
        Ok(r)
    }
    fn open_part(&self, name: &str, from: u64, len: u64) -> EsResult<Option<Box<dyn Read + Send>>> {
        validate_name(name)?;
        let (base, bucket) = (&self.base, &self.bucket);
        let url = format!("{base}/storage/v1/b/{bucket}/o/{}?alt=media", enc(&self.full(name)));
        let range = part_range(from, len);
        let get = || self.auth(self.for_objects().get(&url)).map(|r| r.set("Range", &range));
        let r = self.retry("get", || match get()?.call() {
            Err(ureq::Error::Status(404, _)) => Ok(None),
            Ok(resp) if resp.status() == 206 => {
                Ok(Some(Box::new(resp.into_reader().take(len)) as Box<dyn Read + Send>))
            }
            Ok(_) => Err(Fail::Retry("the range was ignored".into())),
            Err(e) => Err(Fail::from(e)),
        })?;
        STATS.gets.fetch_add(u64::from(r.is_some()), Ordering::Relaxed);
        Ok(r)
    }
    fn put_stream(&self, name: &str, r: &mut dyn Read, len: u64) -> EsResult<()> {
        validate_name(name)?;
        let url = format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=media&name={}",
            self.base,
            self.bucket,
            enc(&self.full(name))
        );
        self.ensure_bucket();
        let t0 = Instant::now();
        let send = |to: ureq::Request| {
            ending(to, self.step, len as usize)
                .set("Content-Type", "application/octet-stream")
                .set("Content-Length", &len.to_string())
                .send(r)
                .map_err(Fail::from)
        };
        match self.auth(self.agent.post(&url)).and_then(send) {
            Ok(_) => {
                crate::obs::count("storage_ops_total", &[("op", "put"), ("result", "ok")], 1);
                crate::obs::observe("storage_op_seconds", &[("op", "put")], t0.elapsed());
                STATS.puts.fetch_add(1, Ordering::Relaxed);
                STATS.bytes_up.fetch_add(len, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                crate::obs::count("storage_ops_total", &[("op", "put"), ("result", "error")], 1);
                if matches!(e, Fail::Token(_)) {
                    *self.token.lock().unwrap_or_else(|p| p.into_inner()) = None;
                }
                let gone = matches!(e, Fail::Retry(_));
                let (Fail::Retry(e) | Fail::Fatal(e) | Fail::Token(e)) = e;
                if gone || refused(&e) {
                    STATS.healthy.store(false, Ordering::Relaxed);
                }
                Err(unavailable(format!("put {name}: {e}")))
            }
        }
    }
    fn get(&self, name: &str) -> EsResult<Option<Vec<u8>>> {
        validate_name(name)?;
        let url = format!(
            "{}/storage/v1/b/{}/o/{}?alt=media",
            self.base,
            self.bucket,
            enc(&self.full(name))
        );
        let r = self.retry("get", || match self.auth(self.for_objects().get(&url))?.call() {
            Err(ureq::Error::Status(404, _)) => Ok(None),
            Ok(resp) => {
                let mut b = Vec::new();
                resp.into_reader()
                    .read_to_end(&mut b)
                    .map_err(|e| Fail::Retry(e.to_string()))?;
                Ok(Some(b))
            }
            Err(e) => Err(Fail::from(e)),
        })?;
        if let Some(b) = &r {
            STATS.gets.fetch_add(1, Ordering::Relaxed);
            STATS.bytes_down.fetch_add(b.len() as u64, Ordering::Relaxed);
        }
        Ok(r)
    }
    fn list(&self, prefix: &str) -> EsResult<Vec<String>> {
        Ok(self.list_sized(prefix)?.into_iter().map(|x| x.0).collect())
    }
    /// The listing has the sizes: no request per object.
    fn list_sized(&self, prefix: &str) -> EsResult<Vec<(String, u64)>> {
        validate_prefix(prefix)?;
        let mut out = Vec::new();
        const PAGE: usize = 1000;
        enum Page {
            Token(String),
            /// fake-gcs-server ends a full page without a nextPageToken (the rest of the listing would be
            /// lost): the next page starts after the last name
            After(String),
        }
        let mut token: Option<Page> = None;
        loop {
            let mut url = format!(
                "{}/storage/v1/b/{}/o?prefix={}&maxResults={PAGE}",
                self.base,
                self.bucket,
                enc(&self.full(prefix))
            );
            match &token {
                Some(Page::Token(t)) => url.push_str(&format!("&pageToken={}", enc(t))),
                Some(Page::After(last)) => url.push_str(&format!("&startOffset={}", enc(&format!("{last}\0")))),
                None => {}
            }
            let v: serde_json::Value = self.retry("list", || {
                json_body(ending(self.auth(self.agent.get(&url))?, self.step, 0).call()?)
            })?;
            let items = v["items"].as_array().map_or(&[][..], |a| a.as_slice());
            let last = items.last().and_then(|it| it["name"].as_str()).map(String::from);
            for it in items {
                if let Some(n) = it["name"].as_str() {
                    let n = if self.prefix.is_empty() {
                        n
                    } else {
                        n.strip_prefix(&format!("{}/", self.prefix)).unwrap_or(n)
                    };
                    let size = it["size"]
                        .as_str()
                        .and_then(|s| s.parse::<u64>().ok())
                        .or_else(|| it["size"].as_u64())
                        .ok_or_else(|| unavailable(format!("list {prefix}: object without size")))?;
                    out.push((n.to_string(), size));
                }
            }
            if matches!((&token, v["nextPageToken"].as_str()), (Some(Page::Token(had)), Some(new)) if had == new) {
                return Err(unavailable(format!("list {prefix}: the same page again")));
            }
            token = match (v["nextPageToken"].as_str(), last) {
                (Some(t), _) => Some(Page::Token(t.to_string())),
                (None, Some(l)) if self.emulator && items.len() >= PAGE => Some(Page::After(l)),
                _ => None,
            };
            if token.is_none() {
                break;
            }
        }
        out.sort();
        Ok(out)
    }
    fn delete(&self, name: &str) -> EsResult<()> {
        validate_name(name)?;
        let url = format!("{}/storage/v1/b/{}/o/{}", self.base, self.bucket, enc(&self.full(name)));
        self.retry("delete", || {
            match ending(self.auth(self.agent.delete(&url))?, self.step, 0).call() {
                Ok(_) | Err(ureq::Error::Status(404, _)) => Ok(()),
                Err(e) => Err(Fail::from(e)),
            }
        })
    }
    fn describe(&self) -> String {
        format!("gcs:{}/{}/{}", self.base, self.bucket, self.prefix)
    }
}

/// The body of a GCS multipart upload of `data` as the object `name`, with its content type.
fn gcs_multipart(name: &str, data: &[u8]) -> (String, Vec<u8>) {
    // a boundary that the bytes do not contain
    let mut b = format!("ryntar-{}", crate::util::uuid());
    while data.windows(b.len()).any(|w| w == b.as_bytes()) {
        b = format!("ryntar-{}", crate::util::uuid());
    }
    let mut body = format!(
        "--{b}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{}\r\n--{b}\r\nContent-Type: application/octet-stream\r\n\r\n",
        serde_json::json!({ "name": name })
    )
    .into_bytes();
    body.extend_from_slice(data);
    body.extend_from_slice(format!("\r\n--{b}--\r\n").as_bytes());
    (format!("multipart/related; boundary={b}"), body)
}

/// Emulator endpoint from the operator's environment (`STORAGE_EMULATOR_HOST`, with or without a scheme).
fn env_emulator() -> Option<String> {
    std::env::var("STORAGE_EMULATOR_HOST")
        .ok()
        .filter(|h| !h.is_empty())
        .map(|h| if h.contains("://") { h } else { format!("http://{h}") })
}

/// The node's own storage by URL: `file:///path`, `gcs://bucket/prefix?endpoint=http://host:4443`.
/// The URL comes from the operator (flags / environment), so the endpoint is trusted — and remembered,
/// so that snapshot repositories may use the same emulator without extra configuration.
pub fn open(url: &str) -> EsResult<Arc<dyn ObjectStore>> {
    if let Some(p) = url.strip_prefix("file://") {
        return Ok(Arc::new(FsStore::new(p)?));
    }
    if let Some(rest) = url.strip_prefix("gcs://") {
        let (path, q) = rest.split_once('?').unwrap_or((rest, ""));
        let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
        let endpoint = q
            .split('&')
            .find_map(|kv| kv.strip_prefix("endpoint="))
            .filter(|e| !e.is_empty())
            .map(String::from)
            .or_else(env_emulator)
            .unwrap_or_else(|| format!("https://{GOOGLE_HOST}"));
        let ep = parse_endpoint(&endpoint)?;
        if !ep.google {
            let mut t = TRUSTED_ENDPOINTS.lock().unwrap_or_else(|p| p.into_inner());
            if !t.contains(&ep.origin) {
                t.push(ep.origin.clone());
            }
        }
        let mut s = GcsStore::new(&ep.origin, bucket, prefix)?;
        s.of_node = true;
        return Ok(Arc::new(s));
    }
    Err(EsError::illegal(format!("unsupported object store url [{url}]")))
}

// ------------------------------------------------------------------ snapshot repository policy

/// Where client-registered snapshot repositories may point (the `path.repo` idea of Elasticsearch):
/// a repository definition arrives over the REST API, so without an allowlist it would let any client
/// read and write arbitrary directories or make the node talk (with its token) to arbitrary hosts.
#[derive(Debug, Clone, Default)]
pub struct RepoPolicy {
    /// Roots under which `fs` repositories may live. Empty — `fs` repositories are rejected.
    pub path_repo: Vec<PathBuf>,
    /// Origins of GCS emulators allowed in repository settings, besides the real Google endpoint.
    pub gcs_endpoints: Vec<String>,
    /// Origins of S3-compatible services allowed in repository settings, besides those of AWS and the endpoints
    /// of the configured clients.
    pub s3_endpoints: Vec<String>,
}

static POLICY: RwLock<Option<RepoPolicy>> = RwLock::new(None);
/// Emulator endpoints the operator already uses for the node's own storage.
static TRUSTED_ENDPOINTS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn repo_err(msg: impl Into<String>) -> EsError {
    EsError::new(500, "repository_exception", msg)
}

fn build_policy(path_repo: &[String], gcs_endpoints: &[String], s3_endpoints: &[String]) -> EsResult<RepoPolicy> {
    let mut p = RepoPolicy::default();
    for r in path_repo.iter().map(|r| r.trim()).filter(|r| !r.is_empty()) {
        let r = Path::new(r);
        if !r.is_absolute() {
            return Err(EsError::illegal(format!(
                "path.repo entry [{}] must be an absolute path",
                r.display()
            )));
        }
        p.path_repo
            .push(canonical(r).map_err(|e| EsError::illegal(format!("path.repo entry [{}]: {e}", r.display())))?);
    }
    for e in gcs_endpoints.iter().map(|e| e.trim()).filter(|e| !e.is_empty()) {
        p.gcs_endpoints.push(parse_endpoint(e)?.origin);
    }
    for e in s3_endpoints.iter().map(|e| e.trim()).filter(|e| !e.is_empty()) {
        p.s3_endpoints.push(s3_endpoint(e)?.origin);
    }
    Ok(p)
}

/// Sets the repository policy; called once at startup from the server flags (`--path-repo`, `--gcs-endpoints`,
/// `--s3-endpoints`). Until it is called the policy is read from `RYNTAR_PATH_REPO` / `RYNTAR_GCS_ENDPOINTS` /
/// `RYNTAR_S3_ENDPOINTS` (comma-separated).
pub fn configure_repo_policy(path_repo: &[String], gcs_endpoints: &[String], s3_endpoints: &[String]) -> EsResult<()> {
    let p = build_policy(path_repo, gcs_endpoints, s3_endpoints)?;
    *POLICY.write().unwrap_or_else(|p| p.into_inner()) = Some(p);
    Ok(())
}

/// Back to the policy of the environment.
#[cfg(test)]
pub fn forget_repo_policy() {
    *POLICY.write().unwrap_or_else(|p| p.into_inner()) = None;
}

fn env_list(key: &str) -> Vec<String> {
    std::env::var(key)
        .map(|v| v.split(',').map(String::from).collect())
        .unwrap_or_default()
}

fn repo_policy() -> RepoPolicy {
    if let Some(p) = POLICY.read().unwrap_or_else(|p| p.into_inner()).as_ref() {
        return p.clone();
    }
    // invalid environment entries are dropped one by one: a typo must not open the policy up
    let mut p = RepoPolicy::default();
    for r in env_list("RYNTAR_PATH_REPO") {
        if let Ok(mut one) = build_policy(&[r], &[], &[]) {
            p.path_repo.append(&mut one.path_repo);
        }
    }
    for e in env_list("RYNTAR_GCS_ENDPOINTS") {
        if let Ok(mut one) = build_policy(&[], &[e], &[]) {
            p.gcs_endpoints.append(&mut one.gcs_endpoints);
        }
    }
    for e in env_list("RYNTAR_S3_ENDPOINTS") {
        if let Ok(mut one) = build_policy(&[], &[], &[e]) {
            p.s3_endpoints.append(&mut one.s3_endpoints);
        }
    }
    p
}

/// Canonical form of a path whose tail may not exist yet: the deepest existing ancestor is resolved
/// (symlinks included), the remaining components are appended as they are. `..` is rejected outright.
fn canonical(p: &Path) -> std::io::Result<PathBuf> {
    if p.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must not contain '..'",
        ));
    }
    let mut tail = Vec::new();
    let mut cur = p;
    loop {
        match std::fs::canonicalize(cur) {
            Ok(mut base) => {
                base.extend(tail.iter().rev());
                return Ok(base);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => match (cur.file_name(), cur.parent()) {
                (Some(name), Some(parent)) => {
                    tail.push(name.to_os_string());
                    cur = parent;
                }
                _ => return Err(e),
            },
            Err(e) => return Err(e),
        }
    }
}

/// A validated repository target.
enum RepoTarget {
    Fs(PathBuf),
    Gcs {
        endpoint: String,
        bucket: String,
        prefix: String,
    },
    S3(Box<crate::s3::Target>),
    #[cfg(test)]
    Test(Arc<dyn ObjectStore>),
}

/// The endpoint of an S3 service; without a scheme it is `https`, as in Elasticsearch.
fn s3_endpoint(e: &str) -> EsResult<Endpoint> {
    if e.contains("://") {
        parse_endpoint_of("s3", e)
    } else {
        parse_endpoint_of("s3", &format!("https://{e}"))
    }
}

/// The region of an endpoint of AWS itself (`Some(None)`: the global endpoint); `None` — another service.
/// The name is compared as a whole: `s3[.dualstack][.region].amazonaws.com[.cn]`, over https.
fn aws_region(origin: &str) -> Option<Option<String>> {
    let host = origin.strip_prefix("https://")?;
    let name = host
        .strip_suffix(".amazonaws.com")
        .or_else(|| host.strip_suffix(".amazonaws.com.cn"))?;
    let mut parts: Vec<&str> = name.split('.').collect();
    if parts.remove(0) != "s3" {
        return None;
    }
    if parts.first() == Some(&"dualstack") {
        parts.remove(0);
    }
    match parts.as_slice() {
        [] => Some(None),
        [r] => Some(Some(r.to_string())),
        _ => None,
    }
}

/// A setting as text: repository settings arrive as JSON strings, numbers or booleans.
fn setting(settings: &serde_json::Value, key: &str) -> Option<String> {
    match &settings[key] {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) if s.is_empty() => None,
        serde_json::Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

fn s3_target(settings: &serde_json::Value, policy: &RepoPolicy) -> EsResult<crate::s3::Target> {
    use crate::s3;
    let get = |k: &str| setting(settings, k);
    let bucket = get("bucket").ok_or_else(|| repo_err("No bucket defined for s3 repository"))?;
    if !valid_bucket(&bucket) || bucket.len() > 63 || bucket.contains("..") {
        return Err(repo_err(format!("invalid bucket name [{}]", bucket.escape_debug())));
    }
    let prefix = get("base_path").unwrap_or_default().trim_matches('/').to_string();
    if !prefix.is_empty() {
        validate_name(&prefix).map_err(|e| repo_err(format!("invalid base_path: {}", e.reason)))?;
    }
    let client = get("client").unwrap_or_else(|| "default".into());
    if client.len() > 64
        || !client
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(repo_err(format!("invalid client name [{}]", client.escape_debug())));
    }
    let conf = s3::client_conf(&client)?;
    if conf.creds.is_none() {
        return Err(repo_err(s3::no_credentials(&client)));
    }
    let own = match &conf.endpoint {
        Some(e) => Some(s3_endpoint(e).map_err(|e| repo_err(e.reason))?.origin),
        None => None,
    };
    let origin = match get("endpoint") {
        Some(e) => {
            let origin = s3_endpoint(&e).map_err(|e| repo_err(e.reason))?.origin;
            if own.as_ref() != Some(&origin) && !policy.s3_endpoints.contains(&origin) && aws_region(&origin).is_none()
            {
                return Err(repo_err(format!(
                    "endpoint [{origin}] is not allowed: only the endpoints of Amazon S3, the endpoint of the client and the endpoints listed in s3.endpoints may be used"
                )));
            }
            Some(origin)
        }
        None => own,
    };
    let region = get("region")
        .or(conf.region)
        .or_else(|| origin.as_deref().and_then(aws_region).flatten())
        .unwrap_or_else(|| "us-east-1".into());
    if region.len() > 64 || !region.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
        return Err(repo_err(format!("invalid region [{}]", region.escape_debug())));
    }
    let origin = origin.unwrap_or_else(|| {
        let cn = if region.starts_with("cn-") { ".cn" } else { "" };
        format!("https://s3.{region}.amazonaws.com{cn}")
    });
    let path_style = match get("path_style_access").as_deref() {
        Some("true") => true,
        Some("false") => false,
        Some(v) => {
            return Err(repo_err(format!(
                "Failed to parse value [{}] as only [true] or [false] are allowed.",
                v.escape_debug()
            )))
        }
        // (a bucket is a host name of AWS only; a name with dots does not match the certificate)
        None => conf
            .path_style
            .unwrap_or_else(|| aws_region(&origin).is_none() || bucket.contains('.')),
    };
    let mut put_headers = Vec::new();
    match get("server_side_encryption").as_deref() {
        None | Some("false") => {}
        Some("true") => put_headers.push(("x-amz-server-side-encryption", "AES256".to_string())),
        Some(v) => {
            return Err(repo_err(format!(
                "Failed to parse value [{}] as only [true] or [false] are allowed.",
                v.escape_debug()
            )))
        }
    }
    if let Some(acl) = get("canned_acl") {
        const ACLS: [&str; 7] = [
            "private",
            "public-read",
            "public-read-write",
            "authenticated-read",
            "log-delivery-write",
            "bucket-owner-read",
            "bucket-owner-full-control",
        ];
        if !ACLS.contains(&acl.as_str()) {
            return Err(repo_err(format!("cannedACL is not valid: [{}]", acl.escape_debug())));
        }
        put_headers.push(("x-amz-acl", acl));
    }
    if let Some(class) = get("storage_class") {
        const CLASSES: [&str; 5] = [
            "STANDARD",
            "REDUCED_REDUNDANCY",
            "STANDARD_IA",
            "ONEZONE_IA",
            "INTELLIGENT_TIERING",
        ];
        let class = class.to_ascii_uppercase();
        if !CLASSES.contains(&class.as_str()) {
            return Err(repo_err(format!(
                "`{}` is not a known S3 Storage Class.",
                class.escape_debug()
            )));
        }
        put_headers.push(("x-amz-storage-class", class));
    }
    let part = match get("buffer_size") {
        None => s3::DEFAULT_PART,
        Some(v) => crate::snapshot::stored_size(&v)
            .map(|n| n as usize)
            .filter(|n| (s3::MIN_PART..=s3::MAX_PART).contains(n))
            .ok_or_else(|| {
                repo_err(format!(
                    "failed to parse value [{}] for setting [buffer_size], must be >= [5mb] and <= [{}mb]",
                    v.escape_debug(),
                    s3::MAX_PART >> 20
                ))
            })?,
    };
    Ok(s3::Target {
        origin,
        region,
        bucket,
        prefix,
        path_style,
        client,
        put_headers,
        part,
        read_timeout: conf.read_timeout.unwrap_or(Duration::from_secs(50)),
        retries: conf.max_retries.unwrap_or(8),
    })
}

/// Stores of the repository type `test`, by `location`.
#[cfg(test)]
pub static TEST_STORES: Mutex<Vec<(String, Arc<dyn ObjectStore>)>> = Mutex::new(Vec::new());

/// The types of repositories there are.
pub const REPO_TYPES: &[&str] = &[
    "fs",
    "gcs",
    "s3",
    #[cfg(test)]
    "test",
];

fn resolve_repo(kind: &str, settings: &serde_json::Value, policy: &RepoPolicy) -> EsResult<RepoTarget> {
    match kind {
        "fs" => {
            let loc = setting(settings, "location");
            let loc = loc
                .as_deref()
                .filter(|l| !l.contains('\0'))
                .ok_or_else(|| repo_err("missing location"))?;
            let denied = || {
                let why = if policy.path_repo.is_empty() {
                    " because this setting is empty"
                } else {
                    ""
                };
                repo_err(format!(
                    "location [{loc}] doesn't match any of the locations specified by path.repo{why}"
                ))
            };
            let first = policy.path_repo.first().ok_or_else(denied)?;
            let raw = Path::new(loc);
            // a relative location is resolved against the first path.repo entry, as in Elasticsearch
            let abs = if raw.is_absolute() {
                raw.to_path_buf()
            } else {
                first.join(raw)
            };
            let real = canonical(&abs).map_err(|_| denied())?;
            if !policy.path_repo.iter().any(|root| real.starts_with(root)) {
                return Err(denied());
            }
            Ok(RepoTarget::Fs(real))
        }
        "gcs" => {
            let bucket = setting(settings, "bucket").ok_or_else(|| repo_err("missing bucket"))?;
            if !valid_bucket(&bucket) {
                return Err(repo_err(format!("invalid bucket name [{}]", bucket.escape_debug())));
            }
            let prefix = setting(settings, "base_path").unwrap_or_default();
            let prefix = prefix.trim_matches('/');
            if !prefix.is_empty() {
                validate_name(prefix).map_err(|e| repo_err(format!("invalid base_path: {}", e.reason)))?;
            }
            let ep = match setting(settings, "endpoint") {
                Some(e) => {
                    let ep = parse_endpoint(&e).map_err(|e| repo_err(e.reason))?;
                    let trusted = ep.google
                        || policy.gcs_endpoints.contains(&ep.origin)
                        || TRUSTED_ENDPOINTS
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .contains(&ep.origin)
                        || env_emulator()
                            .and_then(|h| parse_endpoint(&h).ok())
                            .is_some_and(|h| h == ep);
                    if !trusted {
                        return Err(repo_err(format!(
                            "endpoint [{}] is not allowed: only https://{GOOGLE_HOST} and the endpoints listed in gcs.endpoints may be used",
                            ep.origin
                        )));
                    }
                    ep
                }
                // no endpoint in the settings: the operator's emulator if configured, the real GCS otherwise
                None => parse_endpoint(&env_emulator().unwrap_or_else(|| format!("https://{GOOGLE_HOST}")))
                    .map_err(|e| repo_err(e.reason))?,
            };
            Ok(RepoTarget::Gcs {
                endpoint: ep.origin,
                bucket: bucket.to_string(),
                prefix: prefix.to_string(),
            })
        }
        "s3" => Ok(RepoTarget::S3(Box::new(s3_target(settings, policy)?))),
        #[cfg(test)]
        "test" => TEST_STORES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|(n, _)| settings["location"].as_str() == Some(n))
            .map(|(_, st)| RepoTarget::Test(st.clone()))
            .ok_or_else(|| repo_err("no such test store")),
        other => Err(repo_err(format!("repository type [{other}] does not exist"))),
    }
}

/// Opens a client-registered snapshot repository. The policy is enforced on every open, so a definition
/// that is already in the cluster state cannot bypass it either.
pub fn open_repo(kind: &str, settings: &serde_json::Value) -> EsResult<Arc<dyn ObjectStore>> {
    Ok(match resolve_repo(kind, settings, &repo_policy())? {
        RepoTarget::Fs(p) => Arc::new(FsStore::new(p)?),
        RepoTarget::Gcs {
            endpoint,
            bucket,
            prefix,
        } => Arc::new(GcsStore::new(&endpoint, &bucket, &prefix)?),
        RepoTarget::S3(t) => Arc::new(crate::s3::S3Store::new(*t)),
        #[cfg(test)]
        RepoTarget::Test(st) => st,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!("objst-{tag}-{}", crate::util::new_id()))
    }

    #[test]
    fn the_file_of_a_token_is_read_each_time() {
        let f = tmp("token");
        let name = f.to_str().unwrap();
        assert!(token_of(name).is_err());
        for t in ["one", "two\n"] {
            std::fs::write(&f, t).unwrap();
            assert_eq!(token_of(name).unwrap(), t.trim());
        }
        std::fs::write(&f, "\n").unwrap();
        assert!(token_of(name).is_err());
        let _ = std::fs::remove_file(&f);
    }

    /// A storage that stops answering on a connection it answered on before: every request ends, and is tried again on
    /// another one.
    #[test]
    fn a_storage_that_stands_still_is_not_waited_for() {
        use std::io::{BufRead, Write};
        // each connection answers once and then says nothing: `cut` leaves the first answers unfinished
        let storage = |body: String, cut: usize| {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let at = format!("http://{}", l.local_addr().unwrap());
            rdb_common::thread::spawn(move || {
                let mut open = Vec::new();
                for (n, c) in l.incoming().enumerate() {
                    let mut c = c.unwrap();
                    let lines = std::io::BufReader::new(c.try_clone().unwrap()).lines();
                    let head: Vec<String> = lines
                        .map_while(Result::ok)
                        .take_while(|l| !l.is_empty())
                        .map(|l| l.to_lowercase())
                        .collect();
                    // (S3 goes on where an object broke off)
                    let from = head
                        .iter()
                        .find_map(|l| l.strip_prefix("range: bytes=")?.strip_suffix('-'));
                    let (status, all) = match from {
                        Some(from) => (206, &body[from.parse::<usize>().unwrap()..]),
                        None => (200, &body[..]),
                    };
                    let sent = if n < cut { &all[..all.len() / 2] } else { all };
                    let _ = write!(c, "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n{sent}", all.len());
                    open.push(c);
                }
            });
            at
        };
        let t = Instant::now();
        let step = Duration::from_millis(300);
        let about = r#"{"size": "3"}"#;
        for cut in [0, 1] {
            let mut s = GcsStore::new("https://storage.googleapis.com", "bucket", "").unwrap();
            (s.base, s.emulator, s.step) = (storage(about.into(), cut), true, step);
            s.bucket_ok = AtomicBool::new(true);
            s.fresh = ureq::AgentBuilder::new()
                .timeout_read(step)
                .max_idle_connections(0)
                .build();
            for _ in 0..3 {
                assert_eq!(s.head("a").unwrap(), Some(3));
                assert_eq!(s.get("a").unwrap().as_deref(), Some(about.as_bytes()));
            }
            crate::s3::TEST_CLIENTS.lock().unwrap().push((
                "still".into(),
                crate::s3::ClientConf {
                    creds: Some(crate::s3::Creds::new("a", "b", None)),
                    ..Default::default()
                },
            ));
            let s = crate::s3::S3Store::new(crate::s3::Target {
                origin: storage(about.into(), cut),
                region: "r".into(),
                bucket: "bucket".into(),
                prefix: String::new(),
                path_style: true,
                client: "still".into(),
                put_headers: vec![],
                part: 5 << 20,
                read_timeout: step,
                retries: 3,
            });
            for _ in 0..3 {
                assert_eq!(s.get("a").unwrap().as_deref(), Some(about.as_bytes()));
                s.put("a", b"x").unwrap();
                s.delete("a").unwrap();
            }
        }
        assert!(t.elapsed() < Duration::from_secs(30), "{:?}", t.elapsed());
    }

    /// A metadata server that is away for a moment ends no request, and nothing goes to the storage without a token.
    #[test]
    fn a_token_is_waited_for() {
        use std::io::{BufRead, Write};
        if ["GCS_TOKEN", "GCS_TOKEN_FILE"].iter().any(|k| std::env::var(k).is_ok()) {
            return;
        }
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = format!("http://{}", l.local_addr().unwrap());
        let log = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen = log.clone();
        rdb_common::thread::spawn(move || {
            let mut asked = 0;
            for c in l.incoming() {
                let Ok(mut c) = c else { return };
                let mut lines = std::io::BufReader::new(c.try_clone().unwrap()).lines();
                let first = lines.next().unwrap().unwrap();
                let rest = lines.map_while(Result::ok).take_while(|l| !l.is_empty());
                let token = rest.filter(|l| l.to_lowercase().starts_with("authorization")).last();
                let (status, body) = if first.contains("computeMetadata") {
                    asked += 1;
                    match asked {
                        1 | 2 => ("503 Unavailable", String::new()),
                        n => ("200 OK", format!(r#"{{"access_token": "t{n}", "expires_in": 30}}"#)),
                    }
                } else {
                    seen.lock().unwrap().push(token.unwrap_or_default());
                    ("200 OK", r#"{"size": "3"}"#.to_string())
                };
                let n = body.len();
                let _ = write!(
                    c,
                    "HTTP/1.1 {status}\r\nContent-Length: {n}\r\nConnection: close\r\n\r\n{body}"
                );
            }
        });
        let mut s = GcsStore::new("https://storage.googleapis.com", "bucket", "").unwrap();
        (s.base, s.metadata) = (at.clone(), at);
        assert_eq!(s.head("a").unwrap(), Some(3));
        // (it ends soon: the next request asks for another)
        assert_eq!(s.head("a").unwrap(), Some(3));
        let log = log.lock().unwrap().clone();
        assert!(
            log.len() == 2 && log[0].ends_with("Bearer t3") && log[1].ends_with("Bearer t4"),
            "{log:?}"
        );
        s.metadata = "http://127.0.0.1:1".into();
        assert_eq!(s.head("a").unwrap(), Some(3));
    }

    #[test]
    fn fs_store_roundtrip() {
        let d = tmp("rt");
        let s = FsStore::new(&d).unwrap();
        s.put("a/b/c.bin", b"hello").unwrap();
        s.put("a/x.bin", b"x").unwrap();
        assert_eq!(s.get("a/b/c.bin").unwrap().unwrap(), b"hello");
        assert_eq!(s.get("nope").unwrap(), None);
        assert_eq!(
            s.list("a/").unwrap(),
            vec!["a/b/c.bin".to_string(), "a/x.bin".to_string()]
        );
        s.delete("a/x.bin").unwrap();
        assert_eq!(s.list("a/").unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn durable_put_is_atomic_and_leaves_no_temp_files() {
        let d = tmp("dur");
        let s = FsStore::with_durability(&d, true).unwrap();
        s.put("idx/u/0/wal/000001.bin", b"one").unwrap();
        s.put("idx/u/0/wal/000001.bin", b"two").unwrap();
        s.put_stream("idx/u/0/seg-1.seg", &mut &b"stream"[..], 6).unwrap();
        assert_eq!(s.get("idx/u/0/wal/000001.bin").unwrap().unwrap(), b"two");
        assert_eq!(s.head("idx/u/0/seg-1.seg").unwrap(), Some(6));
        assert_eq!(s.head("idx/u/0").unwrap(), None, "a directory is not an object");
        let on_disk: Vec<_> = std::fs::read_dir(d.join("idx/u/0/wal"))
            .unwrap()
            .flatten()
            .map(|e| e.file_name())
            .collect();
        assert_eq!(on_disk.len(), 1, "{on_disk:?}");
        // the directory is removed behind the store's back (index deletion): the next put recreates it
        std::fs::remove_dir_all(d.join("idx")).unwrap();
        s.put("idx/u/0/wal/000002.bin", b"x").unwrap();
        assert_eq!(s.list("idx/").unwrap(), vec!["idx/u/0/wal/000002.bin".to_string()]);
        let _ = std::fs::remove_dir_all(d);
    }

    /// (a plain `list` fails this on btrfs)
    #[test]
    fn a_replaced_file_is_always_listed() {
        let dir = std::env::temp_dir().join(format!("objstore-replaced-{}", crate::util::new_id()));
        let s = FsStore::new(&dir).unwrap();
        for i in 0..40 {
            s.put(&format!("snap-{i}.json"), b"x").unwrap();
        }
        let stop = AtomicBool::new(false);
        rdb_common::thread::scope(|sc| {
            sc.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    for _ in 0..3 {
                        s.put("snap-7.json", b"y").unwrap();
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            });
            let end = Instant::now() + Duration::from_secs(2);
            let mut short = 0;
            while Instant::now() < end {
                short += usize::from(s.list_replaced("snap-").unwrap().len() != 40);
            }
            stop.store(true, Ordering::Relaxed);
            assert_eq!(short, 0);
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn put_if_absent_creates_exactly_once() {
        let d = tmp("excl");
        let s = Arc::new(FsStore::new(&d).unwrap());
        let wins: usize = rdb_common::thread::scope(|sc| {
            let hs: Vec<_> = (0..8u8)
                .map(|i| {
                    let s = s.clone();
                    sc.spawn(move || s.put_if_absent("lock", &[i]).unwrap() as usize)
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).sum()
        });
        assert_eq!(wins, 1);
        assert_eq!(s.get("lock").unwrap().unwrap().len(), 1);
        assert_eq!(
            s.list("").unwrap(),
            vec!["lock".to_string()],
            "losers leave no temp files"
        );
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn names_cannot_escape_the_root() {
        let d = tmp("esc");
        let s = FsStore::new(d.join("root")).unwrap();
        std::fs::write(d.join("secret"), b"s").unwrap();
        for bad in [
            "",
            "/etc/passwd",
            "../secret",
            "a/../../secret",
            "a//b",
            "a/./b",
            "a/",
            "a\\b",
            "a\0b",
            ".tmp-x",
            "a/.tmp-1",
        ] {
            assert!(validate_name(bad).is_err(), "{bad:?}");
            assert!(s.put(bad, b"x").is_err(), "{bad:?}");
            assert!(s.get(bad).is_err(), "{bad:?}");
            assert!(s.head(bad).is_err(), "{bad:?}");
            assert!(s.delete(bad).is_err(), "{bad:?}");
            assert!(s.open(bad).is_err(), "{bad:?}");
        }
        for bad in ["../", "/", "a/../b", "a//b", ".."] {
            assert!(s.list(bad).is_err(), "{bad:?}");
        }
        validate_name("idx/uuid/0/seg-00000001.seg").unwrap();
        assert_eq!(std::fs::read(d.join("secret")).unwrap(), b"s");
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn list_is_scoped_to_the_prefix_directory_and_ignores_symlinks() {
        let d = tmp("ls");
        let s = FsStore::new(d.join("root")).unwrap();
        for n in [
            "snap-a.json",
            "snap-b.json",
            "blobs/x.seg",
            "idx/u/0/manifest-1.json",
            "idx/u/0/manifest-2.json",
            "idx/u/0/wal/1.bin",
            "idx/u/10/manifest-1.json",
        ] {
            s.put(n, b"x").unwrap();
        }
        assert_eq!(s.list("snap-").unwrap(), vec!["snap-a.json", "snap-b.json"]);
        assert_eq!(
            s.list("idx/u/0/manifest-").unwrap(),
            vec!["idx/u/0/manifest-1.json", "idx/u/0/manifest-2.json"]
        );
        assert_eq!(s.list("idx/u/0/").unwrap().len(), 3);
        assert_eq!(s.list("idx/u/1").unwrap(), vec!["idx/u/10/manifest-1.json"]);
        assert_eq!(s.list("nope/").unwrap(), Vec::<String>::new());
        assert_eq!(s.list("").unwrap().len(), 7);
        #[cfg(unix)]
        {
            std::fs::create_dir_all(d.join("outside")).unwrap();
            std::fs::write(d.join("outside/secret"), b"s").unwrap();
            std::os::unix::fs::symlink(d.join("outside"), d.join("root/blobs/link")).unwrap();
            std::os::unix::fs::symlink(d.join("outside/secret"), d.join("root/blobs/file-link")).unwrap();
            assert_eq!(s.list("blobs/").unwrap(), vec!["blobs/x.seg"]);
            for n in ["blobs/file-link", "blobs/link/secret"] {
                assert_eq!(s.get(n).unwrap(), None, "{n}");
                assert!(s.open(n).unwrap().is_none(), "{n}");
            }
            assert_eq!(s.head("blobs/file-link").unwrap(), None);
        }
        let _ = std::fs::remove_dir_all(d);
    }

    /// A directory that is there may not be on the disk yet: whoever uses it first syncs its whole way.
    #[test]
    fn the_way_to_a_directory_is_synced_whoever_made_it() {
        let d = tmp("way");
        let s = FsStore::with_durability(d.join("root"), true).unwrap();
        std::fs::create_dir_all(d.join("root/a/b")).unwrap();
        let synced = || {
            let all = SYNCED.with(|s| s.take());
            all.iter()
                .map(|p| p.strip_prefix(&d).unwrap().display().to_string())
                .collect::<Vec<_>>()
        };
        synced();
        s.put("a/b/c", b"x").unwrap();
        assert_eq!(synced(), ["root", "root/a"]);
        s.put("a/b/d", b"x").unwrap();
        s.put("a/e/f", b"x").unwrap();
        assert_eq!(synced(), ["root/a"]);
        // (directories that went are made, and synced, anew)
        for n in ["a/b/c", "a/b/d", "a/e/f"] {
            s.delete(n).unwrap();
        }
        s.tidy("a");
        assert_eq!(std::fs::read_dir(d.join("root")).unwrap().count(), 0);
        s.put("a/b/c", b"x").unwrap();
        assert_eq!(synced(), ["root", "root/a"]);
        s.tidy("a");
        assert_eq!(s.get("a/b/c").unwrap().as_deref(), Some(&b"x"[..]));
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn a_token_that_is_none_is_not_told() {
        assert_eq!(token_in(" ya29.a-b_c\n", "GCS_TOKEN").unwrap(), "ya29.a-b_c");
        for bad in ["sec\nret", "sec ret", "", "сек"] {
            let why = token_in(bad, "GCS_TOKEN").unwrap_err();
            assert!(why.contains("GCS_TOKEN") && !why.contains("sec"), "{why}");
        }
    }

    #[test]
    fn endpoint_is_parsed_not_substring_matched() {
        let g = parse_endpoint("https://storage.googleapis.com").unwrap();
        assert!(g.google);
        assert_eq!(g.origin, "https://storage.googleapis.com");
        assert!(parse_endpoint("HTTPS://Storage.GoogleApis.com:443/").unwrap().google);
        let e = parse_endpoint("http://fake-gcs:4443").unwrap();
        assert!(!e.google);
        assert_eq!(e.origin, "http://fake-gcs:4443");
        assert!(!parse_endpoint("http://[::1]:4443").unwrap().google);
        // look-alikes are plain emulators (never get the token) …
        for other in [
            "https://storage.googleapis.com.evil.net",
            "https://evil-storage.googleapis.com",
            "http://googleapis.com.evil:80",
        ] {
            assert!(!parse_endpoint(other).unwrap().google, "{other}");
        }
        // … and everything that is not scheme://host[:port] is rejected
        for bad in [
            "http://attacker/googleapis.com",
            "http://evil.net/?x=storage.googleapis.com",
            "https://storage.googleapis.com@evil.net",
            "https://evil.net#storage.googleapis.com",
            "http://storage.googleapis.com",
            "https://storage.googleapis.com:8443",
            "ftp://host",
            "host:4443",
            "http://",
            "http://host:0",
            "http://host:99999",
            "http://ho st",
            "http://a..b",
        ] {
            assert!(parse_endpoint(bad).is_err(), "{bad}");
        }
        assert!(GcsStore::new("http://attacker/googleapis.com", "bucket", "").is_err());
        assert!(GcsStore::new("http://fake-gcs:4443", "bucket", "p").unwrap().emulator);
        assert!(
            !GcsStore::new("https://storage.googleapis.com", "bucket", "p")
                .unwrap()
                .emulator
        );
        assert!(GcsStore::new("http://fake-gcs:4443", "b/../x", "").is_err());
        assert!(GcsStore::new("http://fake-gcs:4443", "bucket", "../up").is_err());
    }

    #[test]
    fn fs_repositories_must_live_under_path_repo() {
        let d = tmp("pol");
        std::fs::create_dir_all(d.join("repos")).unwrap();
        std::fs::create_dir_all(d.join("other")).unwrap();
        let root = d.join("repos").to_string_lossy().to_string();
        let loc = |l: String| serde_json::json!({ "location": l });
        // empty allowlist: fs repositories are off
        let none = RepoPolicy::default();
        let e = resolve_repo("fs", &loc(format!("{root}/a")), &none).err().unwrap();
        assert!(e.reason.contains("because this setting is empty"), "{}", e.reason);
        let p = build_policy(std::slice::from_ref(&root), &[], &[]).unwrap();
        assert!(matches!(
            resolve_repo("fs", &loc(format!("{root}/a/b")), &p),
            Ok(RepoTarget::Fs(_))
        ));
        // relative locations resolve against the first root
        match resolve_repo("fs", &loc("nightly".into()), &p).ok().unwrap() {
            RepoTarget::Fs(path) => assert!(path.ends_with("repos/nightly")),
            _ => panic!(),
        }
        for bad in [
            d.join("other").to_string_lossy().to_string(),
            "/etc".to_string(),
            format!("{root}/../other"),
            format!("{root}-sibling"),
            "../other".to_string(),
            String::new(),
        ] {
            assert!(resolve_repo("fs", &loc(bad.clone()), &p).is_err(), "{bad}");
        }
        #[cfg(unix)]
        {
            // a symlink inside the root that points outside is resolved before the check
            std::os::unix::fs::symlink(d.join("other"), d.join("repos/escape")).unwrap();
            assert!(resolve_repo("fs", &loc(format!("{root}/escape/x")), &p).is_err());
        }
        assert!(resolve_repo("fs", &serde_json::json!({}), &p).is_err());
        assert!(resolve_repo("s3", &serde_json::json!({}), &p).is_err());
        assert!(build_policy(&["relative/root".into()], &[], &[]).is_err());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn gcs_repositories_may_only_use_allowed_endpoints() {
        let p = build_policy(&[], &["http://fake-gcs:4443/".into()], &[]).unwrap();
        let repo = |e: &str| serde_json::json!({"bucket": "snapshots", "base_path": "prod", "endpoint": e});
        assert!(resolve_repo("gcs", &repo("http://fake-gcs:4443"), &p).is_ok());
        assert!(resolve_repo("gcs", &repo("https://storage.googleapis.com"), &p).is_ok());
        for bad in [
            "http://attacker/googleapis.com",
            "http://attacker:80",
            "http://fake-gcs:4444",
            "https://storage.googleapis.com.evil.net",
        ] {
            assert!(resolve_repo("gcs", &repo(bad), &p).is_err(), "{bad}");
        }
        assert!(resolve_repo("gcs", &serde_json::json!({"bucket": "../x"}), &p).is_err());
        assert!(resolve_repo(
            "gcs",
            &serde_json::json!({"bucket": "snapshots", "base_path": "a/../../b"}),
            &p
        )
        .is_err());
        assert!(resolve_repo("gcs", &serde_json::json!({"base_path": "a"}), &p).is_err());
    }

    #[test]
    fn s3_repositories_are_checked_against_the_policy() {
        let creds = crate::s3::Creds::new("ak", "sk", None);
        crate::s3::TEST_CLIENTS.lock().unwrap().extend([
            (
                "pol".to_string(),
                crate::s3::ClientConf {
                    creds: Some(creds.clone()),
                    endpoint: Some("http://minio:9000".into()),
                    ..Default::default()
                },
            ),
            (
                "aws".to_string(),
                crate::s3::ClientConf {
                    creds: Some(creds),
                    ..Default::default()
                },
            ),
        ]);
        let p = build_policy(&[], &[], &["http://other:9000".into()]).unwrap();
        let target = |v: serde_json::Value| s3_target(&v, &p);
        let t = target(serde_json::json!({"bucket": "snaps", "client": "pol", "base_path": "/a/b/"})).unwrap();
        assert_eq!(
            (t.origin.as_str(), t.prefix.as_str(), t.region.as_str(), t.path_style),
            ("http://minio:9000", "a/b", "us-east-1", true)
        );
        let t = target(serde_json::json!({"bucket": "snaps", "client": "aws", "region": "eu-west-1"})).unwrap();
        assert_eq!(
            (t.origin.as_str(), t.path_style),
            ("https://s3.eu-west-1.amazonaws.com", false)
        );
        // the region comes from the endpoint; an endpoint without a scheme is https
        let t =
            target(serde_json::json!({"bucket": "snaps", "client": "aws", "endpoint": "s3.eu-north-1.amazonaws.com"}))
                .unwrap();
        assert_eq!(
            (t.origin.as_str(), t.region.as_str()),
            ("https://s3.eu-north-1.amazonaws.com", "eu-north-1")
        );
        target(serde_json::json!({"bucket": "snaps", "client": "aws", "endpoint": "http://other:9000"})).unwrap();
        for bad in [
            serde_json::json!({"client": "aws"}),
            serde_json::json!({"bucket": "../x", "client": "aws"}),
            serde_json::json!({"bucket": "snaps", "client": "nobody"}),
            serde_json::json!({"bucket": "snaps", "client": "aws", "base_path": "a/../b"}),
            serde_json::json!({"bucket": "snaps", "client": "aws", "endpoint": "http://attacker:80"}),
            serde_json::json!({"bucket": "snaps", "client": "aws", "endpoint": "https://s3.amazonaws.com.evil.net"}),
            serde_json::json!({"bucket": "snaps", "client": "aws", "endpoint": "https://s3-evil.amazonaws.com"}),
            serde_json::json!({"bucket": "snaps", "client": "aws", "endpoint": "http://s3.amazonaws.com"}),
            serde_json::json!({"bucket": "snaps", "client": "aws", "buffer_size": "1mb"}),
            serde_json::json!({"bucket": "snaps", "client": "aws", "canned_acl": "x"}),
            serde_json::json!({"bucket": "snaps", "client": "aws", "region": "a/b"}),
        ] {
            assert!(target(bad.clone()).is_err(), "{bad}");
        }
    }
}
