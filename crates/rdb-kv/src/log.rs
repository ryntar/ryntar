//! The entries of a stream. The newest ones are in memory; once those take more than a set size, the oldest
//! are moved to a segment file, and memory keeps only their ids and places (28 bytes an entry), so a stream
//! may be larger than memory. Segment files are a spill, not a record: the journal and the snapshots hold
//! every entry, and the files are removed when the store opens.
use crate::stream::{Fields, Sid};
use std::borrow::Cow;
use std::fs::File;
use std::io::{self, Write};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

/// Where and when entries are moved out of memory.
#[derive(Debug, Default)]
pub struct Spill {
    /// The directory of the segment files; None: streams stay in memory, as in Redis.
    pub dir: Option<PathBuf>,
    /// Bytes of fields a stream keeps in memory before the oldest half goes to a file; 0: never.
    pub hot_max: AtomicUsize,
}

/// The number of the next segment file, of all servers of this process: one that was stopped removes its files when the
/// last of its threads goes, and by then another one may have files in the directory.
static NEXT: AtomicU64 = AtomicU64::new(0);

impl Spill {
    /// Spills into `dir`, which is made and emptied of the files of an earlier run.
    pub fn new(dir: Option<PathBuf>, hot_max: usize) -> io::Result<Spill> {
        if let Some(d) = &dir {
            crate::aof::private_dir(d)?;
            for e in std::fs::read_dir(d)? {
                let e = e?;
                if e.file_name().to_string_lossy().ends_with(".seg") {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        Ok(Spill {
            dir,
            hot_max: AtomicUsize::new(hot_max),
        })
    }
}

/// A segment file; removed when the last segment that reads it goes.
#[derive(Debug)]
struct SegFile {
    file: File,
    path: PathBuf,
}

impl Drop for SegFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

thread_local! {
    static FAILED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether an entry could not be read on this thread since the last call: a snapshot without it must not take the
/// place of one that has it.
pub fn read_failed() -> bool {
    FAILED.replace(false)
}

impl SegFile {
    /// A new one in `dir`.
    fn new(dir: &Path) -> io::Result<SegFile> {
        let path = dir.join(format!("{:016x}.seg", NEXT.fetch_add(1, Relaxed)));
        let file = crate::aof::private()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(SegFile { file, path })
    }

    #[cfg(unix)]
    fn read_at(&self, b: &mut [u8], at: u64) -> io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(&self.file, b, at)
    }

    #[cfg(windows)]
    fn read_at(&self, b: &mut [u8], at: u64) -> io::Result<()> {
        let mut done = 0;
        while done < b.len() {
            match std::os::windows::fs::FileExt::seek_read(&self.file, &mut b[done..], at + done as u64)? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                n => done += n,
            }
        }
        Ok(())
    }

    /// An entry, which has its checksum after it: nothing that a disk gives back changed is taken for its fields.
    fn read(&self, at: u64, len: u32) -> Fields {
        let mut b = vec![0u8; len as usize];
        let whole = self.read_at(&mut b, at).and_then(|()| {
            let fields = b.len().saturating_sub(SUM);
            if b.len() < SUM || crc32fast::hash(&b[..fields]).to_le_bytes() != b[fields..] {
                return Err(io::Error::other("the checksum of an entry is wrong"));
            }
            b.truncate(fields);
            Ok(())
        });
        if let Err(e) = whole {
            // (the file is ours and was written whole; a read error leaves the entry without fields)
            crate::rdb_log(&format!(
                "kv: reading a stream segment {} failed: {e}",
                self.path.display()
            ));
            b.clear();
            FAILED.set(true);
        }
        Fields::from_raw(b.into_boxed_slice())
    }
}

/// The bytes of the checksum behind each entry in a file.
const SUM: usize = 4;

/// Entries in a file: the live ones, in id order.
#[derive(Clone, Debug)]
struct Seg {
    file: Arc<SegFile>,
    ids: Trimmed<Sid>,
    at: Trimmed<u64>,
    /// (with the checksum)
    len: Trimmed<u32>,
    /// Bytes of the live entries in the file.
    live: u64,
    /// The file is written anew once fewer are live.
    least: u64,
}

/// A vector whose first values go one by one without moving the others (streams are trimmed at their start).
#[derive(Clone, Debug)]
struct Trimmed<T> {
    v: Vec<T>,
    from: usize,
}

impl<T> From<Vec<T>> for Trimmed<T> {
    fn from(v: Vec<T>) -> Self {
        Trimmed { v, from: 0 }
    }
}

impl<T> std::ops::Deref for Trimmed<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.v[self.from..]
    }
}

impl<T: Copy> Trimmed<T> {
    /// Gives the room back that most of its values have left.
    fn fit(&mut self) {
        if crate::types::roomy(self.len(), self.v.capacity()) {
            *self = self.to_vec().into();
        }
    }

    fn remove(&mut self, k: usize) {
        // (what is fewer moves: those behind it, or those before it)
        if k > self.len() / 2 {
            self.v.remove(self.from + k);
            return;
        }
        self.v.copy_within(self.from..self.from + k, self.from + 1);
        self.from += 1;
        if self.from > self.v.len() / 2 {
            self.v.drain(..self.from);
            self.from = 0;
        }
    }

    /// Takes those at `out` out, which are in order.
    fn remove_all(&mut self, out: &[usize]) {
        let (from, mut i, mut next) = (self.from, 0, out.iter().peekable());
        self.v.retain(|_| {
            let at = i;
            i += 1;
            at >= from && next.next_if(|k| from + **k == at).is_none()
        });
        self.from = 0;
    }

    /// Takes the first `n` out.
    fn cut(&mut self, n: usize) {
        self.from += n;
        if self.from > self.v.len() / 2 {
            self.v.drain(..self.from);
            self.from = 0;
        }
    }
}

impl Seg {
    fn bounds(&self, lo: Bound<&Sid>, hi: Bound<&Sid>) -> std::ops::Range<usize> {
        bounds(&self.ids, lo, hi)
    }

    fn fields(&self, k: usize) -> Fields {
        self.file.read(self.at[k], self.len[k])
    }

    fn new(file: SegFile, ids: Vec<Sid>, at: Vec<u64>, len: Vec<u32>, live: u64) -> Seg {
        Seg {
            file: Arc::new(file),
            ids: ids.into(),
            at: at.into(),
            len: len.into(),
            live,
            // (to write a quarter anew each time adds a third to all that is written. Less than some pages is not worth it)
            least: if live < 1 << 14 { 0 } else { live / 4 },
        }
    }

    /// What it takes in memory.
    fn mem(&self) -> usize {
        self.ids.v.capacity() * 16 + self.at.v.capacity() * 8 + self.len.v.capacity() * 4 + 96
    }

    /// Takes the entries at `out` out, which are in order.
    fn remove(&mut self, out: &[usize]) {
        self.live -= out.iter().map(|k| self.len[*k] as u64).sum::<u64>();
        if let [k] = *out {
            self.ids.remove(k);
            self.at.remove(k);
            self.len.remove(k);
        } else {
            self.ids.remove_all(out);
            self.at.remove_all(out);
            self.len.remove_all(out);
        }
    }

    /// Takes the first `n` entries out.
    fn cut(&mut self, n: usize) {
        self.live -= self.len[..n].iter().map(|l| *l as u64).sum::<u64>();
        self.ids.cut(n);
        self.at.cut(n);
        self.len.cut(n);
    }

    /// The entries of these, which follow each other, in a file of their own. Nothing of them is lost where that fails.
    fn join(of: &[Arc<Seg>]) -> io::Result<Seg> {
        /// Read at once, with the dead entries between the live ones.
        const PIECE: u64 = 1 << 20;
        let dir = of.first().and_then(|s| s.file.path.parent()).unwrap_or(Path::new(""));
        let file = SegFile::new(dir)?;
        let n = of.iter().map(|s| s.ids.len()).sum();
        let (mut ids, mut at, mut len) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
        let (mut w, mut pos, mut b) = (io::BufWriter::with_capacity(1 << 20, &file.file), 0u64, Vec::new());
        for s in of {
            let end = |k: usize| s.at[k] + s.len[k] as u64;
            let mut k = 0;
            while k < s.ids.len() {
                let from = s.at[k];
                let mut to = k + 1;
                while to < s.ids.len() && end(to) - from <= PIECE {
                    to += 1;
                }
                b.resize((end(to - 1) - from) as usize, 0);
                s.file.read_at(&mut b, from)?;
                for k in k..to {
                    let a = (s.at[k] - from) as usize;
                    w.write_all(&b[a..a + s.len[k] as usize])?;
                    ids.push(s.ids[k]);
                    at.push(pos);
                    len.push(s.len[k]);
                    pos += s.len[k] as u64;
                }
                k = to;
            }
        }
        w.flush()?;
        drop(w);
        Ok(Seg::new(file, ids, at, len, pos))
    }
}

/// A vector of plain values in memory of the system allocator, whatever the global one is. Blocks of streams
/// live long and are made by many connection threads: with a per-thread allocator (mimalloc) they leave
/// pages of every thread partly used, and memory came to 1.7 times what the system allocator takes.
struct SysVec<T: Copy> {
    ptr: std::ptr::NonNull<T>,
    len: usize,
    cap: usize,
}

// (owns its values, which are Copy and Send)
unsafe impl<T: Copy + Send> Send for SysVec<T> {}
unsafe impl<T: Copy + Sync> Sync for SysVec<T> {}

impl<T: Copy> SysVec<T> {
    fn new() -> Self {
        SysVec {
            ptr: std::ptr::NonNull::dangling(),
            len: 0,
            cap: 0,
        }
    }
    fn len(&self) -> usize {
        self.len
    }
    fn capacity(&self) -> usize {
        self.cap
    }
    fn is_empty(&self) -> bool {
        self.len == 0
    }
    fn layout(cap: usize) -> std::alloc::Layout {
        std::alloc::Layout::array::<T>(cap).expect("a block of a stream past the address space")
    }
    /// Makes the capacity exactly `cap` (at least the length).
    fn set_cap(&mut self, cap: usize) {
        use std::alloc::{GlobalAlloc, System};
        let cap = cap.max(self.len);
        if cap == self.cap || std::mem::size_of::<T>() == 0 {
            return;
        }
        // (it is not the allocator of the program: that is told)
        if !crate::refuse::takes(Self::layout(cap).size(), Self::layout(self.cap).size()) {
            std::alloc::handle_alloc_error(Self::layout(cap));
        }
        // SAFETY: ptr was allocated by System with the layout of `self.cap` (when cap > 0); the new size is
        // non-zero; the first `len` values are kept by realloc.
        let p = unsafe {
            if cap == 0 {
                System.dealloc(self.ptr.as_ptr().cast(), Self::layout(self.cap));
                #[cfg(test)]
                tests::HELD.with(|h| h.set(h.get() - Self::layout(self.cap).size() as i64));
                self.ptr = std::ptr::NonNull::dangling();
                self.cap = 0;
                return;
            } else if self.cap == 0 {
                System.alloc(Self::layout(cap))
            } else {
                System.realloc(
                    self.ptr.as_ptr().cast(),
                    Self::layout(self.cap),
                    Self::layout(cap).size(),
                )
            }
        };
        match std::ptr::NonNull::new(p.cast::<T>()) {
            Some(p) => self.ptr = p,
            None => std::alloc::handle_alloc_error(Self::layout(cap)),
        }
        #[cfg(test)]
        tests::HELD.with(|h| h.set(h.get() + Self::layout(cap).size() as i64 - Self::layout(self.cap).size() as i64));
        self.cap = cap;
    }
    fn reserve_exact(&mut self, more: usize) {
        if self.len + more > self.cap {
            self.set_cap(self.len + more);
        }
    }
    fn shrink_to_fit(&mut self) {
        self.set_cap(self.len);
    }
    fn push(&mut self, v: T) {
        if self.len == self.cap {
            self.set_cap((self.cap * 2).max(4));
        }
        // SAFETY: len < cap, inside the allocation.
        unsafe { self.ptr.as_ptr().add(self.len).write(v) };
        self.len += 1;
    }
    fn extend_from_slice(&mut self, s: &[T]) {
        if self.len + s.len() > self.cap {
            self.set_cap((self.cap * 2).max(self.len + s.len()));
        }
        // SAFETY: room for s.len() values after len; s does not overlap our allocation (we hand out only
        // shared slices, never while we are borrowed mutably).
        unsafe { std::ptr::copy_nonoverlapping(s.as_ptr(), self.ptr.as_ptr().add(self.len), s.len()) };
        self.len += s.len();
    }
    fn remove(&mut self, k: usize) -> T {
        assert!(k < self.len);
        let v = self[k];
        // SAFETY: k < len; moves the tail one place down.
        unsafe {
            let p = self.ptr.as_ptr().add(k);
            std::ptr::copy(p.add(1), p, self.len - k - 1);
        }
        self.len -= 1;
        v
    }
    /// Takes the first `n` values out.
    fn cut(&mut self, n: usize) {
        assert!(n <= self.len);
        // SAFETY: n <= len; moves the rest to the front.
        unsafe {
            let p = self.ptr.as_ptr();
            std::ptr::copy(p.add(n), p, self.len - n);
        }
        self.len -= n;
    }
    fn last(&self) -> Option<&T> {
        self.as_slice().last()
    }
    fn first(&self) -> Option<&T> {
        self.as_slice().first()
    }
    fn as_slice(&self) -> &[T] {
        // SAFETY: the first len values are written; a dangling pointer is fine for an empty slice.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl<T: Copy> std::ops::Deref for SysVec<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        self.as_slice()
    }
}

impl<T: Copy> Drop for SysVec<T> {
    fn drop(&mut self) {
        // (the values are `Copy`; with them counted `set_cap` would keep the room they take)
        self.len = 0;
        self.set_cap(0);
    }
}

impl<T: Copy> Default for SysVec<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Copy> Clone for SysVec<T> {
    fn clone(&self) -> Self {
        let mut v = SysVec::new();
        // (what a block takes is counted by its capacity, and the copy takes the place of the block)
        v.set_cap(self.cap);
        v.extend_from_slice(self);
        v
    }
}

impl<T: Copy + std::fmt::Debug> std::fmt::Debug for SysVec<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// Entries in memory, in id order: their packed fields one after another in one buffer. A delete only drops
/// the entry from the lists; the bytes go when the block is compacted.
#[derive(Clone, Debug, Default)]
struct Block {
    ids: SysVec<Sid>,
    at: SysVec<u32>,
    len: SysVec<u32>,
    /// (shared by the copies of the block: to take entries out needs none of its own)
    data: Arc<SysVec<u8>>,
    /// Bytes of deleted entries in `data`.
    dead: usize,
}

/// The size past which a new block is begun.
const BLOCK_BYTES: usize = 64 << 10;

impl Block {
    fn bounds(&self, lo: Bound<&Sid>, hi: Bound<&Sid>) -> std::ops::Range<usize> {
        bounds(&self.ids, lo, hi)
    }
    fn fields(&self, k: usize) -> &[u8] {
        let a = self.at[k] as usize;
        &self.data[a..a + self.len[k] as usize]
    }
    fn push(&mut self, id: Sid, f: &[u8]) {
        // (small blocks grow by doubling, then take the whole block size at once: one large buffer a block,
        // never grown again, wastes less memory with the allocator than a chain of reallocations)
        let need = self.data.len() + f.len();
        if need > self.data.capacity() {
            let cap = if need <= 4096 {
                need.next_power_of_two().max(256)
            } else {
                need.max(BLOCK_BYTES + 4096)
            };
            let more = cap - self.data.len();
            Arc::make_mut(&mut self.data).reserve_exact(more);
        }
        if self.ids.len() == self.ids.capacity() {
            let n = self.ids.len();
            let more = if n < 64 { n.max(4) } else { (n / 2).max(64) };
            self.ids.reserve_exact(more);
            self.at.reserve_exact(more);
            self.len.reserve_exact(more);
        }
        self.ids.push(id);
        self.at.push(self.data.len() as u32);
        self.len.push(f.len() as u32);
        Arc::make_mut(&mut self.data).extend_from_slice(f);
    }
    fn remove(&mut self, k: usize) {
        self.ids.remove(k);
        self.at.remove(k);
        self.dead += self.len.remove(k) as usize;
        self.compact();
    }
    /// Writes what is left anew where that is less than half: an entry of any length is not among it, for the block ended
    /// with that one.
    fn compact(&mut self) {
        if self.dead > self.data.len() / 2 {
            let mut b = Block::default();
            for k in 0..self.ids.len() {
                b.push(self.ids[k], self.fields(k));
            }
            b.shrink();
            *self = b;
        }
    }
    /// Takes the first `n` entries out.
    fn cut(&mut self, n: usize) {
        self.dead += self.len[..n].iter().map(|l| *l as usize).sum::<usize>();
        self.ids.cut(n);
        self.at.cut(n);
        self.len.cut(n);
        self.compact();
    }
    /// A full block gives back what it does not use.
    fn shrink(&mut self) {
        if self.data.capacity() - self.data.len() > self.data.capacity() / 8 {
            self.ids.shrink_to_fit();
            self.at.shrink_to_fit();
            self.len.shrink_to_fit();
            if let Some(d) = Arc::get_mut(&mut self.data) {
                d.shrink_to_fit();
            }
        }
    }
    fn mem(&self) -> usize {
        self.ids.capacity() * 16 + (self.at.capacity() + self.len.capacity()) * 4 + self.data.capacity() + 120
    }
}

fn bounds(ids: &[Sid], lo: Bound<&Sid>, hi: Bound<&Sid>) -> std::ops::Range<usize> {
    let a = match lo {
        Bound::Included(x) => ids.partition_point(|i| i < x),
        Bound::Excluded(x) => ids.partition_point(|i| i <= x),
        Bound::Unbounded => 0,
    };
    let b = match hi {
        Bound::Included(x) => ids.partition_point(|i| i <= x),
        Bound::Excluded(x) => ids.partition_point(|i| i < x),
        Bound::Unbounded => ids.len(),
    };
    a..b.max(a)
}

/// About what an entry takes beside its fields.
pub(crate) const ENTRY: usize = 24;
/// What an entry on disk takes in memory.
pub(crate) const COLD: usize = 28;
/// A file with fewer bytes of live entries is joined with the one beside it when that is written anew: many files that have
/// an entry or two left would each stay open.
const FEW: u64 = 1 << 20;

#[derive(Clone, Debug, Default)]
pub struct Log {
    /// Older entries, in files; all of them before those in memory.
    /// (shared with a snapshot: only a segment that changes is copied)
    cold: Vec<Arc<Seg>>,
    cold_len: usize,
    /// Memory of the tables of `cold`.
    cold_mem: usize,
    /// Shared between copies of the stream (a snapshot holds one while writes go on): a write copies only the
    /// block it changes, not the whole stream.
    hot: Vec<Arc<Block>>,
    hot_len: usize,
    /// Bytes of the live fields in memory.
    hot_bytes: usize,
    /// Memory of the blocks but the last, which is still growing.
    hot_mem: usize,
    /// After a file could not be written: the size in memory from which it is tried again.
    again_at: usize,
}

impl PartialEq for Log {
    fn eq(&self, o: &Log) -> bool {
        self.len() == o.len() && self.range(..).zip(o.range(..)).all(|(a, b)| a == b)
    }
}

impl Log {
    pub fn len(&self) -> usize {
        self.cold_len + self.hot_len
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Entries in files.
    pub fn cold_len(&self) -> usize {
        self.cold_len
    }
    fn hot_first(&self) -> Option<Sid> {
        self.hot.first().and_then(|b| b.ids.first().copied())
    }
    pub fn first_id(&self) -> Option<Sid> {
        match self.cold.first() {
            Some(s) => s.ids.first().copied(),
            None => self.hot_first(),
        }
    }
    pub fn last_id(&self) -> Option<Sid> {
        // (the last block is empty where the one before it could not be written out)
        match self.hot.iter().rev().find_map(|b| b.ids.last()) {
            Some(id) => Some(*id),
            None => self.cold.last().and_then(|s| s.ids.last().copied()),
        }
    }

    /// The block that holds `id` or would, and the place in it.
    fn hot_at(&self, id: &Sid) -> Option<(usize, Result<usize, usize>)> {
        if self.hot.is_empty() {
            return None;
        }
        let b = self
            .hot
            .partition_point(|b| b.ids.last().is_some_and(|l| l < id))
            .min(self.hot.len() - 1);
        Some((b, self.hot[b].ids.binary_search(id)))
    }

    /// Adds an entry; ids come in rising order (one at or below the last replaces or goes in its place).
    pub fn insert(&mut self, id: Sid, f: Fields) {
        let f = f.raw();
        self.hot_bytes += f.len();
        if self.last_id().is_none_or(|l| id > l) {
            if self.hot.last().is_none_or(|b| b.data.len() >= BLOCK_BYTES) {
                if let Some(b) = self.hot.last_mut() {
                    Arc::make_mut(b).shrink();
                    self.hot_mem += b.mem();
                }
                self.hot.push(Arc::default());
            }
            if let Some(b) = self.hot.last_mut() {
                Arc::make_mut(b).push(id, f);
            }
            self.hot_len += 1;
            return;
        }
        // (out of order: rebuild the block with the entry in its place)
        let (bi, at) = match self.hot_at(&id) {
            Some(x) => x,
            None => {
                self.hot.push(Arc::default());
                (0, Err(0))
            }
        };
        let old = &self.hot[bi];
        let last = bi + 1 < self.hot.len();
        let mut b = Block::default();
        for k in 0..old.ids.len() {
            if at == Err(k) {
                b.push(id, f);
            }
            if at == Ok(k) {
                b.push(id, f);
                self.hot_bytes -= old.len[k] as usize;
            } else {
                b.push(old.ids[k], old.fields(k));
            }
        }
        if at == Err(old.ids.len()) {
            b.push(id, f);
        }
        if at.is_err() {
            self.hot_len += 1;
        }
        if last {
            self.hot_mem -= old.mem();
            b.shrink();
            self.hot_mem += b.mem();
        }
        self.hot[bi] = Arc::new(b);
    }

    fn seg_of(&self, id: &Sid) -> Option<(usize, usize)> {
        if self.hot_first().is_some_and(|h| *id >= h) {
            return None;
        }
        let s = self.cold.partition_point(|s| s.ids.last().is_some_and(|l| l < id));
        let seg = self.cold.get(s)?;
        let k = seg.ids.binary_search(id).ok()?;
        Some((s, k))
    }

    pub fn remove(&mut self, id: &Sid) -> bool {
        if let Some((bi, Ok(k))) = self.hot_at(id) {
            let last = bi + 1 == self.hot.len();
            let b = Arc::make_mut(&mut self.hot[bi]);
            let before = b.mem();
            self.hot_bytes -= b.len[k] as usize;
            b.remove(k);
            self.hot_len -= 1;
            if !last {
                self.hot_mem = self.hot_mem - before + b.mem();
            }
            if b.ids.is_empty() {
                if !last {
                    self.hot_mem -= b.mem();
                }
                self.hot.remove(bi);
                // (the block before is the last again, which `mem` counts by itself)
                if let (true, Some(l)) = (last, self.hot.last()) {
                    self.hot_mem -= l.mem();
                }
            }
            return true;
        }
        let Some((s, k)) = self.seg_of(id) else {
            return false;
        };
        self.thin(s, |seg| seg.remove(&[k]));
        true
    }

    /// Takes entries out of a file. Where most of its bytes are of none any more, what is left is written anew.
    fn thin(&mut self, s: usize, f: impl FnOnce(&mut Seg)) {
        let (n, was) = (self.cold[s].ids.len(), self.cold[s].mem());
        let seg = Arc::make_mut(&mut self.cold[s]);
        f(seg);
        seg.ids.fit();
        seg.at.fit();
        seg.len.fit();
        self.cold_len -= n - seg.ids.len();
        self.cold_mem = self.cold_mem - was + seg.mem();
        if seg.ids.is_empty() {
            self.cold_mem -= seg.mem();
            self.cold.remove(s);
            return;
        }
        if seg.live >= seg.least {
            return;
        }
        let few = |s: usize| self.cold.get(s).is_some_and(|x| x.live < FEW);
        let from = if s > 0 && few(s - 1) { s - 1 } else { s };
        let to = if few(s + 1) { s + 2 } else { s + 1 };
        match Seg::join(&self.cold[from..to]) {
            Ok(new) => {
                self.cold_mem += new.mem();
                for old in self.cold.splice(from..to, [Arc::new(new)]) {
                    self.cold_mem -= old.mem();
                }
            }
            Err(e) => {
                crate::rdb_log(&format!("kv: a stream segment could not be written anew: {e}"));
                // (it is not tried again for every entry)
                let seg = Arc::make_mut(&mut self.cold[s]);
                seg.least = seg.live / 2;
            }
        }
    }

    /// Removes these entries, which are in order; `each` is told of those that were there. Those in one file go at once: to
    /// take one out moves the places of the others.
    pub fn remove_all(&mut self, ids: &[Sid], mut each: impl FnMut(Sid)) {
        let mut at = 0;
        while let Some(id) = ids.get(at) {
            let Some((s, k)) = self.seg_of(id) else {
                if self.remove(id) {
                    each(*id);
                }
                at += 1;
                continue;
            };
            let mut out = vec![k];
            each(*id);
            at += 1;
            let of = &self.cold[s].ids;
            let last = of.last().copied();
            while let Some(id) = ids.get(at).filter(|i| last.is_some_and(|l| **i <= l)) {
                if let Ok(k) = of.binary_search(id) {
                    out.push(k);
                    each(*id);
                }
                at += 1;
            }
            self.thin(s, |seg| seg.remove(&out));
        }
    }

    /// Removes every entry up to `last`: whole files and blocks at once.
    pub fn cut(&mut self, last: Sid) {
        let done = |ids: &[Sid]| ids.last().is_some_and(|l| *l <= last);
        let whole = self.cold.partition_point(|s| done(&s.ids));
        for s in self.cold.drain(..whole) {
            self.cold_len -= s.ids.len();
            self.cold_mem -= s.mem();
        }
        let n = self.cold.first().map_or(0, |s| s.ids.partition_point(|i| *i <= last));
        // (one that a snapshot has too is copied only when it changes)
        if n > 0 {
            self.thin(0, |s| s.cut(n));
        }
        let whole = self.hot.partition_point(|b| done(&b.ids));
        let blocks = self.hot.len();
        for (i, b) in self.hot.drain(..whole).enumerate() {
            self.hot_len -= b.ids.len();
            self.hot_bytes -= b.len.iter().map(|l| *l as usize).sum::<usize>();
            // (the last one is not in it)
            if i + 1 < blocks {
                self.hot_mem -= b.mem();
            }
        }
        let grows = self.hot.len() == 1;
        if let Some(b) = self.hot.first_mut() {
            let n = b.ids.partition_point(|i| *i <= last);
            if n > 0 {
                let before = b.mem();
                self.hot_len -= n;
                self.hot_bytes -= b.len[..n].iter().map(|l| *l as usize).sum::<usize>();
                let b = Arc::make_mut(b);
                b.cut(n);
                if !grows {
                    self.hot_mem = self.hot_mem - before + b.mem();
                }
            }
        }
    }

    /// Makes the blocks that hold these entries this copy's own, before anything changes: to take an entry out copies its
    /// block, and there may be one in each.
    pub fn own<'a>(&mut self, ids: impl Iterator<Item = &'a Sid>) {
        for id in ids {
            if let Some((bi, Ok(_))) = self.hot_at(id) {
                Arc::make_mut(&mut self.hot[bi]);
            } else if let Some((s, _)) = self.seg_of(id) {
                let was = self.cold[s].mem();
                let own = Arc::make_mut(&mut self.cold[s]);
                self.cold_mem = self.cold_mem - was + own.mem();
            }
        }
    }

    pub fn contains_key(&self, id: &Sid) -> bool {
        matches!(self.hot_at(id), Some((_, Ok(_)))) || self.seg_of(id).is_some()
    }

    pub fn get(&self, id: &Sid) -> Option<Cow<'_, [u8]>> {
        if let Some((b, Ok(k))) = self.hot_at(id) {
            return Some(Cow::Borrowed(self.hot[b].fields(k)));
        }
        let (s, k) = self.seg_of(id)?;
        Some(Cow::Owned(self.cold[s].fields(k).into_raw()))
    }

    /// Entries with ids in `r`, in order; those in files are read as they are reached.
    pub fn range<R: RangeBounds<Sid>>(&self, r: R) -> impl DoubleEndedIterator<Item = (Sid, Cow<'_, [u8]>)> + '_ {
        let (lo, hi) = (r.start_bound().cloned(), r.end_bound().cloned());
        let cold = self
            .cold_parts(lo, hi)
            .flat_map(|(seg, rg)| rg.map(move |k| (seg.ids[k], Cow::Owned(seg.fields(k).into_raw()))));
        let hot = self
            .hot_parts(lo, hi)
            .flat_map(|(b, rg)| rg.map(move |k| (b.ids[k], Cow::Borrowed(b.fields(k)))));
        cold.chain(hot)
    }

    /// The ids in `r`, without reading any file.
    pub fn ids<R: RangeBounds<Sid>>(&self, r: R) -> impl DoubleEndedIterator<Item = Sid> + '_ {
        let (lo, hi) = (r.start_bound().cloned(), r.end_bound().cloned());
        let cold = self
            .cold_parts(lo, hi)
            .flat_map(|(seg, rg)| seg.ids[rg].iter().copied());
        let hot = self.hot_parts(lo, hi).flat_map(|(b, rg)| b.ids[rg].iter().copied());
        cold.chain(hot)
    }

    fn hot_parts(
        &self,
        lo: Bound<Sid>,
        hi: Bound<Sid>,
    ) -> impl DoubleEndedIterator<Item = (&Block, std::ops::Range<usize>)> + '_ {
        let from = match lo {
            Bound::Included(x) | Bound::Excluded(x) => {
                self.hot.partition_point(|b| b.ids.last().is_some_and(|l| *l < x))
            }
            Bound::Unbounded => 0,
        };
        let to = match hi {
            Bound::Included(x) | Bound::Excluded(x) => {
                self.hot.partition_point(|b| b.ids.first().is_some_and(|f| *f <= x))
            }
            Bound::Unbounded => self.hot.len(),
        };
        self.hot[from..to.max(from)]
            .iter()
            .map(move |b| (&**b, b.bounds(lo.as_ref(), hi.as_ref())))
            .filter(|(_, r)| !r.is_empty())
    }

    /// The segments with entries in the range, each with the part of it; found as they are reached, so a
    /// read of the newest entries looks at no segment.
    fn cold_parts(
        &self,
        lo: Bound<Sid>,
        hi: Bound<Sid>,
    ) -> impl DoubleEndedIterator<Item = (&Seg, std::ops::Range<usize>)> + '_ {
        // (segments wholly before the start are skipped at once)
        let from = match lo {
            Bound::Included(x) | Bound::Excluded(x) => {
                self.cold.partition_point(|s| s.ids.last().is_some_and(|l| *l < x))
            }
            Bound::Unbounded => 0,
        };
        let to = match hi {
            Bound::Included(x) | Bound::Excluded(x) => {
                self.cold.partition_point(|s| s.ids.first().is_some_and(|f| *f <= x))
            }
            Bound::Unbounded => self.cold.len(),
        };
        self.cold[from..to.max(from)]
            .iter()
            .map(move |s| (&**s, s.bounds(lo.as_ref(), hi.as_ref())))
            .filter(|(_, r)| !r.is_empty())
    }

    /// Memory of the entries in memory, and what files cost in memory.
    pub fn mem(&self) -> usize {
        self.hot_mem + self.hot.last().map_or(0, |b| b.mem()) + self.cold_mem
    }

    /// Moves the oldest half of the entries in memory to a file when they take more than the set size.
    pub fn spill(&mut self, sp: &Spill) {
        let max = sp.hot_max.load(Relaxed);
        let Some(dir) = &sp.dir else { return };
        // (an entry has an id and a place beside its fields, which may be shorter than those)
        let cost = |bytes: usize, n: usize| bytes + n * ENTRY;
        let all = cost(self.hot_bytes, self.hot_len);
        if max == 0 || all <= max.max(self.again_at) || self.hot_len < 2 {
            return;
        }
        // (until it is done: a full disk is not written to again for every new entry)
        self.again_at = all + max / 8;
        // (a growing block that holds it all is closed, so that it can go)
        if self.hot.len() < 2 {
            if let Some(b) = self.hot.last_mut() {
                Arc::make_mut(b).shrink();
                self.hot_mem += b.mem();
            }
            self.hot.push(Arc::default());
        }
        let file = match SegFile::new(dir) {
            Ok(f) => f,
            Err(e) => {
                crate::rdb_log(&format!(
                    "kv: a stream segment cannot be made in {}: {e}",
                    dir.display()
                ));
                return;
            }
        };
        // (whole blocks, the oldest first; the last one, still growing, stays)
        let (mut blocks, mut n, mut moved) = (0usize, 0usize, 0usize);
        for b in &self.hot[..self.hot.len() - 1] {
            if cost(moved, n) >= all / 2 {
                break;
            }
            blocks += 1;
            n += b.ids.len();
            moved += b.len.iter().map(|l| *l as usize).sum::<usize>();
        }
        // (the change of the stream has begun: nothing can be refused, so nothing is made larger than it has to be)
        let (mut ids, mut at, mut len) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
        let mut w = io::BufWriter::with_capacity(1 << 20, &file.file);
        let mut pos = 0u64;
        for b in &self.hot[..blocks] {
            for k in 0..b.ids.len() {
                let f = b.fields(k);
                let sum = crc32fast::hash(f).to_le_bytes();
                if let Err(e) = w.write_all(f).and_then(|()| w.write_all(&sum)) {
                    crate::rdb_log(&format!("kv: writing a stream segment failed: {e}"));
                    return;
                }
                ids.push(b.ids[k]);
                at.push(pos);
                len.push((f.len() + SUM) as u32);
                pos += (f.len() + SUM) as u64;
            }
        }
        if let Err(e) = w.flush() {
            crate::rdb_log(&format!("kv: writing a stream segment failed: {e}"));
            return;
        }
        drop(w);
        if blocks == 0 {
            return;
        }
        self.again_at = 0;
        for b in self.hot.drain(..blocks) {
            self.hot_mem -= b.mem();
        }
        self.hot_len -= ids.len();
        self.hot_bytes -= moved;
        self.cold_len += ids.len();
        let seg = Seg::new(file, ids, at, len, pos);
        self.cold_mem += seg.mem();
        self.cold.push(Arc::new(seg));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        /// The bytes this thread has taken for blocks and not given back.
        pub(super) static HELD: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
    }

    /// Bytes that the disk gives back changed are an entry that could not be read, not other fields and no panic.
    #[test]
    fn an_entry_that_changed_on_the_disk_is_not_read() {
        let dir = std::env::temp_dir().join(format!("kv-log-{}", std::process::id()));
        let sp = Spill::new(Some(dir.clone()), 4 << 10).unwrap();
        let mut l = Log::default();
        for i in 1..=200 {
            l.insert(Sid::new(i, 0), Fields::of(&[b"field".to_vec(), vec![b'x'; 100]]));
            l.spill(&sp);
        }
        let first = Sid::new(1, 0);
        assert!(l.cold_len() > 0 && l.get(&first).unwrap().len() > 100);
        assert!(!read_failed());
        let seg = l.cold[0].clone();
        for at in [0, 1, 7, 50, seg.len[0] as u64 - 1] {
            let mut was = [0];
            seg.file.read_at(&mut was, at).unwrap();
            let put = |b: u8| std::os::unix::fs::FileExt::write_all_at(&seg.file.file, &[b], at).unwrap();
            put(was[0] ^ 0xff);
            assert!(l.get(&first).is_none_or(|f| f.is_empty()), "{at}");
            assert!(read_failed(), "{at}");
            put(was[0]);
            assert!(l.get(&first).unwrap().len() > 100 && !read_failed());
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_log_that_goes_gives_its_memory_back() {
        let before = HELD.get();
        let mut l = Log::default();
        for i in 0..5000u64 {
            l.insert(Sid { ms: 1, seq: i }, f(i));
        }
        let (full, copy) = (HELD.get(), l.clone());
        assert!(full > before);
        for i in 0..4000u64 {
            l.remove(&Sid { ms: 1, seq: i });
        }
        drop(copy);
        assert!(HELD.get() < before + (full - before) / 2, "{} of {full}", HELD.get());
        drop(l);
        assert_eq!(HELD.get(), before);
    }

    fn f(i: u64) -> Fields {
        Fields::of(&[
            b"f".to_vec(),
            format!("value-{i}").repeat((i % 7) as usize + 1).into_bytes(),
        ])
    }

    #[test]
    fn memory_is_right_after_adding_and_removing_at_the_end() {
        let mut l = Log::default();
        for i in 0..5000u64 {
            l.insert(Sid { ms: 1, seq: i }, f(i));
        }
        for i in 5000..5400u64 {
            l.insert(Sid { ms: 1, seq: i }, f(i));
            let back = 1 + i % 300;
            for k in 0..back {
                l.remove(&Sid { ms: 1, seq: i - k });
            }
            for k in (0..back).rev() {
                l.insert(Sid { ms: 1, seq: i - k }, f(i - k));
            }
            let want: usize = l.hot.iter().rev().skip(1).map(|b| b.mem()).sum();
            assert_eq!(l.hot_mem, want, "{i}");
        }
    }

    /// Entries taken out together, of files and of memory, are those that are gone.
    #[test]
    fn many_go_at_once() {
        let dir = std::env::temp_dir().join(format!("kv-many-{}", std::process::id()));
        let sp = Spill::new(Some(dir.clone()), 60_000).unwrap();
        let mut l = Log::default();
        for i in 1..=20_000u64 {
            l.insert(Sid::new(i, 0), f(i));
            if i <= 12_000 {
                l.spill(&sp);
            }
        }
        let mut left: rdb_common::btree::BTreeSet<u64> = (1..=20_000).collect();
        for step in [7, 2, 3, 5000, 1] {
            let ids: Vec<Sid> = (1..=20_100).step_by(step).map(|i| Sid::new(i, 0)).collect();
            let mut told = Vec::new();
            l.remove_all(&ids, |i| told.push(i));
            let gone: Vec<Sid> = ids.iter().copied().filter(|i| left.remove(&i.ms)).collect();
            assert_eq!(told, gone, "{step}");
            assert!(l.ids(..).map(|i| i.ms).eq(left.iter().copied()), "{step}");
            assert_eq!(l.len(), left.len());
            for i in left.iter().step_by(997) {
                assert_eq!(l.get(&Sid::new(*i, 0)).unwrap(), &*f(*i).into_raw(), "{step}: {i}");
            }
        }
        // (one by one, from either end)
        let mut t = Trimmed::from((0..100).collect::<Vec<u32>>());
        let mut want: Vec<u32> = (0..100).collect();
        for k in [3, 0, 90, 1, 40, 60, 2, 0, 0, 90] {
            t.remove(k);
            want.remove(k);
            assert_eq!(*t, *want);
        }
        drop(l);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A file goes when few of its entries are left, and so do the tables of them.
    #[test]
    fn what_is_left_of_files_takes_little() {
        let dir = std::env::temp_dir().join(format!("kv-thin-{}", std::process::id()));
        let sp = Spill::new(Some(dir.clone()), 1 << 20).unwrap();
        let on_disk = || {
            let files = std::fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().metadata().unwrap().len());
            files.fold((0, 0), |n, len| (n.0 + 1, n.1 + len))
        };
        let mut l = Log::default();
        for i in 1..=200_000u64 {
            l.insert(Sid::new(i, 0), f(i));
            l.spill(&sp);
        }
        let (files, bytes) = on_disk();
        assert!(files > 10 && bytes > 5 << 20, "{files} {bytes}");
        let (mem, before) = (l.mem(), l.clone());
        let check = |l: &Log| {
            assert_eq!(l.cold_mem, l.cold.iter().map(|s| s.mem()).sum::<usize>());
            assert_eq!(l.cold_len, l.cold.iter().map(|s| s.ids.len()).sum::<usize>());
            for s in &l.cold {
                assert_eq!(s.live, s.len.iter().map(|n| *n as u64).sum::<u64>());
            }
        };
        // (a part of each file one by one, and the rest at once; one stays of every few thousand)
        let stays = |i: u64| i.is_multiple_of(5000);
        for i in (1..=150_000).filter(|i| !stays(*i) && i % 50 == 0) {
            assert!(l.remove(&Sid::new(i, 0)));
        }
        check(&l);
        let rest: Vec<Sid> = (1..=150_000).filter(|i| !stays(*i)).map(|i| Sid::new(i, 0)).collect();
        for some in rest.chunks(1000) {
            l.remove_all(some, |_| {});
        }
        check(&l);
        // (the copy has its own still)
        assert!(before.range(..).map(|(i, _)| i.ms).eq(1..=200_000));
        assert_eq!(before.get(&Sid::new(77, 0)).unwrap(), &*f(77).into_raw());
        drop(before);
        let (few, left) = on_disk();
        assert!(
            few < files / 2 && left < bytes / 2,
            "{few} of {files}, {left} of {bytes}"
        );
        assert!(l.mem() < mem * 2 / 3, "{} of {mem}", l.mem());
        let want = (1..=200_000).filter(|i| *i > 150_000 || stays(*i));
        assert!(l
            .range(..)
            .map(|(i, x)| (i.ms, x.into_owned()))
            .eq(want.map(|i| (i, f(i).into_raw()))));
        // (where no file can be made the old one stays)
        let mut b = l.clone();
        let whole = b.cold.iter().position(|s| s.ids.len() > 5000).unwrap();
        let ids: Vec<Sid> = b.cold[whole].ids.to_vec();
        std::fs::rename(&dir, dir.with_extension("away")).unwrap();
        b.remove_all(&ids[1..], |_| {});
        check(&b);
        assert!(b.get(&ids[0]).is_some_and(|x| !x.is_empty()));
        std::fs::rename(dir.with_extension("away"), &dir).unwrap();
        l.cut(Sid::new(190_000, 0));
        check(&l);
        drop((b, l));
        assert_eq!(on_disk().0, 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn what_is_cut_at_the_start_is_gone_and_counted() {
        let dir = std::env::temp_dir().join(format!("kv-cut-{}", std::process::id()));
        let sp = Spill::new(Some(dir.clone()), 60_000).unwrap();
        let mut l = Log::default();
        for i in 1..=20_000u64 {
            l.insert(Sid::new(i, 0), f(i));
            if i <= 12_000 {
                l.spill(&sp);
            }
        }
        assert!(l.cold.len() > 1 && l.hot.len() > 3);
        for last in [0, 1, 5, 700, 6000, 11_990, 13_000, 13_003, 19_000, 19_999, 20_000] {
            l.cut(Sid::new(last, 0));
            assert_eq!(l.len() as u64, 20_000 - last, "{last}");
            assert!(l.ids(..).map(|s| s.ms).eq(last + 1..=20_000), "{last}");
            let want: usize = l.hot.iter().rev().skip(1).map(|b| b.mem()).sum();
            assert_eq!(l.hot_mem, want, "{last}");
            let bytes: usize = l.hot.iter().flat_map(|b| b.len.iter()).map(|n| *n as usize).sum();
            assert_eq!(l.hot_bytes, bytes, "{last}");
            let next = Sid::new(last + 1, 0);
            assert_eq!(l.get(&next).is_some(), last < 20_000);
        }
        drop(l);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_copy_shares_its_full_blocks_and_writes_stay_apart() {
        let mut l = Log::default();
        for i in 1..=10_000u64 {
            l.insert(Sid::new(i, 0), f(i));
        }
        let n = l.hot.len();
        assert!(n > 2, "one block only");
        let before = l.clone();
        let mut c = l.clone();
        // (a snapshot holds `before` while writes go on: only the blocks written are copied)
        c.insert(Sid::new(10_001, 0), f(10_001));
        assert!(c.remove(&Sid::new(5, 0)));
        let shared = (0..n).filter(|&k| Arc::ptr_eq(&c.hot[k], &l.hot[k])).count();
        assert_eq!(
            shared,
            n - 2,
            "the first and the last block are copied, the rest shared"
        );
        assert!(l == before);
        assert_eq!(l.len(), 10_000);
        assert_eq!(c.len(), 10_000);
        assert!(l.contains_key(&Sid::new(5, 0)) && !c.contains_key(&Sid::new(5, 0)));
        assert!(c.contains_key(&Sid::new(10_001, 0)) && !l.contains_key(&Sid::new(10_001, 0)));
    }

    #[test]
    fn blocks_keep_order_through_inserts_deletes_and_ranges() {
        let mut l = Log::default();
        let n = 5000u64;
        for i in (1..=n).filter(|i| i % 10 != 3) {
            l.insert(Sid::new(i, 0), f(i));
        }
        assert!(l.hot.len() > 1, "one block only");
        // (out of order: into its place, and a replacement)
        for i in (3..=n).step_by(10) {
            l.insert(Sid::new(i, 0), f(i));
        }
        l.insert(Sid::new(7, 0), f(7));
        assert_eq!(l.len(), n as usize);
        let all: Vec<u64> = l.ids(..).map(|s| s.ms).collect();
        assert_eq!(all, (1..=n).collect::<Vec<_>>());
        // (deletes of most of a block compact it)
        for i in 1..=n {
            if i % 4 != 0 {
                assert!(l.remove(&Sid::new(i, 0)));
            }
        }
        assert!(!l.remove(&Sid::new(1, 0)));
        assert_eq!(l.len(), (n / 4) as usize);
        assert_eq!(
            l.hot_bytes,
            (1..=n).filter(|i| i % 4 == 0).map(|i| f(i).size()).sum::<usize>()
        );
        for i in (4..=n).step_by(4) {
            assert_eq!(l.get(&Sid::new(i, 0)).as_deref(), Some(f(i).raw()));
            assert!(l.contains_key(&Sid::new(i, 0)));
            assert!(!l.contains_key(&Sid::new(i - 1, 0)));
        }
        let back: Vec<u64> = l
            .range(Sid::new(10, 0)..=Sid::new(4000, 0))
            .rev()
            .take(3)
            .map(|(s, _)| s.ms)
            .collect();
        assert_eq!(back, vec![4000, 3996, 3992]);
        assert_eq!(l.first_id(), Some(Sid::new(4, 0)));
        assert_eq!(l.last_id(), Some(Sid::new(n, 0)));
        assert!(l.mem() >= l.hot_bytes);
        let c = l.clone();
        assert!(c == l);
    }
}
