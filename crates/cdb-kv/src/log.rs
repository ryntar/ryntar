//! The entries of a stream. The newest ones are in memory; once those take more than a set size, the oldest
//! are moved to a segment file, and memory keeps only their ids and places (28 bytes an entry), so a stream
//! may be larger than memory. Segment files are a spill, not a record: the journal and the snapshots hold
//! every entry, and the files are removed when the store opens.
use crate::stream::{Fields, Sid};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Write};
use std::ops::{Bound, RangeBounds};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

/// Where and when entries are moved out of memory.
#[derive(Debug, Default)]
pub struct Spill {
    /// The directory of the segment files; None: streams stay in memory, as in Redis.
    pub dir: Option<PathBuf>,
    /// Bytes of fields a stream keeps in memory before the oldest half goes to a file; 0: never.
    pub hot_max: AtomicUsize,
    seq: AtomicU64,
}

impl Spill {
    /// Spills into `dir`, which is made and emptied of the files of an earlier run.
    pub fn new(dir: Option<PathBuf>, hot_max: usize) -> io::Result<Spill> {
        if let Some(d) = &dir {
            std::fs::create_dir_all(d)?;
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
            ..Default::default()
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

impl SegFile {
    fn read(&self, at: u64, len: u32) -> Fields {
        let mut b = vec![0u8; len as usize];
        #[cfg(unix)]
        let r = std::os::unix::fs::FileExt::read_exact_at(&self.file, &mut b, at);
        #[cfg(windows)]
        let r = {
            let mut done = 0;
            let mut r = Ok(());
            while done < b.len() {
                match std::os::windows::fs::FileExt::seek_read(&self.file, &mut b[done..], at + done as u64) {
                    Ok(0) => {
                        r = Err(io::ErrorKind::UnexpectedEof.into());
                        break;
                    }
                    Ok(n) => done += n,
                    Err(e) => {
                        r = Err(e);
                        break;
                    }
                }
            }
            r
        };
        if let Err(e) = r {
            // (the file is ours and was written whole; a read error leaves the entry without fields)
            eprintln!("kv: reading a stream segment {} failed: {e}", self.path.display());
            b.clear();
        }
        Fields::from_raw(b.into_boxed_slice())
    }
}

/// Entries in a file: the live ones, in id order.
#[derive(Clone, Debug)]
struct Seg {
    file: Arc<SegFile>,
    ids: Vec<Sid>,
    at: Vec<u64>,
    len: Vec<u32>,
}

impl Seg {
    fn bounds(&self, lo: Bound<&Sid>, hi: Bound<&Sid>) -> std::ops::Range<usize> {
        let a = match lo {
            Bound::Included(x) => self.ids.partition_point(|i| i < x),
            Bound::Excluded(x) => self.ids.partition_point(|i| i <= x),
            Bound::Unbounded => 0,
        };
        let b = match hi {
            Bound::Included(x) => self.ids.partition_point(|i| i <= x),
            Bound::Excluded(x) => self.ids.partition_point(|i| i < x),
            Bound::Unbounded => self.ids.len(),
        };
        a..b.max(a)
    }

    fn fields(&self, k: usize) -> Fields {
        self.file.read(self.at[k], self.len[k])
    }
}

#[derive(Clone, Debug, Default)]
pub struct Log {
    /// Older entries, in files; all of them before those in memory.
    cold: Vec<Seg>,
    cold_len: usize,
    hot: BTreeMap<Sid, Fields>,
    hot_bytes: usize,
}

impl PartialEq for Log {
    fn eq(&self, o: &Log) -> bool {
        self.len() == o.len() && self.range(..).zip(o.range(..)).all(|(a, b)| a == b)
    }
}

impl Log {
    pub fn len(&self) -> usize {
        self.cold_len + self.hot.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Entries in files.
    pub fn cold_len(&self) -> usize {
        self.cold_len
    }
    pub fn first_id(&self) -> Option<Sid> {
        match self.cold.first() {
            Some(s) => s.ids.first().copied(),
            None => self.hot.keys().next().copied(),
        }
    }
    pub fn last_id(&self) -> Option<Sid> {
        match self.hot.keys().next_back() {
            Some(id) => Some(*id),
            None => self.cold.last().and_then(|s| s.ids.last().copied()),
        }
    }

    /// Adds an entry with an id above all there are.
    pub fn insert(&mut self, id: Sid, f: Fields) {
        self.hot_bytes += f.size();
        if let Some(old) = self.hot.insert(id, f) {
            self.hot_bytes -= old.size();
        }
    }

    fn seg_of(&self, id: &Sid) -> Option<(usize, usize)> {
        if self.hot.keys().next().is_some_and(|h| id >= h) {
            return None;
        }
        let s = self.cold.partition_point(|s| s.ids.last().is_some_and(|l| l < id));
        let seg = self.cold.get(s)?;
        let k = seg.ids.binary_search(id).ok()?;
        Some((s, k))
    }

    pub fn remove(&mut self, id: &Sid) -> bool {
        if let Some(f) = self.hot.remove(id) {
            self.hot_bytes -= f.size();
            return true;
        }
        let Some((s, k)) = self.seg_of(id) else {
            return false;
        };
        let seg = &mut self.cold[s];
        seg.ids.remove(k);
        seg.at.remove(k);
        seg.len.remove(k);
        if seg.ids.is_empty() {
            self.cold.remove(s);
        }
        self.cold_len -= 1;
        true
    }

    pub fn contains_key(&self, id: &Sid) -> bool {
        self.hot.contains_key(id) || self.seg_of(id).is_some()
    }

    pub fn get(&self, id: &Sid) -> Option<Cow<'_, Fields>> {
        if let Some(f) = self.hot.get(id) {
            return Some(Cow::Borrowed(f));
        }
        let (s, k) = self.seg_of(id)?;
        Some(Cow::Owned(self.cold[s].fields(k)))
    }

    /// Entries with ids in `r`, in order; those in files are read as they are reached.
    pub fn range<R: RangeBounds<Sid>>(&self, r: R) -> impl DoubleEndedIterator<Item = (Sid, Cow<'_, Fields>)> + '_ {
        let (lo, hi) = (r.start_bound().cloned(), r.end_bound().cloned());
        let cold = self
            .cold_parts(lo, hi)
            .flat_map(|(seg, rg)| rg.map(move |k| (seg.ids[k], Cow::Owned(seg.fields(k)))));
        let hot = self.hot.range((lo, hi)).map(|(id, f)| (*id, Cow::Borrowed(f)));
        cold.chain(hot)
    }

    /// The ids in `r`, without reading any file.
    pub fn ids<R: RangeBounds<Sid>>(&self, r: R) -> impl DoubleEndedIterator<Item = Sid> + '_ {
        let (lo, hi) = (r.start_bound().cloned(), r.end_bound().cloned());
        let cold = self
            .cold_parts(lo, hi)
            .flat_map(|(seg, rg)| seg.ids[rg].iter().copied());
        cold.chain(self.hot.range((lo, hi)).map(|(id, _)| *id))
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
            .map(move |s| (s, s.bounds(lo.as_ref(), hi.as_ref())))
            .filter(|(_, r)| !r.is_empty())
    }

    /// Bytes per entry of the entries in memory, from a few of them, and what files cost in memory.
    pub fn mem(&self) -> usize {
        let n = self.hot.len();
        let avg = self.hot_bytes.checked_div(n).unwrap_or(0);
        // (the packed fields with the allocator's rounding, and the entry's place in the tree)
        n * (avg.next_multiple_of(16) + 40) + self.cold_len * 28 + self.cold.len() * 96
    }

    /// Moves the oldest half of the entries in memory to a file when they take more than the set size.
    pub fn spill(&mut self, sp: &Spill) {
        let max = sp.hot_max.load(Relaxed);
        let Some(dir) = &sp.dir else { return };
        if max == 0 || self.hot_bytes <= max || self.hot.len() < 2 {
            return;
        }
        let path = dir.join(format!("{:016x}.seg", sp.seq.fetch_add(1, Relaxed)));
        let file = match File::options().read(true).write(true).create_new(true).open(&path) {
            Ok(f) => f,
            Err(e) => {
                eprintln!("kv: a stream segment cannot be made in {}: {e}", dir.display());
                return;
            }
        };
        let file = SegFile { file, path };
        let goal = self.hot_bytes / 2;
        let (mut ids, mut at, mut len) = (Vec::new(), Vec::new(), Vec::new());
        let mut w = io::BufWriter::with_capacity(1 << 20, &file.file);
        let (mut pos, mut moved) = (0u64, 0usize);
        for (id, f) in &self.hot {
            if moved >= goal {
                break;
            }
            if let Err(e) = w.write_all(f.raw()) {
                eprintln!("kv: writing a stream segment failed: {e}");
                return;
            }
            ids.push(*id);
            at.push(pos);
            len.push(f.size() as u32);
            pos += f.size() as u64;
            moved += f.size();
        }
        if let Err(e) = w.flush() {
            eprintln!("kv: writing a stream segment failed: {e}");
            return;
        }
        drop(w);
        for id in &ids {
            if let Some(f) = self.hot.remove(id) {
                self.hot_bytes -= f.size();
            }
        }
        self.cold_len += ids.len();
        self.cold.push(Seg {
            file: Arc::new(file),
            ids,
            at,
            len,
        });
    }
}
