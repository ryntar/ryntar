//! The journal of an index on a single node (ADR-0046): every write is in it, on the disk, before it is acknowledged.
//! A write is in the memory only until its shard writes its buffer into a segment; after a crash the journal has what
//! was lost with the memory, and the start of the server does those operations again ([`crate::index::Index::replay`]).
//!
//! The files are `{uuid}/journal-{generation}.log`: a head, then batches. A batch is what several requests had to write
//! at once, with one checksum and one sync. A file is only ever appended to by the process that made it; it goes as a
//! whole, once every operation in it is in a segment the manifest of its shard names.
use crate::error::{EsError, EsResult};
use rdb_common::sync::{Arc, Mutex, MutexGuard};
use rdb_format::storage::{Append, Storage};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const MAGIC: &[u8; 8] = b"RYNJRNL1";
/// magic, generation, mark, synced bytes of the file before, checksum
const HEAD: usize = 8 + 8 + 8 + 8 + 4;
/// mark, length, checksum, synced bytes of this file before the batch, length before it was compressed (0: it is not)
const BATCH: usize = 8 + 4 + 4 + 8 + 4;
/// A smaller batch is not compressed.
const SMALL: usize = 2 << 10;
/// A batch is closed at this size, and operations that wait for a sync are written at this size.
const PIECE: usize = 1 << 20;
/// A file of this size gives way to a new one as soon as something in it is in a segment.
const ROLL: u64 = 4 << 20;
/// A journal nobody writes to any more has no files after this time.
const IDLE: std::time::Duration = std::time::Duration::from_secs(20);

/// A write of a document.
#[derive(Clone, Debug, PartialEq)]
pub struct Op {
    pub shard: u32,
    pub seq_no: u64,
    pub version: u64,
    pub id: Box<str>,
    /// the source and the routing; `None`: the document was deleted
    pub doc: Option<(Arc<[u8]>, Option<Box<str>>)>,
}

impl Op {
    fn size(&self) -> usize {
        let doc = self.doc.as_ref();
        64 + self.id.len() + doc.map_or(0, |(s, r)| s.len() + r.as_ref().map_or(0, |r| r.len()))
    }

    /// Everything but the source, which is written behind it.
    fn put(&self, out: &mut Vec<u8>) {
        let text = |out: &mut Vec<u8>, b: &[u8]| {
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        };
        out.push(match &self.doc {
            None => 0,
            Some((_, None)) => 1,
            Some((_, Some(_))) => 2,
        });
        out.extend_from_slice(&self.shard.to_le_bytes());
        out.extend_from_slice(&self.seq_no.to_le_bytes());
        out.extend_from_slice(&self.version.to_le_bytes());
        text(out, self.id.as_bytes());
        if let Some((source, routing)) = &self.doc {
            if let Some(r) = routing {
                text(out, r.as_bytes());
            }
            out.extend_from_slice(&(source.len() as u32).to_le_bytes());
        }
    }

    fn source(&self) -> &[u8] {
        self.doc.as_ref().map_or(&[], |d| &d.0)
    }

    /// The operation `b` begins with, which goes on behind it.
    fn take(b: &mut &[u8]) -> Option<Op> {
        fn bytes<'a>(b: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
            let (now, rest) = b.split_at_checked(n)?;
            *b = rest;
            Some(now)
        }
        let kind = bytes(b, 1)?[0];
        let shard = u32::from_le_bytes(bytes(b, 4)?.try_into().ok()?);
        let seq_no = u64::from_le_bytes(bytes(b, 8)?.try_into().ok()?);
        let version = u64::from_le_bytes(bytes(b, 8)?.try_into().ok()?);
        let mut text = || {
            let n = u32::from_le_bytes(bytes(b, 4)?.try_into().ok()?);
            bytes(b, n as usize)
        };
        let id = std::str::from_utf8(text()?).ok()?.into();
        let doc = match kind {
            0 => None,
            1 => Some((Arc::from(text()?), None)),
            2 => {
                let routing = std::str::from_utf8(text()?).ok()?.into();
                Some((Arc::from(text()?), Some(routing)))
            }
            _ => return None,
        };
        Some(Op {
            shard,
            seq_no,
            version,
            id,
            doc,
        })
    }
}

/// What a file has of each shard: the number after the highest one of its operations.
#[derive(Default, Clone, Debug)]
struct Upto {
    of: Vec<u64>,
    ops: u64,
}

impl Upto {
    fn note(&mut self, op: &Op) {
        let s = op.shard as usize;
        if self.of.len() <= s {
            self.of.resize(s + 1, 0);
        }
        self.of[s] = self.of[s].max(op.seq_no + 1);
        self.ops += 1;
    }

    /// All of it is in segments.
    fn within(&self, settled: &[AtomicU64]) -> bool {
        let of = |s: usize| settled.get(s).map_or(0, |x| x.load(Ordering::SeqCst));
        self.of.iter().enumerate().all(|(s, n)| *n <= of(s))
    }
}

struct Closed {
    path: String,
    len: u64,
    upto: Upto,
}

struct Open {
    path: String,
    mark: [u8; 8],
    file: Box<dyn Append>,
    len: u64,
    synced: u64,
    upto: Upto,
}

/// The files, oldest first. Who has them writes and syncs for all that wait.
struct Files {
    old: Vec<Closed>,
    open: Option<Open>,
    next: u64,
    /// the synced bytes of the last file that was closed
    before: u64,
    last_write: std::time::Instant,
}

#[derive(Default)]
struct Queue {
    ops: Vec<Op>,
    bytes: usize,
    /// operations put in so far
    added: u64,
}

pub struct Journal {
    storage: Arc<dyn Storage>,
    dir: String,
    queue: Mutex<Queue>,
    files: Mutex<Files>,
    /// whether somebody writes for all that wait; those are woken together when it is done (on a lock they would go on
    /// one by one, each behind the sync of the next request)
    busy: Mutex<bool>,
    done: rdb_common::sync::Condvar,
    /// of the operations put in, how many are written and how many are synced
    written: AtomicU64,
    synced: AtomicU64,
    /// by shard: the operations below this number are in segments the manifest names
    settled: Vec<AtomicU64>,
    bytes: AtomicU64,
    ops: AtomicU64,
    /// it could not be written: nothing is taken until [`Journal::restart`]
    failed: AtomicBool,
    why: Mutex<String>,
    /// the files stay when it is dropped
    keep: AtomicBool,
}

/// (a journal whose writer panicked is one that failed, not one that is gone)
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn refused(why: &str) -> EsError {
    EsError::new(
        500,
        "translog_exception",
        format!("the journal of the index cannot be written: {why}"),
    )
}

fn generation(path: &str) -> Option<u64> {
    let name = path.rsplit('/').next()?;
    name.strip_prefix("journal-")?.strip_suffix(".log")?.parse().ok()
}

/// The files of the journal in the directory of an index, oldest first.
pub fn files(storage: &dyn Storage, dir: &str) -> EsResult<Vec<String>> {
    let mut all: Vec<(u64, String)> = storage
        .list(dir)?
        .into_iter()
        .filter(|p| p.strip_prefix(dir).is_some_and(|r| r.matches('/').count() == 1))
        .filter_map(|p| Some((generation(&p)?, p)))
        .collect();
    all.sort();
    Ok(all.into_iter().map(|f| f.1).collect())
}

/// Puts the files out of the way of a start, without deleting them.
pub fn set_aside(storage: &dyn Storage, dir: &str) -> EsResult<()> {
    for f in files(storage, dir)? {
        // (one that was put aside before, under the same number, stays too)
        let names = std::iter::once(format!("{f}.stale")).chain((1..).map(|n| format!("{f}.{n}.stale")));
        for to in names {
            if !storage.exists(&to)? {
                storage.rename(&f, &to)?;
                break;
            }
        }
    }
    Ok(())
}

/// What the reading of a file ended with.
struct Read {
    valid: u64,
    upto: Upto,
}

/// Reads the batches of a file. The end of one may be missing: the process, or the machine, ended while it was written,
/// and nothing of that was acknowledged. A place that is damaged before the end of what was synced is an error.
fn read(
    storage: &dyn Storage,
    path: &str,
    synced: u64,
    each: &mut dyn FnMut(Op) -> EsResult<()>,
) -> EsResult<(Read, u64)> {
    let damaged = |at: u64| damaged(path, at);
    let size = storage.size(path)?;
    let open = storage.open_read(path)?;
    let get = |at: u64, n: usize| match &open {
        Some(f) => f.read_at(at, n),
        None => storage.read_at(path, at, n),
    };
    let u64_at = |b: &[u8], at: usize| u64::from_le_bytes(b[at..at + 8].try_into().unwrap_or_default());
    let u32_at = |b: &[u8], at: usize| u32::from_le_bytes(b[at..at + 4].try_into().unwrap_or_default());
    let mut upto = Upto::default();
    let head = if size < HEAD as u64 { Vec::new() } else { get(0, HEAD)? };
    if head.is_empty() || &head[..8] != MAGIC || u32_at(&head, 32) != crc32fast::hash(&head[..32]) {
        return if synced > 0 || !is_blank(&head) {
            Err(damaged(0))
        } else {
            Ok((Read { valid: 0, upto }, 0))
        };
    }
    let (mark, before) = (head[16..24].to_vec(), u64_at(&head, 24));
    // a batch at `at`: what was synced before it, its length before it was compressed, and its operations
    let batch = |at: u64| -> EsResult<Option<(u64, u32, Vec<u8>)>> {
        if size - at < BATCH as u64 {
            return Ok(None);
        }
        let h = get(at, BATCH)?;
        let n = u32_at(&h, 8) as u64;
        if h[..8] != mark[..] || n > size - at - BATCH as u64 {
            return Ok(None);
        }
        let body = get(at + BATCH as u64, n as usize)?;
        let mut sum = crc32fast::Hasher::new();
        sum.update(&h[16..]);
        sum.update(&body);
        Ok((sum.finalize() == u32_at(&h, 12)).then(|| (u64_at(&h, 16), u32_at(&h, 24), body)))
    };
    let mut at = HEAD as u64;
    while at < size {
        let Some((_, raw, body)) = batch(at)? else { break };
        let next = at + (BATCH + body.len()) as u64;
        let body = match raw {
            0 => body,
            n => lz4_flex::block::decompress(&body, n as usize).map_err(|_| damaged(at))?,
        };
        let mut rest = &body[..];
        while !rest.is_empty() {
            let op = Op::take(&mut rest).ok_or_else(|| damaged(at))?;
            upto.note(&op);
            each(op)?;
        }
        at = next;
    }
    if at < synced {
        return Err(damaged(at));
    }
    // (a batch written after a sync says how far the file was synced then)
    let mut from = at + 1;
    while from < size {
        let n = PIECE.min((size - from) as usize);
        let piece = get(from, n)?;
        for i in memchr::memmem::find_iter(&piece, &mark) {
            if batch(from + i as u64)?.is_some_and(|(synced, ..)| synced > at) {
                return Err(damaged(at));
            }
        }
        if n < PIECE {
            break;
        }
        from += (n - mark.len() + 1) as u64;
    }
    if at < size {
        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "the end of a journal was not written to the end: those writes were not acknowledged"; file = path, bytes = size - at);
    }
    Ok((Read { valid: at, upto }, before))
}

impl Journal {
    /// The journal of an index of `shards` shards: what its files hold goes through `each` first, in the order it was
    /// written.
    pub fn open(
        storage: Arc<dyn Storage>,
        dir: &str,
        shards: u32,
        each: &mut dyn FnMut(Op) -> EsResult<()>,
    ) -> EsResult<Journal> {
        let paths = files(&*storage, dir)?;
        // (a file says how far the one before it was synced: the one that was written, not one that got no head)
        let mut synced = vec![0; paths.len()];
        let mut last = None;
        for (i, p) in paths.iter().enumerate() {
            if let Some(before) = read_head(&*storage, p)? {
                if let Some(l) = last.replace(i) {
                    synced[l] = before;
                }
            }
        }
        let mut old = Vec::new();
        let mut before = 0;
        for (p, synced) in paths.iter().zip(synced) {
            let (r, _) = read(&*storage, p, synced, each)?;
            // (one that got no head says nothing of the one before it)
            if r.valid > 0 {
                before = r.valid;
            }
            old.push(Closed {
                path: p.clone(),
                len: r.valid,
                upto: r.upto,
            });
        }
        // (what was read may be in the hands of the system only, and the next file will say that it is on the disk)
        if let Some(last) = old.iter().rev().find(|c| c.len > 0) {
            storage.sync(&last.path)?;
        }
        let next = paths.last().and_then(|p| generation(p)).map_or(1, |g| g + 1);
        let j = Journal {
            storage,
            dir: dir.to_string(),
            queue: Mutex::new(Queue::default()),
            files: Mutex::new(Files {
                old,
                open: None,
                next,
                before,
                last_write: std::time::Instant::now(),
            }),
            busy: Mutex::new(false),
            done: rdb_common::sync::Condvar::new(),
            written: AtomicU64::new(0),
            synced: AtomicU64::new(0),
            settled: (0..shards).map(|_| AtomicU64::new(0)).collect(),
            bytes: AtomicU64::new(0),
            ops: AtomicU64::new(0),
            failed: AtomicBool::new(false),
            why: Mutex::new(String::new()),
            keep: AtomicBool::new(false),
        };
        j.count(&lock(&j.files));
        Ok(j)
    }

    fn count(&self, f: &Files) {
        let open = f.open.as_ref();
        let bytes = f.old.iter().map(|c| c.len).sum::<u64>() + open.map_or(0, |o| o.len);
        let ops = f.old.iter().map(|c| c.upto.ops).sum::<u64>() + open.map_or(0, |o| o.upto.ops);
        self.bytes.store(bytes, Ordering::Relaxed);
        self.ops.store(ops, Ordering::Relaxed);
    }

    /// Operations and bytes in the files.
    pub fn size(&self) -> (u64, u64) {
        (self.ops.load(Ordering::Relaxed), self.bytes.load(Ordering::Relaxed))
    }

    /// Before an operation is done: one that could not be written down is not done.
    pub fn check(&self) -> EsResult<()> {
        if !self.failed.load(Ordering::SeqCst) {
            return Ok(());
        }
        let mut e = refused(&lock(&self.why));
        (e.status, e.typ) = (429, "cluster_block_exception".into());
        Err(e)
    }

    pub fn has_failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    /// Puts an operation in. It is done under the lock of its shard, so the operations of a shard are in the order of
    /// their numbers.
    pub fn add(&self, op: Op) {
        let mut q = lock(&self.queue);
        q.bytes += op.size();
        q.ops.push(op);
        q.added += 1;
    }

    /// Whether there is nothing to look after.
    pub fn is_empty(&self) -> bool {
        self.size().0 == 0 && !self.has_failed() && lock(&self.queue).ops.is_empty()
    }

    /// Whether so much waits that it should be written, synced or not.
    pub fn is_much(&self) -> bool {
        lock(&self.queue).bytes >= PIECE
    }

    /// Everything put in before the call is in the file when this returns, and with `sync` on the disk. `mapping`
    /// writes down the mapping the operations were made with, before them. Requests that come while another one syncs
    /// are written together after it, with one sync.
    pub fn commit(&self, sync: bool, mapping: &dyn Fn() -> EsResult<()>) -> EsResult<()> {
        let done = if sync { &self.synced } else { &self.written };
        let target = lock(&self.queue).added;
        if done.load(Ordering::SeqCst) >= target {
            return Ok(());
        }
        let mut busy = lock(&self.busy);
        while *busy {
            busy = self.done.wait(busy).unwrap_or_else(|p| p.into_inner());
            if done.load(Ordering::SeqCst) >= target {
                return Ok(());
            }
        }
        if done.load(Ordering::SeqCst) >= target {
            return Ok(());
        }
        if self.has_failed() {
            return Err(refused(&lock(&self.why)));
        }
        *busy = true;
        drop(busy);
        struct Turn<'a>(&'a Journal);
        impl Drop for Turn<'_> {
            fn drop(&mut self) {
                *lock(&self.0.busy) = false;
                self.0.done.notify_all();
            }
        }
        // (dropped after `files` and `broken`)
        let _turn = Turn(self);
        let mut files = lock(&self.files);
        let (ops, added) = {
            let mut q = lock(&self.queue);
            q.bytes = 0;
            (std::mem::take(&mut q.ops), q.added)
        };
        /// Whatever ends this half way, a panic too, leaves a journal that failed.
        struct Broken<'a>(&'a AtomicBool);
        impl Drop for Broken<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let broken = Broken(&self.failed);
        let r = mapping().and_then(|()| self.write(&mut files, &ops, sync));
        self.count(&files);
        match r {
            Ok(()) => {
                self.written.store(added, Ordering::SeqCst);
                if sync {
                    self.synced.store(added, Ordering::SeqCst);
                }
                std::mem::forget(broken);
                Ok(())
            }
            Err(e) => {
                rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Error, "the journal cannot be written: the index takes no writes until its buffers are written out"; index = self.dir.as_str(), error = e.reason.as_str());
                *lock(&self.why) = e.reason.clone();
                Err(refused(&e.reason))
            }
        }
    }

    fn write(&self, files: &mut Files, ops: &[Op], sync: bool) -> EsResult<()> {
        if files.open.is_none() {
            if ops.is_empty() {
                return Ok(());
            }
            files.open = Some(self.create(files)?);
        }
        let Some(open) = files.open.as_mut() else {
            return Ok(());
        };
        let mut buf: Vec<u8> = Vec::new();
        // (`large`: a source that is written from where it is, behind the others: a copy of it may be more than the memory
        // has left)
        let mut packed: Vec<u8> = Vec::new();
        let mut put = |open: &mut Open, buf: &mut Vec<u8>, large: &[u8]| -> EsResult<()> {
            // (a journal is as many bytes as the documents, beside what the segments take: a slow disk is the limit of a
            // bulk load, and the time this takes is less than the writing)
            if large.is_empty() && buf.len() >= SMALL {
                let raw = &buf[BATCH..];
                packed.resize(BATCH + lz4_flex::block::get_maximum_output_size(raw.len()), 0);
                let n = lz4_flex::block::compress_into(raw, &mut packed[BATCH..]).unwrap_or(raw.len());
                if n < raw.len() / 8 * 7 {
                    let raw = raw.len() as u32;
                    packed.truncate(BATCH + n);
                    packed[24..28].copy_from_slice(&raw.to_le_bytes());
                    std::mem::swap(buf, &mut packed);
                }
            }
            let n = u32::try_from(buf.len() - BATCH + large.len())
                .map_err(|_| EsError::new(413, "content_too_long_exception", "an operation of more than 4 GB"))?;
            buf[..8].copy_from_slice(&open.mark);
            buf[8..12].copy_from_slice(&n.to_le_bytes());
            buf[16..24].copy_from_slice(&open.synced.to_le_bytes());
            let mut sum = crc32fast::Hasher::new();
            sum.update(&buf[16..]);
            sum.update(large);
            buf[12..16].copy_from_slice(&sum.finalize().to_le_bytes());
            open.file.write_all(buf)?;
            open.file.write_all(large)?;
            open.len += (buf.len() + large.len()) as u64;
            buf.clear();
            Ok(())
        };
        for op in ops {
            if buf.is_empty() {
                buf.resize(BATCH, 0);
            }
            op.put(&mut buf);
            open.upto.note(op);
            let source = op.source();
            if source.len() >= PIECE / 4 {
                put(open, &mut buf, source)?;
                continue;
            }
            buf.extend_from_slice(source);
            if buf.len() >= PIECE {
                put(open, &mut buf, &[])?;
            }
        }
        if !buf.is_empty() {
            put(open, &mut buf, &[])?;
        }
        if sync && open.synced < open.len {
            open.file.sync()?;
            open.synced = open.len;
        }
        files.last_write = std::time::Instant::now();
        Ok(())
    }

    fn create(&self, files: &mut Files) -> EsResult<Open> {
        use std::hash::{BuildHasher, Hasher};
        let path = format!("{}/journal-{:020}.log", self.dir, files.next);
        let mark = std::hash::RandomState::new().build_hasher().finish().to_le_bytes();
        let mut head = Vec::with_capacity(HEAD);
        head.extend_from_slice(MAGIC);
        head.extend_from_slice(&files.next.to_le_bytes());
        head.extend_from_slice(&mark);
        head.extend_from_slice(&files.before.to_le_bytes());
        head.extend_from_slice(&crc32fast::hash(&head).to_le_bytes());
        // (the number is not used again, whatever becomes of the file)
        files.next += 1;
        let mut file = self.storage.append(&path)?;
        if let Err(e) = file.write_all(&head) {
            // (a file without a head tells nothing; it goes, as there is no room for one)
            drop(file);
            let _ = self.storage.delete(&path);
            return Err(e.into());
        }
        Ok(Open {
            path,
            mark,
            file,
            len: HEAD as u64,
            synced: 0,
            upto: Upto::default(),
        })
    }

    /// The manifest of the shard is on the disk, with every operation below `next` in its segments.
    pub fn settle(&self, shard: u32, next: u64) {
        if let Some(s) = self.settled.get(shard as usize) {
            s.store(next, Ordering::SeqCst);
        }
    }

    /// Deletes the files whose operations are all in segments. `end`: no more writes come for now.
    pub fn trim(&self, end: bool) -> EsResult<()> {
        // (who writes at the moment trims later)
        let mut files = match self.files.try_lock() {
            Ok(f) => f,
            Err(_) if !end => return Ok(()),
            Err(_) => lock(&self.files),
        };
        let idle = end || files.last_write.elapsed() >= IDLE;
        let close = files
            .open
            .as_ref()
            .is_some_and(|o| o.len >= ROLL || (idle && o.upto.within(&self.settled)));
        if close {
            // (what the next file says of this one must be so)
            if let Some(o) = files.open.as_mut().filter(|o| o.synced < o.len) {
                // (what is not on disk now may never be, though the next sync says so: only a new file is sure)
                if let Err(e) = o.file.sync() {
                    let e = EsError::from(e);
                    *lock(&self.why) = e.reason.clone();
                    self.failed.store(true, Ordering::SeqCst);
                    return Err(refused(&e.reason));
                }
                o.synced = o.len;
            }
            self.close(&mut files);
        }
        // (from the oldest on: an operation is never there without those after it)
        while files.old.first().is_some_and(|c| c.upto.within(&self.settled)) {
            self.storage.delete(&files.old[0].path)?;
            files.old.remove(0);
        }
        self.count(&files);
        Ok(())
    }

    fn close(&self, files: &mut Files) {
        if let Some(o) = files.open.take() {
            files.before = o.synced;
            files.old.push(Closed {
                path: o.path,
                len: o.len,
                upto: o.upto,
            });
        }
    }

    /// After a failure, once every operation that was put in before it is in segments: goes on with a new file. (The old
    /// one is not written to again: nobody knows what a failed write or sync has left of it.)
    pub fn restart(&self) -> EsResult<()> {
        {
            let mut files = lock(&self.files);
            self.close(&mut files);
        }
        self.trim(true)?;
        self.failed.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Whether the files stay when the journal is dropped: the server closes, or is not through with its start.
    pub fn keep_files(&self, keep: bool) {
        self.keep.store(keep, Ordering::SeqCst);
    }
}

/// A file whose beginning never came to the disk: it is all zeros there. (The machine stopped while the file was new:
/// nothing in it was synced, so nothing acknowledged.)
fn is_blank(start: &[u8]) -> bool {
    start.iter().all(|b| *b == 0)
}

fn damaged(path: &str, at: u64) -> EsError {
    EsError::new(
        500,
        "translog_corrupted_exception",
        format!("[{path}] is damaged at byte [{at}], before the end of what was acknowledged"),
    )
}

/// How far the file before `path` was synced; `None`: it has no head, as it was not written to the end.
fn read_head(storage: &dyn Storage, path: &str) -> EsResult<Option<u64>> {
    if storage.size(path)? < HEAD as u64 {
        return Ok(None);
    }
    let h = match storage.open_read(path)? {
        Some(f) => f.read_at(0, HEAD)?,
        None => storage.read_at(path, 0, HEAD)?,
    };
    let sum = u32::from_le_bytes(h[32..36].try_into().unwrap_or_default());
    if &h[..8] != MAGIC || sum != crc32fast::hash(&h[..32]) {
        return if is_blank(&h) { Ok(None) } else { Err(damaged(path, 0)) };
    }
    Ok(Some(u64::from_le_bytes(h[24..32].try_into().unwrap_or_default())))
}

/// An index that is deleted takes its journal with it.
impl Drop for Journal {
    fn drop(&mut self) {
        if self.keep.load(Ordering::SeqCst) {
            return;
        }
        let mut files = lock(&self.files);
        self.close(&mut files);
        for c in &files.old {
            let _ = self.storage.delete(&c.path);
        }
    }
}

type Waiting = std::cell::RefCell<Option<Vec<Arc<crate::index::Index>>>>;
thread_local! {
    /// The indices a request has written to and not synced yet; `None` outside of [`held`].
    static WAITING: Waiting = const { std::cell::RefCell::new(None) };
}

/// Whether `index` is synced at the end of the request of this thread, and not now.
pub fn wait(index: &Arc<crate::index::Index>) -> bool {
    WAITING.with_borrow_mut(|w| match w {
        None => false,
        Some(all) => {
            if !all.iter().any(|i| Arc::ptr_eq(i, index)) {
                all.push(index.clone());
            }
            true
        }
    })
}

/// So many journals are synced side by side.
const TOGETHER: usize = 8;

/// Syncs the journals of these indices. Each waits for the disk, which takes many syncs at once.
fn sync_all(all: &[Arc<crate::index::Index>]) -> EsResult<()> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let some = || {
        crate::memgov::step(|| {
            let mine = std::iter::from_fn(|| all.get(next.fetch_add(1, Ordering::Relaxed)));
            mine.map(|i| i.sync_journal()).fold(Ok(()), Result::and)
        })
    };
    if all.len() < 2 {
        return some();
    }
    rdb_common::thread::scope(|s| {
        let others: Vec<_> = (1..all.len().min(TOGETHER)).map(|_| s.spawn(some)).collect();
        let mine = some();
        let lost = |_| Err(refused("the thread that synced it panicked"));
        others
            .into_iter()
            .map(|h| h.join().unwrap_or_else(lost))
            .fold(mine, Result::and)
    })
}

/// Runs a request: what it writes is synced once per index, before its answer goes out. One within another belongs to
/// the outer one.
pub fn held<T>(f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
    if WAITING.with_borrow(Option::is_some) {
        return f();
    }
    /// Also when the request is ended half way: what it has written is there, and others see it.
    struct End;
    impl Drop for End {
        fn drop(&mut self) {
            let _ = finish();
        }
    }
    fn finish() -> EsResult<()> {
        let all = WAITING.take().unwrap_or_default();
        if all.is_empty() {
            return Ok(());
        }
        sync_all(&all)
    }
    WAITING.set(Some(Vec::new()));
    let end = End;
    let r = f();
    let synced = finish();
    std::mem::forget(end);
    let r = r?;
    synced.map(|()| r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdb_format::storage::MemStorage;

    fn op(shard: u32, seq_no: u64, id: &str, text: Option<&str>) -> Op {
        Op {
            shard,
            seq_no,
            version: seq_no + 1,
            id: id.into(),
            doc: text.map(|t| (Arc::from(t.as_bytes()), seq_no.is_multiple_of(2).then(|| "r".into()))),
        }
    }

    fn open(st: &Arc<dyn Storage>) -> EsResult<(Journal, Vec<Op>)> {
        let mut all = Vec::new();
        let j = Journal::open(st.clone(), "u", 2, &mut |o| {
            all.push(o);
            Ok(())
        })?;
        Ok((j, all))
    }

    fn put(j: &Journal, ops: &[Op]) {
        ops.iter().for_each(|o| j.add(o.clone()));
        j.commit(true, &|| Ok(())).unwrap();
    }

    #[test]
    fn what_was_written_is_read_in_its_order() {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let ops = [
            op(0, 0, "a", Some("{}")),
            op(1, 0, "b", Some("{\"x\":1}")),
            op(0, 1, "a", None),
        ];
        let (j, none) = open(&st).unwrap();
        assert!(none.is_empty() && files(&*st, "u").unwrap().is_empty());
        put(&j, &ops[..2]);
        put(&j, &ops[2..]);
        j.keep_files(true);
        drop(j);
        let (j, all) = open(&st).unwrap();
        assert_eq!(all, ops);
        // (a second process that ends before anything is in segments: both files are read)
        put(&j, &[op(1, 1, "c", Some("{}"))]);
        j.keep_files(true);
        drop(j);
        let (j, all) = open(&st).unwrap();
        assert_eq!(all.len(), 4);
        // only once every shard is through the files go
        j.settle(0, 2);
        j.trim(true).unwrap();
        assert_eq!(files(&*st, "u").unwrap().len(), 2);
        j.settle(1, 1);
        j.trim(true).unwrap();
        assert_eq!(files(&*st, "u").unwrap().len(), 1);
        j.settle(1, 2);
        j.trim(true).unwrap();
        assert!(files(&*st, "u").unwrap().is_empty());
        assert_eq!(j.size(), (0, 0));
        // an index that is deleted leaves none
        put(&j, &[op(0, 2, "d", Some("{}"))]);
        drop(j);
        assert!(files(&*st, "u").unwrap().is_empty());
    }

    /// Cut at every byte: what is read is the batches before the cut. Damaged at any byte: an error, unless it is the
    /// last batch, of which nothing says that it was synced.
    #[test]
    fn a_torn_end_is_left_out_and_damage_is_told() {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let (j, _) = open(&st).unwrap();
        let mut ends = vec![HEAD];
        for i in 0..4u64 {
            put(&j, &[op(0, i, "a", Some("{\"some\":\"text\"}"))]);
            ends.push(j.size().1 as usize);
        }
        j.keep_files(true);
        drop(j);
        let path = files(&*st, "u").unwrap().remove(0);
        let whole = st.read_all(&path).unwrap();
        assert_eq!(whole.len(), ends[4]);
        for cut in 0..=whole.len() {
            st.put(&path, &whole[..cut]).unwrap();
            let (j, all) = open(&st).unwrap();
            assert_eq!(
                all.len(),
                ends[1..].iter().filter(|e| **e <= cut).count(),
                "cut at {cut}"
            );
            j.keep_files(true);
        }
        for at in 0..whole.len() {
            let mut b = whole.clone();
            b[at] ^= 0x41;
            st.put(&path, &b).unwrap();
            match open(&st) {
                Ok((j, all)) => {
                    // (of the batch before the last one, only the last one could tell)
                    assert!(at >= ends[3] && all.len() == 3, "damage at {at} was not told");
                    j.keep_files(true);
                }
                Err(e) => assert!(
                    at < ends[3] && e.typ == "translog_corrupted_exception",
                    "{at}: {}",
                    e.reason
                ),
            }
        }
        // (the head of a new file that never came to the disk)
        st.put(&path, &[0; HEAD + 10]).unwrap();
        let (j, all) = open(&st).unwrap();
        assert!(all.is_empty());
        j.keep_files(true);
        drop(j);
        // (it does not hide that the file before it is cut)
        st.put(&path, &whole).unwrap();
        let empty = "u/journal-00000000000000000002.log";
        st.put(empty, &[0; HEAD + 10]).unwrap();
        let (j, all) = open(&st).unwrap();
        assert_eq!((all.len(), lock(&j.files).before), (4, whole.len() as u64));
        j.keep_files(true);
        drop(j);
        st.delete(empty).unwrap();
        // the file after it says how far it was synced
        st.put(&path, &whole).unwrap();
        let (j, _) = open(&st).unwrap();
        put(&j, &[op(0, 4, "b", Some("{}"))]);
        j.keep_files(true);
        drop(j);
        st.put(&path, &whole[..ends[3]]).unwrap();
        assert!(open(&st).is_err());
    }

    /// A large source is not copied on its way; it is read as any other, also from between small ones.
    #[test]
    fn large_documents() {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let text = "x".repeat(3 * PIECE);
        let ops: Vec<Op> = [&text[..], "small", &text[..PIECE / 4], "small", &text[..PIECE / 4 - 1]]
            .iter()
            .enumerate()
            .map(|(i, t)| op(0, i as u64, "a", Some(t)))
            .collect();
        let (j, _) = open(&st).unwrap();
        put(&j, &ops);
        j.keep_files(true);
        drop(j);
        assert!(open(&st).unwrap().1 == ops);
    }

    #[test]
    fn a_journal_that_was_set_aside_stays_when_another_is() {
        let st = MemStorage::new();
        for text in ["one", "two", "three"] {
            st.put("u/journal-1.log", text.as_bytes()).unwrap();
            set_aside(&st, "u").unwrap();
        }
        let mut all: Vec<Vec<u8>> = st.list("u").unwrap().iter().map(|p| st.read_all(p).unwrap()).collect();
        all.sort();
        assert_eq!(all, [&b"one"[..], b"three", b"two"]);
    }

    #[test]
    fn requests_that_wait_are_synced_together() {
        struct Slow(MemStorage, Arc<AtomicU64>);
        struct SlowAppend(Box<dyn Append>, Arc<AtomicU64>);
        impl Append for SlowAppend {
            fn write_all(&mut self, b: &[u8]) -> rdb_common::Result<()> {
                self.0.write_all(b)
            }
            fn sync(&mut self) -> rdb_common::Result<()> {
                self.1.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(5));
                Ok(())
            }
        }
        impl Storage for Slow {
            fn sync(&self, _: &str) -> rdb_common::Result<()> {
                self.1.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            fn append(&self, p: &str) -> rdb_common::Result<Box<dyn Append>> {
                Ok(Box::new(SlowAppend(self.0.append(p)?, self.1.clone())))
            }
            fn read_at(&self, p: &str, o: u64, n: usize) -> rdb_common::Result<Vec<u8>> {
                self.0.read_at(p, o, n)
            }
            fn size(&self, p: &str) -> rdb_common::Result<u64> {
                self.0.size(p)
            }
            fn exists(&self, p: &str) -> rdb_common::Result<bool> {
                self.0.exists(p)
            }
            fn create(&self, p: &str) -> rdb_common::Result<Box<dyn rdb_format::storage::StorageWrite>> {
                self.0.create(p)
            }
            fn rename(&self, a: &str, b: &str) -> rdb_common::Result<()> {
                self.0.rename(a, b)
            }
            fn delete(&self, p: &str) -> rdb_common::Result<()> {
                self.0.delete(p)
            }
            fn list(&self, d: &str) -> rdb_common::Result<Vec<String>> {
                self.0.list(d)
            }
        }
        let syncs = Arc::new(AtomicU64::new(0));
        let st: Arc<dyn Storage> = Arc::new(Slow(MemStorage::new(), syncs.clone()));
        // (a file that is found is synced before another one says how far it goes)
        let (j, _) = open(&st).unwrap();
        assert_eq!(syncs.load(Ordering::SeqCst), 0);
        j.add(op(0, 0, "x", Some("{}")));
        j.commit(false, &|| Ok(())).unwrap();
        j.keep_files(true);
        drop(j);
        assert_eq!(syncs.load(Ordering::SeqCst), 0);
        let (j, found) = open(&st).unwrap();
        assert_eq!((found.len(), syncs.swap(0, Ordering::SeqCst)), (1, 1));
        drop(j);
        let (j, _) = open(&st).unwrap();
        rdb_common::thread::scope(|s| {
            for t in 0..16u64 {
                let j = &j;
                s.spawn(move || {
                    for i in 0..10u64 {
                        put(j, &[op(0, t * 10 + i, "x", Some("{}"))]);
                    }
                });
            }
        });
        assert_eq!(j.size().0, 160);
        let n = syncs.load(Ordering::SeqCst);
        assert!(n < 80, "{n} syncs of 160 requests by 16 clients");
    }
}
