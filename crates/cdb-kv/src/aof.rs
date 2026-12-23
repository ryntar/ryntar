//! Durability: a journal of write commands (`journal.<gen>.resp`) and snapshots (`snapshot.resp`) that let the
//! journal start over. A snapshot names the first journal after it; a restart reads the snapshot and the journals
//! from that one on.
//!
//! Commands are appended while the command holds the locks of its keys, so each key's changes are in the journal in
//! the order they happened. A thread writes the buffer to the file: at once and with `fsync` before the reply for
//! `always` (one `fsync` serves every command waiting, the group commit), with an `fsync` each second for
//! `everysec`, and leaving it to the system for `no`.
use crate::db::Entry;
use crate::resp::{self, Parsed, Part, Reply};
use crate::types::{Bytes, Value};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fsync {
    Always = 0,
    EverySec = 1,
    No = 2,
}

impl Fsync {
    pub fn parse(s: &str) -> Option<Fsync> {
        match s.to_ascii_lowercase().as_str() {
            "always" => Some(Fsync::Always),
            "everysec" => Some(Fsync::EverySec),
            "no" => Some(Fsync::No),
            _ => None,
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Fsync::Always => "always",
            Fsync::EverySec => "everysec",
            Fsync::No => "no",
        }
    }
    fn from_u8(v: u8) -> Fsync {
        match v {
            0 => Fsync::Always,
            1 => Fsync::EverySec,
            _ => Fsync::No,
        }
    }
}

struct State {
    file: File,
    gen: u64,
    buf: Vec<u8>,
    /// Records appended (the sequence number of the last).
    seq: u64,
    /// Bytes of the current journal file, written or buffered.
    size: u64,
    /// A record went past the buffer ([`Aof::append_long`]): it still has to reach the disk.
    long: bool,
}

/// What of the current file is good.
struct Written {
    /// Its length up to the last whole write.
    len: u64,
    /// A write failed in the middle: what is past `len` has to go first.
    torn: bool,
    /// Something was written that is not synced yet.
    unsynced: bool,
    /// The last journal whose sync failed.
    sync_failed_in: u64,
}

pub struct Aof {
    dir: PathBuf,
    fsync: AtomicU8,
    st: Mutex<State>,
    /// Signals the writer that something was appended.
    more: Condvar,
    /// Held while the writer writes a buffer, and by a rotation.
    wlock: Mutex<Written>,
    /// The last sequence number on disk (fsynced for `always`).
    synced: Mutex<u64>,
    done: Condvar,
    pub rewriting: AtomicBool,
    /// Size of the last snapshot, for the automatic rewrite.
    pub snapshot_size: AtomicU64,
    pub last_save: AtomicU64,
    pub failed: AtomicBool,
    /// A sync failed: what was written before it may be gone whatever a later sync says. No write is acknowledged
    /// until a snapshot has every key ([`Aof::whole_again`]).
    lost: AtomicBool,
}

fn journal_path(dir: &Path, gen: u64) -> PathBuf {
    dir.join(format!("journal.{gen}.resp"))
}

/// Journals in the directory, by generation.
fn journals(dir: &Path) -> io::Result<Vec<u64>> {
    let mut v = Vec::new();
    for e in fs::read_dir(dir)? {
        let n = e?.file_name().to_string_lossy().to_string();
        if let Some(g) = n
            .strip_prefix("journal.")
            .and_then(|r| r.strip_suffix(".resp"))
            .and_then(|g| g.parse().ok())
        {
            v.push(g);
        }
    }
    v.sort_unstable();
    Ok(v)
}

/// Gives the commands of a file to `f` one by one, with the place each starts at; returns where the last whole
/// one ends. A cut-off last record (a crash in the middle of a write) is left out when `cut` allows it; damage
/// elsewhere is an error, and so is an error of `f`.
fn each_record(path: &Path, cut: bool, f: &mut dyn FnMut(Vec<Bytes>, u64) -> io::Result<()>) -> io::Result<u64> {
    let mut file = File::open(path)?;
    let bad = |what: &str, at: u64| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{}: {what} at byte {at}", path.display()),
        )
    };
    let mut b: Vec<u8> = Vec::new();
    // (where `b` starts in the file)
    let mut base = 0u64;
    let mut want = 1u64 << 20;
    loop {
        let n = (&mut file).take(want).read_to_end(&mut b)?;
        let mut at = 0;
        while at < b.len() {
            match resp::parse_record(&b[at..]) {
                Parsed::Cmd(a, n) => {
                    f(a, base + at as u64)?;
                    at += n;
                }
                Parsed::Skip(n) => at += n,
                Parsed::Incomplete => break,
                Parsed::Error(e) => return Err(bad(&e, base + at as u64)),
            }
        }
        // (a record larger than what was read: twice as much, so that it is not looked at too often)
        want = if at == 0 {
            (b.len() as u64).max(1 << 20)
        } else {
            1 << 20
        };
        b.drain(..at);
        base += at as u64;
        if n == 0 {
            if !b.is_empty() && !cut {
                return Err(bad("cut off", base));
            }
            return Ok(base);
        }
    }
}

/// Gives the records of a file written by [`Dump::write_to`](crate::Dump::write_to) or of a journal to `f`.
pub fn records(path: &Path, f: &mut dyn FnMut(Vec<Bytes>) -> io::Result<()>) -> io::Result<()> {
    each_record(path, false, &mut |r, _| f(r)).map(|_| ())
}

/// The files to read at a start, see [`Replay::each`].
pub struct Replay {
    aof: Arc<Aof>,
    snapshot: Option<PathBuf>,
    journals: Vec<PathBuf>,
}

impl Replay {
    /// Gives the commands to replay to `f`, in order, as they are read; `RYNTAR.JOURNAL` stands between those of
    /// the snapshot and those after it. A transaction without its `EXEC` at the end of a journal (cut by a crash)
    /// is left out, and at the end of the last journal it is cut off, as is half a record: what is appended next
    /// must not become a part of it.
    pub fn each(self, f: &mut dyn FnMut(Vec<Bytes>)) -> io::Result<()> {
        if let Some(p) = &self.snapshot {
            records(p, &mut |r| {
                if r[0] != b"RYNTAR.SNAPSHOT" {
                    f(r);
                }
                Ok(())
            })?;
        }
        f(vec![b"RYNTAR.JOURNAL".to_vec()]);
        // (a journal is synced after the next one was made: a power loss between the two leaves the older one cut and the
        // newer one empty)
        let empty = |p: &PathBuf| fs::metadata(p).is_ok_and(|m| m.len() == 0);
        let tail = self.journals.iter().rposition(|p| !empty(p)).unwrap_or(0);
        for (i, p) in self.journals.iter().enumerate() {
            let last = i >= tail;
            let mut open: Option<(u64, Vec<Vec<Bytes>>)> = None;
            let end = each_record(p, last, &mut |r, at| {
                if r[0].eq_ignore_ascii_case(b"multi") {
                    for r in open.take().map(|o| o.1).unwrap_or_default() {
                        f(r);
                    }
                    open = Some((at, vec![r]));
                    return Ok(());
                }
                match &mut open {
                    Some((_, v)) => {
                        let done = r[0].eq_ignore_ascii_case(b"exec");
                        v.push(r);
                        if done {
                            for r in open.take().map(|o| o.1).unwrap_or_default() {
                                f(r);
                            }
                        }
                    }
                    None => f(r),
                }
                Ok(())
            })?;
            if last {
                let end = open.map_or(end, |(at, _)| at);
                if fs::metadata(p)?.len() > end {
                    let f = OpenOptions::new().write(true).open(p)?;
                    f.set_len(end)?;
                    // (before anything goes into a later one)
                    f.sync_all()?;
                }
                self.aof.st.lock().unwrap_or_else(|p| p.into_inner()).size = end;
                self.aof.wlock.lock().unwrap_or_else(|p| p.into_inner()).len = end;
            }
        }
        Ok(())
    }
}

impl Aof {
    /// Opens the directory: returns the journal and what is to be replayed before anything is appended.
    pub fn open(dir: &Path, fsync: Fsync) -> io::Result<(Arc<Aof>, Replay)> {
        fs::create_dir_all(dir)?;
        let mut first_gen = 1;
        let snap = dir.join("snapshot.resp");
        let mut snapshot_size = 0;
        let has_snapshot = snap.exists();
        if has_snapshot {
            snapshot_size = fs::metadata(&snap)?.len();
            // (its first record names the journal that follows)
            let mut head = Vec::new();
            File::open(&snap)?.take(256).read_to_end(&mut head)?;
            if let Parsed::Cmd(r, _) = resp::parse(&head) {
                if r[0] == b"RYNTAR.SNAPSHOT" && r.len() == 2 {
                    first_gen = std::str::from_utf8(&r[1])
                        .ok()
                        .and_then(|g| g.parse().ok())
                        .unwrap_or(1);
                }
            }
        }
        let gens = journals(dir)?;
        let live: Vec<u64> = gens.iter().copied().filter(|&g| g >= first_gen).collect();
        let last = live.last().copied().unwrap_or(first_gen);
        // journals a snapshot already holds
        for g in gens.iter().filter(|&&g| g < first_gen) {
            let _ = fs::remove_file(journal_path(dir, *g));
        }
        let _ = fs::remove_file(dir.join("snapshot.tmp"));
        let path = journal_path(dir, last);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        sync_dir(dir)?;
        let size = file.metadata()?.len();
        let aof = Arc::new(Aof {
            dir: dir.to_path_buf(),
            fsync: AtomicU8::new(fsync as u8),
            st: Mutex::new(State {
                file,
                gen: last,
                buf: Vec::new(),
                seq: 0,
                size,
                long: false,
            }),
            more: Condvar::new(),
            wlock: Mutex::new(Written {
                len: size,
                torn: false,
                unsynced: false,
                sync_failed_in: 0,
            }),
            synced: Mutex::new(0),
            done: Condvar::new(),
            rewriting: AtomicBool::new(false),
            snapshot_size: AtomicU64::new(snapshot_size),
            last_save: AtomicU64::new(now_secs()),
            failed: AtomicBool::new(false),
            lost: AtomicBool::new(false),
        });
        let replay = Replay {
            aof: aof.clone(),
            snapshot: has_snapshot.then_some(snap),
            journals: live.iter().map(|g| journal_path(dir, *g)).collect(),
        };
        Ok((aof, replay))
    }

    pub fn fsync(&self) -> Fsync {
        Fsync::from_u8(self.fsync.load(Ordering::Relaxed))
    }
    pub fn set_fsync(&self, f: Fsync) {
        self.fsync.store(f as u8, Ordering::Relaxed);
    }

    /// Appends records; returns the sequence number to wait for (`always`).
    pub fn append(&self, recs: &[Vec<Bytes>]) -> u64 {
        if recs.is_empty() {
            return 0;
        }
        // (what is long goes to the file from here: beside the values there may be no room for it once more)
        const LONG: u64 = 4 << 20;
        const MOST: u64 = 16 << 20;
        let long: u64 = recs.iter().map(|r| crate::repl::encoded_len(r)).sum();
        if long > LONG {
            return self.append_long(recs, long);
        }
        let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        let before = st.buf.len();
        // (the writer does not keep up: the commands wait for the disk, not the records in memory)
        if before as u64 + long > MOST {
            drop(st);
            return self.append_long(recs, long);
        }
        for r in recs {
            resp::encode_cmd(&mut st.buf, r);
        }
        st.size += (st.buf.len() - before) as u64;
        st.seq += 1;
        let s = st.seq;
        drop(st);
        self.more.notify_one();
        s
    }

    /// [`Aof::append`] of `len` bytes, straight to the file. If that fails they wait in the buffer, as others do.
    fn append_long(&self, recs: &[Vec<Bytes>], len: u64) -> u64 {
        let mut w = self.wlock.lock().unwrap_or_else(|p| p.into_inner());
        let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        let st = &mut *st;
        let r = Aof::put(&mut st.file, &mut w, &st.buf).and_then(|()| {
            st.buf = Vec::new();
            w.torn = true;
            let mut out = io::BufWriter::with_capacity(64 << 10, &st.file);
            for r in recs {
                resp::write_cmd(&mut out, r)?;
            }
            out.flush()?;
            drop(out);
            w.torn = false;
            w.len += len;
            w.unsynced = true;
            Ok(())
        });
        if r.is_err() {
            // (the writer tries again, says why it fails, and nothing is acknowledged until it does not)
            for r in recs {
                resp::encode_cmd(&mut st.buf, r);
            }
        }
        st.size += len;
        st.seq += 1;
        st.long = true;
        let s = st.seq;
        self.more.notify_one();
        s
    }

    /// Waits until record `seq` is on disk (only `always` waits); `false`: it could not be written.
    pub fn wait(&self, seq: u64) -> bool {
        if seq == 0 || self.fsync() != Fsync::Always {
            return true;
        }
        let g = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        let g = self
            .done
            .wait_while(g, |s| *s < seq && !self.failed.load(Ordering::Relaxed))
            .unwrap_or_else(|p| p.into_inner());
        *g >= seq
    }

    /// Why no more is written: the last write of the journal failed (`MISCONF`, as Redis answers).
    pub fn refusal(&self) -> Option<Reply> {
        self.failed.load(Ordering::Relaxed).then(|| {
            Reply::err("MISCONF Errors writing to the AOF file: the journal of this server cannot be written now")
        })
    }

    /// The writer thread: runs until `stop`, then writes what is left.
    pub fn writer(self: Arc<Self>, stop: Arc<AtomicBool>) {
        let mut last_sync = Instant::now();
        loop {
            let stopping = stop.load(Ordering::Relaxed);
            {
                let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
                if !std::mem::take(&mut st.long) && st.buf.is_empty() && !stopping {
                    let wait = if self.fsync() == Fsync::Always {
                        Duration::from_millis(100)
                    } else {
                        Duration::from_millis(10)
                    };
                    let _ = self.more.wait_timeout(st, wait);
                }
            }
            let sync = match self.fsync() {
                Fsync::Always => true,
                Fsync::EverySec => last_sync.elapsed() >= Duration::from_secs(1),
                Fsync::No => false,
            };
            if let Err(e) = self.flush(sync || stopping) {
                self.failed.store(true, Ordering::Relaxed);
                eprintln!("kv: journal write failed: {e}");
                self.done.notify_all();
                std::thread::sleep(Duration::from_millis(100));
            } else if sync {
                last_sync = Instant::now();
            }
            if stopping {
                break;
            }
        }
    }

    /// Appends `buf` to the file: whole, or not at all (what a failed write left is cut off).
    fn put(file: &mut File, w: &mut Written, buf: &[u8]) -> io::Result<()> {
        if w.torn {
            file.set_len(w.len)?;
            w.torn = false;
        }
        if buf.is_empty() {
            return Ok(());
        }
        w.torn = true;
        file.write_all(buf)?;
        w.torn = false;
        w.len += buf.len() as u64;
        w.unsynced = true;
        Ok(())
    }

    /// Writes the buffer to the file, with `fsync` when `sync`. After an error nothing is lost: the buffer waits
    /// for the next try.
    pub fn flush(&self, sync: bool) -> io::Result<()> {
        let mut w = self.wlock.lock().unwrap_or_else(|p| p.into_inner());
        let (buf, seq, gen, mut file) = {
            let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
            let f = st.file.try_clone()?;
            (std::mem::take(&mut st.buf), st.seq, st.gen, f)
        };
        if let Err(e) = Aof::put(&mut file, &mut w, &buf) {
            let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
            let later = std::mem::replace(&mut st.buf, buf);
            st.buf.extend(later);
            return Err(e);
        }
        if sync && w.unsynced {
            if let Err(e) = file.sync_data() {
                w.sync_failed_in = gen;
                self.lost.store(true, Ordering::Relaxed);
                return Err(e);
            }
            w.unsynced = false;
        }
        if self.lost() {
            return Ok(());
        }
        self.failed.store(false, Ordering::Relaxed);
        let mut s = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        if seq > *s {
            *s = seq;
        }
        self.done.notify_all();
        Ok(())
    }

    /// Whether a sync failed since the last snapshot.
    pub fn lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    /// The snapshot that journal `gen` goes on from is on disk: nothing of what a failed sync lost is needed any more.
    pub fn whole_again(&self, gen: u64) {
        let w = self.wlock.lock().unwrap_or_else(|p| p.into_inner());
        // (`unsynced` of the file of `gen` stays: its next sync says how it is)
        if !self.lost() || self.st.lock().unwrap_or_else(|p| p.into_inner()).gen != gen {
            return;
        }
        if w.sync_failed_in < gen {
            self.lost.store(false, Ordering::Relaxed);
        }
    }

    /// Starts a new journal file: what follows goes there. Called while every shard is locked; the old file is only
    /// on disk after [`Rotated::settle`], and nothing is written to the new one until then.
    pub fn rotate(&self) -> io::Result<Rotated<'_>> {
        let mut w = self.wlock.lock().unwrap_or_else(|p| p.into_inner());
        let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        let st = &mut *st;
        Aof::put(&mut st.file, &mut w, &st.buf)?;
        st.buf.clear();
        let gen = st.gen + 1;
        let new = OpenOptions::new()
            .create(true)
            .append(true)
            .open(journal_path(&self.dir, gen))?;
        let old = std::mem::replace(&mut st.file, new);
        w.len = 0;
        st.gen = gen;
        st.size = 0;
        Ok(Rotated {
            aof: self,
            w,
            old,
            seq: st.seq,
            gen,
        })
    }

    pub fn journal_size(&self) -> u64 {
        self.st.lock().unwrap_or_else(|p| p.into_inner()).size
    }

    /// Writes a snapshot of `entries` (the state when journal `gen` started) and drops the journals before `gen`.
    pub fn write_snapshot(&self, gen: u64, entries: Vec<Entry>, meta: Vec<Vec<Bytes>>) -> io::Result<()> {
        let tmp = self.dir.join("snapshot.tmp");
        let mut f = io::BufWriter::new(File::create(&tmp)?);
        let mut buf = Vec::new();
        resp::encode_cmd(&mut buf, &[b"RYNTAR.SNAPSHOT".to_vec(), gen.to_string().into_bytes()]);
        for r in &meta {
            resp::encode_cmd(&mut buf, r);
        }
        f.write_all(&buf)?;
        for e in entries {
            write_entry(&mut f, &e)?;
        }
        let f = f.into_inner().map_err(|e| e.into_error())?;
        f.sync_all()?;
        drop(f);
        let dst = self.dir.join("snapshot.resp");
        fs::rename(&tmp, &dst)?;
        sync_dir(&self.dir)?;
        self.snapshot_size
            .store(fs::metadata(&dst).map(|m| m.len()).unwrap_or(0), Ordering::Relaxed);
        self.last_save.store(now_secs(), Ordering::Relaxed);
        for g in journals(&self.dir)?.into_iter().filter(|&g| g < gen) {
            let _ = fs::remove_file(journal_path(&self.dir, g));
        }
        Ok(())
    }
}

pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn n(x: impl ToString) -> Bytes {
    x.to_string().into_bytes()
}

/// The commands that make an entry again.
pub fn records_of(e: &Entry) -> Vec<Vec<Bytes>> {
    let mut out = Vec::new();
    let _ = each_record_of(e, &mut |r| {
        out.push(r.iter().map(Part::to_vec).collect());
        Ok(())
    });
    out
}

/// Gives the commands that make an entry again to `f` one by one. They point into the value: a snapshot writes values
/// that a command had room for once, and there may be none for a copy.
pub fn each_record_of(e: &Entry, f: &mut dyn FnMut(&[Part]) -> io::Result<()>) -> io::Result<()> {
    use Part::{Bytes as B, Own};
    let k = e.key.as_slice();
    match &*e.val {
        Value::Str(s) => f(&[B(b"SET"), B(k), B(s)])?,
        Value::List(l) => in_parts(b"RPUSH", k, l.iter().map(|x| (B(x), None)), f)?,
        Value::Hash(h) => in_parts(b"HSET", k, h.map().iter().map(|(n, x)| (B(n), Some(B(x)))), f)?,
        // (integers are put in order by who reads them)
        Value::Set(s) => in_parts(b"SADD", k, s.all().iter().map(|x| (B(x), None)), f)?,
        Value::ZSet(z) => {
            let score = |s: f64| Own(crate::num::fmt_f64(s).into_bytes());
            in_parts(b"ZADD", k, z.iter().map(|(m, s)| (score(s), Some(B(m)))), f)?
        }
        Value::Json(j) => f(&[B(b"JSON.SET"), B(k), B(b"$"), Part::Json(j)])?,
        Value::Stream(st) => {
            f(&[B(b"RYNTAR.XNEW"), B(k)])?;
            for (id, x) in st.entries.range(..) {
                let mut r = vec![B(b"XADD"), B(k), Own(id.fmt())];
                r.extend(crate::stream::items(&x).map(B));
                f(&r)?;
            }
            f(&[
                B(b"XSETID"),
                B(k),
                Own(st.last.fmt()),
                B(b"ENTRIESADDED"),
                Own(n(st.added)),
                B(b"MAXDELETEDID"),
                Own(st.max_deleted.fmt()),
            ])?;
            for (g, grp) in &st.groups {
                f(&[
                    B(b"XGROUP"),
                    B(b"CREATE"),
                    B(k),
                    B(g),
                    Own(grp.last.fmt()),
                    B(b"ENTRIESREAD"),
                    Own(n(grp.read)),
                ])?;
                for c in grp.consumers.keys() {
                    f(&[B(b"XGROUP"), B(b"CREATECONSUMER"), B(k), B(g), B(c)])?;
                }
                // (packed as `pending_record` does it)
                let mut r: Vec<Part> = Vec::new();
                let mut of: &[u8] = b"";
                for (id, p) in &grp.pel {
                    let c = &p.consumer[..];
                    let long = k.len() + g.len() + c.len() > 256;
                    if !r.is_empty() && !(long && r.len() < 3000 && of == c) {
                        f(&r)?;
                        r.clear();
                    }
                    if r.is_empty() {
                        of = c;
                        r.extend([B(b"RYNTAR.XPEL"), B(k), B(g), B(c)]);
                    }
                    r.extend([Own(id.fmt()), Own(n(p.time)), Own(n(p.count))]);
                }
                if !r.is_empty() {
                    f(&r)?;
                }
            }
        }
    }
    if e.exp != 0 {
        f(&[B(b"PEXPIREAT"), B(k), Own(n(e.exp))])?;
    }
    Ok(())
}

/// Records of `cmd` with some of the items each.
fn in_parts<'a>(
    cmd: &'static [u8],
    k: &'a [u8],
    items: impl Iterator<Item = (Part<'a>, Option<Part<'a>>)>,
    f: &mut dyn FnMut(&[Part]) -> io::Result<()>,
) -> io::Result<()> {
    const CHUNK: usize = 64;
    let mut r = vec![Part::Bytes(cmd), Part::Bytes(k)];
    let mut had = 0;
    for (a, b) in items {
        r.push(a);
        r.extend(b);
        had += 1;
        if had == CHUNK {
            f(&r)?;
            r.truncate(2);
            had = 0;
        }
    }
    if had > 0 {
        f(&r)?;
    }
    Ok(())
}

/// Writes entries as records; an entry of a stream that cannot be read is an error.
pub(crate) fn write_entry(w: &mut dyn Write, e: &Entry) -> io::Result<()> {
    crate::log::read_failed();
    each_record_of(e, &mut |r| resp::write_parts(w, r))?;
    if crate::log::read_failed() {
        return Err(io::Error::other("an entry of a stream cannot be read"));
    }
    Ok(())
}

/// Makes the entries of a directory durable (after a rename into it). Filesystems that cannot sync a directory
/// (`EINVAL`, `ENOTSUP`) are no error: there the rename is as durable as they make it.
fn sync_dir(dir: &std::path::Path) -> std::io::Result<()> {
    match File::open(dir).and_then(|d| d.sync_all()) {
        Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL) | Some(libc::ENOTSUP)) => Ok(()),
        r => r,
    }
}

/// A journal file that was just replaced by the next one.
pub struct Rotated<'a> {
    aof: &'a Aof,
    w: std::sync::MutexGuard<'a, Written>,
    old: File,
    seq: u64,
    pub gen: u64,
}

impl Rotated<'_> {
    /// Puts the old file on disk (the keys need not be locked for this). An error leaves the journal refused: what
    /// the old file lost of its end cannot be written again.
    pub fn settle(mut self) -> io::Result<u64> {
        if let Err(e) = self.old.sync_data().and_then(|()| sync_dir(&self.aof.dir)) {
            self.w.sync_failed_in = self.gen - 1;
            self.aof.lost.store(true, Ordering::Relaxed);
            self.aof.failed.store(true, Ordering::Relaxed);
            self.aof.done.notify_all();
            return Err(e);
        }
        self.w.unsynced = false;
        if self.aof.lost() {
            return Ok(self.gen);
        }
        let mut s = self.aof.synced.lock().unwrap_or_else(|p| p.into_inner());
        if self.seq > *s {
            *s = self.seq;
        }
        self.aof.done.notify_all();
        Ok(self.gen)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("ryntar-aof-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn all(dir: &Path) -> Vec<String> {
        let (_, r) = Aof::open(dir, Fsync::No).unwrap();
        let mut out = Vec::new();
        r.each(&mut |r| out.push(String::from_utf8_lossy(&r.join(&b' ')).into_owned()))
            .unwrap();
        out.retain(|x| x != "RYNTAR.JOURNAL");
        out
    }

    fn rec(s: &str) -> Vec<Bytes> {
        s.split(' ').map(|w| w.as_bytes().to_vec()).collect()
    }

    #[test]
    fn a_journal_cut_before_an_empty_one_is_read_as_the_last_one() {
        let dir = temp("cut-rotation");
        fs::create_dir_all(&dir).unwrap();
        let set = |k: &str| {
            let mut b = Vec::new();
            resp::encode_cmd(&mut b, &[b"SET".to_vec(), k.as_bytes().to_vec(), b"v".to_vec()]);
            b
        };
        let whole = set("a");
        let mut cut = whole.clone();
        cut.extend_from_slice(&set("b")[..9]);
        fs::write(journal_path(&dir, 1), &cut).unwrap();
        fs::write(journal_path(&dir, 2), b"").unwrap();
        let read = || {
            let (_, r) = Aof::open(&dir, Fsync::Always).unwrap();
            let mut n = 0;
            r.each(&mut |r| n += (r[0] == b"SET") as usize).map(|()| n)
        };
        assert_eq!(read().unwrap(), 1);
        assert_eq!(fs::read(journal_path(&dir, 1)).unwrap(), whole);
        // (with records after it the cut is damage)
        fs::write(journal_path(&dir, 1), &cut).unwrap();
        fs::write(journal_path(&dir, 2), set("c")).unwrap();
        assert!(read().is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_transaction_cut_by_a_crash_goes_and_what_follows_stays() {
        let d = temp("multi");
        let (a, _) = Aof::open(&d, Fsync::No).unwrap();
        a.append(&[rec("SET a 1"), rec("MULTI"), rec("SET a 2"), rec("SET b 2")]);
        a.flush(true).unwrap();
        fs::OpenOptions::new()
            .append(true)
            .open(journal_path(&d, 1))
            .unwrap()
            .write_all(b"*3\r\n$3\r\nSET\r\n$1")
            .unwrap();
        assert_eq!(all(&d), ["SET a 1"]);
        for i in 0..3 {
            let (a, r) = Aof::open(&d, Fsync::No).unwrap();
            r.each(&mut |_| {}).unwrap();
            a.append(&[rec("MULTI"), rec(&format!("SET c {i}")), rec("EXEC"), rec("SET d 1")]);
            a.flush(true).unwrap();
        }
        assert_eq!(all(&d).len(), 1 + 3 * 4);
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn a_failed_write_keeps_its_records_and_leaves_no_half_of_them() {
        let d = temp("fail");
        let (a, _) = Aof::open(&d, Fsync::Always).unwrap();
        a.append(&[rec("SET a 1")]);
        a.flush(true).unwrap();
        // (a file that cannot be written, with the start of a record in the journal as a full disk leaves it)
        let good = a.st.lock().unwrap().file.try_clone().unwrap();
        a.st.lock().unwrap().file = File::open(journal_path(&d, 1)).unwrap();
        let seq = a.append(&[rec("SET b 1")]);
        assert!(a.flush(true).is_err());
        a.failed.store(true, Ordering::Relaxed);
        assert!(!a.wait(seq));
        assert!(a.refusal().is_some());
        (&good).write_all(b"*3\r\n$3\r\nSE").unwrap();
        a.st.lock().unwrap().file = good;
        a.append(&[rec("SET c 1")]);
        a.flush(true).unwrap();
        assert!(a.wait(seq) && a.refusal().is_none());
        assert_eq!(all(&d), ["SET a 1", "SET b 1", "SET c 1"]);
        let _ = fs::remove_dir_all(&d);
    }

    /// A later sync that succeeds says nothing of what an earlier one lost.
    #[test]
    fn after_a_failed_sync_nothing_is_acknowledged_until_a_snapshot() {
        let d = temp("sync");
        let (a, _) = Aof::open(&d, Fsync::Always).unwrap();
        a.append(&[rec("SET a 1")]);
        a.flush(true).unwrap();
        // (as `flush` and `Rotated::settle` leave it)
        a.lost.store(true, Ordering::Relaxed);
        a.failed.store(true, Ordering::Relaxed);
        a.wlock.lock().unwrap().sync_failed_in = 1;
        let seq = a.append(&[rec("SET b 1")]);
        a.flush(true).unwrap();
        assert!(!a.wait(seq) && a.refusal().is_some());
        let gen = a.rotate().unwrap().settle().unwrap();
        assert!(!a.wait(seq) && a.refusal().is_some());
        a.write_snapshot(gen, Vec::new(), Vec::new()).unwrap();
        a.whole_again(gen);
        a.flush(true).unwrap();
        assert!(a.wait(seq) && a.refusal().is_none());
        let _ = fs::remove_dir_all(&d);
    }

    /// What goes to the file at once stands behind what was in the buffer, and after an error it waits there.
    #[test]
    fn long_records_keep_their_place() {
        let d = temp("order");
        let (a, _) = Aof::open(&d, Fsync::Always).unwrap();
        let long = |k: &str| vec![b"SET".to_vec(), k.as_bytes().to_vec(), vec![b'x'; 5 << 20]];
        a.append(&[rec("SET a 1")]);
        let seq = a.append(&[long("b")]);
        a.flush(true).unwrap();
        assert!(a.wait(seq));
        let good = a.st.lock().unwrap().file.try_clone().unwrap();
        a.st.lock().unwrap().file = File::open(journal_path(&d, 1)).unwrap();
        a.append(&[rec("SET c 1")]);
        a.append(&[long("d")]);
        assert!(a.flush(true).is_err());
        a.st.lock().unwrap().file = good;
        a.append(&[rec("SET e 1")]);
        a.flush(true).unwrap();
        let size = fs::metadata(journal_path(&d, 1)).unwrap().len();
        assert_eq!(a.journal_size(), size);
        let keys: String = all(&d).iter().map(|r| r.as_bytes()[4] as char).collect();
        assert_eq!(keys, "abcde");
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn long_records_are_read_in_parts() {
        let d = temp("long");
        let (a, _) = Aof::open(&d, Fsync::No).unwrap();
        let mut srem = rec("SREM s");
        srem.extend((0..(1 << 20) + 5).map(|_| b"m".to_vec()));
        a.append(&[
            rec("SET a 1"),
            srem,
            vec![b"SET".to_vec(), b"b".to_vec(), vec![b'x'; 5 << 20]],
            rec("SET c 1"),
        ]);
        a.flush(true).unwrap();
        let l: Vec<usize> = all(&d).iter().map(|x| x.len()).collect();
        assert_eq!(l.len(), 4);
        assert_eq!(l[2], 6 + (5 << 20));
        let _ = fs::remove_dir_all(&d);
    }
}
