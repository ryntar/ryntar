//! Durability: a journal of write commands (`journal.<gen>.resp`) and snapshots (`snapshot.resp`) that let the
//! journal start over. A snapshot names the first journal after it; a restart reads the snapshot and the journals
//! from that one on.
//!
//! Commands are appended while the command holds the locks of its keys, so each key's changes are in the journal in
//! the order they happened. A thread writes the buffer to the file: at once and with `fsync` before the reply for
//! `always` (one `fsync` serves every command waiting, the group commit), with an `fsync` each second for
//! `everysec`, and leaving it to the system for `no`.
use crate::db::Entry;
use crate::resp::{self, Parsed};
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
}

pub struct Aof {
    dir: PathBuf,
    fsync: AtomicU8,
    st: Mutex<State>,
    /// Signals the writer that something was appended.
    more: Condvar,
    /// Held while the writer writes a buffer, and by a rotation.
    wlock: Mutex<()>,
    /// The last sequence number on disk (fsynced for `always`).
    synced: Mutex<u64>,
    done: Condvar,
    pub rewriting: AtomicBool,
    /// Size of the last snapshot, for the automatic rewrite.
    pub snapshot_size: AtomicU64,
    pub last_save: AtomicU64,
    pub failed: AtomicBool,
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

/// Reads the commands of a file. A cut-off last record (a crash in the middle of a write) is dropped and the file
/// is cut back to the last whole record; damage elsewhere is an error.
fn read_records(path: &Path, truncate_tail: bool) -> io::Result<Vec<Vec<Bytes>>> {
    let mut b = Vec::new();
    File::open(path)?.read_to_end(&mut b)?;
    let mut out = Vec::new();
    let mut at = 0;
    while at < b.len() {
        match resp::parse(&b[at..]) {
            Parsed::Cmd(a, n) => {
                out.push(a);
                at += n;
            }
            Parsed::Skip(n) => at += n,
            Parsed::Incomplete => {
                if truncate_tail {
                    OpenOptions::new().write(true).open(path)?.set_len(at as u64)?;
                    break;
                }
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: cut off at byte {at}", path.display()),
                ));
            }
            Parsed::Error(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: {e} at byte {at}", path.display()),
                ))
            }
        }
    }
    Ok(out)
}

/// The records of a file written by [`Dump::write_to`](crate::Dump::write_to) or of a journal.
pub fn records(path: &Path) -> io::Result<Vec<Vec<Bytes>>> {
    read_records(path, false)
}

/// Drops a `MULTI` without its `EXEC` at the end (a transaction cut by a crash is not applied in part).
fn drop_open_multi(v: &mut Vec<Vec<Bytes>>) {
    if let Some(p) = v.iter().rposition(|r| r[0].eq_ignore_ascii_case(b"multi")) {
        if !v[p..].iter().any(|r| r[0].eq_ignore_ascii_case(b"exec")) {
            v.truncate(p);
        }
    }
}

impl Aof {
    /// Opens the directory: returns the journal and the commands to replay, in order.
    pub fn open(dir: &Path, fsync: Fsync) -> io::Result<(Arc<Aof>, Vec<Vec<Bytes>>)> {
        fs::create_dir_all(dir)?;
        let mut replay = Vec::new();
        let mut first_gen = 1;
        let snap = dir.join("snapshot.resp");
        let mut snapshot_size = 0;
        if snap.exists() {
            snapshot_size = fs::metadata(&snap)?.len();
            let recs = read_records(&snap, false)?;
            for r in recs {
                if r[0] == b"RYNTAR.SNAPSHOT" && r.len() == 2 {
                    first_gen = std::str::from_utf8(&r[1])
                        .ok()
                        .and_then(|g| g.parse().ok())
                        .unwrap_or(1);
                } else {
                    replay.push(r);
                }
            }
        }
        // (what follows came after the snapshot: the offsets of replication count it)
        replay.push(vec![b"RYNTAR.JOURNAL".to_vec()]);
        let gens = journals(dir)?;
        let mut last = first_gen;
        let live: Vec<u64> = gens.iter().copied().filter(|&g| g >= first_gen).collect();
        for (i, g) in live.iter().enumerate() {
            let mut recs = read_records(&journal_path(dir, *g), i + 1 == live.len())?;
            drop_open_multi(&mut recs);
            replay.extend(recs);
            last = *g;
        }
        // journals a snapshot already holds
        for g in gens.iter().filter(|&&g| g < first_gen) {
            let _ = fs::remove_file(journal_path(dir, *g));
        }
        let _ = fs::remove_file(dir.join("snapshot.tmp"));
        let path = journal_path(dir, last);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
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
            }),
            more: Condvar::new(),
            wlock: Mutex::new(()),
            synced: Mutex::new(0),
            done: Condvar::new(),
            rewriting: AtomicBool::new(false),
            snapshot_size: AtomicU64::new(snapshot_size),
            last_save: AtomicU64::new(now_secs()),
            failed: AtomicBool::new(false),
        });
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
        let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        let before = st.buf.len();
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

    /// Waits until record `seq` is on disk (only `always` waits).
    pub fn wait(&self, seq: u64) {
        if seq == 0 || self.fsync() != Fsync::Always {
            return;
        }
        let g = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        let _g = self
            .done
            .wait_while(g, |s| *s < seq && !self.failed.load(Ordering::Relaxed));
    }

    /// The writer thread: runs until `stop`, then writes what is left.
    pub fn writer(self: Arc<Self>, stop: Arc<AtomicBool>) {
        let mut last_sync = Instant::now();
        loop {
            let stopping = stop.load(Ordering::Relaxed);
            {
                let st = self.st.lock().unwrap_or_else(|p| p.into_inner());
                if st.buf.is_empty() && !stopping {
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

    /// Writes the buffer to the file, with `fsync` when `sync`.
    pub fn flush(&self, sync: bool) -> io::Result<()> {
        let _w = self.wlock.lock().unwrap_or_else(|p| p.into_inner());
        let (buf, seq, mut file) = {
            let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
            let f = st.file.try_clone()?;
            (std::mem::take(&mut st.buf), st.seq, f)
        };
        if !buf.is_empty() {
            file.write_all(&buf)?;
        }
        if sync && !buf.is_empty() {
            file.sync_data()?;
        }
        self.failed.store(false, Ordering::Relaxed);
        let mut s = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        if seq > *s {
            *s = seq;
        }
        self.done.notify_all();
        Ok(())
    }

    /// Starts a new journal file: what follows goes there. Called while every shard is locked; returns its number.
    pub fn rotate(&self) -> io::Result<u64> {
        let _w = self.wlock.lock().unwrap_or_else(|p| p.into_inner());
        let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        let buf = std::mem::take(&mut st.buf);
        st.file.write_all(&buf)?;
        st.file.sync_data()?;
        let gen = st.gen + 1;
        st.file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(journal_path(&self.dir, gen))?;
        st.gen = gen;
        st.size = 0;
        let seq = st.seq;
        drop(st);
        let mut s = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        if seq > *s {
            *s = seq;
        }
        self.done.notify_all();
        Ok(gen)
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
            buf.clear();
            for r in records_of(&e) {
                resp::encode_cmd(&mut buf, &r);
            }
            f.write_all(&buf)?;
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
    let k = &e.key;
    let mut out = Vec::new();
    const CHUNK: usize = 64;
    match &*e.val {
        Value::Str(s) => out.push(vec![b"SET".to_vec(), k.clone(), s.clone()]),
        Value::List(l) => {
            let v: Vec<&Bytes> = l.iter().collect();
            for c in v.chunks(CHUNK) {
                let mut r = vec![b"RPUSH".to_vec(), k.clone()];
                r.extend(c.iter().map(|x| (*x).clone()));
                out.push(r);
            }
        }
        Value::Hash(h) => {
            let v: Vec<(&Bytes, &Bytes)> = h.m.iter().collect();
            for c in v.chunks(CHUNK) {
                let mut r = vec![b"HSET".to_vec(), k.clone()];
                for (f, x) in c {
                    r.push((*f).clone());
                    r.push((*x).clone());
                }
                out.push(r);
            }
        }
        Value::Set(s) => {
            let v = s.members();
            for c in v.chunks(CHUNK) {
                let mut r = vec![b"SADD".to_vec(), k.clone()];
                r.extend(c.iter().cloned());
                out.push(r);
            }
        }
        Value::ZSet(z) => {
            let v: Vec<(&Bytes, f64)> = z.iter().collect();
            for c in v.chunks(CHUNK) {
                let mut r = vec![b"ZADD".to_vec(), k.clone()];
                for (m, s) in c {
                    r.push(crate::num::fmt_f64(*s).into_bytes());
                    r.push((*m).clone());
                }
                out.push(r);
            }
        }
        Value::Json(j) => out.push(vec![
            b"JSON.SET".to_vec(),
            k.clone(),
            b"$".to_vec(),
            j.to_text().into_bytes(),
        ]),
        Value::Stream(st) => {
            out.push(vec![b"RYNTAR.XNEW".to_vec(), k.clone()]);
            for (id, f) in st.entries.range(..) {
                let mut r = vec![b"XADD".to_vec(), k.clone(), id.fmt()];
                r.extend(crate::stream::items(&f).map(|x| x.to_vec()));
                out.push(r);
            }
            out.push(vec![
                b"XSETID".to_vec(),
                k.clone(),
                st.last.fmt(),
                b"ENTRIESADDED".to_vec(),
                n(st.added),
                b"MAXDELETEDID".to_vec(),
                st.max_deleted.fmt(),
            ]);
            for (g, grp) in &st.groups {
                out.push(vec![
                    b"XGROUP".to_vec(),
                    b"CREATE".to_vec(),
                    k.clone(),
                    g.clone(),
                    grp.last.fmt(),
                    b"ENTRIESREAD".to_vec(),
                    n(grp.read),
                ]);
                for c in grp.consumers.keys() {
                    out.push(vec![
                        b"XGROUP".to_vec(),
                        b"CREATECONSUMER".to_vec(),
                        k.clone(),
                        g.clone(),
                        c.clone(),
                    ]);
                }
                for (id, p) in &grp.pel {
                    out.push(vec![
                        b"RYNTAR.XPEL".to_vec(),
                        k.clone(),
                        g.clone(),
                        p.consumer.clone(),
                        id.fmt(),
                        n(p.time),
                        n(p.count),
                    ]);
                }
            }
        }
    }
    if e.exp != 0 {
        out.push(vec![b"PEXPIREAT".to_vec(), k.clone(), n(e.exp)]);
    }
    out
}

/// Makes the entries of a directory durable (after a rename into it). Filesystems that cannot sync a directory
/// (`EINVAL`, `ENOTSUP`) are no error: there the rename is as durable as they make it.
fn sync_dir(dir: &std::path::Path) -> std::io::Result<()> {
    match File::open(dir).and_then(|d| d.sync_all()) {
        Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL) | Some(libc::ENOTSUP)) => Ok(()),
        r => r,
    }
}
