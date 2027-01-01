//! Durability: a journal of write commands (`journal.<gen>.resp`) and snapshots (`snapshot.resp`) that let the
//! journal start over. A snapshot names the first journal after it; a restart reads the snapshot and the journals
//! from that one on.
//!
//! Commands are appended while the command holds the locks of its keys, so each key's changes are in the journal in
//! the order they happened. A thread writes the buffer to the file: at once and with `fsync` before the reply for
//! `always` (one `fsync` serves every command waiting, the group commit), with an `fsync` each second for
//! `everysec`, and leaving it to the system for `no`.
use crate::db::{Capture, Entry};
use crate::resp::{self, Parsed, Part, Reply};
use crate::types::{Bytes, Value};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, Read, Seek, Write};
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
    /// See [`Aof::outdated`].
    outdated: bool,
    /// The file goes on from a snapshot that is not on disk yet, and not from the files there are: a start without that
    /// snapshot must not read it (see [`apart_path`]).
    apart: bool,
}

/// A mutex that is given to who asked first. (The writer lets go of its locks and takes them again at once: with a plain
/// mutex a snapshot, or a long record, could wait a minute for them while others write without a pause.)
#[derive(Default)]
struct Fair<T> {
    line: Line,
    of: Mutex<T>,
}

/// Drops the value first, then lets in who is next.
pub struct Held<'a, T> {
    of: std::sync::MutexGuard<'a, T>,
    _place: Place<'a>,
}

/// The next number to give out, and the one whose turn it is.
#[derive(Default)]
struct Line(Mutex<(u64, u64)>, Condvar);

struct Place<'a>(&'a Line);

impl<T> Fair<T> {
    fn new(of: T) -> Fair<T> {
        Fair {
            line: Line::default(),
            of: Mutex::new(of),
        }
    }

    fn lock(&self) -> Held<'_, T> {
        let mut st = self.line.0.lock().unwrap_or_else(|p| p.into_inner());
        let mine = st.0;
        st.0 += 1;
        let st = self
            .line
            .1
            .wait_while(st, |s| s.1 != mine)
            .unwrap_or_else(|p| p.into_inner());
        drop(st);
        let place = Place(&self.line);
        Held {
            of: self.of.lock().unwrap_or_else(|p| p.into_inner()),
            _place: place,
        }
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0 .0.lock().unwrap_or_else(|p| p.into_inner()).1 += 1;
        self.0 .1.notify_all();
    }
}

impl<T> std::ops::Deref for Held<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.of
    }
}

impl<T> std::ops::DerefMut for Held<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.of
    }
}

/// See [`Aof::turn`].
pub type Turn<'a> = Held<'a, ()>;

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
    /// Held while a buffer is written and put on disk, and by who is about to rotate: that one waits for it before it
    /// locks the keys, not after. Taken before every other lock.
    turn: Fair<()>,
    /// Held while the writer writes a buffer, and by a rotation.
    wlock: Fair<Written>,
    /// The last sequence number on disk (fsynced for `always`).
    synced: Mutex<u64>,
    done: Condvar,
    pub rewriting: AtomicBool,
    /// The last snapshot in the background failed: the next one waits a while. Taken by who starts them.
    pub rewrite_failed: AtomicBool,
    /// Size of the last snapshot, for the automatic rewrite.
    pub snapshot_size: AtomicU64,
    pub last_save: AtomicU64,
    pub failed: AtomicBool,
    /// A sync failed: what was written before it may be gone whatever a later sync says. No write is acknowledged
    /// until a snapshot has every key ([`Aof::whole_again`]).
    lost: AtomicBool,
    /// The last record of a server that stops ([`Aof::close`]), else the greatest number: what comes after it is not
    /// written and not acknowledged.
    last: AtomicU64,
}

fn journal_path(dir: &Path, gen: u64) -> PathBuf {
    dir.join(format!("journal.{gen}.resp"))
}

/// Where journal `gen` is until the snapshot it goes on from is on disk, when that one takes the place of keys no record
/// leads away from. A start that finds the older files reads those alone, and is where they were.
fn apart_path(dir: &Path, gen: u64) -> PathBuf {
    dir.join(format!("journal.{gen}{APART}"))
}

const APART: &str = ".new";

/// Journals in the directory, by generation.
fn journals(dir: &Path) -> io::Result<Vec<u64>> {
    named(dir, ".resp")
}

fn named(dir: &Path, end: &str) -> io::Result<Vec<u64>> {
    let mut v = Vec::new();
    for e in fs::read_dir(dir)? {
        let n = e?.file_name().to_string_lossy().to_string();
        if let Some(g) = n
            .strip_prefix("journal.")
            .and_then(|r| r.strip_suffix(end))
            .and_then(|g| g.parse().ok())
        {
            v.push(g);
        }
    }
    v.sort_unstable();
    Ok(v)
}

/// What a record read from a file is, see [`Records`].
enum Next {
    Rec(Vec<Bytes>),
    /// Nothing, to be skipped.
    Empty,
    /// The file ends here, or within a record.
    End,
}

/// Reads the records of a file one by one, each argument right into the memory it stays in: a value may be as large as
/// half of the memory there is, and a copy of the bytes it came in would be the other half.
struct Records {
    r: io::BufReader<File>,
    line: Vec<u8>,
}

impl Records {
    /// Reads a line into `self.line`, without its end; false when the file ends within it.
    fn line(&mut self, n: &mut u64) -> io::Result<bool> {
        self.line.clear();
        let most = resp::MAX_INLINE as u64 + 2;
        *n += (&mut self.r).take(most).read_until(b'\n', &mut self.line)? as u64;
        if self.line.last() != Some(&b'\n') {
            return match self.line.len() as u64 == most {
                true => Err(io::Error::other("a line that does not end")),
                false => Ok(false),
            };
        }
        self.line.pop();
        if self.line.last() == Some(&b'\r') {
            self.line.pop();
        }
        Ok(true)
    }

    /// The next record; `n`: the bytes it takes in the file.
    fn next(&mut self, n: &mut u64) -> io::Result<Next> {
        let what = |s: &str| io::Error::other(s.to_string());
        let count = |l: &[u8]| std::str::from_utf8(l).ok().and_then(|s| s.parse::<i64>().ok());
        if !self.line(n)? {
            return Ok(Next::End);
        }
        let Some(args) = self.line.strip_prefix(b"*") else {
            // (`#`: the notes of Redis in its files. A command in words is never written: it is damage)
            return match self.line.is_empty() || self.line.starts_with(b"#") {
                true => Ok(Next::Empty),
                false => Err(what("no record")),
            };
        };
        let args = count(args)
            .filter(|a| *a <= i32::MAX as i64)
            .ok_or_else(|| what("a bad number of arguments"))?;
        if args <= 0 {
            return Ok(Next::Empty);
        }
        let mut out: Vec<Bytes> = Vec::with_capacity(args.min(1024) as usize);
        for _ in 0..args {
            if !self.line(n)? {
                return Ok(Next::End);
            }
            let len = self.line.strip_prefix(b"$").and_then(count);
            let len = len
                .filter(|l| (0..=resp::MAX_RECORD_BULK).contains(l))
                .ok_or_else(|| what("a bad length"))? as u64;
            let mut v = Vec::new();
            if len < 64 << 10 {
                v.reserve_exact(len as usize);
            } else {
                // (a length that is none: the file is not as long)
                let at = self.r.stream_position()?;
                if self.r.get_ref().metadata()?.len() < at.saturating_add(len) {
                    return Ok(Next::End);
                }
                // (the value of a `SET` stays as it is, others are taken apart)
                let whole = args == 3 && out.first().is_some_and(|c| c == b"SET");
                let need = if whole { len } else { len.saturating_mul(2) };
                // (it waits a little: what the records before took is free, but may have been counted just before)
                crate::refuse::fits(need as usize).map_err(|e| {
                    let what = format!("there is no memory for a value of {len} bytes: {e}");
                    io::Error::new(io::ErrorKind::OutOfMemory, what)
                })?;
                v.reserve_exact(len as usize);
            }
            let got = (&mut self.r).take(len).read_to_end(&mut v)? as u64;
            *n += got;
            let mut end = [0u8; 2];
            if got < len || !filled(&mut self.r, &mut end)? {
                return Ok(Next::End);
            }
            *n += 2;
            if end != *b"\r\n" {
                return Err(what("a value that is longer than it says"));
            }
            out.push(v);
        }
        Ok(Next::Rec(out))
    }
}

/// Fills `b`; false when the file ends before.
fn filled(r: &mut impl Read, b: &mut [u8]) -> io::Result<bool> {
    match r.read_exact(b) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(e),
    }
}

/// Gives the commands of a file to `f` one by one, with the place each starts at; returns where the last whole
/// one ends. A cut-off last record (a crash in the middle of a write) is left out when `cut` allows it; damage
/// elsewhere is an error, and so is an error of `f`.
fn each_record(path: &Path, cut: bool, f: &mut dyn FnMut(Vec<Bytes>, u64) -> io::Result<()>) -> io::Result<u64> {
    let mut r = Records {
        r: io::BufReader::with_capacity(256 << 10, File::open(path)?),
        line: Vec::new(),
    };
    let bad = |kind: io::ErrorKind, what: &str, at: u64| {
        io::Error::new(kind, format!("{}: {what} at byte {at}", path.display()))
    };
    let mut at = 0u64;
    loop {
        let mut n = 0;
        let next = r.next(&mut n).map_err(|e| match e.kind() {
            io::ErrorKind::Other => bad(io::ErrorKind::InvalidData, &e.to_string(), at),
            k => bad(k, &e.to_string(), at),
        })?;
        match next {
            Next::Rec(a) => f(a, at)?,
            Next::Empty => {}
            Next::End if n > 0 && !cut => return Err(bad(io::ErrorKind::InvalidData, "cut off", at)),
            Next::End => return Ok(at),
        }
        at += n;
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
                    let all = fs::metadata(p)?.len();
                    // (a crash leaves part of the last record. A damaged length looks the same, with whole ones after it:
                    // nothing of it is thrown away)
                    let aside = p.with_file_name("journal.cut");
                    let keep = || {
                        let mut from = File::open(p)?;
                        io::Seek::seek(&mut from, io::SeekFrom::Start(end))?;
                        io::copy(&mut from, &mut File::create(&aside)?)
                    };
                    let kept = match keep() {
                        Ok(_) => format!("they are kept in {}", aside.display()),
                        Err(e) => {
                            let _ = fs::remove_file(&aside);
                            format!("they could not be kept: {e}")
                        }
                    };
                    crate::rdb_log(&format!(
                        "kv: {} ends within a record at byte {end}: the {} bytes from there are left out, {kept}",
                        p.display(),
                        all - end
                    ));
                    let f = OpenOptions::new().write(true).open(p)?;
                    f.set_len(end)?;
                    // (before anything goes into a later one)
                    f.sync_all()?;
                }
                self.aof.st.lock().unwrap_or_else(|p| p.into_inner()).size = end;
                self.aof.wlock.lock().len = end;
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
        for g in named(dir, APART)? {
            let (from, to) = (apart_path(dir, g), journal_path(dir, g));
            // (its snapshot is there: the process ended before it got its name)
            if has_snapshot && g == first_gen && !to.exists() {
                fs::rename(from, to)?;
            } else {
                let _ = fs::remove_file(from);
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
                outdated: false,
                apart: false,
            }),
            more: Condvar::new(),
            turn: Fair::default(),
            wlock: Fair::new(Written {
                len: size,
                torn: false,
                unsynced: false,
                sync_failed_in: 0,
            }),
            synced: Mutex::new(0),
            done: Condvar::new(),
            rewriting: AtomicBool::new(false),
            rewrite_failed: AtomicBool::new(false),
            snapshot_size: AtomicU64::new(snapshot_size),
            last_save: AtomicU64::new(now_secs()),
            failed: AtomicBool::new(false),
            lost: AtomicBool::new(false),
            last: AtomicU64::new(u64::MAX),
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
        self.fsync.store(f as u8, Ordering::SeqCst);
        // (nobody waits for the disk any more)
        let _synced = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        self.done.notify_all();
    }

    /// Appends records; returns the sequence number to wait for (`always`).
    pub fn append(&self, recs: &[Vec<Bytes>]) -> u64 {
        if recs.is_empty() {
            return 0;
        }
        {
            // (a snapshot of the keys comes that has this)
            let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
            if st.outdated {
                st.seq += 1;
                return st.seq;
            }
        }
        // (what is long goes to the file from here: beside the values there may be no room for it once more)
        const LONG: u64 = AT_ONCE as u64;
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
        let mut w = self.wlock.lock();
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
        if seq > self.last.load(Ordering::SeqCst) {
            return false;
        }
        if seq == 0 || self.fsync() != Fsync::Always {
            return true;
        }
        let g = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        let always = || self.fsync() == Fsync::Always;
        let g = self
            .done
            .wait_while(g, |s| *s < seq && !self.failed.load(Ordering::Relaxed) && always())
            .unwrap_or_else(|p| p.into_inner());
        *g >= seq || !self.failed.load(Ordering::Relaxed) && !always()
    }

    /// Whether all that was written until now is on disk, waiting for it at most until `end` and as long as not `gone`.
    pub fn on_disk(&self, end: Option<std::time::Instant>, gone: &dyn Fn() -> bool) -> bool {
        let seq = self.st.lock().unwrap_or_else(|p| p.into_inner()).seq;
        let mut g = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            if *g >= seq {
                return true;
            }
            let left = end.map(|e| e.saturating_duration_since(std::time::Instant::now()));
            if left.is_some_and(|l| l.is_zero()) || self.failed.load(Ordering::Relaxed) || gone() {
                return false;
            }
            let part = left.unwrap_or(Duration::MAX).min(Duration::from_millis(100));
            g = self.done.wait_timeout(g, part).unwrap_or_else(|p| p.into_inner()).0;
        }
    }

    /// Why no more is written: the last write of the journal failed (`MISCONF`, as Redis answers).
    pub fn refusal(&self) -> Option<Reply> {
        if self.last.load(Ordering::Relaxed) != u64::MAX {
            return Some(Reply::err("ERR the server is being shut down, it takes no more writes"));
        }
        self.failed.load(Ordering::Relaxed).then(|| {
            Reply::err("MISCONF Errors writing to the AOF file: the journal of this server cannot be written now")
        })
    }

    /// Writes out what there is and ends the journal: connections, and the server around this one, go on for a while, and
    /// what they still write must not be acknowledged.
    pub fn close(&self) -> io::Result<()> {
        {
            let st = self.st.lock().unwrap_or_else(|p| p.into_inner());
            self.last.store(st.seq, Ordering::SeqCst);
        }
        let r = self.flush(true);
        if r.is_err() {
            // (nobody tries again)
            self.failed.store(true, Ordering::Relaxed);
        }
        let _synced = self.synced.lock().unwrap_or_else(|p| p.into_inner());
        self.done.notify_all();
        r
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

    /// Writes the buffer to the file, with `fsync` when `sync` or when writes wait for it (`always`). After an error
    /// nothing is lost: the buffer waits for the next try.
    pub fn flush(&self, sync: bool) -> io::Result<()> {
        self.flush_in(&self.turn(), sync)
    }

    /// [`Aof::flush`] by who has the turn.
    pub fn flush_in(&self, _turn: &Turn, sync: bool) -> io::Result<()> {
        let mut w = self.wlock.lock();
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
        // (looked at now that the buffer is taken: who appended to it may count on a setting that is newer than `sync`)
        if (sync || self.fsync() == Fsync::Always) && w.unsynced {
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
        if seq > *s && !w.unsynced {
            *s = seq;
        }
        self.done.notify_all();
        Ok(())
    }

    /// Waits until nothing is written or put on disk; nothing is as long as this is kept. To be called before the keys
    /// are locked for [`Aof::rotate`]. Who asks first gets it first.
    pub fn turn(&self) -> Turn<'_> {
        self.turn.lock()
    }

    /// Whether the files are of other keys than those there are, see [`Aof::outdated`]: until a snapshot is on disk.
    pub fn owed(&self) -> bool {
        let st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        st.outdated || st.apart
    }

    /// The number of the last record that was given to it.
    pub fn seq(&self) -> u64 {
        self.st.lock().unwrap_or_else(|p| p.into_inner()).seq
    }

    /// Whether a sync failed since the last snapshot, or the files are [`Aof::outdated`].
    pub fn lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    /// The keys are not those of the files any more, and no record says so: a snapshot of them is owed. Until there is
    /// one no write is acknowledged, and none goes to the files: they stay what they are, the keys there were with their
    /// history, and a restart before that snapshot is on disk finds them so.
    pub fn outdated(&self) {
        let mut w = self.wlock.lock();
        let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        w.sync_failed_in = st.gen;
        st.outdated = true;
        drop(st);
        self.lost.store(true, Ordering::Relaxed);
        self.failed.store(true, Ordering::Relaxed);
        drop(w);
        self.done.notify_all();
    }

    /// The snapshot that journal `gen` goes on from is on disk: nothing of what a failed sync lost is needed any more.
    pub fn whole_again(&self, gen: u64) {
        let w = self.wlock.lock();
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
        let mut w = self.wlock.lock();
        let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        let st = &mut *st;
        Aof::put(&mut st.file, &mut w, &st.buf)?;
        st.buf.clear();
        let gen = st.gen + 1;
        // (what follows belongs to the snapshot that is made now, not to the keys of the older files)
        let apart = st.outdated || st.apart;
        let path = match apart {
            true => apart_path(&self.dir, gen),
            false => journal_path(&self.dir, gen),
        };
        let new = OpenOptions::new().create(true).append(true).open(path)?;
        st.outdated = false;
        st.apart = apart;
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
    pub(crate) fn write_snapshot(&self, gen: u64, entries: &Capture, meta: Vec<crate::MetaRec>) -> io::Result<()> {
        let tmp = self.dir.join("snapshot.tmp");
        // (what did not fit has taken the rest of the disk, and the journal needs that)
        let _tmp = crate::replica::Removed(tmp.clone());
        let mut f = io::BufWriter::new(File::create(&tmp)?);
        let mut buf = Vec::new();
        resp::encode_cmd(&mut buf, &[b"RYNTAR.SNAPSHOT".to_vec(), gen.to_string().into_bytes()]);
        f.write_all(&buf)?;
        for r in &meta {
            r.write(&mut f)?;
        }
        for i in 0..Capture::PARTS {
            for e in entries.part(i).map_err(io::Error::other)?.iter() {
                write_entry(&mut f, e)?;
            }
        }
        let f = f.into_inner().map_err(|e| e.into_error())?;
        f.sync_all()?;
        drop(f);
        let dst = self.dir.join("snapshot.resp");
        fs::rename(&tmp, &dst)?;
        // (first: with the next journal in its place and the older snapshot there, its records would go to the wrong keys)
        sync_dir(&self.dir)?;
        self.join(gen)?;
        self.snapshot_size
            .store(fs::metadata(&dst).map(|m| m.len()).unwrap_or(0), Ordering::Relaxed);
        self.last_save.store(now_secs(), Ordering::Relaxed);
        for g in journals(&self.dir)?.into_iter().filter(|&g| g < gen) {
            let _ = fs::remove_file(journal_path(&self.dir, g));
        }
        for g in named(&self.dir, APART)?.into_iter().filter(|&g| g < gen) {
            let _ = fs::remove_file(apart_path(&self.dir, g));
        }
        Ok(())
    }

    /// The snapshot that journal `gen` goes on from is on disk: it is one of the files from now on.
    fn join(&self, gen: u64) -> io::Result<()> {
        let mut st = self.st.lock().unwrap_or_else(|p| p.into_inner());
        if !st.apart || st.gen != gen {
            return Ok(());
        }
        fs::rename(apart_path(&self.dir, gen), journal_path(&self.dir, gen))?;
        st.apart = false;
        drop(st);
        sync_dir(&self.dir)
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
        let mut args = Vec::with_capacity(r.len());
        r.iter().for_each(|p| p.to_args(&mut args));
        out.push(args);
        Ok(())
    });
    out
}

/// Records of so many bytes are gathered in memory for the journal; longer ones go to the file from where they are.
pub(crate) const AT_ONCE: usize = 4 << 20;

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
                f(&[B(b"XADD"), B(k), Own(id.fmt()), Part::Packed(&x)])?;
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
            for (g, grp) in st.groups.iter() {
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
    w: Held<'a, Written>,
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

    #[test]
    fn records_are_read_as_they_were_written() {
        let d = temp("records");
        fs::create_dir_all(&d).unwrap();
        let p = d.join("f");
        let long = vec![b'\n'; 300 << 10];
        let recs = [
            vec![b"SET".to_vec(), b"k".to_vec(), long.clone()],
            vec![b"SET".to_vec(), Vec::new(), b"\r\n".to_vec()],
            vec![b"SADD".to_vec(), b"s".to_vec(), long, b"x".to_vec()],
        ];
        let (mut b, mut ends) = (Vec::new(), vec![0]);
        for r in &recs {
            resp::encode_cmd(&mut b, r);
            ends.push(b.len() as u64);
        }
        let read = |b: &[u8], cut: bool| {
            fs::write(&p, b).unwrap();
            let mut out = Vec::new();
            each_record(&p, cut, &mut |r, at| {
                out.push((r, at));
                Ok(())
            })
            .map(|end| (out, end))
        };
        let (got, end) = read(&b, false).unwrap();
        assert_eq!(end, b.len() as u64);
        assert!(got.iter().map(|g| &g.0).eq(&recs) && got.iter().map(|g| g.1).eq(ends[..3].iter().copied()));
        // cut anywhere: whole records only, and where the first that is not ends
        for at in [
            1,
            3,
            5,
            12,
            30,
            1000,
            300 << 10,
            ends[1] as usize + 1,
            ends[2] as usize + 40,
            b.len() - 1,
        ] {
            let n = ends.iter().filter(|e| **e <= at as u64).count() - 1;
            let (got, end) = read(&b[..at], true).unwrap();
            assert_eq!((got.len(), end), (n, ends[n]), "cut at {at}");
            assert!(read(&b[..at], false).is_err(), "cut at {at}");
        }
        for bad in [
            "*x\r\n",
            "*1\r\n+a\r\n",
            "*1\r\n$-1\r\n",
            "*1\r\n$1\r\nabc\r\n",
            "\"a\r\n",
        ] {
            assert!(read(bad.as_bytes(), true).is_err(), "{bad:?}");
        }
        // (no line ends in what a power loss left)
        assert!(read(&[0; 100 << 10], true).is_err());
        assert_eq!(read(b"*1\r\n$99999999\r\nabc", true).unwrap().1, 0);
        fs::remove_dir_all(&d).unwrap();
    }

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
        a.wlock.lock().sync_failed_in = 1;
        let seq = a.append(&[rec("SET b 1")]);
        a.flush(true).unwrap();
        assert!(!a.wait(seq) && a.refusal().is_some());
        let gen = a.rotate().unwrap().settle().unwrap();
        assert!(!a.wait(seq) && a.refusal().is_some());
        let db = crate::db::Db::new();
        let none = db.capture(&mut db.lock_all());
        a.write_snapshot(gen, &none, Vec::new()).unwrap();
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

    /// What was written without a sync is not on disk for who asks for that later, and who waits is let go when nobody has
    /// to wait any more.
    #[test]
    fn a_new_setting_holds_for_the_writes_after_it() {
        let d = temp("setting");
        let (a, _) = Aof::open(&d, Fsync::EverySec).unwrap();
        let seq = a.append(&[rec("SET a 1")]);
        a.flush(false).unwrap();
        assert!(*a.synced.lock().unwrap() < seq);
        a.set_fsync(Fsync::Always);
        // (the writer decided before)
        a.flush(false).unwrap();
        assert!(*a.synced.lock().unwrap() >= seq && a.wait(seq));
        let seq = a.append(&[rec("SET b 1")]);
        let b = a.clone();
        let t = rdb_common::thread::spawn(move || b.wait(seq));
        std::thread::sleep(Duration::from_millis(50));
        assert!(!t.is_finished());
        a.set_fsync(Fsync::No);
        assert!(t.join().unwrap());
        let _ = fs::remove_dir_all(&d);
    }

    /// Keys that were replaced without records: nothing is added to the old ones, and a restart before the snapshot of
    /// the new ones does not take the old ones for a part of any history.
    #[test]
    fn a_snapshot_is_owed_for_keys_that_were_replaced() {
        let d = temp("owed");
        let (a, _) = Aof::open(&d, Fsync::Always).unwrap();
        a.append(&[rec("SET a 1"), rec("RYNTAR.REPL id 5")]);
        a.flush(true).unwrap();
        a.outdated();
        let seq = a.append(&[rec("SET b 1")]);
        a.flush(true).unwrap();
        assert!(!a.wait(seq) && a.refusal().is_some());
        assert_eq!(all(&d), ["SET a 1", "RYNTAR.REPL id 5"]);
        let gen = a.rotate().unwrap().settle().unwrap();
        let seq = a.append(&[rec("SET c 1")]);
        a.flush(true).unwrap();
        assert!(!a.wait(seq));
        // (the snapshot was not finished: a start finds the old keys as they were, and nothing else)
        let old = ["SET a 1", "RYNTAR.REPL id 5"];
        let copy = |to: &Path| {
            let _ = fs::remove_dir_all(to);
            fs::create_dir_all(to).unwrap();
            for e in fs::read_dir(&d).unwrap() {
                let e = e.unwrap().path();
                fs::copy(&e, to.join(e.file_name().unwrap())).unwrap();
            }
        };
        let c = temp("owed-copy");
        copy(&c);
        assert_eq!(all(&c), old);
        // (nor after a snapshot that failed, and another one)
        assert!(a.owed());
        let gen2 = a.rotate().unwrap().settle().unwrap();
        a.append(&[rec("SET d 1")]);
        a.flush(true).unwrap();
        copy(&c);
        assert_eq!(all(&c), old);
        assert_eq!(gen2, gen + 1);
        let db = crate::db::Db::new();
        let none = db.capture(&mut db.lock_all());
        a.write_snapshot(gen2, &none, Vec::new()).unwrap();
        assert!(!a.owed());
        // (the process ends between the two names)
        copy(&c);
        fs::rename(journal_path(&c, gen2), apart_path(&c, gen2)).unwrap();
        assert_eq!(all(&c), ["SET d 1"]);
        a.whole_again(gen2);
        a.flush(true).unwrap();
        assert!(a.wait(seq) && a.refusal().is_none());
        assert_eq!(all(&d), ["SET d 1"]);
        for d in [&d, &c] {
            let _ = fs::remove_dir_all(d);
        }
    }

    /// Who takes it without a pause does not keep others waiting.
    #[test]
    fn a_fair_lock_is_given_in_order() {
        let t = Arc::new(Fair::<()>::default());
        let first = t.lock();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut all = Vec::new();
        for i in 0..5 {
            let (t2, o) = (t.clone(), order.clone());
            all.push(rdb_common::thread::spawn(move || {
                let _held = t2.lock();
                o.lock().unwrap().push(i);
            }));
            while t.line.0.lock().unwrap().0 < i + 2 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        drop(first);
        // (the last in the line, however fast it asks again)
        drop(t.lock());
        assert_eq!(*order.lock().unwrap(), [0, 1, 2, 3, 4]);
        for h in all {
            h.join().unwrap();
        }
    }

    /// A slow disk holds up the snapshot, not the commands.
    #[test]
    fn a_snapshot_waits_for_the_disk_before_it_locks_the_keys() {
        let d = temp("turn");
        let kv = crate::Kv::open(crate::Config {
            dir: Some(d.clone()),
            ..Default::default()
        })
        .unwrap();
        kv.call(rec("SET a 1"));
        let aof = kv.aof.clone().unwrap();
        let disk = aof.turn();
        let k = kv.clone();
        let t = rdb_common::thread::spawn(move || k.rewrite(true));
        std::thread::sleep(Duration::from_millis(100));
        let t0 = Instant::now();
        assert!(matches!(kv.call(rec("APPEND a 2")), Reply::Int(2)));
        assert!(t0.elapsed() < Duration::from_secs(1) && !t.is_finished());
        drop(disk);
        t.join().unwrap().unwrap();
        let _ = fs::remove_dir_all(&d);
    }

    /// A write after the last look at the journal was acknowledged and gone, or waited for ever.
    #[test]
    fn a_closed_journal_acknowledges_nothing_more() {
        for fsync in [Fsync::Always, Fsync::EverySec] {
            let d = temp("closed");
            let (a, _) = Aof::open(&d, fsync).unwrap();
            let before = a.append(&[rec("SET a 1")]);
            a.close().unwrap();
            assert!(a.wait(before) && a.refusal().is_some());
            let after = a.append(&[rec("SET a 2")]);
            assert!(!a.wait(after) && a.wait(before));
            drop(a);
            assert_eq!(all(&d), ["SET a 1"]);
            let _ = fs::remove_dir_all(&d);
        }
    }

    /// The part of a snapshot that did not fit kept the disk full, and the journal could not be written any more.
    #[test]
    fn a_snapshot_that_fails_leaves_nothing_behind() {
        let d = temp("part");
        let kv = crate::Kv::open(crate::Config {
            dir: Some(d.clone()),
            ..Default::default()
        })
        .unwrap();
        kv.call(rec("SET a 1"));
        // (nothing can take the place of a folder with something in it)
        fs::create_dir_all(d.join("snapshot.resp").join("x")).unwrap();
        assert!(kv.rewrite(true).is_err());
        assert!(!d.join("snapshot.tmp").exists());
        assert!(matches!(kv.call(rec("APPEND a 2")), Reply::Int(2)));
        let _ = fs::remove_dir_all(&d);
    }
}
