//! The two ends of replication: the primary sends its keys and then its journal to a replica
//! (`RYNTAR.SYNC`), a replica applies them and acknowledges (`RYNTAR.ACK`).
use crate::resp::{self, Parsed, Reply};
use crate::types::Bytes;
use crate::{Dump, Kv, Opts};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Relaxed, SeqCst},
};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Whether a record is no command: see [`Kv::own_record`].
pub(crate) fn is_own(r: &[Bytes]) -> bool {
    let c = r.first().map(|c| c.to_ascii_lowercase()).unwrap_or_default();
    match c.as_slice() {
        b"" | b"multi" | b"exec" | b"ryntar.snapshot" => true,
        b"ryntar.index" | b"ryntar.meta" => r.len() == 3,
        b"ryntar.unindex" | b"ryntar.unmeta" => r.len() == 2,
        _ => false,
    }
}

impl Kv {
    /// A file for a transfer: in the data directory (the root file system of a container may be read-only),
    /// else in the temporary directory of the system.
    pub fn temp_path(&self, what: &str) -> std::path::PathBuf {
        let dir = self.cfg.dir.clone().or(self.cfg.temp.clone());
        let dir = dir.unwrap_or_else(std::env::temp_dir);
        dir.join(format!("tmp-{what}-{:016x}", crate::rand_u64()))
    }

    /// Makes such a file: it has keys in it, which are nobody else's.
    pub(crate) fn new_file(path: &std::path::Path) -> std::io::Result<std::fs::File> {
        let mut o = std::fs::OpenOptions::new();
        o.write(true).read(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
        o.open(path)
    }
}

pub(crate) struct Removed(pub(crate) std::path::PathBuf);

impl Drop for Removed {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

impl Kv {
    /// This replica takes writes from now on.
    pub fn promote(&self) {
        // (the primary went while it restored a snapshot: what came of it must not pass for all, nor be served, nor be
        // dropped by a later start with what is written from now on)
        if self.is_half() {
            crate::rdb_log("kv: the primary ended while a snapshot was being restored: the keys it had read by then are dropped, restore it again");
            self.forget_half();
        }
        self.db.renew_versions();
        // (no write comes between the new history and the record of it)
        let _all = self.db.lock_all();
        self.repl.promote(|| self.note_history());
    }

    /// Writes into the journal whose records it has and up to where: after a restart this store is known by that. (To be
    /// called where nothing else writes to the journal.)
    pub(crate) fn note_history(&self) {
        if let Some(a) = &self.aof {
            a.append(&self.repl.history());
        }
    }

    /// Throws away all keys and the history they came from: this store joins another shard as a replica of it.
    pub fn forget(self: &Arc<Self>) -> Result<(), String> {
        {
            let _lk = self.db.lock_all();
            self.repl.demote();
        }
        self.forget_moves();
        let o = Opts {
            loading: true,
            ..Default::default()
        };
        self.leave_history();
        if let Reply::Err(e) = self.run(&[b"FLUSHALL".to_vec()], &o).reply {
            return Err(e);
        }
        for (n, _) in self.indices() {
            self.drop_index_local(&n);
        }
        for (k, _) in self.meta() {
            self.meta_local(&k, None);
        }
        let id = crate::repl::new_id();
        self.repl.reset(&id, 0);
        // (the journal of the keys goes with them)
        self.settle_keys((&id, 0), &|| self.stop.load(Relaxed))
    }

    /// Whether the replica that sends this `RYNTAR.SYNC <id> <offset>` can go on from what it has.
    pub(crate) fn has_records(&self, argv: &[Bytes]) -> bool {
        let text = |i: usize| argv.get(i).and_then(|b| std::str::from_utf8(b).ok());
        let off = text(2).and_then(|o| o.parse().ok());
        text(1).zip(off).is_some_and(|(id, o)| self.repl.can_continue(id, o))
    }

    /// The keys and the offset they are at, taken together; records after it are kept for the replica.
    pub(crate) fn begin_sync(self: &Arc<Self>) -> (Dump, Keeper, String) {
        let (entries, off);
        {
            let mut lk = self.db.lock_all();
            entries = self.db.capture(&mut lk);
            off = Keeper::new(self);
        }
        (Dump::new(entries, self.meta_records(), None), off, self.repl.id())
    }

    /// Applies a record that is no command (`MULTI` and `EXEC` around a transaction, what the store knows besides the
    /// keys); whether it was one.
    pub(crate) fn own_record(&self, r: &[Bytes]) -> bool {
        if !is_own(r) {
            return false;
        }
        let text = |i: usize| String::from_utf8_lossy(&r[i]).into_owned();
        match (r[0].to_ascii_lowercase().as_slice(), r.len()) {
            (b"ryntar.index", 3) => self.declare_index_local(&text(1), &r[2]),
            (b"ryntar.unindex", 2) => self.drop_index_local(&text(1)),
            (b"ryntar.meta", 3) => self.meta_local(&text(1), Some(r[2].as_slice().into())),
            (b"ryntar.unmeta", 2) => self.meta_local(&text(1), None),
            _ => {}
        }
        true
    }

    /// Makes this store a replica of `primary` (`host:port`), until `stop` or a promotion; `auth` is the user
    /// and password for the primary. Runs in a thread of its own and reconnects after failures.
    pub fn replicate(self: &Arc<Self>, primary: String, auth: Option<(String, String)>, stop: Arc<AtomicBool>) {
        {
            // (under every lock: no write is between the check of a command and its record)
            let _lk = self.db.lock_all();
            self.repl.demote();
        }
        self.forget_moves();
        *self.repl.primary.lock().unwrap_or_else(|p| p.into_inner()) = Some(primary.clone());
        let mut fails = 0u32;
        // (whole copies that came to nothing, one after the other: each makes the primary write all its keys)
        let copies = std::cell::Cell::new(0u32);
        while !stop.load(Relaxed) && self.repl.replica.load(Relaxed) && !self.stop.load(Relaxed) {
            let before = copies.get();
            match self.sync_once(&primary, auth.as_ref(), &stop, &copies) {
                Ok(()) => fails = 0,
                Err(e) if copies.get() > before => {
                    fails += 1;
                    let wait = Duration::from_secs(1 << copies.get().min(8));
                    crate::rdb_log(&format!(
                        "kv: {} copies of the keys of {primary} failed one after the other, the next is asked for in {} s: {e}",
                        copies.get(),
                        wait.as_secs()
                    ));
                    self.repl.linked.store(false, Relaxed);
                    let until = Instant::now() + wait;
                    while Instant::now() < until
                        && !stop.load(Relaxed)
                        && self.repl.replica.load(Relaxed)
                        && !self.stop.load(Relaxed)
                    {
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
                Err(e) => {
                    if self.repl.linked.load(Relaxed) {
                        fails = 0;
                    }
                    if fails == 0 {
                        crate::rdb_log(&format!("kv: replication from {primary}: {e}"));
                    }
                    fails += 1;
                }
            }
            self.repl.linked.store(false, Relaxed);
            std::thread::sleep(Duration::from_millis(200 * fails.min(5) as u64));
        }
    }

    fn sync_once(
        self: &Arc<Self>,
        primary: &str,
        auth: Option<&(String, String)>,
        stop: &AtomicBool,
        copies: &std::cell::Cell<u32>,
    ) -> Result<(), String> {
        let e = |x: std::io::Error| x.to_string();
        let s = crate::proxy::dial(primary, Duration::from_secs(2)).map_err(e)?;
        s.set_nodelay(true).map_err(e)?;
        s.set_read_timeout(Some(Duration::from_millis(200))).map_err(e)?;
        s.set_write_timeout(Some(Duration::from_secs(10))).map_err(e)?;
        let mut w = s.try_clone().map_err(e)?;
        let over = || stop.load(Relaxed) || self.stop.load(Relaxed);
        let mut r = BufReader::with_capacity(
            1 << 20,
            Link {
                s,
                patience: Some(Duration::from_secs(10)),
                over: &over,
            },
        );
        let mut line = String::new();
        if let Some((u, p)) = auth {
            let mut b = Vec::new();
            resp::encode_cmd(
                &mut b,
                &[b"AUTH".to_vec(), u.as_bytes().to_vec(), p.as_bytes().to_vec()],
            );
            w.write_all(&b).map_err(e)?;
            r.read_line(&mut line).map_err(e)?;
            if !line.starts_with("+OK") {
                return Err(format!("AUTH: {}", line.trim()));
            }
        }
        let (id, off) = (self.repl.id(), self.repl.applied.load(Relaxed));
        let mut b = Vec::new();
        resp::encode_cmd(
            &mut b,
            &[b"RYNTAR.SYNC".to_vec(), id.into_bytes(), off.to_string().into_bytes()],
        );
        w.write_all(&b).map_err(e)?;
        line.clear();
        r.read_line(&mut line).map_err(e)?;
        // (empty lines while the primary writes its dump)
        while line == "\n" {
            if stop.load(Relaxed) || self.stop.load(Relaxed) {
                return Ok(());
            }
            line.clear();
            r.read_line(&mut line).map_err(e)?;
        }
        let head_line = line.trim().to_string();
        let head: Vec<&str> = head_line.split(' ').collect();
        let mut off = match head.as_slice() {
            ["+CONTINUE", id, o] => {
                let o: u64 = o.parse().map_err(|_| "a bad offset".to_string())?;
                if self.repl.continue_as(id) {
                    self.note_history();
                }
                // (the keys are those of an earlier sync that ended before they were on disk)
                if self.aof.as_ref().is_some_and(|a| a.owed()) {
                    self.settle_keys((id, o), &over)?;
                }
                // (what the connection before this one applied is acknowledged by the first sign of life)
                let had = self.aof.as_ref().map_or(0, |a| a.seq());
                if !self.wait_durable(had) {
                    return Err("the journal cannot be written".into());
                }
                o
            }
            ["+FULL", id, o] => {
                let o: u64 = o.parse().map_err(|_| "a bad offset".to_string())?;
                line.clear();
                r.read_line(&mut line).map_err(e)?;
                let len: u64 = line
                    .trim()
                    .strip_prefix('$')
                    .and_then(|n| n.parse().ok())
                    .ok_or("a bad dump header")?;
                copies.set(copies.get() + 1);
                let tmp = Removed(self.temp_path("sync"));
                let mut f = Kv::new_file(&tmp.0).map_err(e)?;
                let n = std::io::copy(&mut (&mut r).take(len), &mut f).map_err(e)?;
                if n != len {
                    return Err("the dump ended early".into());
                }
                let mut crlf = [0u8; 2];
                r.read_exact(&mut crlf).map_err(e)?;
                drop(f);
                let o2 = Opts {
                    loading: true,
                    ..Default::default()
                };
                self.restore_as(std::slice::from_ref(&tmp.0), &o2).map_err(e)?;
                if !self.repl.replica.load(Relaxed) {
                    return Ok(());
                }
                // (it has every record up to here, and says so at once: should the primary go now, this may be the only
                // copy. On disk the older keys keep their own history until these are there, so a restart does not take
                // the one for the other, and no write is acknowledged before)
                self.repl.reset(id, o);
                self.settle_keys((id, o), &over)?;
                copies.set(0);
                crate::rdb_log(&format!("kv: replica of {primary}: {} keys taken", self.db.len()));
                o
            }
            _ => return Err(format!("RYNTAR.SYNC: {head_line}")),
        };
        self.repl.linked.store(true, Relaxed);
        r.get_mut().patience = None;
        let _ = r.get_ref().s.set_read_timeout(Some(Duration::from_millis(100)));
        // (the keys are taken: records may come, and a sign of life when there are none. A primary that knows no such
        // signs ignores this)
        let mut b = Vec::new();
        resp::encode_cmd(
            &mut b,
            &[b"RYNTAR.ACK".to_vec(), off.to_string().into_bytes(), b"BEAT".to_vec()],
        );
        w.write_all(&b).map_err(e)?;
        let (mut heard, mut beats) = (Instant::now(), false);
        let mut buf: Vec<u8> = Vec::with_capacity(1 << 20);
        let mut tmp = vec![0u8; 256 << 10];
        let mut last_ack = Instant::now();
        let mut acked = off;
        let mut seq = 0;
        // (the records of a transaction that is not complete, and the bytes read since the last one applied: `off` is
        // always the end of whole transactions)
        let mut open: Vec<Vec<Bytes>> = Vec::new();
        let mut ahead = 0u64;
        let mut reader = resp::Reader::of_records();
        let mut held = 0usize;
        // (a long record has to fit: it is waited for, and asked for again from its start when there is no room for long)
        const LONG: usize = 1 << 20;
        let room = |bytes: usize| {
            let end = Instant::now() + Duration::from_secs(5);
            while bytes > LONG && crate::refuse::fits(bytes).is_err() && !over() && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(50));
            }
        };
        let short = |e: Reply| format!("no room for a record: {e:?}");
        loop {
            if stop.load(Relaxed) || !self.repl.replica.load(Relaxed) || self.stop.load(Relaxed) {
                return Ok(());
            }
            match r.read(&mut tmp) {
                Ok(0) => return Err("the primary closed the connection".into()),
                Ok(n) => {
                    heard = Instant::now();
                    if buf.len() < LONG {
                        buf.extend_from_slice(&tmp[..n])
                    } else {
                        if buf.len() + n > buf.capacity() {
                            room(3 * buf.len());
                        }
                        crate::refuse::run(|| buf.extend_from_slice(&tmp[..n])).map_err(short)?;
                    }
                }
                Err(x) if matches!(x.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                    if beats && heard.elapsed() > SILENCE {
                        return Err("nothing was heard of the primary for a while".into());
                    }
                }
                Err(x) => return Err(x.to_string()),
            }
            let mut at = 0;
            loop {
                // (a sign of life between two records is no part of them)
                if reader.is_between() && buf.get(at) == Some(&b'\n') {
                    at += 1;
                    beats = true;
                    continue;
                }
                let (parsed, n) = match reader.is_long() || buf.len() - at > LONG || held > LONG {
                    false => reader.next(&buf[at..], true),
                    true => crate::refuse::run(|| reader.next(&buf[at..], true)).map_err(short)?,
                };
                at += n;
                ahead += n as u64;
                match parsed {
                    Parsed::Cmd(argv, _) => {
                        let is = |c: &[u8]| argv.first().is_some_and(|a| a.eq_ignore_ascii_case(c));
                        let more = is(b"MULTI") || !open.is_empty() && !is(b"EXEC");
                        held += argv.iter().map(Vec::len).sum::<usize>();
                        open.push(argv);
                        if more {
                            continue;
                        }
                        // (what the primary took is taken, but not while there is no room for it: that may pass)
                        let bytes = std::mem::take(&mut held);
                        // (what a journal that cannot be written does not take would wait in memory)
                        if self.aof.as_ref().is_some_and(|a| a.failed.load(Relaxed)) {
                            return Err("the journal of this replica cannot be written".into());
                        }
                        room(3 * bytes);
                        // (they stay as values: many small ones are not one large thing nobody asked for)
                        crate::refuse::found(bytes);
                        let done = crate::refuse::accepted(|| self.run_records(&open));
                        seq = seq.max(
                            done.ok_or("there is no memory for a change of the primary: its keys are taken anew")?,
                        );
                        self.blk.settle();
                        open.clear();
                        off += std::mem::take(&mut ahead);
                        self.repl.applied.store(off, Relaxed);
                    }
                    Parsed::Skip(_) => {}
                    Parsed::Incomplete => break,
                    Parsed::Error(x) => return Err(format!("a bad record from the primary: {x}")),
                }
            }
            buf.drain(..at);
            // (as large as it was for a long record, it would stay so for as long as the link does)
            if buf.capacity() > 4 * LONG && buf.capacity() > 2 * buf.len() {
                buf.shrink_to(LONG);
            }
            // acknowledged at once in `always` (the primary may be waiting), else every 100 ms
            let always = self
                .aof
                .as_ref()
                .is_some_and(|a| a.fsync() == crate::aof::Fsync::Always);
            if off != acked && (always || last_ack.elapsed() >= Duration::from_millis(100))
                || last_ack.elapsed() >= Duration::from_secs(1)
            {
                if !self.wait_durable(seq) {
                    return Err("the journal of this replica cannot be written".into());
                }
                let mut b = Vec::new();
                resp::encode_cmd(&mut b, &[b"RYNTAR.ACK".to_vec(), off.to_string().into_bytes()]);
                w.write_all(&b).map_err(e)?;
                acked = off;
                last_ack = Instant::now();
            }
        }
    }
}

/// How often the primary gives a sign of life when it has nothing to send.
const KEEPALIVE: Duration = Duration::from_secs(3);
/// A link that is silent for so long is dead.
const SILENCE: Duration = Duration::from_secs(15);

/// The connection of a replica to its primary: a read waits as long as `patience`, but ends when the replica does.
struct Link<'a> {
    s: TcpStream,
    /// None: a read ends at the timeout of the socket.
    patience: Option<Duration>,
    over: &'a dyn Fn() -> bool,
}

impl Read for Link<'_> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        let t0 = Instant::now();
        loop {
            match (self.s.read(b), self.patience) {
                (Err(e), Some(p))
                    if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) =>
                {
                    if (self.over)() {
                        return Err(std::io::Error::other("the replica stops"));
                    }
                    if t0.elapsed() > p {
                        return Err(e);
                    }
                }
                (r, _) => return r,
            }
        }
    }
}

/// Writes `b` to a replica that may not read for up to `patience`: it takes its keys, say.
fn send(kv: &Kv, w: &mut TcpStream, mut b: &[u8], patience: Duration) -> std::io::Result<()> {
    let mut t = Instant::now();
    while !b.is_empty() {
        match w.write(b) {
            Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                b = &b[n..];
                t = Instant::now();
            }
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                if t.elapsed() > patience || kv.stop.load(Relaxed) {
                    return Err(e);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// The records that come while a replica takes the keys, in a file: more of them than the backlog holds may come.
struct Spool {
    file: Removed,
    /// Bytes in the file; `u64::MAX`: it failed.
    len: Arc<AtomicU64>,
    done: Arc<AtomicBool>,
    job: Option<std::thread::JoinHandle<()>>,
}

/// The records from an offset on, which are kept for a replica that takes the keys still.
pub(crate) struct Keeper {
    kv: Arc<Kv>,
    no: u64,
    off: u64,
}

impl Keeper {
    /// From now on (under every lock of the store: nothing is written meanwhile).
    fn new(kv: &Arc<Kv>) -> Keeper {
        let (no, off) = kv.repl.begin();
        Keeper {
            kv: kv.clone(),
            no,
            off,
        }
    }

    /// The next records, see [`crate::repl::Repl::read`]; false: they are gone.
    fn read(&mut self, out: &mut Vec<u8>) -> bool {
        match self.kv.repl.read(self.off, out, Duration::from_millis(50)) {
            Some(end) => self.off = end,
            None => return false,
        }
        true
    }

    /// What was read is not needed any more.
    fn has(&self) {
        self.kv.repl.keep(self.no, self.off);
    }
}

impl Drop for Keeper {
    fn drop(&mut self) {
        self.kv.repl.unkeep(self.no);
    }
}

/// Whether the disk that holds `f` has less than a tenth and less than 1 GB free.
fn nearly_full(f: &std::fs::File) -> bool {
    use std::os::fd::AsRawFd;
    // SAFETY: `st` is a plain structure that the call fills; the descriptor is open while `f` is borrowed.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatvfs(f.as_raw_fd(), &mut st) } != 0 {
        return false;
    }
    #[allow(clippy::unnecessary_cast)] // (the types differ between systems)
    let (free, all, unit) = (st.f_bavail as u64, st.f_blocks as u64, st.f_frsize as u64);
    free < all / 10 && free.saturating_mul(unit) < 1 << 30
}

/// A file for a replica on the disk that the journal of the primary is on: it ends before that is full.
struct Sparing {
    f: std::fs::File,
    since: usize,
}

impl Write for Sparing {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.since >= 16 << 20 {
            self.since = 0;
            if nearly_full(&self.f) {
                return Err(std::io::ErrorKind::StorageFull.into());
            }
        }
        let n = self.f.write(b)?;
        self.since += n;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.f.flush()
    }
}

impl Spool {
    fn start(mut keeper: Keeper) -> std::io::Result<Spool> {
        let file = Removed(keeper.kv.temp_path("records"));
        let mut f = Kv::new_file(&file.0)?;
        let (len, done) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicBool::new(false)));
        let (l, d) = (len.clone(), done.clone());
        let job = rdb_common::thread::Builder::new()
            .name("kv-repl-spool".into())
            .spawn(move || {
                let mut out = Vec::new();
                let from = keeper.off;
                let mut checked = from;
                while !d.load(Relaxed) && !keeper.kv.stop.load(Relaxed) {
                    out.clear();
                    // (the primary needs the disk for its own journal: a replica that takes too long starts over)
                    if keeper.off - checked >= 16 << 20 {
                        checked = keeper.off;
                        if nearly_full(&f) {
                            crate::rdb_log("kv: the disk is nearly full: the records for a new replica are not kept");
                            return l.store(u64::MAX, Relaxed);
                        }
                    }
                    if !keeper.read(&mut out) || f.write_all(&out).is_err() {
                        return l.store(u64::MAX, Relaxed);
                    }
                    keeper.has();
                    l.store(keeper.off - from, std::sync::atomic::Ordering::Release);
                }
            })?;
        Ok(Spool {
            file,
            len,
            done,
            job: Some(job),
        })
    }

    /// Sends what came and comes until the replica has all of it; how much that was. While the replica loads the keys it
    /// reads nothing (`loads`), and more may come than the backlog holds: it goes to the file until then. An error once it
    /// is `gone`.
    fn send(mut self, kv: &Kv, w: &mut TcpStream, loads: &dyn Fn() -> bool, gone: &AtomicBool) -> std::io::Result<u64> {
        let mut f = std::fs::File::open(&self.file.0)?;
        let mut sent = 0;
        let mut b = vec![0u8; kv.repl.part()];
        loop {
            let len = self.len.load(std::sync::atomic::Ordering::Acquire);
            if len == u64::MAX {
                return Err(std::io::Error::other("the records were not kept"));
            }
            if sent == len {
                if gone.load(Relaxed) || kv.stop.load(Relaxed) {
                    return Err(std::io::ErrorKind::NotConnected.into());
                }
                if self.job.is_some() && loads() {
                    std::thread::sleep(Duration::from_millis(20));
                    continue;
                }
                match self.job.take() {
                    None => return Ok(sent),
                    Some(j) => {
                        self.done.store(true, Relaxed);
                        let _ = j.join();
                    }
                }
                continue;
            }
            let n = (len - sent).min(b.len() as u64) as usize;
            f.read_exact(&mut b[..n])?;
            send(kv, w, &b[..n], LOADING)?;
            sent += n as u64;
        }
    }
}

impl Drop for Spool {
    fn drop(&mut self) {
        self.done.store(true, Relaxed);
        if let Some(j) = self.job.take() {
            let _ = j.join();
        }
    }
}

/// One of the few dumps for replicas that are made and sent at a time.
struct One<'a>(&'a std::sync::atomic::AtomicUsize);

impl One<'_> {
    const MOST: usize = 4;

    fn of(dumps: &std::sync::atomic::AtomicUsize) -> Option<One<'_>> {
        let one = One(dumps);
        (dumps.fetch_add(1, SeqCst) < One::MOST).then_some(one)
    }
}

impl Drop for One<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

/// How long a replica may take to load a dump: it reads nothing meanwhile.
const LOADING: Duration = Duration::from_secs(1800);

/// The primary's end of `RYNTAR.SYNC`: sends the keys unless the replica can continue, then the records as
/// they come, and reads the replica's acknowledgements. Returns when the replica goes away.
pub fn serve(kv: &Arc<Kv>, sock: &TcpStream, conn: u64, addr: String, id: &[u8], off: &[u8]) {
    let id = String::from_utf8_lossy(id).into_owned();
    let off: Option<u64> = std::str::from_utf8(off).ok().and_then(|s| s.parse().ok());
    let Ok(mut w) = sock.try_clone() else { return };
    let _ = w.set_write_timeout(Some(Duration::from_secs(1)));
    const PATIENCE: Duration = Duration::from_secs(30);
    crate::proxy::keep_alive(sock);
    // (what a link holds as long as it lasts)
    let mut out = Vec::new();
    // (a replica is not ended like a client for want of memory: here it can be told)
    if !crate::refuse::may_hold(crate::repl::PART) {
        let _ = send(
            kv,
            &mut w,
            b"-OOM there is no memory for one more replica\r\n",
            PATIENCE,
        );
        return;
    }
    rdb_common::holders::keep();
    let mut spool = None;
    // (the replica is told the history once: when it gets another name, as after a promotion here, the replica has to
    // come again. With the old name it would not be taken for one that has the records of this node)
    let named = kv.repl.renamed.load(SeqCst);
    let mut off = match off.filter(|o| kv.repl.can_continue(&id, *o)) {
        Some(o) => {
            let head = format!("+CONTINUE {} {o}\r\n", kv.repl.id());
            if send(kv, &mut w, head.as_bytes(), PATIENCE).is_err() {
                return;
            }
            o
        }
        None => {
            // (each writes all the keys to the disk once more; the replica comes again)
            let Some(_one) = One::of(&kv.repl.dumps) else {
                let _ = send(
                    kv,
                    &mut w,
                    b"-ERR too many replicas take all the keys now\r\n",
                    PATIENCE,
                );
                return;
            };
            let (dump, records, id) = kv.begin_sync();
            let o = records.off;
            spool = match Spool::start(records) {
                Ok(s) => Some(s),
                Err(e) => {
                    crate::rdb_log(&format!("kv: the records for a new replica cannot be kept: {e}"));
                    return;
                }
            };
            let tmp = Removed(kv.temp_path("dump"));
            let write = || -> std::io::Result<u64> {
                let mut f = std::io::BufWriter::new(Sparing {
                    f: Kv::new_file(&tmp.0)?,
                    // (looked at before the first)
                    since: usize::MAX,
                });
                let n = dump.write_to(&mut f)?;
                f.flush()?;
                Ok(n)
            };
            // (a replica waits 10 s for a sign of life)
            let len = rdb_common::thread::scope(|sc| {
                let job = sc.spawn(write);
                let mut t = Instant::now();
                while !job.is_finished() {
                    std::thread::sleep(Duration::from_millis(5));
                    if t.elapsed() >= KEEPALIVE {
                        t = Instant::now();
                        let _ = send(kv, &mut w, b"\n", PATIENCE);
                    }
                }
                job.join()
                    .unwrap_or_else(|_| Err(std::io::Error::other("the dump failed")))
            });
            let len = match len {
                Ok(n) => n,
                Err(e) => {
                    crate::rdb_log(&format!("kv: a new replica gets no copy of the keys now: {e}"));
                    let _ = send(
                        kv,
                        &mut w,
                        b"-ERR the primary has no disk space for a copy of the keys\r\n",
                        PATIENCE,
                    );
                    return;
                }
            };
            drop(dump);
            let sent = (|| -> std::io::Result<()> {
                send(kv, &mut w, format!("+FULL {id} {o}\r\n${len}\r\n").as_bytes(), PATIENCE)?;
                let mut f = std::fs::File::open(&tmp.0)?;
                let mut b = vec![0u8; 1 << 20];
                loop {
                    let n = f.read(&mut b)?;
                    if n == 0 {
                        break;
                    }
                    send(kv, &mut w, &b[..n], PATIENCE)?;
                }
                send(kv, &mut w, b"\r\n", PATIENCE)
            })();
            if sent.is_err() {
                return;
            }
            o
        }
    };
    // (also one that goes on where it was: it has all there is once it says so)
    kv.repl.attach(conn, addr, off, true);
    let gone = Arc::new(AtomicBool::new(false));
    // (the replica understands signs of life: they are no part of the records)
    let beat = Arc::new(AtomicBool::new(false));
    // the acknowledgements, on the same connection
    let reader = {
        let (kv, gone, beat) = (kv.clone(), gone.clone(), beat.clone());
        let Ok(mut r) = sock.try_clone() else {
            kv.repl.detach(conn);
            return;
        };
        let _ = r.set_read_timeout(Some(Duration::from_millis(250)));
        rdb_common::thread::Builder::new()
            .name("kv-repl-acks".into())
            .spawn(move || {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut heard = Instant::now();
                while !gone.load(Relaxed) && !kv.stop.load(Relaxed) {
                    match r.read(&mut tmp) {
                        Ok(0) => break,
                        Ok(n) => {
                            heard = Instant::now();
                            buf.extend_from_slice(&tmp[..n])
                        }
                        Err(x) if matches!(x.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                            // (it acknowledges every second; a slow disk may hold it up)
                            // (before the first time it loads the keys)
                            let most = match beat.load(Relaxed) {
                                true => Some(4 * SILENCE),
                                false => (!kv.repl.has_loaded(conn)).then_some(LOADING),
                            };
                            if most.is_some_and(|most| heard.elapsed() > most) {
                                break;
                            }
                            continue;
                        }
                        Err(_) => break,
                    }
                    let mut at = 0;
                    while let Parsed::Cmd(argv, n) = resp::parse(&buf[at..]) {
                        at += n;
                        if argv.len() >= 2 && argv[0].eq_ignore_ascii_case(b"ryntar.ack") {
                            if let Some(o) = std::str::from_utf8(&argv[1]).ok().and_then(|s| s.parse().ok()) {
                                kv.repl.ack(conn, o);
                            }
                            if argv.get(2).is_some_and(|x| x == b"BEAT") {
                                beat.store(true, Relaxed);
                            }
                        }
                    }
                    buf.drain(..at);
                    // (it acknowledges, and sends nothing else)
                    if buf.len() > 1 << 10 {
                        break;
                    }
                }
                gone.store(true, Relaxed);
                let _ = r.shutdown(std::net::Shutdown::Both);
            })
    };
    let mut ok = true;
    if let Some(s) = spool.take() {
        let loads = || !kv.repl.has_loaded(conn);
        match s.send(kv, &mut w, &loads, &gone) {
            Ok(n) => off += n,
            Err(e) => {
                crate::rdb_log(&format!("kv: a replica did not take its keys: {e}"));
                ok = false;
            }
        }
    }
    let mut last = Instant::now();
    while ok && !gone.load(Relaxed) && !kv.stop.load(Relaxed) {
        out.clear();
        if out.capacity() > kv.repl.part() {
            out = Vec::new();
        }
        match kv.repl.read(off, &mut out, Duration::from_millis(100)) {
            Some(_) if kv.repl.renamed.load(SeqCst) != named => ok = false,
            Some(end) => {
                if out.is_empty() && beat.load(Relaxed) && last.elapsed() >= KEEPALIVE {
                    out.push(b'\n');
                }
                if !out.is_empty() {
                    last = Instant::now();
                    ok = send(kv, &mut w, &out, PATIENCE).is_ok();
                }
                off = end;
            }
            // (fell out of the backlog: the replica takes the keys again)
            None => ok = false,
        }
    }
    gone.store(true, Relaxed);
    let _ = sock.shutdown(std::net::Shutdown::Both);
    if let Ok(h) = reader {
        let _ = h.join();
    }
    kv.repl.detach(conn);
}
