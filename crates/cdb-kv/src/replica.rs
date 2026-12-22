//! The two ends of replication: the primary sends its keys and then its journal to a replica
//! (`RYNTAR.SYNC`), a replica applies them and acknowledges (`RYNTAR.ACK`).
use crate::resp::{self, Parsed, Reply};
use crate::types::Bytes;
use crate::{Dump, Kv, Opts};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

impl Kv {
    /// A file for a transfer: in the data directory (the root file system of a container may be read-only),
    /// else in the temporary directory of the system.
    pub fn temp_path(&self, what: &str) -> std::path::PathBuf {
        let dir = self.cfg.dir.clone().unwrap_or_else(std::env::temp_dir);
        dir.join(format!("tmp-{what}-{:016x}", crate::rand_u64()))
    }
}

struct Removed(std::path::PathBuf);

impl Drop for Removed {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

impl Kv {
    /// This replica takes writes from now on.
    pub fn promote(&self) {
        self.db.renew_versions();
        self.repl.promote();
    }

    /// Throws away all keys and the history they came from: this store joins another shard as a replica of it.
    pub fn forget(self: &Arc<Self>) -> Result<(), String> {
        {
            let _lk = self.db.lock_all();
            self.repl.demote();
        }
        let o = Opts {
            loading: true,
            ..Default::default()
        };
        if let Reply::Err(e) = self.run(&[b"FLUSHALL".to_vec()], &o).reply {
            return Err(e);
        }
        for (n, _) in self.indices() {
            self.drop_index_local(&n);
        }
        for (k, _) in self.meta() {
            self.meta_local(&k, None);
        }
        self.repl.reset(&crate::repl::new_id(), 0);
        // (the journal of the keys goes with them)
        if self.aof.is_some() {
            self.rewrite(true)?;
        }
        Ok(())
    }

    /// The keys and the offset they are at, taken together; records after it are kept for the replica.
    pub fn begin_sync(&self) -> (Dump, u64, String) {
        let mut entries = Vec::new();
        let off;
        {
            let mut lk = self.db.lock_all();
            for g in lk.shards() {
                entries.extend(g.snapshot());
            }
            off = self.repl.begin();
        }
        (
            Dump {
                entries,
                meta: self.meta_records(),
            },
            off,
            self.repl.id(),
        )
    }

    /// Applies a record of the primary and journals it as it came, so that offsets stay those of the primary;
    /// the journal record to wait for.
    pub fn apply_record(&self, r: Vec<Bytes>) -> u64 {
        let o = Opts {
            loading: true,
            ..Default::default()
        };
        match r.first().map(|c| c.to_ascii_lowercase()) {
            None => return 0,
            Some(c) if c == b"multi" || c == b"exec" => {}
            Some(c) if c == b"ryntar.index" && r.len() == 3 => {
                self.declare_index_local(&String::from_utf8_lossy(&r[1]), &r[2]);
            }
            Some(c) if c == b"ryntar.unindex" && r.len() == 2 => {
                self.drop_index_local(&String::from_utf8_lossy(&r[1]));
            }
            Some(c) if c == b"ryntar.meta" && r.len() == 3 => {
                self.meta_local(
                    &String::from_utf8_lossy(&r[1]),
                    Some(String::from_utf8_lossy(&r[2]).into_owned()),
                );
            }
            Some(c) if c == b"ryntar.unmeta" && r.len() == 2 => {
                self.meta_local(&String::from_utf8_lossy(&r[1]), None);
            }
            Some(c) if c == b"ryntar.snapshot" => {}
            Some(_) => {
                if let Reply::Err(e) = &self.run(&r, &o).reply {
                    crate::cdb_log(&format!(
                        "kv: a record of the primary failed: {} {e}",
                        String::from_utf8_lossy(&r[0])
                    ));
                }
            }
        }
        let seq = self.journal_fed(&[r], true);
        self.blk.settle();
        seq
    }

    /// Makes this store a replica of `primary` (`host:port`), until `stop` or a promotion; `auth` is the user
    /// and password for the primary. Runs in a thread of its own and reconnects after failures.
    pub fn replicate(self: &Arc<Self>, primary: String, auth: Option<(String, String)>, stop: Arc<AtomicBool>) {
        {
            // (under every lock: no write is between the check of a command and its record)
            let _lk = self.db.lock_all();
            self.repl.demote();
        }
        *self.repl.primary.lock().unwrap_or_else(|p| p.into_inner()) = Some(primary.clone());
        let mut fails = 0u32;
        while !stop.load(Relaxed) && self.repl.replica.load(Relaxed) && !self.stop.load(Relaxed) {
            match self.sync_once(&primary, auth.as_ref(), &stop) {
                Ok(()) => fails = 0,
                Err(e) => {
                    if fails == 0 {
                        crate::cdb_log(&format!("kv: replication from {primary}: {e}"));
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
    ) -> Result<(), String> {
        let e = |x: std::io::Error| x.to_string();
        let s = TcpStream::connect(primary).map_err(e)?;
        s.set_nodelay(true).map_err(e)?;
        s.set_read_timeout(Some(Duration::from_secs(10))).map_err(e)?;
        let mut w = s.try_clone().map_err(e)?;
        let mut r = BufReader::with_capacity(1 << 20, s);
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
                self.repl.continue_as(id);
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
                let tmp = Removed(self.temp_path("sync"));
                let mut f = std::fs::File::create_new(&tmp.0).map_err(e)?;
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
                self.repl.reset(id, o);
                // (a snapshot with the history and offset: the journal of a replica starts from it)
                if self.aof.is_some() {
                    self.rewrite(true)?;
                }
                crate::cdb_log(&format!("kv: replica of {primary}: {} keys taken", self.db.len()));
                o
            }
            _ => return Err(format!("RYNTAR.SYNC: {head_line}")),
        };
        self.repl.linked.store(true, Relaxed);
        let _ = r.get_ref().set_read_timeout(Some(Duration::from_millis(100)));
        let mut buf: Vec<u8> = Vec::with_capacity(1 << 20);
        let mut tmp = vec![0u8; 256 << 10];
        let mut last_ack = Instant::now();
        let mut acked = off;
        let mut seq = 0;
        loop {
            if stop.load(Relaxed) || !self.repl.replica.load(Relaxed) || self.stop.load(Relaxed) {
                return Ok(());
            }
            match r.read(&mut tmp) {
                Ok(0) => return Err("the primary closed the connection".into()),
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(x) if matches!(x.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
                Err(x) => return Err(x.to_string()),
            }
            let mut at = 0;
            loop {
                match resp::parse_record(&buf[at..]) {
                    Parsed::Cmd(argv, n) => {
                        at += n;
                        off += n as u64;
                        seq = seq.max(self.apply_record(argv));
                        self.repl.applied.store(off, Relaxed);
                    }
                    Parsed::Skip(n) => {
                        at += n;
                        off += n as u64;
                    }
                    Parsed::Incomplete => break,
                    Parsed::Error(x) => return Err(format!("a bad record from the primary: {x}")),
                }
            }
            buf.drain(..at);
            // acknowledged at once in `always` (the primary may be waiting), else every 100 ms
            let always = self
                .aof
                .as_ref()
                .is_some_and(|a| a.fsync() == crate::aof::Fsync::Always);
            if off != acked && (always || last_ack.elapsed() >= Duration::from_millis(100)) {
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

/// How often the primary tells a replica that its dump is still being written.
const KEEPALIVE: Duration = Duration::from_secs(3);

/// The primary's end of `RYNTAR.SYNC`: sends the keys unless the replica can continue, then the records as
/// they come, and reads the replica's acknowledgements. Returns when the replica goes away.
pub fn serve(kv: &Arc<Kv>, sock: &TcpStream, conn: u64, addr: String, id: &[u8], off: &[u8]) {
    let id = String::from_utf8_lossy(id).into_owned();
    let off: Option<u64> = std::str::from_utf8(off).ok().and_then(|s| s.parse().ok());
    let Ok(mut w) = sock.try_clone() else { return };
    let _ = w.set_write_timeout(Some(Duration::from_secs(30)));
    let mut off = match off.filter(|o| kv.repl.can_continue(&id, *o)) {
        Some(o) => {
            if w.write_all(format!("+CONTINUE {} {o}\r\n", kv.repl.id()).as_bytes())
                .is_err()
            {
                return;
            }
            o
        }
        None => {
            let (dump, o, id) = kv.begin_sync();
            let tmp = Removed(kv.temp_path("dump"));
            let write = || -> std::io::Result<u64> {
                let mut f = std::io::BufWriter::new(std::fs::File::create_new(&tmp.0)?);
                let n = dump.write_to(&mut f)?;
                f.flush()?;
                Ok(n)
            };
            // (a replica waits 10 s for a sign of life)
            let len = std::thread::scope(|sc| {
                let job = sc.spawn(write);
                let mut t = Instant::now();
                while !job.is_finished() {
                    std::thread::sleep(Duration::from_millis(5));
                    if t.elapsed() >= KEEPALIVE {
                        t = Instant::now();
                        let _ = w.write_all(b"\n");
                    }
                }
                job.join()
                    .unwrap_or_else(|_| Err(std::io::Error::other("the dump failed")))
            });
            let len = match len {
                Ok(n) => n,
                Err(e) => {
                    crate::cdb_log(&format!("kv: the dump for a replica cannot be written: {e}"));
                    return;
                }
            };
            drop(dump);
            let sent = (|| -> std::io::Result<()> {
                w.write_all(format!("+FULL {id} {o}\r\n${len}\r\n").as_bytes())?;
                std::io::copy(&mut std::fs::File::open(&tmp.0)?, &mut w)?;
                w.write_all(b"\r\n")
            })();
            if sent.is_err() {
                return;
            }
            o
        }
    };
    kv.repl.attach(conn, addr, off);
    let gone = Arc::new(AtomicBool::new(false));
    // the acknowledgements, on the same connection
    let reader = {
        let (kv, gone) = (kv.clone(), gone.clone());
        let Ok(mut r) = sock.try_clone() else {
            kv.repl.detach(conn);
            return;
        };
        let _ = r.set_read_timeout(Some(Duration::from_millis(250)));
        std::thread::Builder::new().name("kv-repl-acks".into()).spawn(move || {
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            while !gone.load(Relaxed) && !kv.stop.load(Relaxed) {
                match r.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    Err(x) if matches!(x.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                        continue
                    }
                    Err(_) => break,
                }
                let mut at = 0;
                while let Parsed::Cmd(argv, n) = resp::parse(&buf[at..]) {
                    at += n;
                    if argv.len() == 2 && argv[0].eq_ignore_ascii_case(b"ryntar.ack") {
                        if let Some(o) = std::str::from_utf8(&argv[1]).ok().and_then(|s| s.parse().ok()) {
                            kv.repl.ack(conn, o);
                        }
                    }
                }
                buf.drain(..at);
            }
            gone.store(true, Relaxed);
        })
    };
    let mut out = Vec::with_capacity(1 << 20);
    while !gone.load(Relaxed) && !kv.stop.load(Relaxed) {
        out.clear();
        match kv.repl.read(off, &mut out, Duration::from_millis(100)) {
            Some(end) => {
                if !out.is_empty() && w.write_all(&out).is_err() {
                    break;
                }
                off = end;
            }
            // (fell out of the backlog: the replica takes the keys again)
            None => break,
        }
    }
    gone.store(true, Relaxed);
    let _ = sock.shutdown(std::net::Shutdown::Both);
    if let Ok(h) = reader {
        let _ = h.join();
    }
    kv.repl.detach(conn);
}
