//! Pub/Sub: channels and patterns, and the connections messages are written to.
use crate::glob;
use crate::resp::{self, Reply};
use crate::types::Bytes;
use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, TryLockError};

/// The writing side of a client connection. Replies are written by the thread of the connection; messages of
/// others (pub/sub, invalidations) never wait for the client: what its socket does not take at once goes to a
/// queue that a thread of its own writes, and a client that lets [`MAX_QUEUE`] pile up is disconnected.
pub struct Conn {
    pub id: u64,
    s: Option<TcpStream>,
    /// Held while something is written, so that one message ends before the next begins.
    w: Mutex<()>,
    q: Mutex<Queue>,
    pub v3: AtomicBool,
    dead: AtomicBool,
}

#[derive(Default)]
struct Queue {
    list: VecDeque<Vec<u8>>,
    bytes: usize,
    /// a thread writes the queue
    writing: bool,
}

/// Bytes that may wait for one client (`client-output-buffer-limit pubsub 32mb`).
const MAX_QUEUE: usize = 32 << 20;

impl Conn {
    pub fn new(id: u64, s: Option<TcpStream>) -> Conn {
        Conn {
            id,
            s,
            w: Mutex::new(()),
            q: Mutex::default(),
            v3: AtomicBool::new(false),
            dead: AtomicBool::new(false),
        }
    }

    pub fn v3(&self) -> bool {
        self.v3.load(Ordering::Relaxed)
    }

    pub fn is_dead(&self) -> bool {
        self.dead.load(Ordering::Relaxed)
    }

    fn next(&self) -> Option<Vec<u8>> {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        let m = q.list.pop_front()?;
        q.bytes -= m.len();
        Some(m)
    }

    /// Writes `b` whole, after what waits; a client that does not read is disconnected (the socket has a write
    /// timeout). For the thread of the connection.
    pub fn send(&self, b: &[u8]) -> bool {
        if b.is_empty() {
            return !self.is_dead();
        }
        self.send_pieces(|put| put(b))
    }

    /// [`Conn::send`] of what `all` gives in pieces; nothing else is written between them.
    pub fn send_pieces(&self, all: impl FnOnce(&mut dyn FnMut(&[u8]) -> bool) -> bool) -> bool {
        if self.is_dead() {
            return false;
        }
        let Some(mut s) = self.s.as_ref() else { return true };
        let _w = self.w.lock().unwrap_or_else(|p| p.into_inner());
        while let Some(m) = self.next() {
            if s.write_all(&m).is_err() {
                self.kill();
                return false;
            }
        }
        if !all(&mut |b| s.write_all(b).is_ok()) {
            self.kill();
            return false;
        }
        true
    }

    pub fn kill(&self) {
        self.dead.store(true, Ordering::Relaxed);
        if let Some(s) = &self.s {
            let _ = s.shutdown(Shutdown::Both);
        }
        *self.q.lock().unwrap_or_else(|p| p.into_inner()) = Queue::default();
    }

    /// Sends `m` without waiting for the client; `false`: it is gone.
    pub fn post(self: &Arc<Self>, m: &[u8]) -> bool {
        let Some(s) = &self.s else { return true };
        if self.is_dead() {
            return false;
        }
        let mut m = m;
        let free = match self.w.try_lock() {
            Ok(g) => Some(g),
            Err(TryLockError::Poisoned(p)) => Some(p.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        };
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        if free.is_some() && q.list.is_empty() {
            match write_now(s, m) {
                Ok(n) if n == m.len() => return true,
                Ok(n) => m = &m[n..],
                Err(_) => {
                    drop(q);
                    self.kill();
                    return false;
                }
            }
        }
        // (under the lock of the queue: the rest of a message is next, whoever writes)
        q.bytes += m.len();
        q.list.push_back(m.to_vec());
        if q.bytes > MAX_QUEUE {
            drop(q);
            self.kill();
            return false;
        }
        if !q.writing {
            q.writing = true;
            let me = self.clone();
            let t = std::thread::Builder::new()
                .name("kv-push".into())
                .stack_size(256 << 10)
                .spawn(move || me.drain());
            if t.is_err() {
                drop(q);
                self.kill();
                return false;
            }
        }
        true
    }

    /// Writes the queue until it is empty.
    fn drain(&self) {
        let Some(mut s) = self.s.as_ref() else { return };
        loop {
            let _w = self.w.lock().unwrap_or_else(|p| p.into_inner());
            let m = {
                let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
                let Some(m) = q.list.pop_front() else {
                    q.writing = false;
                    return;
                };
                q.bytes -= m.len();
                m
            };
            if s.write_all(&m).is_err() {
                self.kill();
                return;
            }
        }
    }

    pub fn push(self: &Arc<Self>, items: Vec<Reply>) -> bool {
        let mut out = Vec::new();
        resp::write(&mut out, &Reply::Push(items), self.v3());
        self.post(&out)
    }
}

/// Writes what the socket takes at once.
fn write_now(s: &TcpStream, m: &[u8]) -> std::io::Result<usize> {
    use std::os::fd::AsRawFd;
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_DONTWAIT;
    let mut at = 0;
    while at < m.len() {
        // SAFETY: the descriptor is open as long as `s`, and the pointer and length are those of a slice.
        let n = unsafe { libc::send(s.as_raw_fd(), m[at..].as_ptr().cast(), m.len() - at, flags) };
        if n < 0 {
            let e = std::io::Error::last_os_error();
            match e.kind() {
                std::io::ErrorKind::Interrupted => continue,
                std::io::ErrorKind::WouldBlock => break,
                _ => return Err(e),
            }
        }
        at += n as usize;
    }
    Ok(at)
}

/// Subscribers one thread writes to; past this a publication is written by several threads at once (each
/// subscriber still gets the messages of one publisher in order: a publication ends when all are written).
const PER_THREAD: usize = 512;

/// Writes `m` (RESP2, RESP3) to every connection, in parallel for many.
fn send_all(conns: &[Arc<Conn>], m: &[Vec<u8>; 2]) {
    if conns.len() <= PER_THREAD {
        for c in conns {
            c.post(&m[c.v3() as usize]);
        }
        return;
    }
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(conns.len().div_ceil(PER_THREAD))
        .max(1);
    let chunk = conns.len().div_ceil(threads);
    std::thread::scope(|sc| {
        for part in conns.chunks(chunk) {
            sc.spawn(move || {
                for c in part {
                    c.post(&m[c.v3() as usize]);
                }
            });
        }
    });
}

#[derive(Default)]
pub struct PubSub {
    channels: Mutex<HashMap<Bytes, Vec<Arc<Conn>>>>,
    patterns: Mutex<Vec<(Bytes, Arc<Conn>)>>,
}

impl PubSub {
    pub fn subscribe(&self, ch: &[u8], c: &Arc<Conn>) {
        let mut m = self.channels.lock().unwrap_or_else(|p| p.into_inner());
        let v = m.entry(ch.to_vec()).or_default();
        if !v.iter().any(|x| x.id == c.id) {
            v.push(c.clone());
        }
    }
    pub fn unsubscribe(&self, ch: &[u8], id: u64) {
        let mut m = self.channels.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(v) = m.get_mut(ch) {
            v.retain(|x| x.id != id);
            if v.is_empty() {
                m.remove(ch);
            }
        }
    }
    pub fn psubscribe(&self, pat: &[u8], c: &Arc<Conn>) {
        let mut v = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        if !v.iter().any(|(p, x)| x.id == c.id && p == pat) {
            v.push((pat.to_vec(), c.clone()));
        }
    }
    pub fn punsubscribe(&self, pat: &[u8], id: u64) {
        let mut v = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        v.retain(|(p, x)| !(x.id == id && p == pat));
    }

    /// Sends `msg` to the subscribers of `ch`; returns how many got it.
    pub fn publish(&self, ch: &[u8], msg: &[u8]) -> i64 {
        let direct: Vec<Arc<Conn>> = self
            .channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(ch)
            .cloned()
            .unwrap_or_default();
        let pats: Vec<(Bytes, Arc<Conn>)> = {
            let v = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
            v.iter().filter(|(p, _)| glob::matches(p, ch)).cloned().collect()
        };
        let n = (direct.len() + pats.len()) as i64;
        // the message is encoded once for each protocol, not once per subscriber
        let enc = |items: Vec<Reply>| {
            let (mut two, mut three) = (Vec::new(), Vec::new());
            resp::write(&mut two, &Reply::Push(items.clone()), false);
            resp::write(&mut three, &Reply::Push(items), true);
            [two, three]
        };
        let m = enc(vec![
            Reply::str("message"),
            Reply::bulk(ch.to_vec()),
            Reply::bulk(msg.to_vec()),
        ]);
        send_all(&direct, &m);
        // (patterns: a message per pattern, and patterns are few)
        for (p, c) in pats {
            let pm = enc(vec![
                Reply::str("pmessage"),
                Reply::Bulk(p),
                Reply::bulk(ch.to_vec()),
                Reply::bulk(msg.to_vec()),
            ]);
            c.post(&pm[c.v3() as usize]);
        }
        n
    }

    /// Channels with subscribers, matching `pat` when given.
    pub fn channels(&self, pat: Option<&[u8]>) -> Vec<Bytes> {
        let m = self.channels.lock().unwrap_or_else(|p| p.into_inner());
        let mut v: Vec<Bytes> = m
            .keys()
            .filter(|k| pat.map(|p| glob::matches(p, k)).unwrap_or(true))
            .cloned()
            .collect();
        v.sort();
        v
    }
    pub fn numsub(&self, ch: &[u8]) -> i64 {
        self.channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(ch)
            .map(|v| v.len())
            .unwrap_or(0) as i64
    }
    pub fn numpat(&self) -> i64 {
        let v = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        let mut u: Vec<&Bytes> = v.iter().map(|(p, _)| p).collect();
        u.sort();
        u.dedup();
        u.len() as i64
    }
    pub fn channel_count(&self) -> usize {
        self.channels.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}
