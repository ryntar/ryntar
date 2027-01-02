//! Pub/Sub: channels and patterns, and the connections messages are written to.
use crate::glob;
use crate::refuse::Waiting;
use crate::resp::{self, Reply};
use crate::types::Bytes;
use indexmap::IndexMap;
use std::collections::HashMap;
use std::io::Write;
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, TryLockError, Weak};

/// The writing side of a client connection. Replies are written by the thread of the connection; messages of
/// others (pub/sub, invalidations) never wait for the client: what its socket does not take at once goes to a
/// queue that a thread of its own writes, and a client that lets [`MAX_QUEUE`] pile up is disconnected.
pub struct Conn {
    pub id: u64,
    s: Option<TcpStream>,
    /// Held while something is written, so that one message ends before the next begins.
    w: Mutex<()>,
    q: Mutex<Queue>,
    /// The bytes of `q`, for those that do not lock it.
    waits: AtomicUsize,
    pub v3: AtomicBool,
    /// It has subscribed to something, and expects messages that answer nothing.
    pub subscribed: AtomicBool,
    dead: AtomicBool,
}

/// A message as it is sent, shared by those it goes to.
pub type Message = Arc<Vec<u8>>;

#[derive(Default)]
struct Queue {
    /// messages, each from a place on (what the socket took at once is not there); one for all its receivers
    list: crate::queue::Queue<(Message, usize)>,
    /// of `list`, and of the message that is being written
    bytes: Waiting,
    /// a thread writes the queue
    writing: bool,
}

impl Queue {
    fn push(&mut self, m: Message, at: usize) {
        self.bytes.add(m.len() - at);
        self.list.push((m, at));
    }
}

/// The connections with a queue that is written. (Locked after the queue of a connection, and never before one.)
static QUEUES: Mutex<Vec<Weak<Conn>>> = Mutex::new(Vec::new());

/// Memory is short: ends the client for whom most waits, if that is more than `own`.
pub(crate) fn end_longest(own: usize) -> bool {
    let g = QUEUES.lock().unwrap_or_else(|p| p.into_inner());
    let longest = g
        .iter()
        .filter_map(Weak::upgrade)
        .filter(|c| !c.is_dead())
        .max_by_key(|c| c.waits.load(Ordering::Relaxed));
    drop(g);
    match longest {
        Some(c) if c.waits.load(Ordering::Relaxed) > own => {
            c.end();
            true
        }
        _ => false,
    }
}

/// Bytes that may wait for one client (`client-output-buffer-limit pubsub 32mb`).
pub(crate) const MAX_QUEUE: usize = 32 << 20;

impl Conn {
    pub fn new(id: u64, s: Option<TcpStream>) -> Conn {
        Conn {
            id,
            s,
            w: Mutex::new(()),
            q: Mutex::default(),
            waits: AtomicUsize::new(0),
            v3: AtomicBool::new(false),
            subscribed: AtomicBool::new(false),
            dead: AtomicBool::new(false),
        }
    }

    /// For the client of `sock`.
    pub fn to(id: u64, sock: &TcpStream) -> std::io::Result<Conn> {
        let w = sock.try_clone()?;
        let _ = w.set_write_timeout(Some(std::time::Duration::from_secs(10)));
        Ok(Conn::new(id, Some(w)))
    }

    pub fn v3(&self) -> bool {
        self.v3.load(Ordering::Relaxed)
    }

    pub fn is_dead(&self) -> bool {
        self.dead.load(Ordering::Relaxed)
    }

    fn next(&self) -> Option<(Message, usize)> {
        self.q.lock().unwrap_or_else(|p| p.into_inner()).list.pop()
    }

    /// `n` bytes of the queue are written (until then they are held for a client that does not read).
    fn wrote(&self, n: usize) {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        q.bytes.sub(n);
        self.waits.store(q.bytes.bytes(), Ordering::Relaxed);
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
        let Some(s) = self.s.as_ref() else { return true };
        let _w = self.w.lock().unwrap_or_else(|p| p.into_inner());
        while let Some((m, at)) = self.next() {
            if self.write_to(s, &m[at..]).is_err() {
                self.kill();
                return false;
            }
            self.wrote(m.len() - at);
        }
        // (what the client does not take is held until it does, or until it is too much: `rdb_common::holders`)
        if !all(&mut |b| self.write_to(s, b).is_ok()) {
            self.kill();
            return false;
        }
        true
    }

    /// Writes `b` and calls `then` such that what others send from then on comes after `b`.
    pub fn send_then(&self, b: &[u8], then: impl FnOnce()) -> bool {
        self.send_pieces(|put| {
            // (whoever has a message meanwhile finds the connection taken, and leaves it in the queue)
            then();
            put(b)
        })
    }

    pub fn kill(&self) {
        self.dead.store(true, Ordering::Relaxed);
        if let Some(s) = &self.s {
            let _ = s.shutdown(Shutdown::Both);
        }
        self.clear(&mut self.q.lock().unwrap_or_else(|p| p.into_inner()));
    }

    fn clear(&self, q: &mut Queue) {
        q.list = Default::default();
        q.bytes = Waiting::default();
        self.waits.store(0, Ordering::Relaxed);
    }

    /// [`Conn::kill`] by one that may have the lock of another queue: where this one is locked, who has it sees that the
    /// client is gone.
    pub(crate) fn end(&self) {
        self.dead.store(true, Ordering::Relaxed);
        if let Some(s) = &self.s {
            let _ = s.shutdown(Shutdown::Both);
        }
        if let Ok(mut q) = self.q.try_lock() {
            self.clear(&mut q);
        }
    }

    /// Sends `m` without waiting for the client; `false`: it is gone.
    pub fn post(self: &Arc<Self>, m: &Message) -> bool {
        let Some(s) = &self.s else { return true };
        if self.is_dead() {
            return false;
        }
        let mut at = 0;
        let free = match self.w.try_lock() {
            Ok(g) => Some(g),
            Err(TryLockError::Poisoned(p)) => Some(p.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        };
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        if free.is_some() && q.list.is_empty() {
            match write_now(s, m) {
                Ok(n) if n == m.len() => return true,
                Ok(n) => at = n,
                Err(_) => {
                    drop(q);
                    self.kill();
                    return false;
                }
            }
        }
        // (nobody is refused for a client that does not read: it goes where memory is short, as where its queue is long)
        let waits = q.bytes.bytes() + m.len() - at;
        if waits > MAX_QUEUE || crate::refuse::clogged(m.len() - at) && !end_longest(waits) {
            drop(q);
            self.kill();
            return false;
        }
        // (under the lock of the queue: the rest of a message is next, whoever writes)
        q.push(m.clone(), at);
        self.waits.store(waits, Ordering::Relaxed);
        if self.is_dead() {
            drop(q);
            self.kill();
            return false;
        }
        if !q.writing {
            q.writing = true;
            QUEUES
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(Arc::downgrade(self));
            let me = self.clone();
            let t = rdb_common::thread::Builder::new()
                .name("kv-push".into())
                .stack_size(256 << 10)
                .spawn(move || me.drain());
            if t.is_err() {
                self.written(&mut q);
                drop(q);
                self.kill();
                return false;
            }
        }
        true
    }

    /// Nobody writes the queue any more.
    fn written(&self, q: &mut Queue) {
        q.writing = false;
        let me: *const Conn = self;
        QUEUES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|c| c.as_ptr() != me);
    }

    /// Writes the queue until it is empty.
    fn drain(&self) {
        let Some(s) = self.s.as_ref() else { return };
        loop {
            let _w = self.w.lock().unwrap_or_else(|p| p.into_inner());
            let (m, at) = {
                let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
                let Some(m) = q.list.pop() else {
                    self.written(&mut q);
                    return;
                };
                m
            };
            if self.write_to(s, &m[at..]).is_err() {
                self.kill();
                self.written(&mut self.q.lock().unwrap_or_else(|p| p.into_inner()));
                return;
            }
            self.wrote(m.len() - at);
        }
    }

    /// Writes all of `b`. One that has subscribed may take its time: what waits for it has a limit, and a peer that is gone
    /// is noticed by the system. Of any other a reply waits here, which it has to take.
    fn write_to(&self, mut s: &TcpStream, mut b: &[u8]) -> std::io::Result<()> {
        use std::io::ErrorKind::{Interrupted, TimedOut, WouldBlock, WriteZero};
        while !b.is_empty() {
            match s.write(b) {
                Ok(0) => return Err(WriteZero.into()),
                Ok(n) => b = &b[n..],
                Err(e) if e.kind() == Interrupted => {}
                Err(e)
                    if matches!(e.kind(), WouldBlock | TimedOut)
                        && self.subscribed.load(Ordering::Relaxed)
                        && !self.dead.load(Ordering::Relaxed) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub fn push(self: &Arc<Self>, items: Vec<Reply>) -> bool {
        let mut out = Vec::new();
        resp::write(&mut out, &Reply::Push(items), self.v3());
        self.post(&Arc::new(out))
    }
}

/// Writes what the socket takes at once.
fn write_now(s: &TcpStream, m: &[u8]) -> std::io::Result<usize> {
    use std::os::fd::AsRawFd;
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
    // (macOS heeds MSG_DONTWAIT only where it reads: a client that reads nothing kept everybody waiting for 10 s. This is
    // MSG_NBIO of its kernel, which its headers for programs leave out.)
    #[cfg(target_vendor = "apple")]
    let flags = libc::MSG_DONTWAIT | 0x20000;
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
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
/// `items` as a message for RESP2 and one for RESP3: those that `conns` need.
fn frames<'a>(items: &[&[u8]], conns: impl Iterator<Item = &'a Arc<Conn>>) -> [Option<Message>; 2] {
    let mut speak = [false; 2];
    conns.for_each(|c| speak[c.v3() as usize] = true);
    let bytes = items.iter().map(|x| x.len() + 32).sum::<usize>() + 16;
    [(speak[0], b'*'), (speak[1], b'>')].map(|(any, head)| {
        any.then(|| {
            let mut o = Vec::with_capacity(bytes);
            resp::line(&mut o, head, items.len().to_string().as_bytes());
            items.iter().for_each(|x| resp::bulk(&mut o, x));
            Arc::new(o)
        })
    })
}

fn post(c: &Arc<Conn>, m: &[Option<Message>; 2]) {
    let v3 = c.v3() as usize;
    // (one that changed its protocol this moment gets what it spoke before)
    if let Some(m) = m[v3].as_ref().or(m[1 - v3].as_ref()) {
        c.post(m);
    }
}

fn send_all(conns: &[Arc<Conn>], m: &[Option<Message>; 2]) {
    if conns.len() <= PER_THREAD {
        for c in conns {
            post(c, m);
        }
        return;
    }
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(conns.len().div_ceil(PER_THREAD))
        .max(1);
    let chunk = conns.len().div_ceil(threads);
    rdb_common::thread::scope(|sc| {
        for part in conns.chunks(chunk) {
            sc.spawn(move || {
                for c in part {
                    post(c, m);
                }
            });
        }
    });
}

#[derive(Default)]
pub struct PubSub {
    channels: Mutex<HashMap<Bytes, Vec<Arc<Conn>>>>,
    patterns: Mutex<Patterns>,
}

type Pattern = Arc<[u8]>;
type Subscribers = Vec<Arc<Conn>>;

/// The patterns with those that subscribed to them.
#[derive(Default)]
struct Patterns {
    of: IndexMap<Pattern, Subscribers>,
    /// All of them, for the publications: they are matched outside of the lock. None: they changed since.
    list: Option<Arc<Vec<Pattern>>>,
}

impl Patterns {
    fn list(&mut self) -> Arc<Vec<Pattern>> {
        if self.list.is_none() {
            self.list = Some(Arc::new(self.of.keys().cloned().collect()));
        }
        self.list.clone().unwrap_or_default()
    }
}

impl PubSub {
    /// About the bytes `n` more subscriptions to names of `bytes` bytes together take, here and in the session: a table
    /// that is full is made anew, twice as large, beside the old one.
    pub fn room(&self, n: usize, bytes: usize) -> usize {
        const ENTRY: usize = 64;
        let table = |len: usize, cap: usize| if len + n > cap { (len + n) * 2 * ENTRY } else { 0 };
        let channels = {
            let c = self.channels.lock().unwrap_or_else(|p| p.into_inner());
            table(c.len(), c.capacity())
        };
        let patterns = {
            let p = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
            table(p.of.len(), p.of.capacity())
        };
        channels + patterns + n * 300 + bytes * 3
    }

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
        let mut g = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        match g.of.get_mut(pat) {
            Some(v) if v.iter().any(|x| x.id == c.id) => {}
            Some(v) => v.push(c.clone()),
            None => {
                g.list = None;
                g.of.insert(pat.into(), vec![c.clone()]);
            }
        }
    }
    pub fn punsubscribe(&self, pat: &[u8], id: u64) {
        let mut g = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        let Some(v) = g.of.get_mut(pat) else { return };
        v.retain(|x| x.id != id);
        if v.is_empty() {
            g.list = None;
            g.of.swap_remove(pat);
        }
    }

    /// The patterns that match `ch`, with their subscribers. An error if that takes too long to say.
    fn matching(&self, ch: &[u8]) -> Result<Vec<(Pattern, Subscribers)>, Reply> {
        let lock = || self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        // (a pattern may take long: whoever subscribes, leaves or publishes meanwhile does not wait for it)
        let all = lock().list();
        let mut work = glob::Work::default();
        let hits: Vec<_> = all.iter().filter(|p| work.matches(p, ch)).collect();
        work.done()?;
        if hits.is_empty() {
            return Ok(Vec::new());
        }
        let g = lock();
        let of = |p: &Pattern| Some((p.clone(), g.of.get(p)?.clone()));
        Ok(hits.into_iter().filter_map(of).collect())
    }

    /// Sends `msg` to the subscribers of `ch`; returns how many got it. It goes to all of them or, where there is no
    /// memory for it, to none.
    pub fn publish(&self, ch: &[u8], msg: &[u8]) -> Result<i64, Reply> {
        crate::refuse::run(|| self.publish_in(ch, msg))?
    }

    /// Says what is said once: it is not refused for want of memory.
    pub(crate) fn announce(&self, ch: &[u8], msg: &[u8]) {
        let _ = rdb_common::sync::firm(|| self.publish_in(ch, msg));
    }

    fn publish_in(&self, ch: &[u8], msg: &[u8]) -> Result<i64, Reply> {
        let direct: Vec<Arc<Conn>> = self
            .channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(ch)
            .cloned()
            .unwrap_or_default();
        let mut pats = self.matching(ch)?;
        // (a client gets the message once for each of its patterns: one that asked for more than may wait for it goes, and
        // the others do not wait for the copies)
        let each = msg.len() + ch.len();
        if pats.len().saturating_mul(each) > MAX_QUEUE {
            let mut times: HashMap<u64, usize> = HashMap::new();
            for c in pats.iter().flat_map(|p| &p.1) {
                *times.entry(c.id).or_default() += 1;
            }
            let over = |c: &Arc<Conn>| times.get(&c.id).is_some_and(|n| n * each > MAX_QUEUE);
            for (_, conns) in &mut pats {
                conns.iter().filter(|c| over(c)).for_each(|c| c.end());
                conns.retain(|c| !over(c));
            }
            pats.retain(|p| !p.1.is_empty());
        }
        let n = (direct.len() + pats.iter().map(|p| p.1.len()).sum::<usize>()) as i64;
        if n == 0 {
            return Ok(0);
        }
        // (a message is encoded once for each protocol that its subscribers speak, not once for each of them)
        let m = frames(&[b"message", ch, msg], direct.iter());
        let of: Vec<[Option<Message>; 2]> = pats
            .iter()
            .map(|(p, conns)| frames(&[b"pmessage", p, ch, msg], conns.iter()))
            .collect();
        // (a message that was begun has to be ended)
        crate::refuse::commit();
        send_all(&direct, &m);
        for ((_, conns), m) in pats.iter().zip(&of) {
            send_all(conns, m);
        }
        Ok(n)
    }

    /// Channels with subscribers, matching `pat` when given.
    pub fn channels(&self, pat: Option<&[u8]>) -> Result<Vec<Bytes>, Reply> {
        // (a pattern may take long: whoever subscribes, leaves or publishes meanwhile does not wait for it)
        let all = || {
            self.channels
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .keys()
                .cloned()
                .collect()
        };
        let mut v: Vec<Bytes> = all();
        let mut work = glob::Work::default();
        v.retain(|k| pat.is_none_or(|p| work.matches(p, k)));
        work.done()?;
        v.sort();
        Ok(v)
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
        self.patterns.lock().unwrap_or_else(|p| p.into_inner()).of.len() as i64
    }
    pub fn channel_count(&self) -> usize {
        self.channels.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a socket does not take at once is left, whoever reads at its other end.
    #[test]
    fn a_client_that_does_not_read_is_not_waited_for() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        for size in [1000, 100_000, 8_000_000] {
            let _client = TcpStream::connect(l.local_addr().unwrap()).unwrap();
            let (s, _) = l.accept().unwrap();
            // (where it waits, the test is over rather than for ever)
            s.set_write_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
            let m = vec![0; size];
            let start = std::time::Instant::now();
            while write_now(&s, &m).unwrap() == size {}
            assert!(start.elapsed().as_secs() < 4, "{size}: {:?}", start.elapsed());
        }
    }
}
