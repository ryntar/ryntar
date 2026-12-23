//! Replication, as Redis does it: a replica connects to the primary, takes its keys as a dump and then every
//! journal record after them, and acknowledges what it applied. The primary keeps the newest records in a
//! backlog, so a replica that loses the connection for a short time continues where it was.
use crate::resp;
use crate::types::Bytes;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Relaxed, SeqCst},
};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// Bytes of records the primary keeps for replicas that fall behind or reconnect.
pub const BACKLOG: usize = 64 << 20;

/// How long a write that is larger than the backlog waits there for the replicas.
const LARGE_WAIT: Duration = Duration::from_secs(60);

#[derive(Default)]
struct St {
    /// The offset of the first byte of `buf`.
    start: u64,
    buf: VecDeque<u8>,
    /// Replicas by connection: their address and the offset they acknowledged.
    replicas: BTreeMap<u64, (String, u64)>,
    /// Those of them that take their keys still, or the records that came meanwhile: with the offset they have to
    /// reach, once they acknowledged anything. Writes do not wait for them.
    loading: BTreeMap<u64, Option<u64>>,
    /// A write larger than a part of the backlog that replicas have not taken yet: where it begins and ends, and
    /// since when it waits. Without it a replica would start over, for ever if such writes go on.
    large: Option<(u64, u64, Instant)>,
}

impl St {
    fn end(&self) -> u64 {
        self.start + self.buf.len() as u64
    }
}

pub struct Repl {
    /// The id of this history of records; a replica continues only within the same one.
    pub id: Mutex<String>,
    /// The history before the last promotion, and where it ended: its replicas may continue here.
    prev: Mutex<(String, u64)>,
    /// Goes up whenever `id` gets another value.
    pub renamed: AtomicU64,
    st: Mutex<St>,
    more: Condvar,
    acked: Condvar,
    /// Records are kept: a replica has connected once.
    pub on: AtomicBool,
    /// This store is a replica: clients may only read.
    pub replica: AtomicBool,
    /// The primary of a replica (`host:port`), for `ROLE` and `INFO`.
    pub primary: Mutex<Option<String>>,
    /// A replica: the offset of the primary it has applied, and whether it is connected.
    pub applied: AtomicU64,
    pub linked: AtomicBool,
}

impl Default for Repl {
    fn default() -> Self {
        Repl {
            id: Mutex::new(new_id()),
            prev: Mutex::new((String::new(), 0)),
            renamed: AtomicU64::new(0),
            st: Mutex::default(),
            more: Condvar::new(),
            acked: Condvar::new(),
            on: AtomicBool::new(false),
            replica: AtomicBool::new(false),
            primary: Mutex::new(None),
            applied: AtomicU64::new(0),
            linked: AtomicBool::new(false),
        }
    }
}

/// The bytes of a record as the journal and replicas get it.
pub fn encoded_len(r: &[Bytes]) -> u64 {
    let digits = |n: usize| n.to_string().len() as u64;
    let mut n = 3 + digits(r.len());
    for a in r {
        n += 5 + digits(a.len()) + a.len() as u64;
    }
    n
}

/// 40 hex digits, as the replication ids of Redis.
pub fn new_id() -> String {
    format!(
        "{:016x}{:016x}{:08x}",
        crate::rand_u64(),
        crate::rand_u64(),
        crate::rand_u64() as u32
    )
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Repl {
    pub fn id(&self) -> String {
        lock(&self.id).clone()
    }

    /// The history before the last promotion.
    pub fn id2(&self) -> String {
        lock(&self.prev).0.clone()
    }

    /// The offset after the last record.
    pub fn end(&self) -> u64 {
        lock(&self.st).end()
    }

    /// Adds records (called under the locks of the keys they change, so their order is that of the changes).
    /// Before a replica has connected only the offset moves.
    /// The end of the records this thread fed since the last call; 0: none.
    pub fn take_fed() -> u64 {
        FED.with(|f| f.replace(0))
    }

    pub fn feed(&self, recs: &[Vec<Bytes>]) {
        if !self.on.load(Relaxed) {
            let n: u64 = recs.iter().map(|r| encoded_len(r)).sum();
            let mut st = lock(&self.st);
            // (`on` is read again under the lock: a replica may have just begun)
            if !self.on.load(Relaxed) {
                st.start += n;
                return;
            }
        }
        let n = recs.iter().map(|r| encoded_len(r)).sum::<u64>() as usize;
        let mut st = lock(&self.st);
        let from = st.end();
        st.buf.reserve(n);
        for r in recs {
            // (a queue in memory has no errors)
            let _ = resp::write_cmd(&mut st.buf, r);
        }
        if n > BACKLOG / 4 && st.large.is_none() && !st.replicas.is_empty() {
            st.large = Some((from, st.end(), Instant::now()));
        }
        // (what a write of this thread waits for on replicas: its own records, not those of later writers)
        let end = st.end();
        FED.with(|f| f.set(f.get().max(end)));
        let mut over = st.buf.len().saturating_sub(BACKLOG);
        if let Some((from, to, at)) = st.large {
            let waits = st.replicas.values().any(|r| r.1 < to);
            if waits && at.elapsed() < LARGE_WAIT && st.buf.len() < 4 * BACKLOG + 2 * n.max((to - from) as usize) {
                over = over.min(from.saturating_sub(st.start) as usize);
            } else {
                st.large = None;
            }
        }
        if over > 0 {
            st.buf.drain(..over);
            st.start += over as u64;
        }
        drop(st);
        self.more.notify_all();
    }

    /// Starts keeping records (under every lock of the store: nothing is written meanwhile); the offset of the
    /// state the caller takes.
    pub fn begin(&self) -> u64 {
        self.on.store(true, Relaxed);
        self.end()
    }

    /// Can a replica continue from `off` of history `id`?
    /// Starts keeping records (if a replica may continue at all).
    pub fn can_continue(&self, id: &str, off: u64) -> bool {
        let st = lock(&self.st);
        if off < st.start || off > st.end() {
            return false;
        }
        self.on.store(true, Relaxed);
        let prev = lock(&self.prev);
        *lock(&self.id) == id || (!prev.0.is_empty() && prev.0 == id && off <= prev.1)
    }

    /// A store that took writes becomes a replica: it has applied what it wrote.
    pub fn demote(&self) {
        if !self.replica.swap(true, Relaxed) {
            self.applied.store(self.end(), Relaxed);
        }
    }

    /// The history and offset the journal ends at, after a restart.
    pub fn load(&self, id: &str, off: u64) {
        *lock(&self.id) = id.to_string();
        lock(&self.st).start = off;
        self.applied.store(off, Relaxed);
    }

    /// A replica continues with the records of history `id` (its primary's, after a promotion there).
    pub fn continue_as(&self, id: &str) {
        let old = std::mem::replace(&mut *lock(&self.id), id.to_string());
        if old != id {
            self.renamed.fetch_add(1, SeqCst);
        }
        self.on.store(true, Relaxed);
    }

    /// A replica took the state of history `id` at `off`: its own records continue from there, so that its
    /// replicas, and it after a promotion, count as the primary did.
    pub fn reset(&self, id: &str, off: u64) {
        let mut st = lock(&self.st);
        st.buf.clear();
        st.start = off;
        *lock(&self.id) = id.to_string();
        self.renamed.fetch_add(1, SeqCst);
        self.on.store(true, Relaxed);
        self.applied.store(off, Relaxed);
    }

    /// Copies the records from `off` into `out`, waiting up to `wait` for some; None when `off` is no longer
    /// in the backlog.
    pub fn read(&self, off: u64, out: &mut Vec<u8>, wait: Duration) -> Option<u64> {
        let mut st = lock(&self.st);
        if st.end() == off {
            st = self.more.wait_timeout(st, wait).unwrap_or_else(|p| p.into_inner()).0;
        }
        if off < st.start || off > st.end() {
            return None;
        }
        let from = (off - st.start) as usize;
        let (a, b) = st.buf.as_slices();
        let take = |s: &[u8], skip: usize, out: &mut Vec<u8>| {
            if skip < s.len() {
                out.extend_from_slice(&s[skip..]);
            }
        };
        take(a, from, out);
        take(b, from.saturating_sub(a.len()), out);
        Some(st.end())
    }

    /// `loading`: until it has the records there are at its first acknowledgement.
    pub fn attach(&self, conn: u64, addr: String, off: u64, loading: bool) {
        let mut st = lock(&self.st);
        st.replicas.insert(conn, (addr, off));
        if loading {
            st.loading.insert(conn, None);
        }
    }

    /// How many replicas acknowledge records now.
    pub fn ready(&self) -> usize {
        let st = lock(&self.st);
        st.replicas.len() - st.loading.len()
    }

    pub fn detach(&self, conn: u64) {
        let mut st = lock(&self.st);
        st.replicas.remove(&conn);
        st.loading.remove(&conn);
        drop(st);
        self.acked.notify_all();
    }

    pub fn ack(&self, conn: u64, off: u64) {
        let mut st = lock(&self.st);
        // (nobody has more than there is)
        let off = off.min(st.end());
        if let Some(r) = st.replicas.get_mut(&conn) {
            r.1 = r.1.max(off);
        }
        let end = st.end();
        if let Some(to) = st.loading.get_mut(&conn) {
            if off >= *to.get_or_insert(end) {
                st.loading.remove(&conn);
            }
        }
        drop(st);
        self.acked.notify_all();
    }

    /// Connected replicas with their addresses and acknowledged offsets.
    pub fn replicas(&self) -> Vec<(String, u64)> {
        lock(&self.st).replicas.values().cloned().collect()
    }

    /// Waits until `n` replicas have acknowledged `off`, or `timeout` passes (None: no limit); the number that
    /// have (`WAIT`).
    pub fn wait(&self, off: u64, n: usize, timeout: Option<Duration>) -> usize {
        let deadline = timeout.map(|t| Instant::now() + t);
        let mut st = lock(&self.st);
        loop {
            let have = st.replicas.values().filter(|r| r.1 >= off).count();
            if have >= n {
                return have;
            }
            let left = match deadline {
                Some(d) => match d.checked_duration_since(Instant::now()) {
                    Some(l) if !l.is_zero() => l,
                    _ => return have,
                },
                None => Duration::from_millis(100),
            };
            st = self
                .acked
                .wait_timeout(st, left.min(Duration::from_millis(100)))
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
    }

    /// A new history begins: a replica that became the primary.
    pub fn promote(&self) {
        let end = self.end();
        let old = std::mem::replace(&mut *lock(&self.id), new_id());
        *lock(&self.prev) = (old, end);
        // (before the first write of the new history)
        self.renamed.fetch_add(1, SeqCst);
        self.on.store(true, Relaxed);
        self.replica.store(false, Relaxed);
        *lock(&self.primary) = None;
        self.linked.store(false, Relaxed);
    }
}

thread_local! {
    /// The end of the backlog after the last records this thread fed (`Repl::take_fed`).
    static FED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A replica counts once it has the records that came while it took its keys.
    #[test]
    fn a_replica_that_catches_up_does_not_count_yet() {
        let r = Repl::default();
        let from = r.begin();
        r.attach(1, "a".into(), from, true);
        let rec = vec![vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()]];
        r.feed(&rec);
        let end = r.end();
        r.ack(1, from);
        assert_eq!(r.ready(), 0);
        r.feed(&rec);
        r.ack(1, end);
        assert_eq!(r.ready(), 1);
    }
}
