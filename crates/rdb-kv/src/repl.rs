//! Replication, as Redis does it: a replica connects to the primary, takes its keys as a dump and then every
//! journal record after them, and acknowledges what it applied. The primary keeps the newest records in a
//! backlog, so a replica that loses the connection for a short time continues where it was.
use crate::resp;
use crate::types::Bytes;
use rdb_common::btree::BTreeMap;
use std::collections::VecDeque;
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Relaxed, SeqCst},
};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// Bytes of records the primary keeps for replicas that fall behind or reconnect.
pub const BACKLOG: usize = 64 << 20;

/// Whether the replicas took a write ([`Repl::wait_for_those`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Took {
    Yes,
    /// They did not in time.
    Late,
    /// There is none, or none any more, that has the keys.
    Nobody,
}

/// How long a write that is larger than the backlog waits there for the replicas.
const LARGE_WAIT: Duration = Duration::from_secs(60);

#[derive(Default)]
struct St {
    /// The offset of the first byte of `buf`.
    start: u64,
    buf: Pieces,
    /// Replicas by connection: their address and the offset they acknowledged.
    replicas: BTreeMap<u64, (String, u64)>,
    /// When each of them acknowledged last.
    heard: BTreeMap<u64, Instant>,
    /// Those of them that take their keys still, or the records that came meanwhile: with the offset they have to
    /// reach, once they acknowledged anything. Writes do not wait for them.
    loading: BTreeMap<u64, Option<u64>>,
    /// How far those are that write the records into a file while a replica takes the keys, by their number.
    keepers: BTreeMap<u64, u64>,
    /// The number of the next of them.
    next: u64,
    /// A write larger than a part of the backlog that replicas have not taken yet: where it begins and ends, and
    /// since when it waits. Without it a replica would start over, for ever if such writes go on.
    large: Option<(u64, u64, Instant)>,
}

/// Bytes in a queue. One buffer for all would be copied into one twice as large when it is full, after the change they are
/// about: pieces take what is in them.
#[derive(Default)]
struct Pieces {
    list: VecDeque<Vec<u8>>,
    /// bytes of the first piece that are gone
    gone: usize,
    len: usize,
}

impl Pieces {
    const PIECE: usize = 1 << 20;

    fn len(&self) -> usize {
        self.len
    }

    /// Drops the first `n` bytes.
    fn forget(&mut self, n: usize) {
        self.len -= n;
        self.gone += n;
        while let Some(p) = self.list.front().filter(|p| p.len() <= self.gone) {
            self.gone -= p.len();
            self.list.pop_front();
        }
    }

    /// Appends the bytes from `from` on to `out`, `most` of them at most; how many.
    fn read(&self, from: usize, most: usize, out: &mut Vec<u8>) -> usize {
        let (mut skip, mut left) = (from + self.gone, most);
        for p in &self.list {
            if skip >= p.len() {
                skip -= p.len();
                continue;
            }
            let part = &p[skip..p.len().min(skip.saturating_add(left))];
            out.extend_from_slice(part);
            left -= part.len();
            skip = 0;
            if left == 0 {
                break;
            }
        }
        most - left
    }
}

impl std::io::Write for Pieces {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.list.back().is_none_or(|p| p.len() == p.capacity()) {
            // (most have few records)
            let size = if self.list.is_empty() { 16 << 10 } else { Pieces::PIECE };
            self.list.push_back(Vec::with_capacity(size));
        }
        let Some(p) = self.list.back_mut() else { return Ok(0) };
        let n = b.len().min(p.capacity() - p.len());
        p.extend_from_slice(&b[..n]);
        self.len += n;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn part(links: usize) -> usize {
    (PARTS / links.max(1)).clamp(4 << 10, PART)
}

impl St {
    fn end(&self) -> u64 {
        self.start + self.buf.len() as u64
    }

    /// Nobody waits for the records.
    fn alone(&self) -> bool {
        self.replicas.is_empty() && self.keepers.is_empty()
    }
}

/// The records that are read at a time for one replica.
pub const PART: usize = 1 << 20;
/// Those read at a time for all of them: each write wakes every link, and each has a copy of its own.
const PARTS: usize = 16 << 20;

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
    /// The dumps that are made for replicas now.
    pub dumps: std::sync::atomic::AtomicUsize,
    /// Records are kept: a replica has connected once.
    pub on: AtomicBool,
    /// This store is a replica: clients may only read.
    pub replica: AtomicBool,
    /// The primary of a replica (`host:port`), for `ROLE` and `INFO`.
    pub primary: Mutex<Option<String>>,
    /// A replica: the offset of the primary it has applied, and whether it is connected.
    pub applied: AtomicU64,
    pub linked: AtomicBool,
    /// There was no memory for a record of the primary.
    pub no_room: AtomicBool,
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
            dumps: Default::default(),
            on: AtomicBool::new(false),
            replica: AtomicBool::new(false),
            primary: Mutex::new(None),
            applied: AtomicU64::new(0),
            linked: AtomicBool::new(false),
            no_room: AtomicBool::new(false),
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

/// The record that says of which history the keys are, and up to where.
pub fn history_record(id: &str, off: u64) -> Vec<Bytes> {
    vec![
        b"RYNTAR.REPL".to_vec(),
        id.as_bytes().to_vec(),
        off.to_string().into_bytes(),
    ]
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
        for r in recs {
            // (a queue in memory has no errors)
            let _ = resp::write_cmd(&mut st.buf, r);
            // (nobody waits for them: more than are kept are not collected first)
            if st.alone() && st.large.is_none() && st.buf.len() > BACKLOG {
                let over = st.buf.len() - BACKLOG;
                st.buf.forget(over);
                st.start += over as u64;
            }
        }
        if n > BACKLOG / 4 && st.large.is_none() && !st.alone() {
            st.large = Some((from, st.end(), Instant::now()));
        }
        // (what a write of this thread waits for on replicas: its own records, not those of later writers)
        let end = st.end();
        FED.with(|f| f.set(f.get().max(end)));
        let mut over = st.buf.len().saturating_sub(BACKLOG);
        if let Some((from, to, at)) = st.large {
            let waits = st.replicas.values().any(|r| r.1 < to) || st.keepers.values().any(|k| *k < to);
            if waits && at.elapsed() < LARGE_WAIT && st.buf.len() < 4 * BACKLOG + 2 * n.max((to - from) as usize) {
                over = over.min(from.saturating_sub(st.start) as usize);
            } else {
                st.large = None;
            }
        }
        // (a replica that takes the keys would begin anew, and one is never through if that goes on: what has to go to its
        // file is kept longer, for a disk that is slow for a while)
        if let Some(first) = st.keepers.values().min().filter(|_| st.buf.len() < 4 * BACKLOG + 2 * n) {
            over = over.min(first.saturating_sub(st.start) as usize);
        }
        if over > 0 {
            st.buf.forget(over);
            st.start += over as u64;
        }
        drop(st);
        self.more.notify_all();
    }

    /// Starts keeping records (under every lock of the store: nothing is written meanwhile); the offset of the
    /// state the caller takes, and the number under which it says how far it is ([`Repl::keep`]).
    pub fn begin(&self) -> (u64, u64) {
        self.on.store(true, Relaxed);
        let mut st = lock(&self.st);
        let (no, off) = (st.next, st.end());
        st.next += 1;
        st.keepers.insert(no, off);
        (no, off)
    }

    pub fn keep(&self, no: u64, off: u64) {
        lock(&self.st).keepers.insert(no, off);
    }

    pub fn unkeep(&self, no: u64) {
        lock(&self.st).keepers.remove(&no);
    }

    /// Can a replica continue from `off` of history `id`?
    /// Starts keeping records (if a replica may continue at all).
    pub fn can_continue(&self, id: &str, off: u64) -> bool {
        let st = lock(&self.st);
        // (keys without a history are half of a copy)
        if id.is_empty() || off < st.start || off > st.end() {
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

    /// A replica continues with the records of history `id` (its primary's, after a promotion there). It keeps the one it
    /// had them of, as after a promotion of its own: who looks for the records of that finds them here.
    /// Whether it had another one.
    pub fn continue_as(&self, id: &str) -> bool {
        let end = self.end();
        let old = self.id();
        let other = old != id;
        if other {
            // (first, as in `promote`)
            *lock(&self.prev) = (old, end);
            *lock(&self.id) = id.to_string();
            self.renamed.fetch_add(1, SeqCst);
        }
        self.on.store(true, Relaxed);
        other
    }

    /// The records of the journal that say which history this is, and which one it goes on from.
    pub fn history(&self) -> Vec<Vec<Bytes>> {
        let mut all = vec![history_record(&self.id(), self.end())];
        let (id, off) = lock(&self.prev).clone();
        if !id.is_empty() {
            all.push(vec![
                b"RYNTAR.PREV".to_vec(),
                id.into_bytes(),
                off.to_string().into_bytes(),
            ]);
        }
        all
    }

    /// The history before the one it has, after a restart.
    pub fn load_prev(&self, id: &str, off: u64) {
        *lock(&self.prev) = (id.to_string(), off);
    }

    /// A replica took the state of history `id` at `off`: its own records continue from there, so that its
    /// replicas, and it after a promotion, count as the primary did.
    pub fn reset(&self, id: &str, off: u64) {
        let mut st = lock(&self.st);
        st.buf = Pieces::default();
        st.start = off;
        // (nothing here is of the history it had)
        *lock(&self.prev) = Default::default();
        *lock(&self.id) = id.to_string();
        self.renamed.fetch_add(1, SeqCst);
        self.on.store(true, Relaxed);
        self.applied.store(off, Relaxed);
    }

    /// Copies the records from `off` into `out`, some megabytes of them at most, waiting up to `wait` for some; the
    /// offset after them, or None when `off` is no longer in the backlog.
    pub fn read(&self, off: u64, out: &mut Vec<u8>, wait: Duration) -> Option<u64> {
        let mut st = lock(&self.st);
        if st.end() == off {
            st = self.more.wait_timeout(st, wait).unwrap_or_else(|p| p.into_inner()).0;
        }
        if off < st.start || off > st.end() {
            return None;
        }
        let from = (off - st.start) as usize;
        // (one that fell behind does not get a copy of the whole backlog)
        Some(off + st.buf.read(from, part(st.replicas.len()), out) as u64)
    }

    /// How much is read at a time for one replica: what there is for all of them is shared.
    pub fn part(&self) -> usize {
        part(lock(&self.st).replicas.len())
    }

    /// `loading`: until it has the records there are at its first acknowledgement.
    pub fn attach(&self, conn: u64, addr: String, off: u64, loading: bool) {
        let mut st = lock(&self.st);
        st.replicas.insert(conn, (addr, off));
        st.heard.insert(conn, Instant::now());
        if loading {
            st.loading.insert(conn, None);
        }
    }

    /// How many replicas acknowledge records now.
    pub fn ready(&self) -> usize {
        let st = lock(&self.st);
        st.replicas.len() - st.loading.len()
    }

    /// How many replicas have the keys and acknowledged within `lag` (`None`: at any time).
    pub fn good(&self, lag: Option<Duration>) -> usize {
        let st = lock(&self.st);
        let late = |c: &u64| lag.is_some_and(|lag| st.heard.get(c).is_none_or(|h| h.elapsed() > lag));
        let good = st.replicas.keys().filter(|c| !st.loading.contains_key(c) && !late(c));
        good.count()
    }

    pub fn detach(&self, conn: u64) {
        let mut st = lock(&self.st);
        st.replicas.remove(&conn);
        st.heard.remove(&conn);
        st.loading.remove(&conn);
        drop(st);
        self.acked.notify_all();
    }

    /// Whether this replica has loaded the keys it was sent.
    pub fn has_loaded(&self, conn: u64) -> bool {
        !lock(&self.st).loading.contains_key(&conn)
    }

    pub fn ack(&self, conn: u64, off: u64) {
        let mut st = lock(&self.st);
        // (nobody has more than there is)
        let off = off.min(st.end());
        if let Some(r) = st.replicas.get_mut(&conn) {
            r.1 = r.1.max(off);
            st.heard.insert(conn, Instant::now());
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
            // (one that still loads the keys has none of them)
            let has = |(c, r): &(&u64, &(String, u64))| r.1 >= off && !st.loading.contains_key(c);
            let have = st.replicas.iter().filter(has).count();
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

    /// Waits until `n` of the replicas there are, or all when there are fewer, have acknowledged `off`. One that goes
    /// meanwhile is not waited for any longer: it will never have it.
    pub(crate) fn wait_for_those(&self, off: u64, n: usize, timeout: Duration) -> Took {
        let deadline = Instant::now() + timeout;
        let mut st = lock(&self.st);
        loop {
            let ready = || st.replicas.iter().filter(|(c, _)| !st.loading.contains_key(c));
            let want = n.min(ready().count());
            if want == 0 {
                return Took::Nobody;
            }
            if ready().filter(|(_, r)| r.1 >= off).count() >= want {
                return Took::Yes;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Took::Late;
            }
            st = self.acked.wait_timeout(st, left).unwrap_or_else(|p| p.into_inner()).0;
        }
    }

    /// A new history begins: a replica that became the primary. `note` is called before the first write of it.
    pub fn promote(&self, note: impl FnOnce()) {
        let end = self.end();
        // (first: who sees the new history finds the one before it)
        let old = lock(&self.id).clone();
        *lock(&self.prev) = (old, end);
        *lock(&self.id) = new_id();
        // (before the first write of the new history)
        self.renamed.fetch_add(1, SeqCst);
        note();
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

    #[test]
    fn pieces_give_back_what_was_written() {
        use std::io::Write;
        let all: Vec<u8> = (0..9_000_000u32).map(|i| (i % 251) as u8).collect();
        let mut p = Pieces::default();
        let (mut at, mut gone) = (0, 0);
        for n in [1, 0, 20_000, 1 << 20, 3, 2_500_000, 700_000]
            .into_iter()
            .cycle()
            .take(14)
        {
            p.write_all(&all[at..at + n]).unwrap();
            at += n;
            let drop = (p.len() / 3).min(900_001);
            p.forget(drop);
            gone += drop;
            assert_eq!(p.len(), at - gone);
            for from in [0, 1.min(p.len()), p.len() / 2, p.len()] {
                let mut out = Vec::new();
                let got = p.read(from, 1_500_000, &mut out);
                assert_eq!(got, out.len());
                assert_eq!(got, (p.len() - from).min(1_500_000));
                assert!(out == all[gone + from..gone + from + got], "{at} {from}");
            }
        }
    }

    /// The records of a history are found where another followed it, until all of them are thrown away.
    #[test]
    fn a_replica_remembers_the_history_before() {
        let r = Repl::default();
        r.reset("h", 100);
        assert_eq!(r.id2(), "");
        r.continue_as("h");
        assert_eq!((r.id(), r.id2()), ("h".into(), "".into()));
        r.continue_as("n");
        assert_eq!((r.id(), r.id2()), ("n".into(), "h".into()));
        assert!(r.can_continue("h", 100) && !r.can_continue("h", 101) && !r.can_continue("x", 100));
        r.reset("n", 100);
        assert!(r.id2().is_empty() && !r.can_continue("h", 100));
    }

    /// A replica counts once it has the records that came while it took its keys.
    #[test]
    fn a_replica_that_catches_up_does_not_count_yet() {
        let r = Repl::default();
        let (_, from) = r.begin();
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

    /// A replica that takes the keys gets every record that comes meanwhile, those of a write above the backlog too, also
    /// when it is the only one.
    #[test]
    fn records_are_kept_for_a_copy_of_the_keys() {
        let r = Repl::default();
        let (no, from) = r.begin();
        let of = |n: usize| vec![vec![b"SET".to_vec(), b"k".to_vec(), vec![b'x'; n]]];
        r.feed(&of(BACKLOG + (1 << 20)));
        for _ in 0..3 {
            r.feed(&of(1 << 20));
        }
        let (mut out, mut off) = (Vec::new(), from);
        while off < r.end() {
            out.clear();
            off = r.read(off, &mut out, Duration::ZERO).unwrap();
            r.keep(no, off);
        }
        // (what it has goes, and nothing is kept for one that is gone)
        r.feed(&of(1 << 20));
        assert!(r.read(from, &mut out, Duration::ZERO).is_none());
        r.unkeep(no);
        r.feed(&of(BACKLOG));
        assert!(r.read(off, &mut out, Duration::ZERO).is_none());
    }

    /// A write waits for the replica there is. One that goes meanwhile will never have it: the write is that of a primary
    /// alone as soon as the cluster knows of it, and a move of slots goes on.
    #[test]
    fn a_replica_that_goes_is_not_waited_for() {
        let kv = crate::Kv::open(crate::Config {
            min_replicas: 1,
            ..Default::default()
        })
        .unwrap();
        for settles in [false, true] {
            kv.alone.store(false, SeqCst);
            kv.repl.attach(1, "r".into(), 0, false);
            kv.repl.feed(&[vec![b"PING".to_vec()]]);
            let (t, end) = (Instant::now(), kv.repl.end());
            let (k, waits) = (kv.clone(), std::sync::Arc::new(AtomicBool::new(true)));
            let w = waits.clone();
            let job = rdb_common::thread::spawn(move || {
                let ok = match settles {
                    true => crate::migrate::settle(&k) == crate::resp::Reply::Ok,
                    false => k.taken(end),
                };
                w.store(false, SeqCst);
                ok
            });
            std::thread::sleep(Duration::from_millis(200));
            assert!(waits.load(SeqCst), "the replica has not taken it yet");
            kv.repl.detach(1);
            if !settles {
                std::thread::sleep(Duration::from_millis(200));
                assert!(waits.load(SeqCst), "the cluster does not know yet that there is none");
                kv.alone.store(true, SeqCst);
            }
            assert!(job.join().unwrap(), "refused (settles: {settles})");
            assert!(
                t.elapsed() < Duration::from_secs(4),
                "{:?} (settles: {settles})",
                t.elapsed()
            );
        }
    }
}
