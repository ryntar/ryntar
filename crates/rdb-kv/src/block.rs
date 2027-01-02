//! Clients waiting in `BLPOP`, `BLMOVE`, `XREAD BLOCK` and the like: they are served in the order they came,
//! per key, and woken by the writes to the keys they wait for.
use crate::types::Bytes;
use rustc_hash::{FxHashMap, FxHashSet};
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

/// The clients that wait for one key stand in lines. In a line only the first may take: the others are not woken before it
/// is their turn. A command that takes one type of value does not stand in the way of one that takes another.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Line(u64);

impl Line {
    /// Those that only read (`XREAD`): what one gets is there for all of them.
    pub const READERS: Line = Line(0);
    pub const LISTS: Line = Line(1);
    pub const ZSETS: Line = Line(2);

    /// The consumers of a group of a stream.
    pub fn group(name: &[u8]) -> Line {
        // (by a secret of this process: nobody finds a name that stands in the line of another group)
        static BY: std::sync::LazyLock<std::hash::RandomState> = std::sync::LazyLock::new(Default::default);
        Line(BY.hash_one(name) | 1 << 63)
    }
}

#[derive(Default)]
struct Client {
    line: Line,
    /// The last wake-up of this client, and the one it last tried after.
    want: u64,
    tried: u64,
    /// `CLIENT UNBLOCK` asked for: with an error (else as a timeout).
    unblock: Option<bool>,
    cv: Arc<Condvar>,
    /// The keys it was woken for since it last tried.
    woken: FxHashSet<Arc<[u8]>>,
    /// It was woken for no key: any of them may have changed.
    all: bool,
    /// The writers that woke it (see `TOKEN`), and the wake-up each of them waits for.
    by: FxHashMap<u64, u64>,
}

thread_local! {
    /// What the wake-ups by this thread since its last [`Waiters::settle`] go by; 0: there were none.
    static TOKEN: Cell<u64> = const { Cell::new(0) };
    /// The blocked client that tries again on this thread: whom it wakes the writers wait for that woke it.
    static TRYING: Cell<u64> = const { Cell::new(0) };
}

static TOKENS: AtomicU64 = AtomicU64::new(1);

/// The token of this thread.
fn token() -> u64 {
    TOKEN.with(|t| {
        if t.get() == 0 {
            t.set(TOKENS.fetch_add(1, Ordering::Relaxed));
        }
        t.get()
    })
}

#[derive(Default)]
struct St {
    /// The lines of each key (few as a rule), in the order they began.
    queues: HashMap<Bytes, Vec<(Line, VecDeque<u64>)>>,
    /// Clients of `XREADGROUP` per key: they wait for the key to go too (`total_blocking_keys_on_nokey`).
    nokey: HashMap<Bytes, usize>,
    clients: HashMap<u64, Client>,
    /// Clients woken that did not try since, by the token of the writer that waits for them.
    behind: HashMap<u64, usize>,
}

impl St {
    /// What the tables take when they grow for `n` more keys.
    fn grows(&self, n: usize, nokey: bool) -> usize {
        // (a power of two of places, an eighth of them free)
        let grown = |len: usize, room: usize, one: usize| match len + n > room {
            true => ((len + n) * 8 / 7 + 1).next_power_of_two() * (one + 1),
            false => 0,
        };
        let (q, k) = (&self.queues, &self.nokey);
        let queues = grown(q.len(), q.capacity(), size_of::<(Bytes, Vec<u64>)>());
        match nokey {
            true => queues + grown(k.len(), k.capacity(), size_of::<(Bytes, usize)>()),
            false => queues,
        }
    }

    /// The writers for whom this thread wakes clients.
    fn writers(&self) -> Vec<u64> {
        match self.clients.get(&TRYING.with(Cell::get)) {
            Some(c) => c.by.keys().copied().collect(),
            None => vec![token()],
        }
    }

    fn wake(&mut self, id: u64, key: Option<&Arc<[u8]>>, writers: &[u64]) {
        let Some(c) = self.clients.get_mut(&id) else { return };
        match key {
            Some(k) => drop(c.woken.insert(k.clone())),
            None => c.all = true,
        }
        c.want = c.tried.max(c.want) + 1;
        for w in writers {
            if c.by.insert(*w, c.want).is_none() {
                *self.behind.entry(*w).or_default() += 1;
            }
        }
        c.cv.notify_all();
    }

    /// The first of each line of `keys`, and every reader; `line`: of this line only, which one has left.
    fn wake_keys(&mut self, keys: &[Bytes], line: Option<Line>, writers: &[u64]) {
        for k in keys {
            let lines = self.queues.get(k).into_iter().flatten();
            let ids: Vec<u64> = lines
                .filter(|(l, _)| line.is_none_or(|x| x == *l))
                .flat_map(|(l, d)| d.iter().take(if *l == Line::READERS { usize::MAX } else { 1 }))
                .copied()
                .collect();
            if ids.is_empty() {
                continue;
            }
            let k = Arc::from(k.as_slice());
            for id in ids {
                self.wake(id, Some(&k), writers);
            }
        }
    }

    /// The writers in `by` wait for one client less.
    fn caught_up<'a>(&mut self, by: impl Iterator<Item = &'a u64>) {
        for w in by {
            if let Some(n) = self.behind.get_mut(w) {
                *n -= 1;
                if *n == 0 {
                    self.behind.remove(w);
                }
            }
        }
    }
}

#[derive(Default)]
pub struct Waiters {
    st: Mutex<St>,
    settled: Condvar,
    /// Clients blocked now.
    pub count: AtomicUsize,
}

impl Waiters {
    fn lock(&self) -> MutexGuard<'_, St> {
        self.st.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn none(&self) -> bool {
        self.count.load(Ordering::Relaxed) == 0
    }

    /// Whether `client` may take from `key`: nobody waits for it in `line`, or `client` waited longest.
    pub fn first(&self, key: &[u8], client: u64, line: Line) -> bool {
        let st = self.lock();
        let mut lines = st.queues.get(key).into_iter().flatten();
        lines
            .find(|(l, _)| *l == line)
            .and_then(|(_, d)| d.front())
            .is_none_or(|f| *f == client)
    }

    /// `client` waits for `keys` now, in `line`. Nothing the queues take can be refused where it is made: the error is that there is no
    /// room for it.
    pub fn register(&self, keys: &[Bytes], client: u64, line: Line, nokey: bool) -> Result<(), String> {
        let long: usize = keys.iter().map(Vec::len).sum();
        let mut st = loop {
            let grows = self.lock().grows(keys.len(), nokey);
            // (the keys may all be there a last time, as those it is woken for)
            let woken = long + keys.len() * 60;
            crate::refuse::fits((long + keys.len() * 200) * (1 + nokey as usize) + woken + grows)?;
            // (others come in meanwhile, and the tables are those of all)
            let st = self.lock();
            if st.grows(keys.len(), nokey) <= grows {
                break st;
            }
        };
        // (at once: step by step it would take more)
        st.queues.reserve(keys.len());
        if nokey {
            st.nokey.reserve(keys.len());
        }
        for k in keys {
            let lines = st.queues.entry(k.clone()).or_default();
            let i = lines.iter().position(|(l, _)| *l == line).unwrap_or_else(|| {
                lines.push((line, VecDeque::new()));
                lines.len() - 1
            });
            // (a key named twice)
            if lines[i].1.back() != Some(&client) {
                lines[i].1.push_back(client);
            }
            if nokey {
                *st.nokey.entry(k.clone()).or_default() += 1;
            }
        }
        st.clients.insert(
            client,
            Client {
                line,
                ..Client::default()
            },
        );
        self.count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn unregister(&self, keys: &[Bytes], client: u64, nokey: bool) {
        let mut st = self.lock();
        let line = st.clients.get(&client).map_or(Line::READERS, |c| c.line);
        for k in keys {
            if let Some(lines) = st.queues.get_mut(k) {
                if let Some(i) = lines.iter().position(|(l, _)| *l == line) {
                    let d = &mut lines[i].1;
                    match d.front() == Some(&client) {
                        true => drop(d.pop_front()),
                        false => d.retain(|&c| c != client),
                    }
                    if d.is_empty() {
                        lines.remove(i);
                    }
                }
                if lines.is_empty() {
                    st.queues.remove(k);
                }
            }
            if let Some(n) = st.nokey.get_mut(k).filter(|_| nokey) {
                *n -= 1;
                if *n == 0 {
                    st.nokey.remove(k);
                }
            }
        }
        // (as large as it was for the most keys)
        if st.queues.is_empty() && st.queues.capacity() > 1 << 12 {
            st.queues = HashMap::new();
        }
        if st.nokey.is_empty() && st.nokey.capacity() > 1 << 12 {
            st.nokey = HashMap::new();
        }
        let by = match st.clients.remove(&client) {
            Some(c) => {
                self.count.fetch_sub(1, Ordering::Relaxed);
                c.by
            }
            None => Default::default(),
        };
        TRYING.with(|t| t.set(0));
        // (the next in line may take now: whoever waits for this client waits for them. Readers wait for nobody)
        if line != Line::READERS {
            let writers: Vec<u64> = by.keys().copied().collect();
            st.wake_keys(keys, Some(line), &writers);
        }
        st.caught_up(by.keys());
        self.settled.notify_all();
    }

    /// `total_blocking_keys` and `total_blocking_keys_on_nokey` of `INFO clients`.
    pub fn key_counts(&self) -> (usize, usize) {
        let st = self.lock();
        (st.queues.len(), st.nokey.len())
    }

    /// `CLIENT UNBLOCK`: false when `client` does not wait.
    pub fn unblock(&self, client: u64, error: bool) -> bool {
        let mut st = self.lock();
        let Some(c) = st.clients.get_mut(&client) else {
            return false;
        };
        c.unblock = Some(error);
        c.cv.notify_all();
        true
    }

    /// Whether `client` was unblocked, and with an error.
    pub fn take_unblock(&self, client: u64) -> Option<bool> {
        self.lock().clients.get_mut(&client)?.unblock.take()
    }

    /// Wakes the clients that wait for `keys` after a write to them.
    pub fn wake(&self, keys: &[Bytes]) {
        if !keys.is_empty() && !self.none() {
            let mut st = self.lock();
            // (nobody waits for these keys: nobody to wait for after the write either)
            if keys.iter().any(|k| st.queues.contains_key(k)) {
                let writers = st.writers();
                st.wake_keys(keys, None, &writers);
            }
        }
    }

    /// Wakes every blocked client (`FLUSHALL`, `SWAPDB`).
    pub fn wake_all(&self) {
        if !self.none() {
            let mut st = self.lock();
            let all: Vec<u64> = st.clients.keys().copied().collect();
            let writers = st.writers();
            for id in all {
                st.wake(id, None, &writers);
            }
        }
    }

    /// The last wake-up of `client`: taken before it tries, and given to [`Waiters::tried`] after. With it the keys that
    /// were written since it was asked last; None: any may have been.
    pub fn asked(&self, client: u64) -> (u64, Option<Vec<Arc<[u8]>>>) {
        let mut st = self.lock();
        let Some(c) = st.clients.get_mut(&client) else {
            return (0, None);
        };
        TRYING.with(|t| t.set(client));
        let keys = std::mem::take(&mut c.woken);
        let all = std::mem::take(&mut c.all);
        (c.want, (!all).then(|| keys.into_iter().collect()))
    }

    /// A blocked client tried again after its wake-up `seen`.
    pub fn tried(&self, client: u64, seen: u64) {
        let mut st = self.lock();
        let Some(c) = st.clients.get_mut(&client) else { return };
        TRYING.with(|t| t.set(0));
        c.tried = c.tried.max(seen);
        let tried = c.tried;
        let done: Vec<u64> = c.by.iter().filter(|b| *b.1 <= tried).map(|b| *b.0).collect();
        for w in &done {
            c.by.remove(w);
        }
        if !done.is_empty() {
            st.caught_up(done.iter());
            self.settled.notify_all();
        }
    }

    /// After a write: waits until every client this thread woke tried again (and those that the writes of these woke), so
    /// the writer's next command sees what they took, as Redis serves them before it replies.
    /// At most 200 ms: a client that does not get to run does not hold the writer.
    pub fn settle(&self) {
        self.settle_in(Duration::from_millis(200));
    }

    /// [`Waiters::settle`] with its limit. False: the time was up before all had tried.
    fn settle_in(&self, most: Duration) -> bool {
        let me = TOKEN.with(|t| t.replace(0));
        if me == 0 {
            return true;
        }
        let r = self
            .settled
            .wait_timeout_while(self.lock(), most, |st| st.behind.contains_key(&me));
        !r.unwrap_or_else(|p| p.into_inner()).1.timed_out()
    }

    /// Waits until `client` is woken or unblocked, at most `d`; whether it was woken: it is to try again.
    pub fn wait(&self, client: u64, d: Duration) -> bool {
        let st = self.lock();
        let Some(cv) = st.clients.get(&client).map(|c| c.cv.clone()) else {
            return true;
        };
        let r = cv.wait_timeout_while(st, d, |st| {
            st.clients
                .get(&client)
                .is_some_and(|c| c.tried >= c.want && c.unblock.is_none())
        });
        let st = r.unwrap_or_else(|p| p.into_inner()).0;
        st.clients.get(&client).is_none_or(|c| c.tried < c.want)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    /// Nobody outside can tell which names share a line: it is no plain hash of the name.
    #[test]
    fn lines_of_groups_are_told_by_a_secret() {
        let plain = |n: &[u8]| {
            use std::hash::Hasher;
            let mut h = rustc_hash::FxHasher::default();
            h.write(n);
            h.finish() | 1 << 63
        };
        assert!(Line::group(b"a") == Line::group(b"a") && Line::group(b"a") != Line::group(b"b"));
        assert!((0..8u8).any(|i| Line::group(&[i]).0 != plain(&[i])));
        assert!((0..100u8).all(|i| ![Line::READERS, Line::LISTS, Line::ZSETS].contains(&Line::group(&[i]))));
    }

    /// A writer waits for the clients it woke and those they woke, and for nobody else's.
    #[test]
    fn a_writer_waits_for_its_own_clients() {
        let w = Arc::new(Waiters::default());
        let key = |k: &str| vec![k.as_bytes().to_vec()];
        w.register(&key("a"), 1, Line::LISTS, false).unwrap();
        w.register(&key("b"), 2, Line::LISTS, false).unwrap();
        let other = w.clone();
        rdb_common::thread::spawn(move || other.wake(&[b"a".to_vec()]))
            .join()
            .unwrap();
        // (so long that no machine is too slow for it)
        let most = Duration::from_secs(60);
        w.wake(&key("nobody"));
        assert!(w.settle_in(most));
        // client 1 tries, and wakes client 2; this thread woke 1 as well
        w.wake(&key("a"));
        let c = w.clone();
        let both = rdb_common::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            let seen = c.asked(1).0;
            c.wake(&[b"b".to_vec()]);
            c.tried(1, seen);
            std::thread::sleep(Duration::from_millis(40));
            let seen = c.asked(2).0;
            c.tried(2, seen);
        });
        let t = Instant::now();
        assert!(w.settle_in(most));
        assert!(t.elapsed() >= Duration::from_millis(50), "{:?}", t.elapsed());
        both.join().unwrap();
        w.unregister(&key("a"), 1, false);
        w.unregister(&key("b"), 2, false);
        assert!(w.lock().behind.is_empty() && w.none());
    }

    /// A write wakes whoever may take, and the next one only once that one has left.
    #[test]
    fn a_line_moves_up_one_by_one() {
        let w = Waiters::default();
        let key = || vec![b"k".to_vec()];
        let woken = |id: u64| w.wait(id, Duration::ZERO);
        let g = Line::group(b"g");
        for (id, line) in [
            (1, Line::READERS),
            (2, Line::LISTS),
            (3, Line::LISTS),
            (4, Line::ZSETS),
            (5, Line::READERS),
            (6, g),
            (7, g),
        ] {
            w.register(&key(), id, line, false).unwrap();
        }
        assert!(w.first(b"k", 2, Line::LISTS) && !w.first(b"k", 3, Line::LISTS));
        assert!(w.first(b"k", 4, Line::ZSETS) && w.first(b"k", 6, g) && !w.first(b"k", 9, g));
        assert!(w.first(b"k", 9, Line::group(b"other")));
        w.wake(&key());
        let all: Vec<u64> = (1..=7).filter(|id| woken(*id)).collect();
        assert_eq!(all, [1, 2, 4, 5, 6]);
        for id in all {
            let (seen, keys) = w.asked(id);
            assert_eq!(keys.unwrap(), [Arc::from(&b"k"[..])]);
            w.tried(id, seen);
        }
        w.unregister(&key(), 1, false);
        assert!((2..=7).all(|id| !woken(id)));
        w.unregister(&key(), 2, false);
        assert!(woken(3) && [4, 5, 6, 7].into_iter().all(|id| !woken(id)));
        for id in 3..=7 {
            w.unregister(&key(), id, false);
        }
        assert!(w.lock().queues.is_empty() && w.lock().behind.is_empty() && w.none());
        w.settle();
    }

    /// Many producers and many consumers of one queue: what a wake-up costs does not grow with both.
    #[test]
    fn many_writers_and_clients_of_one_queue() {
        let w = Waiters::default();
        let key = vec![b"k".to_vec()];
        const N: u64 = 2000;
        for id in 1..=N {
            w.register(&key, id, Line::LISTS, false).unwrap();
        }
        let t = Instant::now();
        for _ in 0..N {
            // (each time another writer)
            TOKEN.with(|t| t.set(0));
            w.wake(&key);
        }
        for id in 1..=N {
            w.unregister(&key, id, false);
        }
        TOKEN.with(|t| t.set(0));
        assert!(w.lock().behind.is_empty() && w.none());
        assert!(t.elapsed() < Duration::from_secs(8), "{:?}", t.elapsed());
    }
}
