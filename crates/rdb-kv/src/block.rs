//! Clients waiting in `BLPOP`, `BLMOVE`, `XREAD BLOCK` and the like: they are served in the order they came,
//! per key, and woken by the writes to the keys they wait for.
use crate::types::Bytes;
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

#[derive(Default)]
struct Client {
    /// The last wake-up of this client, and the one it last tried after.
    want: u64,
    tried: u64,
    /// `CLIENT UNBLOCK` asked for: with an error (else as a timeout).
    unblock: Option<bool>,
    cv: Arc<Condvar>,
    /// The writers that woke it (see `TOKEN`), and the wake-up each of them waits for.
    by: Vec<(u64, u64)>,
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
    queues: HashMap<Bytes, VecDeque<u64>>,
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
        let queues = grown(q.len(), q.capacity(), size_of::<(Bytes, VecDeque<u64>)>());
        match nokey {
            true => queues + grown(k.len(), k.capacity(), size_of::<(Bytes, usize)>()),
            false => queues,
        }
    }

    /// The writers for whom this thread wakes clients.
    fn writers(&self) -> Vec<u64> {
        match self.clients.get(&TRYING.with(Cell::get)) {
            Some(c) => c.by.iter().map(|b| b.0).collect(),
            None => vec![token()],
        }
    }

    fn wake(&mut self, id: u64, writers: &[u64]) {
        let Some(c) = self.clients.get_mut(&id) else { return };
        c.want = c.tried.max(c.want) + 1;
        for w in writers {
            match c.by.iter_mut().find(|b| b.0 == *w) {
                Some(b) => b.1 = c.want,
                None => {
                    c.by.push((*w, c.want));
                    *self.behind.entry(*w).or_default() += 1;
                }
            }
        }
        c.cv.notify_all();
    }

    fn wake_keys(&mut self, keys: &[Bytes], writers: &[u64]) {
        for k in keys {
            for id in self.queues.get(k).cloned().unwrap_or_default() {
                self.wake(id, writers);
            }
        }
    }

    /// The writers in `by` wait for one client less.
    fn caught_up(&mut self, by: &[(u64, u64)]) {
        for (w, _) in by {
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

    /// Whether `client` may take from `key`: nobody waits for it, or `client` waited longest.
    pub fn first(&self, key: &[u8], client: u64) -> bool {
        match self.lock().queues.get(key) {
            None => true,
            Some(d) => d.is_empty() || d.front() == Some(&client),
        }
    }

    /// `client` waits for `keys` now. Nothing the queues take can be refused where it is made: the error is that there is no
    /// room for it.
    pub fn register(&self, keys: &[Bytes], client: u64, nokey: bool) -> Result<(), String> {
        let long: usize = keys.iter().map(Vec::len).sum();
        let mut st = loop {
            let grows = self.lock().grows(keys.len(), nokey);
            crate::refuse::fits((long + keys.len() * 100) * (1 + nokey as usize) + grows)?;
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
            let d = st.queues.entry(k.clone()).or_default();
            if !d.contains(&client) {
                d.push_back(client);
            }
            if nokey {
                *st.nokey.entry(k.clone()).or_default() += 1;
            }
        }
        st.clients.insert(client, Client::default());
        self.count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn unregister(&self, keys: &[Bytes], client: u64, nokey: bool) {
        let mut st = self.lock();
        for k in keys {
            if let Some(d) = st.queues.get_mut(k) {
                d.retain(|&c| c != client);
                if d.is_empty() {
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
            None => Vec::new(),
        };
        TRYING.with(|t| t.set(0));
        // (the next in line may take now: whoever waits for this client waits for them)
        let writers: Vec<u64> = by.iter().map(|b| b.0).collect();
        st.wake_keys(keys, &writers);
        st.caught_up(&by);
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
                st.wake_keys(keys, &writers);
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
                st.wake(id, &writers);
            }
        }
    }

    /// The last wake-up of `client`: taken before it tries, and given to [`Waiters::tried`] after.
    pub fn asked(&self, client: u64) -> u64 {
        let st = self.lock();
        let Some(c) = st.clients.get(&client) else { return 0 };
        TRYING.with(|t| t.set(client));
        c.want
    }

    /// A blocked client tried again after its wake-up `seen`.
    pub fn tried(&self, client: u64, seen: u64) {
        let mut st = self.lock();
        let Some(c) = st.clients.get_mut(&client) else { return };
        TRYING.with(|t| t.set(0));
        c.tried = c.tried.max(seen);
        let tried = c.tried;
        let (done, left) = std::mem::take(&mut c.by).into_iter().partition(|b| b.1 <= tried);
        c.by = left;
        let done: Vec<(u64, u64)> = done;
        if !done.is_empty() {
            st.caught_up(&done);
            self.settled.notify_all();
        }
    }

    /// After a write: waits until every client this thread woke tried again (and those that the writes of these woke), so
    /// the writer's next command sees what they took, as Redis serves them before it replies.
    /// At most 200 ms: a client that does not get to run does not hold the writer.
    pub fn settle(&self) {
        let me = TOKEN.with(|t| t.replace(0));
        if me == 0 {
            return;
        }
        let st = self.lock();
        let _ = self
            .settled
            .wait_timeout_while(st, Duration::from_millis(200), |st| st.behind.contains_key(&me));
    }

    /// Waits until `client` is woken or unblocked, at most `d`.
    pub fn wait(&self, client: u64, d: Duration) {
        let st = self.lock();
        let Some(cv) = st.clients.get(&client).map(|c| c.cv.clone()) else {
            return;
        };
        let _ = cv.wait_timeout_while(st, d, |st| {
            st.clients
                .get(&client)
                .is_some_and(|c| c.tried >= c.want && c.unblock.is_none())
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    /// A writer waits for the clients it woke and those they woke, and for nobody else's.
    #[test]
    fn a_writer_waits_for_its_own_clients() {
        let w = Arc::new(Waiters::default());
        let key = |k: &str| vec![k.as_bytes().to_vec()];
        w.register(&key("a"), 1, false).unwrap();
        w.register(&key("b"), 2, false).unwrap();
        let other = w.clone();
        rdb_common::thread::spawn(move || other.wake(&[b"a".to_vec()]))
            .join()
            .unwrap();
        let t = Instant::now();
        w.wake(&key("nobody"));
        w.settle();
        assert!(t.elapsed() < Duration::from_millis(100));
        // client 1 tries, and wakes client 2; this thread woke 1 as well
        w.wake(&key("a"));
        let c = w.clone();
        let both = rdb_common::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            let seen = c.asked(1);
            c.wake(&[b"b".to_vec()]);
            c.tried(1, seen);
            std::thread::sleep(Duration::from_millis(40));
            let seen = c.asked(2);
            c.tried(2, seen);
        });
        let t = Instant::now();
        w.settle();
        let took = t.elapsed();
        assert!(
            took >= Duration::from_millis(50) && took < Duration::from_millis(190),
            "{took:?}"
        );
        both.join().unwrap();
        w.unregister(&key("a"), 1, false);
        w.unregister(&key("b"), 2, false);
        assert!(w.lock().behind.is_empty() && w.none());
    }
}
