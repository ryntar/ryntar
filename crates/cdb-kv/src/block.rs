//! Clients waiting in `BLPOP`, `BLMOVE`, `XREAD BLOCK` and the like: they are served in the order they came,
//! per key, and woken by the writes to the keys they wait for.
use crate::types::Bytes;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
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
}

#[derive(Default)]
struct St {
    queues: HashMap<Bytes, VecDeque<u64>>,
    /// Clients of `XREADGROUP` per key: they wait for the key to go too (`total_blocking_keys_on_nokey`).
    nokey: HashMap<Bytes, usize>,
    clients: HashMap<u64, Client>,
    /// Clients woken that did not try since.
    behind: usize,
}

impl St {
    fn wake(&mut self, id: u64) {
        if let Some(c) = self.clients.get_mut(&id) {
            self.behind += usize::from(c.tried >= c.want);
            c.want = c.tried.max(c.want) + 1;
            c.cv.notify_all();
        }
    }

    fn wake_keys(&mut self, keys: &[Bytes]) {
        for k in keys {
            for id in self.queues.get(k).cloned().unwrap_or_default() {
                self.wake(id);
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

    /// `client` waits for `keys` now. It has to try once more after this: a write before it woke nobody.
    pub fn register(&self, keys: &[Bytes], client: u64, nokey: bool) {
        let mut st = self.lock();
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
        if let Some(c) = st.clients.remove(&client) {
            st.behind -= usize::from(c.tried < c.want);
            self.count.fetch_sub(1, Ordering::Relaxed);
        }
        // (the next in line may take now)
        st.wake_keys(keys);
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
            self.lock().wake_keys(keys);
        }
    }

    /// Wakes every blocked client (`FLUSHALL`, `SWAPDB`).
    pub fn wake_all(&self) {
        if !self.none() {
            let mut st = self.lock();
            let all: Vec<u64> = st.clients.keys().copied().collect();
            for id in all {
                st.wake(id);
            }
        }
    }

    /// The last wake-up of `client`: taken before it tries, and given to [`Waiters::tried`] after.
    pub fn asked(&self, client: u64) -> u64 {
        self.lock().clients.get(&client).map_or(0, |c| c.want)
    }

    /// A blocked client tried again after its wake-up `seen`.
    pub fn tried(&self, client: u64, seen: u64) {
        let mut st = self.lock();
        let Some(c) = st.clients.get_mut(&client) else { return };
        let before = c.tried < c.want;
        c.tried = c.tried.max(seen);
        if before && c.tried >= c.want {
            st.behind -= 1;
            self.settled.notify_all();
        }
    }

    /// After a write: waits until every client it woke tried again (and those that the writes of these woke), so
    /// the writer's next command sees what they took, as Redis serves them before it replies.
    /// At most 200 ms: a client that does not get to run does not hold the writer.
    pub fn settle(&self) {
        if self.none() {
            return;
        }
        let st = self.lock();
        let _ = self
            .settled
            .wait_timeout_while(st, Duration::from_millis(200), |st| st.behind > 0);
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
