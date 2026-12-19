//! Clients waiting in `BLPOP`, `BLMOVE`, `XREAD BLOCK` and the like: they are served in the order they came,
//! per key, and woken by every write.
use crate::types::Bytes;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

#[derive(Default)]
pub struct Waiters {
    queues: Mutex<HashMap<Bytes, VecDeque<u64>>>,
    /// Clients of `XREADGROUP` per key: they wait for the key to go too (`total_blocking_keys_on_nokey`).
    nokey: Mutex<HashMap<Bytes, usize>>,
    /// `CLIENT UNBLOCK` asked for: client, with an error (else as a timeout).
    unblock: Mutex<HashMap<u64, bool>>,
    /// The generation each blocked client last tried at.
    tried: Mutex<HashMap<u64, u64>>,
    settled: Condvar,
    gen: Mutex<u64>,
    cv: Condvar,
    /// Clients blocked now.
    pub count: AtomicUsize,
}

impl Waiters {
    /// Whether `client` may take from `key`: nobody waits for it, or `client` waited longest.
    pub fn first(&self, key: &[u8], client: u64) -> bool {
        let q = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        match q.get(key) {
            None => true,
            Some(d) => d.is_empty() || d.front() == Some(&client),
        }
    }

    pub fn register(&self, keys: &[Bytes], client: u64) {
        let mut q = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        for k in keys {
            let d = q.entry(k.clone()).or_default();
            if !d.contains(&client) {
                d.push_back(client);
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn unregister(&self, keys: &[Bytes], client: u64) {
        {
            let mut q = self.queues.lock().unwrap_or_else(|p| p.into_inner());
            for k in keys {
                if let Some(d) = q.get_mut(k) {
                    d.retain(|&c| c != client);
                    if d.is_empty() {
                        q.remove(k);
                    }
                }
            }
        }
        self.count.fetch_sub(1, Ordering::Relaxed);
        self.tried.lock().unwrap_or_else(|p| p.into_inner()).remove(&client);
        self.settled.notify_all();
        // (the next in line may take now)
        self.wake();
    }

    pub fn add_nokey(&self, keys: &[Bytes], by: isize) {
        let mut m = self.nokey.lock().unwrap_or_else(|p| p.into_inner());
        for k in keys {
            let n = m.entry(k.clone()).or_default();
            *n = (*n as isize + by).max(0) as usize;
            if *n == 0 {
                m.remove(k);
            }
        }
    }

    /// `total_blocking_keys` and `total_blocking_keys_on_nokey` of `INFO clients`.
    pub fn key_counts(&self) -> (usize, usize) {
        let a = self.queues.lock().unwrap_or_else(|p| p.into_inner()).len();
        let b = self.nokey.lock().unwrap_or_else(|p| p.into_inner()).len();
        (a, b)
    }

    /// `CLIENT UNBLOCK`: false when `client` does not wait.
    pub fn unblock(&self, client: u64, error: bool) -> bool {
        if !self
            .tried
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(&client)
        {
            return false;
        }
        self.unblock
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(client, error);
        let mut g = self.gen.lock().unwrap_or_else(|p| p.into_inner());
        *g += 1;
        self.cv.notify_all();
        true
    }

    /// Whether `client` was unblocked, and with an error.
    pub fn take_unblock(&self, client: u64) -> Option<bool> {
        self.unblock.lock().unwrap_or_else(|p| p.into_inner()).remove(&client)
    }

    pub fn generation(&self) -> u64 {
        *self.gen.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Wakes the blocked clients after a write.
    pub fn wake(&self) {
        if self.count.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut g = self.gen.lock().unwrap_or_else(|p| p.into_inner());
        *g += 1;
        self.cv.notify_all();
    }

    /// A blocked client tried again after generation `gen`.
    pub fn tried(&self, client: u64, gen: u64) {
        self.tried.lock().unwrap_or_else(|p| p.into_inner()).insert(client, gen);
        self.settled.notify_all();
    }

    /// After a write: waits until every blocked client tried again since it (and since the writes those
    /// made), so the writer's next command sees what they took, as Redis serves them before it replies.
    /// At most 200 ms: a client that does not get to run does not hold the writer.
    pub fn settle(&self) {
        if self.count.load(Ordering::Relaxed) == 0 {
            return;
        }
        let end = std::time::Instant::now() + Duration::from_millis(200);
        let mut t = self.tried.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            let g = self.generation();
            if t.values().all(|&s| s >= g) {
                return;
            }
            let now = std::time::Instant::now();
            if now >= end {
                return;
            }
            t = self
                .settled
                .wait_timeout(t, end - now)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
    }

    /// Waits until something was written since generation `seen`, at most `d`.
    pub fn wait(&self, seen: u64, d: Duration) {
        let g = self.gen.lock().unwrap_or_else(|p| p.into_inner());
        if *g != seen {
            return;
        }
        let _ = self.cv.wait_timeout_while(g, d, |g| *g == seen);
    }
}
