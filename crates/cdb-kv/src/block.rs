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
        // (the next in line may take now)
        self.wake();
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

    /// Waits until something was written since generation `seen`, at most `d`.
    pub fn wait(&self, seen: u64, d: Duration) {
        let g = self.gen.lock().unwrap_or_else(|p| p.into_inner());
        if *g != seen {
            return;
        }
        let _ = self.cv.wait_timeout_while(g, d, |g| *g == seen);
    }
}
