//! Threads for the parallel parts of work that may be ended when memory is short.
//!
//! Such work runs on threads that may be ended, all of it: a part that runs elsewhere, as in the global pool of rayon,
//! takes memory that nobody can refuse, and the server ends in place of the request. The pool of the searches is such
//! a one; the pools here are for what must not wait for a place in it.
//!
//! A worker of rayon that waits for a part of its work takes up whatever else its pool has to do, and is held up until
//! that is done: a small merge would wait for a large one that was begun on top of it. So a piece of work gets a pool that
//! no other one uses, as long as there are not too many of them.
use cdb_common::sync::{Arc, Mutex};
use rayon::{ThreadPool, ThreadPoolBuilder};

/// Pools for one kind of work, made as they are needed and kept.
pub struct Pools {
    name: &'static str,
    /// each with the pieces of work that are in it now
    made: Mutex<Vec<(Arc<ThreadPool>, usize)>>,
}

/// What other nodes ask of the shards of this one, and what is made of their answers. (Not the pool of the searches:
/// one of its threads may wait for another node, whose threads wait for this one.)
static READS: Pools = Pools::new("reads");

/// Merges of segments: one that finds no memory is given up, its sources stay, and it is tried again later.
static MERGES: Pools = Pools::new("merge");

/// A place in a pool of [`Pools`].
struct Place {
    of: &'static Pools,
    pool: Arc<ThreadPool>,
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut made = self.of.made.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(p) = made.iter_mut().find(|p| Arc::ptr_eq(&p.0, &self.pool)) {
            p.1 -= 1;
        }
    }
}

impl Pools {
    const fn new(name: &'static str) -> Pools {
        Pools {
            name,
            made: Mutex::new(Vec::new()),
        }
    }

    /// A pool without work, or the one that has the least; `None`: there are no threads to be had.
    fn place(&'static self) -> Option<Place> {
        let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
        let mut made = self.made.lock().unwrap_or_else(|p| p.into_inner());
        if made.iter().all(|p| p.1 > 0) && made.len() <= cores {
            let name = self.name;
            // (the first has all the cores: work that is alone uses them. What comes beside it shares them anyway)
            let threads = if made.is_empty() { cores } else { cores.min(3) };
            let pool = ThreadPoolBuilder::new()
                .num_threads(threads)
                .thread_name(move |i| format!("{name}-{i}"))
                // (as those of the searches)
                .stack_size(8 << 20)
                .start_handler(|_| crate::memgov::always_stoppable())
                .build();
            if let Ok(p) = pool {
                made.push((Arc::new(p), 0));
            }
        }
        // (the first of those with the least)
        let p = made.iter_mut().min_by_key(|p| p.1)?;
        p.1 += 1;
        Some(Place {
            of: self,
            pool: p.0.clone(),
        })
    }

    fn install<T: Send>(&'static self, f: impl FnOnce() -> T + Send) -> T {
        let trace = crate::obs::current();
        let f = || {
            crate::memgov::begin_other();
            crate::obs::with_current(&trace, f)
        };
        match crate::memgov::unstoppable(|| self.place()) {
            Some(p) => p.pool.install(f),
            // in the caller's
            None => f(),
        }
    }
}

/// Runs reading work with parallel parts where it is, if that is a pool, and else on the threads for it.
pub fn reading<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    match rayon::current_thread_index() {
        Some(_) => f(),
        None => READS.install(f),
    }
}

/// Runs a merge, which may be ended at any allocation: see [`crate::memgov::guarded`].
pub fn merging<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    MERGES.install(f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn work_does_not_wait_for_what_came_after_it() {
        static P: Pools = Pools::new("test");
        let (begun, long) = (mpsc::channel(), mpsc::channel());
        cdb_common::thread::scope(|s| {
            // a long piece of work is under way, in the pool of its own
            s.spawn(move || {
                P.install(move || {
                    let _ = begun.0.send(());
                    let _ = long.1.recv();
                })
            });
            let _ = begun.1.recv();
            // (a thousand forks: with one pool a worker that waits takes up what it finds)
            let sum = |n: u64| P.install(move || (0..n).fold(0, |a, i| rayon::join(|| a + i, || ()).0));
            assert_eq!(sum(1000), 499_500);
            let _ = long.0.send(());
        });
        let made = P.made.lock().unwrap();
        assert!(made.len() == 2 && made.iter().all(|p| p.1 == 0));
    }
}
