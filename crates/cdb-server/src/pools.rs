//! Threads for the parallel parts of work that may be ended when memory is short.
//!
//! Such work runs on threads that may be ended, all of it: a part that runs elsewhere, as in the global pool of rayon,
//! takes memory that nobody can refuse, and the server ends in place of the request. The pool of the searches is such
//! a one; the pools here are for what must not wait for a place in it.
use cdb_common::sync::OnceLock;
use rayon::{ThreadPool, ThreadPoolBuilder};

/// A pool made when it is first needed.
pub struct Pool {
    name: &'static str,
    pool: OnceLock<Option<ThreadPool>>,
}

/// What other nodes ask of the shards of this one, and what is made of their answers. (Not the pool of the searches:
/// one of its threads may wait for another node, whose threads wait for this one.)
static READS: Pool = Pool::new("reads");

/// Merges of segments: one that finds no memory is given up, its sources stay, and it is tried again later.
static MERGES: Pool = Pool::new("merge");

impl Pool {
    const fn new(name: &'static str) -> Pool {
        Pool {
            name,
            pool: OnceLock::new(),
        }
    }

    fn install<T: Send>(&self, f: impl FnOnce() -> T + Send) -> T {
        let make = || {
            let name = self.name;
            ThreadPoolBuilder::new()
                .thread_name(move |i| format!("{name}-{i}"))
                // (as those of the searches)
                .stack_size(8 << 20)
                .start_handler(|_| crate::memgov::always_stoppable())
                .build()
                .ok()
        };
        match self.pool.get_or_init(|| crate::memgov::unstoppable(make)) {
            Some(p) => p.install(f),
            // no threads to be had: in the caller's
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
