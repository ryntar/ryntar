//! Threads of the server, all with the same stack. The standard library gives a thread 2 MB unless it is told otherwise,
//! and what fits the stack of a connection (a script, a query, a document of the largest depth allowed) then ends the
//! process on a thread that does a part of the same request. `clippy.toml` forbids the functions of the standard library.
#![allow(clippy::disallowed_methods)]
use std::thread as t;
pub use std::thread::{JoinHandle, ScopedJoinHandle};

/// The stack of a thread. Only what is used of it takes memory.
pub const STACK: usize = 8 << 20;

/// `std::thread::Builder` with [`STACK`].
pub struct Builder;

impl Builder {
    #[allow(clippy::new_ret_no_self)]
    pub fn new() -> t::Builder {
        t::Builder::new().stack_size(STACK)
    }
}

/// `std::thread::spawn` with [`STACK`].
pub fn spawn<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
    Builder::new().spawn(f).expect("failed to spawn thread")
}

/// `std::thread::Scope` whose threads have [`STACK`].
#[derive(Clone, Copy)]
pub struct Scope<'scope, 'env: 'scope>(&'scope t::Scope<'scope, 'env>);

impl<'scope, 'env> Scope<'scope, 'env> {
    pub fn spawn<T: Send + 'scope>(&self, f: impl FnOnce() -> T + Send + 'scope) -> ScopedJoinHandle<'scope, T> {
        Builder::new().spawn_scoped(self.0, f).expect("failed to spawn thread")
    }
}

/// `std::thread::scope` whose threads have [`STACK`].
pub fn scope<'env, T>(f: impl for<'scope> FnOnce(Scope<'scope, 'env>) -> T) -> T {
    t::scope(|s| f(Scope(s)))
}

#[cfg(test)]
mod tests {
    /// Takes more than the 2 MB of a thread of the standard library.
    fn deep(n: usize) -> usize {
        let b = std::hint::black_box([n as u8; 4096]);
        let below = if n == 0 { 0 } else { 1 + deep(n - 1) };
        // (all of them are there at once)
        std::hint::black_box(&b);
        below
    }

    #[test]
    fn every_thread_has_the_stack() {
        assert_eq!(super::spawn(|| deep(1000)).join().unwrap(), 1000);
        assert_eq!(
            super::Builder::new().spawn(|| deep(1000)).unwrap().join().unwrap(),
            1000
        );
        let n = 1000;
        assert_eq!(super::scope(|s| s.spawn(|| deep(n)).join().unwrap()), 1000);
    }
}
