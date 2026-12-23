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

thread_local! {
    /// The lowest address of the stack of the thread, 0: not asked yet.
    static LOWEST: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The bytes left of the stack of this thread, for work whose depth a client decides. How much a call takes is the
/// compiler's choice, so a limit on the depth alone says little; PostgreSQL's `check_stack_depth` looks, too.
#[inline]
pub fn stack_left() -> usize {
    let here = 0u8;
    let here = std::ptr::from_ref(std::hint::black_box(&here)) as usize;
    let lowest = match LOWEST.get() {
        0 => lowest(),
        n => n,
    };
    here.saturating_sub(lowest)
}

#[cold]
fn lowest() -> usize {
    #[cfg(target_os = "macos")]
    // SAFETY: both only read what the system knows of the calling thread
    let n = unsafe {
        let me = libc::pthread_self();
        libc::pthread_get_stackaddr_np(me) as usize - libc::pthread_get_stacksize_np(me)
    };
    #[cfg(target_os = "linux")]
    let n = {
        let mut attr = std::mem::MaybeUninit::<libc::pthread_attr_t>::uninit();
        let (mut addr, mut size) = (std::ptr::null_mut(), 0);
        // SAFETY: the attributes are made by the first call, read by the second only if that succeeded, then freed
        unsafe {
            if libc::pthread_getattr_np(libc::pthread_self(), attr.as_mut_ptr()) == 0 {
                libc::pthread_attr_getstack(attr.as_ptr(), &mut addr, &mut size);
                libc::pthread_attr_destroy(attr.as_mut_ptr());
            }
        }
        addr as usize
    };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let n = 0;
    // (not known: there is enough)
    LOWEST.set(n.max(1));
    n.max(1)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_stack_left_is_known() {
        #[inline(never)]
        fn down(n: usize) -> usize {
            let b = std::hint::black_box([n as u8; 4096]);
            let left = if n == 0 { super::stack_left() } else { down(n - 1) };
            std::hint::black_box(&b);
            left
        }
        let (top, below) = super::spawn(|| (super::stack_left(), down(1000))).join().unwrap();
        assert!(
            (super::STACK - (256 << 10)..=super::STACK + (64 << 10)).contains(&top),
            "{top}"
        );
        assert!((4096 * 1000..8 << 20).contains(&(top - below)), "{top} {below}");
    }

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
