//! Threads of the server, all with the same stack. The standard library gives a thread 2 MB unless it is told otherwise,
//! and what fits the stack of a connection (a script, a query, a document of the largest depth allowed) then ends the
//! process on a thread that does a part of the same request. `clippy.toml` forbids the functions of the standard library.
#![allow(clippy::disallowed_methods)]
use std::thread as t;
pub use std::thread::{JoinHandle, ScopedJoinHandle};

/// The stack of a thread. Only what is used of it takes memory.
pub const STACK: usize = 8 << 20;

/// What every thread does last, however its work ended.
static LAST: std::sync::OnceLock<fn()> = std::sync::OnceLock::new();

/// Has every thread call `f` when its work is done. The first call counts.
pub fn at_end(f: fn()) {
    let _ = LAST.set(f);
}

/// The threads there are.
static THREADS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static SHARE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(MOST_SHARE);
const MOST_SHARE: usize = 256 << 10;

/// What a thread may keep to itself of a sum that all of them add to: all together no more than some 32 MB, however
/// many there are.
#[inline]
pub fn share() -> usize {
    SHARE.load(std::sync::atomic::Ordering::Relaxed)
}

fn threads_are(n: usize) {
    let share = ((32 << 20) / n.max(1)).clamp(1 << 10, MOST_SHARE);
    // (most of the time there are few, and it is what it was)
    if share != self::share() {
        SHARE.store(share, std::sync::atomic::Ordering::Relaxed);
    }
}

struct Last;

impl Last {
    fn new() -> Last {
        threads_are(THREADS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1);
        Last
    }
}

impl Drop for Last {
    fn drop(&mut self) {
        threads_are(THREADS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed) - 1);
        if let Some(f) = LAST.get() {
            f();
        }
    }
}

/// `std::thread::Builder` with [`STACK`].
pub struct Builder(t::Builder);

impl Builder {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Builder {
        Builder(t::Builder::new().stack_size(STACK))
    }

    pub fn name(self, name: String) -> Builder {
        Builder(self.0.name(name))
    }

    pub fn stack_size(self, size: usize) -> Builder {
        Builder(self.0.stack_size(size))
    }

    pub fn spawn<T: Send + 'static>(self, f: impl FnOnce() -> T + Send + 'static) -> std::io::Result<JoinHandle<T>> {
        self.0.spawn(|| {
            let _last = Last::new();
            f()
        })
    }

    pub fn spawn_scoped<'scope, T: Send + 'scope>(
        self,
        scope: &'scope t::Scope<'scope, '_>,
        f: impl FnOnce() -> T + Send + 'scope,
    ) -> std::io::Result<ScopedJoinHandle<'scope, T>> {
        self.0.spawn_scoped(scope, || {
            let _last = Last::new();
            f()
        })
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
        self.spawn_as(Builder::new(), f)
    }

    /// `spawn` of a thread with a name.
    pub fn spawn_as<T: Send + 'scope>(
        &self,
        b: Builder,
        f: impl FnOnce() -> T + Send + 'scope,
    ) -> ScopedJoinHandle<'scope, T> {
        b.spawn_scoped(self.0, f).expect("failed to spawn thread")
    }
}

/// `std::thread::scope` whose threads have [`STACK`].
pub fn scope<'env, T>(f: impl for<'scope> FnOnce(Scope<'scope, 'env>) -> T) -> T {
    t::scope(|s| f(Scope(s)))
}

/// `f` of every item, in order, on at most `most` threads, the caller's among them. `Err`: it panicked. With fewer
/// threads than asked for, when the system gives no more, the work only takes longer.
pub fn each_of<T: Sync, R: Send>(items: &[T], most: usize, f: impl Fn(&T) -> R + Sync) -> Vec<t::Result<R>> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let next = AtomicUsize::new(0);
    let work = || {
        let mut done = Vec::new();
        loop {
            let k = next.fetch_add(1, Ordering::Relaxed);
            let Some(x) = items.get(k) else { return done };
            done.push((k, std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(x)))));
        }
    };
    let mut done = scope(|s| {
        let others: Vec<_> = (1..most.min(items.len()))
            .map_while(|_| Builder::new().spawn_scoped(s.0, work).ok())
            .collect();
        let mut done = work();
        for h in others {
            match h.join() {
                Ok(d) => done.extend(d),
                Err(e) => std::panic::resume_unwind(e),
            }
        }
        done
    });
    done.sort_unstable_by_key(|d| d.0);
    done.into_iter().map(|d| d.1).collect()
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

/// Waits until a connection can be accepted or `ms` pass. A sleeping poll loop made every new connection wait
/// up to a few milliseconds, and where many came at once the system had no place for them and they tried again after a
/// second; the waiting stays bounded so that `stop` is still seen.
pub fn wait_to_accept(listener: &std::net::TcpListener, ms: i32) {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        let mut p = libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd for the duration of the call
        unsafe {
            libc::poll(&mut p, 1, ms);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = listener;
        std::thread::sleep(std::time::Duration::from_millis(ms.min(2) as u64));
    }
}

/// Gives back the pages of `buf`, of which nothing is needed any more: what is in it afterwards is not said.
pub fn shed(buf: &mut [u8]) {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: a constant of the system is read
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as usize;
        let from = (buf.as_ptr() as usize).next_multiple_of(page);
        let to = (buf.as_ptr() as usize + buf.len()) / page * page;
        if to > from {
            // SAFETY: whole pages within a slice this function alone may use; they read as zeros afterwards
            unsafe {
                libc::madvise(from as *mut libc::c_void, to - from, libc::MADV_DONTNEED);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = buf;
}

/// Gives back the pages of the stack of this thread but for `keep` bytes below here. What was used once stays with a
/// thread until it ends, however long it only waits, and no allocator knows of it.
#[inline(never)]
pub fn shed_stack(keep: usize) {
    #[cfg(target_os = "linux")]
    {
        let here = 0u8;
        let here = std::ptr::from_ref(std::hint::black_box(&here)) as usize;
        let lowest = match LOWEST.get() {
            0 => lowest(),
            n => n,
        };
        // (not known; the main thread has a stack that grows)
        if lowest <= 1 || here < lowest || here - lowest > 64 << 20 {
            return;
        }
        // SAFETY: a constant of the system is read
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as usize;
        // (the pages of a guard may be the lowest ones: they have no memory, and the call leaves them as they are)
        let from = lowest.next_multiple_of(page);
        let to = here.saturating_sub(keep.max(16 << 10)) / page * page;
        if to > from {
            // SAFETY: the pages are of the stack of this thread, below all its frames and the red zone: nothing is there
            unsafe {
                libc::madvise(from as *mut libc::c_void, to - from, libc::MADV_DONTNEED);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = keep;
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

    #[cfg(target_os = "linux")]
    #[test]
    fn the_stack_is_given_back() {
        // (the pages of this stack alone: the kernel may keep it in one mapping with memory of other threads beside it)
        let resident = || {
            use std::os::unix::fs::FileExt;
            // SAFETY: a constant of the system is read
            let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
            let here = 0u8;
            let here = std::ptr::from_ref(std::hint::black_box(&here)) as usize;
            let from = super::lowest().div_ceil(page);
            let mut of = vec![0; (here / page + 1 - from) * 8];
            let map = std::fs::File::open("/proc/thread-self/pagemap").unwrap();
            map.read_exact_at(&mut of, from as u64 * 8).unwrap();
            // (bit 63: the page is in memory)
            of.chunks_exact(8).filter(|e| e[7] & 0x80 != 0).count() * page
        };
        let (deep, shed, again) = super::spawn(move || {
            deep(1000);
            let a = resident();
            super::shed_stack(16 << 10);
            let b = resident();
            (a, b, deep(1000))
        })
        .join()
        .unwrap();
        assert!(deep > 4000 << 10 && shed < 512 << 10, "{deep} {shed}");
        assert_eq!(again, 1000);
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
