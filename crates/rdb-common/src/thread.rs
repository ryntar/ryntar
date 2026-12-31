//! Threads of the server, all with the same stack. The standard library gives a thread 2 MB unless it is told otherwise,
//! and what fits the stack of a connection (a script, a query, a document of the largest depth allowed) then ends the
//! process on a thread that does a part of the same request. `clippy.toml` forbids the functions of the standard library.
#![allow(clippy::disallowed_methods)]
use std::thread as t;
pub use std::thread::JoinHandle;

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
    ) -> std::io::Result<t::ScopedJoinHandle<'scope, T>> {
        self.0.spawn_scoped(scope, || {
            let _last = Last::new();
            f()
        })
    }
}

/// Runs `step`, the work of a thread that has to be there as long as the process, until it returns: after a panic it is
/// begun again. `ended` is told what the panic said.
pub fn kept(step: impl Fn(), ended: impl Fn(&str)) {
    while let Err(p) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(&step)) {
        let said = p.downcast_ref::<String>().map(String::as_str);
        ended(
            said.or_else(|| p.downcast_ref::<&str>().copied())
                .unwrap_or("no message"),
        );
        t::sleep(std::time::Duration::from_millis(500));
    }
}

/// `std::thread::spawn` with [`STACK`]. It panics where no thread is to be had: work that must not be lost goes through
/// [`Builder::spawn`].
pub fn spawn<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
    Builder::new().spawn(f).expect("failed to spawn thread")
}

/// `std::thread::Scope` whose threads have [`STACK`].
#[derive(Clone, Copy)]
pub struct Scope<'scope, 'env: 'scope>(&'scope t::Scope<'scope, 'env>);

impl<'scope, 'env> Scope<'scope, 'env> {
    /// Runs `f` on a thread, or where none is to be had, here and now: `f` must not wait for what the caller does next
    /// (see [`Scope::try_spawn`]).
    pub fn spawn<T: Send + 'scope>(&self, f: impl FnOnce() -> T + Send + 'scope) -> ScopedJoinHandle<'scope, T> {
        let job = std::sync::Arc::new(crate::sync::Mutex::new(Some(f)));
        let take = |j: &crate::sync::Mutex<Option<_>>| j.lock().unwrap_or_else(|p| p.into_inner()).take();
        let there = job.clone();
        let work = move || {
            let f = take(&there);
            drop(there);
            f.map(|f| f())
        };
        match Builder::new().spawn_scoped(self.0, work) {
            Ok(h) => ScopedJoinHandle(At::Thread(h)),
            Err(_) => {
                let here = std::panic::AssertUnwindSafe(|| take(&job).map(|f| f()));
                ScopedJoinHandle(At::Here(std::panic::catch_unwind(here)))
            }
        }
    }

    /// `spawn` that tells where no thread is to be had.
    pub fn try_spawn<T: Send + 'scope>(
        &self,
        f: impl FnOnce() -> T + Send + 'scope,
    ) -> std::io::Result<ScopedJoinHandle<'scope, T>> {
        let h = Builder::new().spawn_scoped(self.0, || Some(f()))?;
        Ok(ScopedJoinHandle(At::Thread(h)))
    }

    /// `spawn` of a thread with a name.
    pub fn spawn_as<T: Send + 'scope>(
        &self,
        b: Builder,
        f: impl FnOnce() -> T + Send + 'scope,
    ) -> ScopedJoinHandle<'scope, T> {
        let h = b.spawn_scoped(self.0, || Some(f())).expect("failed to spawn thread");
        ScopedJoinHandle(At::Thread(h))
    }
}

/// Where a job of a scope runs, or ran; `None`: it had been taken.
enum At<'scope, T> {
    Thread(t::ScopedJoinHandle<'scope, Option<T>>),
    Here(t::Result<Option<T>>),
}

/// `std::thread::ScopedJoinHandle` of a thread, or the result of what ran without one.
pub struct ScopedJoinHandle<'scope, T>(At<'scope, T>);

impl<T> ScopedJoinHandle<'_, T> {
    pub fn join(self) -> t::Result<T> {
        let r = match self.0 {
            At::Thread(h) => h.join(),
            At::Here(r) => r,
        };
        // (each was there to be taken once)
        r.and_then(|x| x.ok_or_else(|| Box::new("the job was gone") as _))
    }

    pub fn is_finished(&self) -> bool {
        match &self.0 {
            At::Thread(h) => h.is_finished(),
            At::Here(_) => true,
        }
    }
}

/// `std::thread::scope` whose threads have [`STACK`].
pub fn scope<'env, T>(f: impl for<'scope> FnOnce(Scope<'scope, 'env>) -> T) -> T {
    t::scope(|s| f(Scope(s)))
}

/// The parts of one request that run at a time in [`side_by_side`]: an index, or a request for many, may have thousands.
pub const AT_ONCE: usize = 64;

/// [`at_most`] with [`AT_ONCE`] threads.
pub fn side_by_side<I: Send, T: Send>(jobs: Vec<I>, f: impl Fn(I) -> T + Sync) -> Vec<t::Result<T>> {
    at_most(AT_ONCE, jobs, f)
}

/// Runs `f` with each of `jobs` on a thread of its own, `most` of them at a time at most; the results are in the order
/// of the jobs. An error is the payload of a panic. Where no thread is to be had, a job waits for those that run, and the
/// last resort is the thread of the caller.
pub fn at_most<I: Send, T: Send>(most: usize, jobs: Vec<I>, f: impl Fn(I) -> T + Sync) -> Vec<t::Result<T>> {
    let most = most.max(1);
    struct Done(crate::sync::mpsc::Sender<()>);
    impl Drop for Done {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    let jobs: Vec<crate::sync::Mutex<Option<I>>> = jobs.into_iter().map(|j| crate::sync::Mutex::new(Some(j))).collect();
    let take = |i: usize| jobs[i].lock().unwrap_or_else(|p| p.into_inner()).take();
    let run = |i: usize| take(i).map(&f);
    let (tx, over) = crate::sync::mpsc::channel();
    scope(|s| {
        let mut running = 0;
        let mut all = Vec::with_capacity(jobs.len());
        for i in 0..jobs.len() {
            loop {
                if running < most {
                    let (run, done) = (&run, Done(tx.clone()));
                    let work = move || {
                        let _done = done;
                        run(i)
                    };
                    if let Ok(h) = Builder::new().spawn_scoped(s.0, work) {
                        running += 1;
                        all.push(ScopedJoinHandle(At::Thread(h)));
                        break;
                    }
                    // (the work that was not begun has said that it is over)
                    let _ = over.recv();
                    if running == 0 {
                        let here = std::panic::AssertUnwindSafe(|| run(i));
                        all.push(ScopedJoinHandle(At::Here(std::panic::catch_unwind(here))));
                        break;
                    }
                }
                let _ = over.recv();
                running -= 1;
            }
        }
        all.into_iter().map(ScopedJoinHandle::join).collect()
    })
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
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    #[test]
    fn jobs_run_side_by_side_but_not_all_at_once() {
        let (now, most, most_of) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicUsize::new(0));
        let jobs: Vec<usize> = (0..5 * AT_ONCE).collect();
        let out = side_by_side(jobs, |i| {
            most.fetch_max(now.fetch_add(1, SeqCst) + 1, SeqCst);
            t::sleep(std::time::Duration::from_millis(2));
            now.fetch_sub(1, SeqCst);
            // (one that ends in a panic holds up none)
            if i == 7 {
                std::panic::resume_unwind(Box::new("seven"));
            }
            2 * i
        });
        assert_eq!(out.len(), 5 * AT_ONCE);
        for (i, r) in out.into_iter().enumerate() {
            match r {
                Ok(x) => assert_eq!(x, 2 * i),
                Err(p) => assert_eq!((i, p.downcast_ref::<&str>()), (7, Some(&"seven"))),
            }
        }
        let most = most.load(SeqCst);
        assert!((2..=AT_ONCE).contains(&most), "{most} at once");
        assert!(side_by_side(Vec::<u8>::new(), |x| x).is_empty());
        // (a number of their own, one at least)
        for n in [0, 1, 2] {
            most_of.store(0, SeqCst);
            let out = at_most(n, (0..12).collect(), |i: usize| {
                most_of.fetch_max(now.fetch_add(1, SeqCst) + 1, SeqCst);
                t::sleep(std::time::Duration::from_millis(1));
                now.fetch_sub(1, SeqCst);
                i
            });
            assert!(out.into_iter().map(|r| r.unwrap()).eq(0..12));
            assert!((1..=n.max(1)).contains(&most_of.load(SeqCst)), "{n}");
        }
    }

    #[test]
    fn a_thread_that_is_kept_begins_again() {
        let (n, said) = (AtomicUsize::new(0), std::sync::Mutex::new(Vec::new()));
        let step = || {
            let i = n.fetch_add(1, SeqCst);
            if i < 2 {
                std::panic::resume_unwind(Box::new(format!("no {i}")));
            }
        };
        kept(step, |why| said.lock().unwrap().push(why.to_string()));
        assert_eq!(
            (n.into_inner(), said.into_inner().unwrap()),
            (3, vec!["no 0".into(), "no 1".into()])
        );
    }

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
