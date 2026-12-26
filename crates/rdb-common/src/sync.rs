//! `std::sync` for code that a shortage of memory may end at any allocation (`memgov` of the server).
//!
//! Unwinding out of a critical section poisons its lock and may leave half of a change behind. So a thread that holds
//! a [`Mutex`] or the write side of an [`RwLock`] of this module is [`firm`]: none of its allocations is refused, as
//! none of an `operator new` is under ClickHouse's `LockMemoryExceptionInThread`. Such sections are short. Readers
//! change nothing and do not poison, they are not counted.
//!
//! Everything else is that of the standard library.
use std::cell::Cell;
use std::ops::{Deref, DerefMut};
use std::sync::LockResult as R;
use std::time::Duration;

pub use std::sync::*;

thread_local! {
    /// Critical sections the thread is in.
    static FIRM: Cell<u32> = const { Cell::new(0) };
}

/// A critical section, for as long as it lives (on this thread: it cannot be sent). A `Drop` that has more to do than
/// to count is one, too: what it leaves undone nobody does.
#[derive(Debug)]
pub struct Firm(std::marker::PhantomData<*const ()>);

impl Firm {
    #[inline]
    #[allow(clippy::new_without_default)]
    pub fn new() -> Firm {
        FIRM.set(FIRM.get() + 1);
        Firm(std::marker::PhantomData)
    }
}

impl Drop for Firm {
    #[inline]
    fn drop(&mut self) {
        // (a guard in a thread-local may go after this one)
        let _ = FIRM.try_with(|f| f.set(f.get().saturating_sub(1)));
    }
}

/// Whether nothing may end the work of this thread now.
#[inline]
pub fn is_firm() -> bool {
    FIRM.try_with(|f| f.get() > 0).unwrap_or(true)
}

/// Runs `f`, which must not be ended half way.
#[inline]
pub fn firm<T>(f: impl FnOnce() -> T) -> T {
    let _firm = Firm::new();
    f()
}

/// Lets one thread at a time do a long piece of work, and protects nothing itself: what the work makes is put in its place
/// at the end, under the lock of that. So whoever has the turn may be ended at any allocation, unlike one that holds a
/// [`Mutex`], and leaves nothing half done.
///
/// A thread that waits for its turn must hold no lock that the one who has it may ask for.
#[derive(Debug, Default)]
pub struct Turn {
    taken: std::sync::Mutex<bool>,
    free: std::sync::Condvar,
}

/// The turn of a thread, which ends with it.
#[derive(Debug)]
pub struct Taken<'a>(&'a Turn);

impl Turn {
    pub const fn new() -> Turn {
        Turn {
            taken: std::sync::Mutex::new(false),
            free: std::sync::Condvar::new(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, bool> {
        self.taken.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether somebody has the turn now.
    pub fn is_taken(&self) -> bool {
        *self.state()
    }

    /// Waits for the turn, which ends with what is returned.
    pub fn wait(&self) -> Taken<'_> {
        let mut taken = self.state();
        while *taken {
            taken = self.free.wait(taken).unwrap_or_else(|p| p.into_inner());
        }
        *taken = true;
        Taken(self)
    }

    /// Waits for the turn as long as `goes_on`, which is asked again and again while another has it, and once the turn has come.
    pub fn wait_while<E>(&self, mut goes_on: impl FnMut() -> Result<(), E>) -> Result<Taken<'_>, E> {
        const ASK_AGAIN: std::time::Duration = std::time::Duration::from_millis(50);
        loop {
            let mine = {
                let mut taken = self.state();
                if *taken {
                    let woken = self.free.wait_timeout(taken, ASK_AGAIN);
                    taken = woken.unwrap_or_else(|p| p.into_inner()).0;
                }
                (!std::mem::replace(&mut *taken, true)).then(|| Taken(self))
            };
            // (without the lock: it may be ended here. And with the turn: the one before may have had it for long)
            goes_on()?;
            if let Some(mine) = mine {
                return Ok(mine);
            }
        }
    }
}

impl Drop for Taken<'_> {
    fn drop(&mut self) {
        *self.0.state() = false;
        self.0.free.notify_one();
    }
}

fn with<G, H>(r: R<G>, f: impl Fn(G) -> H) -> R<H> {
    match r {
        Ok(g) => Ok(f(g)),
        Err(p) => Err(PoisonError::new(f(p.into_inner()))),
    }
}

fn try_with<G, H>(r: TryLockResult<G>, f: impl Fn(G) -> H) -> TryLockResult<H> {
    match r {
        Ok(g) => Ok(f(g)),
        Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
        Err(TryLockError::Poisoned(p)) => Err(TryLockError::Poisoned(PoisonError::new(f(p.into_inner())))),
    }
}

/// `std::sync::Mutex`; the thread that holds it is [`firm`].
#[derive(Debug, Default)]
pub struct Mutex<T: ?Sized>(std::sync::Mutex<T>);

/// The guard of a [`Mutex`]. (The lock goes first, then the section ends.)
#[derive(Debug)]
pub struct MutexGuard<'a, T: ?Sized>(std::sync::MutexGuard<'a, T>, Firm);

impl<T> Mutex<T> {
    #[inline]
    pub const fn new(t: T) -> Mutex<T> {
        Mutex(std::sync::Mutex::new(t))
    }
    pub fn into_inner(self) -> R<T> {
        self.0.into_inner()
    }
}

impl<T: ?Sized> Mutex<T> {
    #[inline]
    pub fn lock(&self) -> R<MutexGuard<'_, T>> {
        with(self.0.lock(), |g| MutexGuard(g, Firm::new()))
    }
    #[inline]
    pub fn try_lock(&self) -> TryLockResult<MutexGuard<'_, T>> {
        try_with(self.0.try_lock(), |g| MutexGuard(g, Firm::new()))
    }
    pub fn get_mut(&mut self) -> R<&mut T> {
        self.0.get_mut()
    }
    pub fn is_poisoned(&self) -> bool {
        self.0.is_poisoned()
    }
    pub fn clear_poison(&self) {
        self.0.clear_poison()
    }
}

impl<T> From<T> for Mutex<T> {
    fn from(t: T) -> Mutex<T> {
        Mutex::new(t)
    }
}

impl<T: ?Sized> Deref for MutexGuard<'_, T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: ?Sized> DerefMut for MutexGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// `std::sync::RwLock`; the thread that writes is [`firm`].
#[derive(Debug, Default)]
pub struct RwLock<T: ?Sized>(std::sync::RwLock<T>);

/// The write guard of an [`RwLock`].
#[derive(Debug)]
pub struct RwLockWriteGuard<'a, T: ?Sized>(std::sync::RwLockWriteGuard<'a, T>, Firm);

impl<T> RwLock<T> {
    #[inline]
    pub const fn new(t: T) -> RwLock<T> {
        RwLock(std::sync::RwLock::new(t))
    }
    pub fn into_inner(self) -> R<T> {
        self.0.into_inner()
    }
}

impl<T: ?Sized> RwLock<T> {
    #[inline]
    pub fn read(&self) -> R<RwLockReadGuard<'_, T>> {
        self.0.read()
    }
    #[inline]
    pub fn try_read(&self) -> TryLockResult<RwLockReadGuard<'_, T>> {
        self.0.try_read()
    }
    #[inline]
    pub fn write(&self) -> R<RwLockWriteGuard<'_, T>> {
        with(self.0.write(), |g| RwLockWriteGuard(g, Firm::new()))
    }
    #[inline]
    pub fn try_write(&self) -> TryLockResult<RwLockWriteGuard<'_, T>> {
        try_with(self.0.try_write(), |g| RwLockWriteGuard(g, Firm::new()))
    }
    pub fn get_mut(&mut self) -> R<&mut T> {
        self.0.get_mut()
    }
    pub fn is_poisoned(&self) -> bool {
        self.0.is_poisoned()
    }
    pub fn clear_poison(&self) {
        self.0.clear_poison()
    }
}

impl<T> From<T> for RwLock<T> {
    fn from(t: T) -> RwLock<T> {
        RwLock::new(t)
    }
}

impl<T: ?Sized> Deref for RwLockWriteGuard<'_, T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: ?Sized> DerefMut for RwLockWriteGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// `std::sync::Condvar` for the [`Mutex`] of this module.
#[derive(Debug, Default)]
pub struct Condvar(std::sync::Condvar);

impl Condvar {
    pub const fn new() -> Condvar {
        Condvar(std::sync::Condvar::new())
    }
    pub fn notify_one(&self) {
        self.0.notify_one()
    }
    pub fn notify_all(&self) {
        self.0.notify_all()
    }
    pub fn wait<'a, T>(&self, g: MutexGuard<'a, T>) -> R<MutexGuard<'a, T>> {
        with(self.0.wait(g.0), |g| MutexGuard(g, Firm::new()))
    }
    pub fn wait_while<'a, T>(
        &self,
        g: MutexGuard<'a, T>,
        condition: impl FnMut(&mut T) -> bool,
    ) -> R<MutexGuard<'a, T>> {
        with(self.0.wait_while(g.0, condition), |g| MutexGuard(g, Firm::new()))
    }
    pub fn wait_timeout<'a, T>(
        &self,
        g: MutexGuard<'a, T>,
        time: Duration,
    ) -> R<(MutexGuard<'a, T>, WaitTimeoutResult)> {
        with(self.0.wait_timeout(g.0, time), |(g, t)| (MutexGuard(g, Firm::new()), t))
    }
    pub fn wait_timeout_while<'a, T>(
        &self,
        g: MutexGuard<'a, T>,
        time: Duration,
        condition: impl FnMut(&mut T) -> bool,
    ) -> R<(MutexGuard<'a, T>, WaitTimeoutResult)> {
        with(self.0.wait_timeout_while(g.0, time, condition), |(g, t)| {
            (MutexGuard(g, Firm::new()), t)
        })
    }
}

/// A value made at its first use, of which the making is [`firm`]: `std::sync::LazyLock` stays poisoned for good when
/// its function unwinds.
pub struct LazyLock<T> {
    value: OnceLock<T>,
    make: fn() -> T,
}

impl<T> LazyLock<T> {
    pub const fn new(make: fn() -> T) -> LazyLock<T> {
        LazyLock {
            value: OnceLock::new(),
            make,
        }
    }
    #[inline]
    pub fn force(this: &LazyLock<T>) -> &T {
        match this.value.get() {
            Some(v) => v,
            None => firm(|| this.value.get_or_init(this.make)),
        }
    }
}

impl<T> Deref for LazyLock<T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        LazyLock::force(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_turn_is_waited_for_while_it_is_worth_it() {
        let turn = Turn::new();
        let (held, asked) = (turn.wait(), Cell::new(0));
        let no = |n: u32| {
            asked.set(asked.get() + 1);
            if asked.get() < n {
                Ok(())
            } else {
                Err(asked.get())
            }
        };
        assert_eq!(turn.wait_while(|| no(3)).unwrap_err(), 3);
        assert!(turn.is_taken());
        drop(held);
        // (it came, and is not wanted any more: the next one has it)
        assert_eq!(turn.wait_while(|| no(1)).unwrap_err(), 4);
        assert!(!turn.is_taken());
        let held = turn.wait_while(|| Ok::<(), ()>(())).unwrap();
        assert!(turn.is_taken() && !is_firm());
        drop(held);
        assert!(!turn.is_taken());
    }

    #[test]
    fn the_holder_of_a_lock_is_firm() {
        let (m, rw, cv) = (Mutex::new(1), RwLock::new(1), Condvar::new());
        assert!(!is_firm());
        {
            let a = m.lock().unwrap();
            assert!(is_firm());
            let b = rw.write().unwrap();
            drop(a);
            assert!(is_firm());
            drop(b);
            assert!(!is_firm());
            let _r = rw.read().unwrap();
            assert!(!is_firm());
        }
        let g = m.lock().unwrap();
        let (g, t) = cv.wait_timeout(g, Duration::from_millis(1)).unwrap();
        assert!(t.timed_out() && is_firm());
        drop(g);
        assert!(!is_firm());
        assert!(firm(is_firm) && !is_firm());
        static L: LazyLock<bool> = LazyLock::new(is_firm);
        assert!(*L && !is_firm());
    }

    #[test]
    fn a_panic_poisons_and_ends_the_section() {
        let m = Mutex::new(1);
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _g = m.lock().unwrap();
            std::panic::resume_unwind(Box::new(()));
        }));
        assert!(r.is_err() && m.is_poisoned() && !is_firm());
        assert_eq!(*m.lock().unwrap_or_else(|p| p.into_inner()), 1);
    }
}
