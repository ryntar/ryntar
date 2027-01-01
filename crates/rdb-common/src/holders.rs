//! What the connections of clients hold.
//!
//! There may be thousands of them, each with a thread that waits most of the time: for the rest of a request, for its
//! turn, for a key, for a client that does not read. What it has meanwhile (a request not sent whole, an answer not
//! taken) is little and was looked at when it was taken; ten thousand times that is more than there is, for as long as
//! the clients like. No single place where a thread waits can know that, and there are too many such places to say it at
//! each. So it is counted where the memory is taken: the allocator of the program tells [`took`] what the thread of a
//! connection takes. That is an estimate: what went into the data is no more its own, and what it frees another may have
//! taken. So a connection that begins to wait, for whatever it is, says what it has ([`waits`]); there is no other way to
//! wait while it is [`busy`]. When memory is short
//!
//! * a connection that would hold more is refused ([`fits`]), looked at where it takes something in from its client,
//! * those that hold the most are ended ([`end_largest`], as `maxmemory-clients` of Redis does), except where that would
//!   free nothing: while they work ([`busy`]), or serve another node ([`keep`]),
//! * a new one takes the place of the one that came first of those let in meanwhile ([`Newcomers`]).
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, Weak};

/// As much all of them together may hold however short memory is: one or two large ones are no flood.
pub const FREE: usize = 16 << 20;
/// It would not help to end one that holds less.
const LITTLE: isize = 8 << 10;
/// So many clients are let in however short memory is, and as many more take turns: it may be the one who comes to free
/// memory, or a check whether the server lives.
pub const SOME: usize = 100;

/// The connection of a client.
pub struct Holder {
    id: u64,
    held: AtomicIsize,
    busy: AtomicBool,
    kept: AtomicBool,
    ended: AtomicBool,
    end: Box<dyn Fn() + Send + Sync>,
    gone: Box<dyn Fn() -> bool + Send + Sync>,
}

static HELD: AtomicIsize = AtomicIsize::new(0);
static ALL: Mutex<Option<HashMap<u64, Weak<Holder>>>> = Mutex::new(None);

thread_local! {
    /// The connection this thread serves.
    static MINE: Cell<*const Holder> = const { Cell::new(std::ptr::null()) };
}

/// The connection of this thread. (Not kept: the thread may leave it.)
#[inline]
fn mine<T>(f: impl FnOnce(&Holder) -> T) -> Option<T> {
    let p = MINE.try_with(Cell::get).unwrap_or(std::ptr::null());
    // SAFETY: it points into the `Arc` that the `Serving` of this thread holds, which sets it to null before it goes
    unsafe { p.as_ref() }.map(f)
}

impl Holder {
    /// `end`: closes the connection, so that what waits for its client returns.
    pub fn new(end: impl Fn() + Send + Sync + 'static) -> Arc<Holder> {
        Holder::of(end, || false)
    }

    /// `gone`: whether the client has closed the connection (see [`is_over`]).
    pub fn of(end: impl Fn() + Send + Sync + 'static, gone: impl Fn() -> bool + Send + Sync + 'static) -> Arc<Holder> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let h = Arc::new(Holder {
            id: NEXT.fetch_add(1, Relaxed),
            held: AtomicIsize::new(0),
            busy: AtomicBool::new(false),
            kept: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            end: Box::new(end),
            gone: Box::new(gone),
        });
        let mut all = ALL.lock().unwrap_or_else(|p| p.into_inner());
        all.get_or_insert_with(HashMap::new).insert(h.id, Arc::downgrade(&h));
        h
    }

    /// This thread serves the connection from here on, until the end of what is returned.
    pub fn serve(self: Arc<Holder>) -> Serving {
        MINE.set(Arc::as_ptr(&self));
        Serving(self, OfThread::default())
    }

    /// (Never less than nothing: it may free what others took, and would hide what they hold.)
    fn add(&self, n: isize) {
        let before = self.held.load(Relaxed);
        let now = before.saturating_add(n).max(0);
        self.held.store(now, Relaxed);
        HELD.fetch_add(now - before, Relaxed);
    }

    fn end(&self) {
        if !self.ended.swap(true, Relaxed) {
            (self.end)();
        }
    }

    fn may_end(&self) -> bool {
        !self.busy.load(Relaxed) && !self.kept.load(Relaxed) && !self.ended.load(Relaxed)
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        HELD.fetch_sub(*self.held.get_mut(), Relaxed);
        if let Some(all) = ALL.lock().unwrap_or_else(|p| p.into_inner()).as_mut() {
            all.remove(&self.id);
        }
    }
}

/// What is of one thread and cannot be given to another.
type OfThread = std::marker::PhantomData<*const ()>;

/// See [`Holder::serve`]. Its thread has a pointer into it, so it ends there:
///
/// ```compile_fail,E0277
/// let serving = rdb_common::holders::Holder::new(|| {}).serve();
/// rdb_common::thread::spawn(move || drop(serving));
/// ```
pub struct Serving(Arc<Holder>, OfThread);

impl Drop for Serving {
    fn drop(&mut self) {
        MINE.set(std::ptr::null());
        // (the memory is given back by now, and what else has the holder keeps nothing)
        self.0.add(-self.0.held.load(Relaxed));
    }
}

/// For the allocator: the thread took `n` bytes (gave back: less than zero).
#[inline]
pub fn took(n: isize) {
    mine(|h| h.add(n));
}

/// The connection of this thread holds `n` bytes now, beside what every connection has.
#[inline]
pub fn is(n: usize) {
    mine(|h| {
        let more = n as isize - h.held.load(Relaxed);
        if more != 0 {
            h.add(more);
        }
    });
}

/// Whether the connection of this thread may hold `n` bytes: not if memory is `short`, others hold much, and it is more
/// than each could.
#[inline]
pub fn fits(n: usize, short: impl FnOnce() -> bool) -> bool {
    if n <= crate::thread::share() {
        return true;
    }
    let own = mine(|h| h.held.load(Relaxed)).unwrap_or(0);
    HELD.load(Relaxed) - own < FREE as isize || !short()
}

/// The connection of this thread is ended ([`end_largest`]): what waits on it stops.
#[inline]
pub fn is_ended() -> bool {
    mine(|h| h.ended.load(Relaxed)).unwrap_or(false)
}

/// Which connection this thread serves, for [`is_over_at`] on another thread.
pub fn current() -> Option<u64> {
    mine(|h| h.id)
}

/// [`is_over`] of the connection `id`; one that is no more waits for nothing either.
pub fn is_over_at(id: u64) -> bool {
    let all = ALL.lock().unwrap_or_else(|p| p.into_inner());
    let h = all.as_ref().and_then(|a| a.get(&id)).and_then(Weak::upgrade);
    // (its end takes the lock, and so might `gone`)
    drop(all);
    h.is_none_or(|h| h.ended.load(Relaxed) || (h.gone)())
}

/// [`is_ended`], or its client is gone: asks the system, so it is for waits of some length. Without it a client that
/// comes, asks for what takes a minute and leaves, again and again, has all the connections there may be.
pub fn is_over() -> bool {
    mine(|h| h.ended.load(Relaxed) || (h.gone)()).unwrap_or(false)
}

/// The connection of this thread serves another node, and is not ended for want of memory.
pub fn keep() {
    mine(|h| h.kept.store(true, Relaxed));
}

/// While it lives the connection of this thread works: to end it would free nothing, and lose an answer.
pub struct Busy(Option<bool>, OfThread);

#[inline]
pub fn busy() -> Busy {
    Busy(
        mine(|h| {
            let before = h.busy.load(Relaxed);
            h.busy.store(true, Relaxed);
            before
        }),
        OfThread::default(),
    )
}

impl Drop for Busy {
    #[inline]
    fn drop(&mut self) {
        if let Some(before) = self.0 {
            mine(|h| h.busy.store(before, Relaxed));
        }
    }
}

/// The connection of this thread waits while it lives, and may be ended.
pub struct Waits(Option<bool>, OfThread);

/// The connection of this thread begins to wait, with `n` bytes that it holds.
#[inline]
pub fn waits(n: usize) -> Waits {
    is(n);
    Waits(
        mine(|h| {
            let before = h.busy.load(Relaxed);
            h.busy.store(false, Relaxed);
            before
        }),
        OfThread::default(),
    )
}

impl Drop for Waits {
    #[inline]
    fn drop(&mut self) {
        if let Some(before) = self.0 {
            mine(|h| h.busy.store(before, Relaxed));
        }
    }
}

/// Memory is short by `bytes`: ends the connections that hold the most until they held as much together, if all of them
/// hold much. How many.
pub fn end_largest(bytes: usize) -> usize {
    if HELD.load(Relaxed) < FREE as isize {
        return 0;
    }
    let all: Vec<Arc<Holder>> = {
        let all = ALL.lock().unwrap_or_else(|p| p.into_inner());
        all.iter().flat_map(HashMap::values).filter_map(Weak::upgrade).collect()
    };
    // (one read each: they change meanwhile)
    let mut all: Vec<(isize, Arc<Holder>)> = all
        .into_iter()
        .filter(|h| h.may_end())
        .map(|h| (h.held.load(Relaxed), h))
        .filter(|(n, _)| *n >= LITTLE)
        .collect();
    if all.iter().map(|x| x.0).sum::<isize>() < FREE as isize {
        return 0;
    }
    all.sort_unstable_by_key(|(n, _)| std::cmp::Reverse(*n));
    let (mut sum, mut ended) = (0, 0);
    for (n, h) in all {
        if sum >= bytes as isize {
            break;
        }
        h.end();
        sum += n;
        ended += 1;
    }
    ended
}

/// The clients that came while memory is short.
#[derive(Default)]
pub struct Newcomers(VecDeque<Weak<Holder>>);

impl Newcomers {
    /// Whether one more is let in where there are `open` of them. Where memory is `short` it takes the place of the one
    /// that was let in first since; false: all of these work.
    pub fn let_in(&mut self, h: &Arc<Holder>, open: usize, short: impl FnOnce() -> bool) -> bool {
        if open < SOME || !short() {
            self.0.clear();
            return true;
        }
        self.0.retain(|x| x.strong_count() > 0);
        if self.0.len() >= SOME {
            // (one that serves another node is no client)
            self.0.retain(|x| x.upgrade().is_some_and(|h| !h.kept.load(Relaxed)));
        }
        if self.0.len() >= SOME {
            let first = (0..self.0.len()).find_map(|i| Some((i, self.0[i].upgrade().filter(|h| h.may_end())?)));
            let Some((i, first)) = first else { return false };
            first.end();
            self.0.remove(i);
        }
        self.0.push_back(Arc::downgrade(h));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// (the sum is one of the process)
    static ONE: Mutex<()> = Mutex::new(());

    fn holder(ended: &Arc<AtomicUsize>) -> Arc<Holder> {
        let e = ended.clone();
        Holder::new(move || {
            e.fetch_add(1, Relaxed);
        })
    }

    #[test]
    fn those_that_hold_most_are_ended_first() {
        let _one = ONE.lock().unwrap_or_else(|p| p.into_inner());
        let n = Arc::new(AtomicUsize::new(0));
        let all: Vec<_> = (1..=10).map(|_| holder(&n)).collect();
        for (i, h) in all.iter().enumerate() {
            h.add((i as isize) << 20);
        }
        // the largest works, the next one is a node
        all[9].busy.store(true, Relaxed);
        all[8].kept.store(true, Relaxed);
        assert_eq!(end_largest(10 << 20), 2);
        assert!(all[7].ended.load(Relaxed) && all[6].ended.load(Relaxed));
        // the others hold little
        assert_eq!(end_largest(10 << 20), 0);
        assert_eq!(n.load(Relaxed), 2);
        drop(all);
        assert_eq!(HELD.load(Relaxed), 0);
    }

    #[test]
    fn a_thread_holds_what_it_took() {
        let _one = ONE.lock().unwrap_or_else(|p| p.into_inner());
        let n = Arc::new(AtomicUsize::new(0));
        took(1000);
        assert_eq!(HELD.load(Relaxed), 0);
        let (a, b) = (holder(&n), holder(&n));
        b.add(2 * FREE as isize);
        let s = a.clone().serve();
        took(1 << 20);
        assert_eq!(a.held.load(Relaxed), 1 << 20);
        assert!(!fits(1 << 20, || true) && fits(1 << 20, || false) && fits(100, || true));
        is(5);
        assert_eq!(a.held.load(Relaxed), 5);
        {
            let _b = busy();
            {
                let _b = busy();
            }
            assert!(!a.may_end());
        }
        {
            let _b = busy();
            {
                let _w = waits(7);
                assert!(a.may_end() && a.held.load(Relaxed) == 7);
            }
            assert!(!a.may_end());
        }
        // what another took and this one frees is not taken from what others hold
        took(-(1 << 30));
        assert_eq!(HELD.load(Relaxed), 2 * FREE as isize);
        assert!(!fits(1 << 20, || true));
        assert!(a.may_end() && !is_ended());
        a.end();
        assert!(is_ended());
        drop(s);
        assert!(!is_ended());
        assert_eq!(HELD.load(Relaxed), 2 * FREE as isize);
    }

    #[test]
    fn a_newcomer_takes_the_place_of_the_first() {
        let _one = ONE.lock().unwrap_or_else(|p| p.into_inner());
        let n = Arc::new(AtomicUsize::new(0));
        let mut new = Newcomers::default();
        let all: Vec<_> = (0..SOME + 3).map(|_| holder(&n)).collect();
        all[0].busy.store(true, Relaxed);
        for h in &all {
            assert!(new.let_in(h, SOME, || true));
        }
        assert_eq!(n.load(Relaxed), 3);
        assert!(!all[0].ended.load(Relaxed) && all[1].ended.load(Relaxed) && all[3].ended.load(Relaxed));
        assert!(new.let_in(&all[0], SOME, || false) && new.0.is_empty());
    }
}
