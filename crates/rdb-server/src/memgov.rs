//! Memory governor: keeps the process under the memory it may use (the limit of its container, or the RAM).
//!
//! The memory budget (`rdb_common::mem`) counts what the caches and the large structures of a search hold. It
//! does not see the rest: documents being indexed, term maps of segment builds, parsed JSON, aggregation buckets,
//! freed memory the allocator still keeps. In a small container that rest is larger than what is counted, and the
//! kernel kills the process. So the governor works from both ends:
//!
//! * [`Sizes`]: the sizes of the buffers and how many builds and merges run side by side follow the memory limit.
//!   From [`FULL_LIMIT`] on they are the sizes the server is tuned for.
//! * a thread measures what the process really uses (resident anonymous memory and, in a cgroup, what is charged
//!   to it and cannot be reclaimed) against the [`Gov::ceiling`]. Over [`PURGE`] percent freed memory goes back to
//!   the system, over [`EVICT`] the caches shrink and buffers are written out, over [`WAIT`] writers wait
//!   ([`admit_write`]: after 30 s they are refused as Elasticsearch's indexing pressure refuses them), and over
//!   [`REFUSE`] a search that needs more fails with the error of Elasticsearch's parent circuit breaker
//!   ([`check_search`]).
//!
//! Between two measurements the allocator of the program counts what is taken and given back ([`allocated`]), so a
//! request that takes a gigabyte within the 20 ms to the next look is seen as it does so. Before a search is refused
//! by that count the process is measured anew: freed memory that is used again was counted twice. Where a function
//! that returns no error takes the memory, [`tick`] ends the request ([`guarded`]).
//!
//! These looks stand where much memory is expected. What a request makes of its own text (lists of copies, trees of
//! JSON, strings that double) comes from anywhere, so the last word is with the [`Allocator`]: within [`stoppable`]
//! work an allocation that does not fit is refused, and that ends the request with the same error, as an exception of
//! ClickHouse's `operator new` or an error of PostgreSQL's `palloc` does. Every request of a client is such work
//! ([`request`]) until it begins to change what others see ([`commit`], called where indices, the catalog and the state
//! of the cluster are changed), as a transaction of PostgreSQL is until its critical section. Parts of it that change
//! nothing may be stoppable after that too (the next document of a bulk). Critical sections ([`rdb_common::sync`]) and
//! [`acknowledged`] work never are. Code within stoppable work may be left at any allocation: what it has to put back
//! it puts back in a `Drop`.
//!
//! On systems without `/proc` nothing is measured, only the sizes apply.
use crate::error::{EsError, EsResult};
use rdb_common::sync::{Condvar, Mutex, RwLock};
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// The memory limit from which on buffers and parallelism have their full sizes.
pub const FULL_LIMIT: usize = 1400 << 20;
/// Below this the server does not promise to stay within its memory (measured, see docs/memory.md).
pub const REACHABLE_TOTAL: usize = 256 << 20;

/// Percent of the ceiling from which on the governor acts (see the module documentation).
const PURGE: usize = 70;
const EVICT: usize = 76;
const WAIT: usize = 82;
const REFUSE: usize = 92;

/// How long a write waits for memory before it is refused.
const WRITE_WAIT: Duration = Duration::from_secs(30);

/// Buffer sizes and parallelism for a memory limit.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sizes {
    /// indexing buffers of all shards together
    pub pending: usize,
    /// a shard writes its buffer out at this size
    pub flush: usize,
    /// over the budget of the node a shard writes its buffer out from this size on
    pub flush_min: usize,
    /// segment builds at once (`usize::MAX`: as many as the cores allow)
    pub builds: usize,
    /// merges of one shard side by side at most
    pub merges: usize,
    /// shards merged side by side at most
    pub merge_shards: usize,
    /// columns or files of a merge written side by side at most
    pub merge_cols: usize,
    /// pairs a sorter of a value index keeps in memory (16 bytes each, twice)
    pub sort_entries: usize,
    /// postings of a text field kept in memory while its index is built
    pub text_run: usize,
    /// graphs of new segments kept for their first search
    pub fresh_graphs: usize,
    /// documents of a bulk request parsed at once (bytes of their JSON)
    pub bulk_window: usize,
    /// request bodies in memory at once
    pub bodies: usize,
    /// what one merge may hold (an estimate, see `Index::merge_estimate`)
    pub merge_bytes: usize,
}

impl Sizes {
    /// Whether the sizes in force are the full ones.
    pub fn is_full() -> bool {
        sizes().merges == 4
    }

    /// For a memory limit of `limit` bytes in a container (or machine) of `total`.
    pub fn of(limit: usize, total: usize) -> Sizes {
        let full = limit >= FULL_LIMIT;
        let pending = limit / 10;
        let steps = (limit / (350 << 20)).clamp(1, 4);
        let ceiling = ceiling(total);
        Sizes {
            pending,
            flush: (pending / 2).clamp(2 << 20, 48 << 20),
            flush_min: (pending / 16).clamp(256 << 10, 4 << 20),
            builds: if full { usize::MAX } else { steps },
            merges: steps,
            merge_shards: if full { 3 } else { 1 },
            merge_cols: steps,
            sort_entries: (limit / 40).clamp(1 << 20, 32 << 20) / 32,
            text_run: (limit / 10).clamp(4 << 20, 128 << 20),
            fresh_graphs: (limit / 10).min(128 << 20),
            bulk_window: if full { usize::MAX } else { (limit / 100).max(1 << 20) },
            bodies: if full { ceiling / 4 } else { ceiling / 8 },
            merge_bytes: if full { ceiling / 10 * 9 } else { ceiling / 10 * 3 },
        }
    }
}

/// What the process may use of `total` bytes: a tenth, at least 32 MB and at most 1 GB, stays free for the
/// kernel's own memory, the page cache and what is allocated between two measurements.
fn ceiling(total: usize) -> usize {
    total
        .saturating_sub((total / 10).clamp(32 << 20, 1 << 30))
        .max(total / 2)
}

/// The full sizes, in force until [`init`] (as in tests).
static SIZES: RwLock<Sizes> = RwLock::new(Sizes {
    pending: usize::MAX,
    flush: 48 << 20,
    flush_min: 4 << 20,
    builds: usize::MAX,
    merges: 4,
    merge_shards: 3,
    merge_cols: 4,
    sort_entries: 1 << 20,
    text_run: 128 << 20,
    fresh_graphs: 128 << 20,
    bulk_window: usize::MAX,
    bodies: usize::MAX,
    merge_bytes: usize::MAX,
});

/// The sizes in force.
pub fn sizes() -> Sizes {
    *SIZES.read().unwrap_or_else(|p| p.into_inner())
}

/// Bytes the allocator gave out less those given back, without what the threads still hold in [`DELTA`].
static LIVE: AtomicIsize = AtomicIsize::new(0);

/// A thread adds its sum to [`LIVE`] once it is this far from zero: no more than [`DELTA_MAX`], and the less the more
/// threads there are. With ten thousand connections the rest of each would be more memory than there is.
#[inline]
fn share() -> isize {
    rdb_common::thread::share() as isize
}

const DELTA_MAX: isize = 256 << 10;

thread_local! {
    static DELTA: std::cell::Cell<isize> = const { std::cell::Cell::new(0) };
}

/// [`DELTA`] of a thread whose work is done: it is this far from zero with everything, and counts each at once.
const ENDED: isize = isize::MIN / 2;

/// A thread ends: what it has not counted yet would be missing for good, one way or the other. A server that had ten
/// thousand connections would seem to use a gigabyte that it does not have, or to have one that it uses.
fn thread_ends() {
    let _ = DELTA.try_with(|d| LIVE.fetch_add(uncounted(d.replace(ENDED)), Ordering::Relaxed));
}

/// What [`DELTA`] says.
fn uncounted(delta: isize) -> isize {
    if delta == ENDED {
        0
    } else {
        delta
    }
}

/// For the allocator of the program: `n` bytes were taken (given back: less than zero).
#[inline]
pub fn allocated(n: isize) {
    // (a thread that ends may still free memory: that is not counted)
    let _ = DELTA.try_with(|d| {
        let sum = d.get() + n;
        if sum.unsigned_abs() < share() as usize {
            d.set(sum);
        } else if d.get() == ENDED {
            LIVE.fetch_add(n, Ordering::Relaxed);
        } else {
            d.set(0);
            if n < 0 {
                meter(sum);
            }
            LIVE.fetch_add(sum, Ordering::Relaxed);
            rdb_common::holders::took(sum);
        }
    });
}

/// [`allocated`] before `n` bytes are taken, `more` of them in addition to what is given back for them; `false`: they
/// are refused and not counted.
#[inline]
fn admitted(n: usize, more: isize) -> bool {
    if n == 0 {
        // (it gets smaller)
        allocated(more);
        return true;
    }
    let near = DELTA.try_with(|d| {
        let sum = d.get() + more;
        let step = share() as usize;
        let near = n < step && sum.unsigned_abs() < step;
        if near {
            d.set(sum);
        }
        near
    });
    // (a thread that ends counts no more)
    if near.unwrap_or(true) {
        return true;
    }
    loop {
        if must_stop(n) {
            return false;
        }
        match claim(n, more) {
            Claim::Free => break,
            Claim::Taken => {
                meter(more);
                return true;
            }
            // (another thread was faster: look, and wait, again. The waits have an end)
            Claim::Gone => {}
        }
    }
    if STOPPABLE.get() && rdb_common::sync::is_firm() {
        // (it is only put off: the first allocation after the critical section is looked at)
        let _ = DELTA.try_with(|d| {
            let most = share() - 1;
            let sum = uncounted(d.get()) + more - most;
            LIVE.fetch_add(sum, Ordering::Relaxed);
            rdb_common::holders::took(sum);
            d.set(most);
        });
        meter(more);
        return true;
    }
    meter(DELTA.try_with(|d| uncounted(d.get())).unwrap_or(0) + more);
    allocated(more);
    true
}

/// What became of the room that [`must_stop`] found.
enum Claim {
    /// nobody has to ask for room here
    Free,
    /// it is counted
    Taken,
    /// somebody else has it
    Gone,
}

/// Counts what [`must_stop`] has found room for, in one step with a last look: of many threads that ask at the same
/// time each would find the same room.
fn claim(n: usize, more: isize) -> Claim {
    let c = GOV.ceiling();
    if c == 0 || !STOPPABLE.get() || !HOOKED.load(Ordering::Relaxed) || !may_end() {
        return Claim::Free;
    }
    let Ok(d) = DELTA.try_with(std::cell::Cell::get) else {
        return Claim::Free;
    };
    let sum = uncounted(d) + more;
    let fits = |live: isize| GOV.used_with(live).saturating_add(n) <= c / 100 * REFUSE;
    let mut live = LIVE.load(Ordering::Relaxed);
    loop {
        if !fits(live) {
            return Claim::Gone;
        }
        match LIVE.compare_exchange_weak(live, live + sum, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(now) => live = now,
        }
    }
    if d != ENDED {
        let _ = DELTA.try_with(|d| d.set(0));
        rdb_common::holders::took(sum);
    }
    Claim::Taken
}

/// See [`watch_unstoppable`].
static WATCH: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// Bytes the thread took since it could last be ended.
    static TAKEN: std::cell::Cell<isize> = const { std::cell::Cell::new(0) };
}

/// For tests: work that cannot be ended and takes more than `most` bytes is told on the standard error output, with
/// where it is ([`UNSTOPPABLE`]). A request that is refused nowhere is one that may end the server.
pub fn watch_unstoppable(most: usize) {
    WATCH.store(most, Ordering::Relaxed);
}

/// Whether [`watch_unstoppable`] is on.
pub fn is_watched() -> bool {
    WATCH.load(Ordering::Relaxed) != 0
}

/// What the report of [`watch_unstoppable`] begins with.
pub const UNSTOPPABLE: &str = "UNSTOPPABLE";

/// `n` more bytes are taken by a thread, those before counted in pieces of [`DELTA_MAX`].
#[inline]
fn meter(n: isize) {
    if WATCH.load(Ordering::Relaxed) != 0 {
        metered(n);
    }
}

#[cold]
fn metered(n: isize) {
    if INNER.get() {
        return;
    }
    if STOPPABLE.get() && may_end() {
        TAKEN.set(TAKEN.get().min(0));
        return;
    }
    // (accepted data, and segments built of it: what a document may become is limited where it comes in; what the
    // masters have decided: a command is refused before it is proposed; and the client of the tests)
    if must() {
        return;
    }
    // (less than zero: what there is room for already, see `granted`)
    let had = TAKEN.get();
    let sum = (had + n).max(had.min(0));
    TAKEN.set(sum);
    if sum > WATCH.load(Ordering::Relaxed) as isize {
        // (once for each place it is passed at; the report allocates too)
        TAKEN.set(isize::MIN / 2);
        let known = std::thread::current().name().is_some_and(|n| {
            ["build-", "raft", "state-sync", "no_request"]
                .iter()
                .any(|p| n.starts_with(p))
        });
        if known {
            TAKEN.set(0);
            return;
        }
        let soon = STOPPABLE.get();
        with_stop(false, || {
            eprintln!(
                "{UNSTOPPABLE} {} bytes on `{}`{}{}{}\n{}",
                sum,
                std::thread::current().name().unwrap_or(""),
                if must() { ", acknowledged" } else { "" },
                if soon { ", stoppable" } else { "" },
                if rdb_common::sync::is_firm() { ", firm" } else { "" },
                std::backtrace::Backtrace::force_capture()
            )
        });
        TAKEN.set(0);
    }
}

/// There is no memory at all, or none for work that must not be ended: the process ends, and says where. That takes
/// memory, too, and locks: if there is none for it either it ends without, instead of waiting for itself.
#[cold]
fn last_words() {
    static SAID: AtomicBool = AtomicBool::new(false);
    thread_local! {
        static SAYS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    if SAYS.get() {
        std::process::abort();
    }
    if SAID.swap(true, Ordering::Relaxed) {
        // (another thread has begun)
        std::thread::sleep(Duration::from_secs(5));
        std::process::abort();
    }
    SAYS.set(true);
}

/// The next of the parts of a request that each have a limit: what the ones before it made is counted elsewhere.
pub fn next_part() {
    TAKEN.set(TAKEN.get().min(0));
}

/// The longest document that can be written out again once it is accepted, in bytes: it is there as it came, in a block
/// and compressed, and beside it what its fields are.
pub fn longest_doc() -> usize {
    match GOV.ceiling() {
        0 => usize::MAX,
        c => c / 100 * REFUSE / 5,
    }
}

/// Room for `bytes` was found: they are not told of when they are taken.
pub fn granted(bytes: usize) {
    if WATCH.load(Ordering::Relaxed) != 0 {
        TAKEN.set(TAKEN.get() - bytes as isize);
    }
}

thread_local! {
    /// Whether a [`command`] runs.
    static IN_COMMAND: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// See [`inner`].
    static INNER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// See [`stoppable`].
    static STOPPABLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// What the [`request`] of the thread has asked for with [`reserve`].
    static ASKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// What the requests around this one have asked for: a command of a script, or a step of a command, that finds room
    /// must not find that.
    static HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// See [`request`].
    static PHASE: std::cell::Cell<Phase> = const { std::cell::Cell::new(Phase::None) };
    /// how often a [`request`] of the thread came to a [`commit`]
    static COMMITS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// See [`note_change`].
    static NOTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// An allocation of the thread was refused just now.
    static REFUSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether an allocation that fails ends only the request (see [`end_requests`]).
static HOOKED: AtomicBool = AtomicBool::new(false);

/// From now on a refused allocation ends the request that asked for it, where the program has an [`Allocator`] and is
/// built with the permission `rdb-alloc` needs; otherwise the log says that a request may end the server.
pub fn end_requests() {
    let hooked = rdb_alloc::on_failure(|| {
        if !REFUSED.get() {
            last_words();
        }
        // (what the error itself takes is not refused: that would end in here again)
        let e = with_stop(false, || {
            let refused = REFUSED.replace(false);
            if !refused {
                // (the process ends: say where, and do not panic where nobody reads it)
                let _ = writeln!(
                    std::io::stderr(),
                    "{} bytes in use of {}, within a part of a request that cannot be ended{}{}\n{}",
                    GOV.used(),
                    GOV.ceiling(),
                    if must() { ", acknowledged" } else { "" },
                    if rdb_common::sync::is_firm() { ", firm" } else { "" },
                    std::backtrace::Backtrace::force_capture()
                );
            }
            refused.then(|| GOV.search_error("<request>"))
        });
        if let Some(e) = e {
            raise(e);
        }
    });
    rdb_common::thread::at_end(thread_ends);
    // (an allocation this large is counted at once)
    let probe = std::hint::black_box(vec![1u8; 2 * DELTA_MAX as usize]);
    let ours = LIVE.load(Ordering::Relaxed) != 0;
    drop(probe);
    let missing = match (ours, hooked) {
        (true, true) => None,
        (false, _) => Some("the global allocator of the program is not a rdb_server::Allocator"),
        (_, false) => Some("built without RUSTC_BOOTSTRAP=rdb_alloc (see .cargo/config.toml)"),
    };
    if let Some(why) = missing {
        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn,
            "a request that takes more memory than there is may end the server"; reason = why);
    }
    HOOKED.store(hooked, Ordering::Relaxed);
}

/// Whether an allocation of `n` bytes that would be made now has to be refused.
#[cold]
fn must_stop(n: usize) -> bool {
    if !STOPPABLE.get() || !HOOKED.load(Ordering::Relaxed) || !may_end() {
        return false;
    }
    // (looking takes a little memory, too)
    STOPPABLE.set(false);
    // (what follows the commit has its room: a copy made before it must not use that up)
    let kept = if PHASE.get() == Phase::Open { ASKED.get() } else { 0 };
    let fits = has_room(n.saturating_add(kept).saturating_add(HELD.get()));
    STOPPABLE.set(true);
    REFUSED.set(!fits);
    !fits
}

/// Whether an error may be sent up from here ([`raise`]).
#[inline]
pub(crate) fn may_raise() -> bool {
    STOPPABLE.get() && may_end()
}

/// Whether the work of this thread may be ended where it is, if it is stoppable.
#[inline]
fn may_end() -> bool {
    // (an unwinding out of a `Drop` that runs in another one ends the process)
    !must() && !rdb_common::sync::is_firm() && !std::thread::panicking()
}

/// Runs work that may be ended at any allocation (see the module documentation); the error arrives at [`guarded`].
#[track_caller]
pub fn stoppable<T>(f: impl FnOnce() -> T) -> T {
    not_firm("stoppable");
    with_stop(true, f)
}

/// Stoppable work under a lock of this project ([`rdb_common::sync`]) is not stoppable: nothing is refused there, and
/// what takes much ends the server. Tests and debug builds end where such work begins.
#[inline]
#[track_caller]
fn not_firm(what: &str) {
    if (cfg!(debug_assertions) || is_watched()) && rdb_common::sync::is_firm() && !must() && !std::thread::panicking() {
        panic!("{what} work begins in a critical section, where nothing can be refused");
    }
}

/// Runs work that must not be ended within [`stoppable`] work.
pub fn unstoppable<T>(f: impl FnOnce() -> T) -> T {
    with_stop(false, f)
}

/// Whether the thread works on a request, and how far that is.
#[derive(Clone, Copy, PartialEq)]
enum Phase {
    None,
    /// a thread of a pool that runs nothing but reading work (see [`always_stoppable`])
    Reads,
    /// it has changed nothing yet
    Open,
    Changed,
}

/// Runs a request: it may be ended at any allocation until it calls [`commit`]. The error arrives at [`guarded`].
#[track_caller]
pub fn request<T>(f: impl FnOnce() -> T) -> T {
    not_firm("the request's");
    struct Back {
        phase: Phase,
        stoppable: bool,
        asked: usize,
        held: usize,
        taken: isize,
        inner: bool,
    }
    impl Drop for Back {
        fn drop(&mut self) {
            INNER.set(self.inner);
            let changed = has_changed();
            PHASE.set(self.phase);
            ASKED.set(self.asked);
            HELD.set(self.held);
            // (what the one around it has room for it still has, but for what this one took of it)
            TAKEN.set(match self.phase {
                Phase::None => 0,
                _ => TAKEN.get().max(self.taken),
            });
            STOPPABLE.set(self.stoppable);
            // (a request within another one: what it changed, that one has changed)
            if changed && matches!(self.phase, Phase::Open | Phase::Changed) {
                commit();
            }
        }
    }
    let (asked, held) = (ASKED.replace(0), HELD.get());
    HELD.set(held.saturating_add(asked));
    let _back = Back {
        phase: PHASE.replace(Phase::Open),
        stoppable: STOPPABLE.replace(true),
        asked,
        held,
        taken: TAKEN.get(),
        inner: INNER.replace(false),
    };
    TAKEN.set(match _back.phase {
        Phase::None => 0,
        _ => _back.taken.min(0),
    });
    // (those of the request before)
    WAITS.set(None);
    VAIN.set(None);
    NOTED.set(false);
    f()
}

/// How many bytes more fit now. (No limit is known before the governor is set.)
pub fn left() -> usize {
    match GOV.ceiling() {
        0 => usize::MAX,
        c => (c / 100 * REFUSE).saturating_sub(GOV.used()),
    }
}

/// Whether memory is so short that a connection may hold no more than it needs to go on.
pub fn is_short() -> bool {
    left() < 1 << 20
}

/// What a client is told that would hold too much beside the others.
pub fn too_much_held(bytes: usize) -> EsError {
    GOV.write_error(bytes)
}

/// Whether `bytes` more fit, for work that has a cheaper way.
pub fn fits(bytes: usize) -> bool {
    with_stop(false, || has_room(bytes))
}

/// Before the [`commit`] of a [`request`]: what follows it will take about `bytes`, and could not be refused then. The
/// request ends here if there is no room for them.
pub fn reserve(bytes: usize) {
    if PHASE.get() != Phase::Open || !may_raise() {
        return;
    }
    // (what was asked for before is not taken yet)
    let all = ASKED.get().saturating_add(bytes);
    if let Err(e) = with_stop(false, || check_room(all.saturating_add(HELD.get()), "request")) {
        raise(e);
    }
    ASKED.set(all);
    granted(bytes);
}

/// `bytes` of what was [`reserve`]d are taken now, before the [`commit`].
pub fn unreserve(bytes: usize) {
    ASKED.set(ASKED.get().saturating_sub(bytes));
}

/// The [`request`] of this thread begins to change what others see: from here on it is not ended half way, but for parts
/// that are [`stoppable`] on their own. Everything that changes an index, the catalog or the state of the cluster calls
/// it first.
#[inline]
pub fn commit() {
    match PHASE.get() {
        Phase::Reads => return,
        Phase::None => {}
        Phase::Open | Phase::Changed => {
            PHASE.set(Phase::Changed);
            COMMITS.set(COMMITS.get().wrapping_add(1));
        }
    }
    // (outside of a request: until the end of the [`stoppable`] part this is in)
    STOPPABLE.set(false);
}

/// Runs a step that changes something within a larger piece of work, which goes on as it was before: what follows may
/// be ended again. Who calls it takes care that the change is told, whatever becomes of the rest.
pub fn apart<T>(f: impl FnOnce() -> T) -> T {
    struct Back(Phase, bool, u32);
    impl Drop for Back {
        fn drop(&mut self) {
            PHASE.set(self.0);
            STOPPABLE.set(self.1);
            COMMITS.set(self.2);
        }
    }
    let _back = Back(PHASE.replace(Phase::None), STOPPABLE.get(), COMMITS.get());
    f()
}

/// Runs a change that is only made where things are as they were seen; `false`: they are not, and nothing was changed.
/// The request then tries again, and may be ended as before.
pub fn if_unchanged(f: impl FnOnce() -> EsResult<bool>) -> EsResult<bool> {
    let r = apart(f);
    if !matches!(r, Ok(false)) {
        commit();
    }
    r
}

/// Runs a short last step of a long job, one that must not be left half way, and then the job goes on as before: it may
/// be ended again. A job that takes long (a snapshot, a restore) is made of work that may be ended anywhere, because
/// what it has done so far is taken back when it is dropped, and of such steps.
pub fn step<T>(f: impl FnOnce() -> T) -> T {
    apart(|| {
        commit();
        with_stop(false, f)
    })
}

/// Runs a job on a thread of its own: like a [`request`], and its error is here.
pub fn job<T>(f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
    guarded(|| request(f))
}

/// Whether the request of this thread has begun to change something ([`commit`], [`note_change`]).
pub fn has_changed() -> bool {
    PHASE.get() == Phase::Changed || NOTED.get()
}

/// The request has changed something in a step [`apart`]: it can still be ended, but its answer has to say so.
pub fn note_change() {
    NOTED.set(true);
}

/// Runs a command of the kv module as a [`request`]; why it was ended, if it was. One that takes little never is, however
/// short memory is: the keys can be read, and removed.
pub fn command(f: &mut dyn FnMut()) -> Option<String> {
    let _ = DELTA.try_with(|d| {
        // (what the thread took before this one is counted before it)
        if d.get() > share() / 2 {
            LIVE.fetch_add(d.replace(0), Ordering::Relaxed);
        }
    });
    // (the command runs in no other: a script or a transaction is one, too)
    struct Outermost(bool, bool);
    impl Drop for Outermost {
        fn drop(&mut self) {
            IN_COMMAND.set(!self.0);
            INNER.set(self.1);
        }
    }
    let outermost = Outermost(!IN_COMMAND.replace(true), INNER.replace(false));
    let before = TAKEN.get();
    let mut left = 0;
    let vain = VAIN.get();
    let done = guarded(|| {
        request(|| {
            VAIN.set(vain);
            // (a script or a transaction runs many, with the keys locked: each does not wait anew. See `begin`)
            WAITS.set(WAITED.get());
            f();
            left = TAKEN.get();
        });
        Ok(())
    });
    // (the journal and the replicas get what it did after this: a part of what it takes. Of a script they get what all
    // its commands did: the last one that asked asked for that, too)
    if outermost.0 {
        TAKEN.set(if outermost.1 && left >= 0 { before + left } else { left });
    }
    done.err().map(|e| e.reason)
}

/// Whether there is room for `bytes` that work outside of a [`command`], or around one, takes now; why there is not. What
/// it has room for already stays.
pub fn asks(bytes: usize) -> Option<String> {
    let before = TAKEN.get();
    let no = command(&mut || reserve(bytes));
    TAKEN.set(before);
    if no.is_none() {
        granted(bytes);
    }
    no
}

/// Runs an interpreter: what it takes has a limit of its own and is not told of ([`watch_unstoppable`]), but for what the
/// commands it calls take.
pub fn inner<T>(f: impl FnOnce() -> T) -> T {
    struct Back(bool);
    impl Drop for Back {
        fn drop(&mut self) {
            INNER.set(self.0);
        }
    }
    let _back = Back(INNER.replace(true));
    f()
}

/// `new` bytes are taken from another allocator than that of the program, for `old` that were taken there before. False:
/// they are refused.
pub fn takes(new: usize, old: usize) -> bool {
    let grows = if new > old { new } else { 0 };
    let fits = admitted(grows, new as isize - old as isize);
    REFUSED.set(false); // (the answer tells it, and no allocation has failed)
    fits
}

fn with_stop<T>(on: bool, f: impl FnOnce() -> T) -> T {
    struct Back(bool, u32);
    impl Drop for Back {
        fn drop(&mut self) {
            // (a part that has begun to change things leaves a request that must not be ended; one that has changed
            // nothing itself leaves what is around it as it was, also after a change before that)
            STOPPABLE.set(self.0 && COMMITS.get() == self.1);
        }
    }
    let _back = Back(STOPPABLE.replace(on), COMMITS.get());
    f()
}

/// For the threads of a pool that runs nothing but stoppable work.
pub fn always_stoppable() {
    PHASE.set(Phase::Reads);
    STOPPABLE.set(true);
}

/// Whether this thread is within [`stoppable`] work.
pub fn is_stoppable() -> bool {
    STOPPABLE.get()
}

/// Work for another thread that is as [`stoppable`] there as it is here.
pub fn along<T>(f: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let on = STOPPABLE.get();
    move || along_as(on, f)
}

/// [`along`] on the thread itself; `stoppable`: whether the one it works for is.
#[track_caller]
pub fn along_as<T>(stoppable: bool, f: impl FnOnce() -> T) -> T {
    if stoppable {
        not_firm("stoppable");
    }
    with_stop(stoppable, f)
}

/// The allocator of the program around `A`: counts for the governor what it gives out and refuses what a
/// [`stoppable`] request must not have.
pub struct Allocator<A>(pub A);

// SAFETY: every call goes on to the allocator inside as it is or fails; counting takes no memory, and looking at the
// memory asks this allocator again only outside of stoppable work, which ends the recursion
unsafe impl<A: std::alloc::GlobalAlloc> std::alloc::GlobalAlloc for Allocator<A> {
    #[inline]
    unsafe fn alloc(&self, l: std::alloc::Layout) -> *mut u8 {
        if !admitted(l.size(), l.size() as isize) {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller's contract
        unsafe { self.0.alloc(l) }
    }
    #[inline]
    unsafe fn alloc_zeroed(&self, l: std::alloc::Layout) -> *mut u8 {
        if !admitted(l.size(), l.size() as isize) {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller's contract
        unsafe { self.0.alloc_zeroed(l) }
    }
    #[inline]
    unsafe fn dealloc(&self, p: *mut u8, l: std::alloc::Layout) {
        allocated(-(l.size() as isize));
        // SAFETY: the caller's contract
        unsafe { self.0.dealloc(p, l) }
    }
    #[inline]
    unsafe fn realloc(&self, p: *mut u8, l: std::alloc::Layout, size: usize) -> *mut u8 {
        // (what grows is copied: both are there meanwhile)
        let new = if size > l.size() { size } else { 0 };
        if !admitted(new, size as isize - l.size() as isize) {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller's contract
        unsafe { self.0.realloc(p, l, size) }
    }
}

/// The measured memory against its ceiling, and who waits for it.
pub struct Gov {
    /// 0: nothing is measured, nobody waits
    ceiling: AtomicUsize,
    used: AtomicUsize,
    /// [`LIVE`] when `used` was measured
    base: AtomicIsize,
    /// request bodies in memory
    bodies: Mutex<usize>,
    /// who waits for room for one
    line: crate::util::Line,
    cv: Condvar,
    /// writes refused, searches refused, caches evicted under pressure
    pub refused_writes: AtomicU64,
    pub refused_searches: AtomicU64,
    pub evictions: AtomicU64,
}

pub static GOV: Gov = Gov::new();

impl Gov {
    const fn new() -> Gov {
        Gov {
            ceiling: AtomicUsize::new(0),
            used: AtomicUsize::new(0),
            base: AtomicIsize::new(0),
            bodies: Mutex::new(0),
            line: crate::util::Line::new(),
            cv: Condvar::new(),
            refused_writes: AtomicU64::new(0),
            refused_searches: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    pub fn ceiling(&self) -> usize {
        self.ceiling.load(Ordering::Relaxed)
    }

    /// Memory in use at the last measurement and what was allocated since.
    pub fn used(&self) -> usize {
        self.used_with(LIVE.load(Ordering::Relaxed))
    }

    /// [`Gov::used`] with `live` for [`LIVE`]. Never less than what was given out: a page counts for the system once it
    /// is written to, and a measurement between that and the allocation does not see it. Sixty answers of 20 MB that
    /// are about to be filled would be forgotten by it, and as many more let in.
    fn used_with(&self, live: isize) -> usize {
        let since = live - self.base.load(Ordering::Relaxed);
        let measured = self.used.load(Ordering::Relaxed);
        measured.saturating_add(since.max(0) as usize).max(live.max(0) as usize)
    }

    /// Whether writes wait for memory now.
    pub fn writes_wait(&self) -> bool {
        self.over(WAIT)
    }

    /// Whether a search has to end: over [`REFUSE`], also by a measurement made now.
    #[inline]
    fn short(&self) -> bool {
        self.over(REFUSE) && !must() && self.looked()
    }

    #[cold]
    fn looked(&self) -> bool {
        static LOOK: Mutex<Option<Option<Probe>>> = Mutex::new(None);
        let c = self.ceiling();
        // (over by the last measurement alone, which is some milliseconds old)
        if self.used.load(Ordering::Relaxed) > c / 100 * REFUSE {
            return true;
        }
        let mut look = LOOK.lock().unwrap_or_else(|p| p.into_inner());
        // another thread may have measured while this one waited
        if self.over(REFUSE) {
            if let Some(p) = look.get_or_insert_with(Probe::new) {
                let live = LIVE.load(Ordering::Relaxed);
                self.measured(p.used(), live);
            }
        }
        self.over(REFUSE)
    }

    /// Whether more than `percent` of the ceiling is in use.
    #[inline]
    fn over(&self, percent: usize) -> bool {
        let c = self.ceiling();
        c != 0 && self.used() > c / 100 * percent
    }

    /// `live`: [`LIVE`] as it was before the measurement began.
    fn measured(&self, used: usize, live: isize) {
        self.base.store(live, Ordering::Relaxed);
        self.used.store(used, Ordering::Relaxed);
        if !self.over(WAIT) {
            self.cv.notify_all();
        }
    }

    /// Waits while memory is short, at most `limit`; `false`: it still is.
    fn wait(&self, limit: Duration) -> bool {
        if !self.over(WAIT) {
            return true;
        }
        let end = Instant::now() + limit;
        let mut g = self.bodies.lock().unwrap_or_else(|p| p.into_inner());
        while self.over(WAIT) {
            let now = Instant::now();
            if now >= end || rdb_common::holders::is_over() {
                return false;
            }
            // (short waits: a measurement may come between the check and the wait)
            g = self
                .cv
                .wait_timeout(g, (end - now).min(Duration::from_millis(50)))
                .map(|r| r.0)
                .unwrap_or_else(|p| p.into_inner().0);
        }
        true
    }

    fn write_error(&self, bytes: usize) -> EsError {
        self.refused_writes.fetch_add(1, Ordering::Relaxed);
        EsError::new(
            429,
            "es_rejected_execution_exception",
            format!(
                "rejected execution of coordinating operation [memory_in_use={}, coordinating_operation_bytes={bytes}, max_memory={}]",
                self.used(),
                self.ceiling() / 100 * WAIT
            ),
        )
    }

    fn search_error(&self, what: &str) -> EsError {
        self.refused_searches.fetch_add(1, Ordering::Relaxed);
        crate::qmem::parent_error(what, self.used(), self.ceiling() / 100 * REFUSE)
    }

    /// Takes room for a request body of `bytes`, waiting up to `limit` for it. A body larger than all the room
    /// there is gets in when there is no other.
    fn body(&'static self, bytes: usize, room: usize, limit: Duration) -> Option<BodyRoom> {
        let end = Instant::now() + limit;
        let mut waits = false;
        let place = self.line.place();
        let mut g = self.bodies.lock().unwrap_or_else(|p| p.into_inner());
        // (whose turn it is counts in an empty room, too: whoever is woken first would have it again and again)
        while self.over(WAIT) || !place.may_pass() || (*g > 0 && g.saturating_add(bytes) > room) {
            place.waits();
            let now = Instant::now();
            // (one that was ended for the memory it holds gives it back now, and one whose client is gone)
            if now >= end || rdb_common::holders::is_over() {
                return None;
            }
            if !waits {
                // (as before every wait of a connection)
                waits = true;
                drop(g);
                rdb_common::thread::shed_stack(crate::http::WAITS_WITH);
                g = self.bodies.lock().unwrap_or_else(|p| p.into_inner());
                continue;
            }
            g = self
                .cv
                .wait_timeout(g, (end - now).min(Duration::from_millis(50)))
                .map(|r| r.0)
                .unwrap_or_else(|p| p.into_inner().0);
        }
        *g += bytes;
        Some(BodyRoom { gov: self, bytes })
    }
}

/// Room taken for a request body; given back when the request is answered.
pub struct BodyRoom {
    gov: &'static Gov,
    bytes: usize,
}

impl Drop for BodyRoom {
    fn drop(&mut self) {
        let mut g = self.gov.bodies.lock().unwrap_or_else(|p| p.into_inner());
        *g = g.saturating_sub(self.bytes);
        drop(g);
        self.gov.cv.notify_all();
    }
}

/// How many of `cols` columns are merged side by side, where each holds a number for each of the `rows` of the sources at
/// most.
pub fn cols_at_once(cols: usize, rows: usize) -> usize {
    let s = sizes();
    let most = if Sizes::is_full() { cols } else { s.merge_cols };
    (s.merge_bytes / (4 * rows).max(1)).clamp(1, most.max(1))
}

/// Request bodies below this size are not counted.
pub const BODY_COUNTED: usize = 256 << 10;

/// Room for a request body of `bytes` (see [`Sizes::bodies`]); an error after 30 s without any.
pub fn admit_body(bytes: usize) -> EsResult<Option<BodyRoom>> {
    if bytes < BODY_COUNTED {
        return Ok(None);
    }
    match GOV.body(bytes, sizes().bodies, WRITE_WAIT) {
        Some(b) => Ok(Some(b)),
        None => Err(GOV.write_error(bytes)),
    }
}

/// Before a write of `bytes` is parsed and buffered: waits while memory is short; 429 after 30 s.
pub fn admit_write(bytes: usize) -> EsResult<()> {
    if GOV.wait(WRITE_WAIT) {
        Ok(())
    } else {
        Err(GOV.write_error(bytes))
    }
}

/// Before a step of background work that takes memory (a build, the columns of a merge): waits a while for
/// memory. It then goes on in any case: buffers only become free by being written out.
pub fn settle() {
    GOV.wait(Duration::from_secs(5));
}

/// [`settle`] between the parts of a request, which has memory itself: where none comes free its other parts are refused.
/// (To go on, waiting before each, would keep what it has for minutes, and all others from theirs: one that has waited
/// in vain asks with no `patience`.)
pub fn settled(bytes: usize, patience: Duration) -> EsResult<()> {
    if must() || GOV.wait(patience) {
        Ok(())
    } else {
        Err(GOV.write_error(bytes))
    }
}

thread_local! {
    static ACKNOWLEDGED: std::cell::Cell<Kept> = const { std::cell::Cell::new(Kept::New) };
}

/// Work on writes that were acknowledged before, such as the replay of a journal: an error would lose them, so no
/// check of this module ends it (on this thread), as in the critical sections of PostgreSQL. It takes no more than
/// the request did that brought the write.
pub fn acknowledged<T>(f: impl FnOnce() -> T) -> T {
    kept(Kept::Must, f)
}

/// Runs work on what was accepted elsewhere: no limit applies to it, but where there is no memory it may be refused,
/// because who sent it knows what to do then (the primary copy gives up a replica, which is made anew).
pub fn accepted<T>(f: impl FnOnce() -> T) -> T {
    kept(ACKNOWLEDGED.get().max(Kept::Whole), f)
}

fn kept<T>(how: Kept, f: impl FnOnce() -> T) -> T {
    struct Back(Kept);
    impl Drop for Back {
        fn drop(&mut self) {
            ACKNOWLEDGED.set(self.0);
        }
    }
    let _back = Back(ACKNOWLEDGED.replace(how));
    f()
}

/// How the data that the thread works on is to be taken.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kept {
    /// as what a client sends
    New,
    /// see [`accepted`]
    Whole,
    /// see [`acknowledged`]
    Must,
}

/// Whether the thread is within [`acknowledged`] or [`accepted`]: the limits for new data do not apply.
pub fn is_acknowledged() -> bool {
    ACKNOWLEDGED.get() != Kept::New
}

/// Whether the thread is within [`acknowledged`]: nothing is refused.
pub fn must() -> bool {
    ACKNOWLEDGED.get() == Kept::Must
}

/// At the steps of a search that take memory as they go (buckets, decoded columns): an error like the one of
/// Elasticsearch's parent circuit breaker once the process is close to its ceiling.
#[inline]
pub fn check_search(what: &str) -> EsResult<()> {
    if GOV.short() && !must() {
        return Err(GOV.search_error(what));
    }
    Ok(())
}

/// An error on its way up through functions that return none.
struct Raised(EsError);

/// [`check_search`] where no error can be returned: the request ends here ([`guarded`]).
#[inline]
pub fn tick(what: &str) {
    if GOV.short() && may_raise() {
        raise(GOV.search_error(what));
    }
}

/// [`tick`] before `bytes` are taken at once.
#[inline]
pub fn take(bytes: usize, what: &str) {
    let c = GOV.ceiling();
    if c != 0 && GOV.used().saturating_add(bytes) > c / 100 * REFUSE && may_raise() {
        if let Err(e) = check_room(bytes, what) {
            raise(e);
        }
        // (only what was asked for: work that cannot be refused takes what it takes)
    }
}

/// What is made once and stays (a dictionary): [`take`] for the about `bytes` of it before the first use, and where it is
/// made nothing is refused.
pub fn once<T>(it: &'static rdb_common::sync::LazyLock<T>, there: &AtomicBool, bytes: usize, what: &str) -> &'static T {
    if !there.load(Ordering::Relaxed) {
        take(bytes, what);
        granted(bytes);
        let _ = &**it;
        there.store(true, Ordering::Relaxed);
    }
    it
}

thread_local! {
    /// What the thread made in small pieces since the memory was looked at (see [`made`]).
    static MADE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// [`take`] for the many small things of a list that may get long: the memory is looked at once a megabyte of them
/// was counted. It stands where the thing is made, with its size: a count of things says little when their size comes
/// from the request.
#[inline]
pub fn made(bytes: usize, what: &str) {
    const LOOK: usize = 1 << 20;
    let n = MADE.get().saturating_add(bytes);
    MADE.set(if n < LOOK { n } else { 0 });
    if n >= LOOK {
        take(bytes, what);
    }
}

/// [`made`] where the error is returned.
#[inline]
pub fn try_made(bytes: usize, what: &str) -> EsResult<()> {
    const LOOK: usize = 1 << 20;
    let n = MADE.get().saturating_add(bytes);
    MADE.set(if n < LOOK { n } else { 0 });
    if n < LOOK {
        return Ok(());
    }
    check_room(bytes, what)
}

/// Before `n` more items go into a list. A full list is copied into one of twice its size and both are there
/// meanwhile, so a list of 300 MB asks for 600 MB more at one item: too much for a look at each megabyte.
pub fn check_growth<T>(list: &Vec<T>, n: usize, what: &str) -> EsResult<()> {
    let need = list.len() + n;
    if need <= list.capacity() {
        return Ok(());
    }
    let bytes = need.max(2 * list.capacity()).saturating_mul(std::mem::size_of::<T>());
    if bytes < 1 << 20 {
        return Ok(());
    }
    check_room(bytes, what)
}

/// [`check_growth`] where no error can be returned.
#[inline]
pub fn grow<T>(list: &Vec<T>, n: usize, what: &str) {
    if list.len() + n > list.capacity() && may_raise() {
        if let Err(e) = check_growth(list, n, what) {
            raise(e);
        }
    }
}

/// Ends the request with `e` from a function that returns no error.
#[cold]
pub fn raise(e: EsError) -> ! {
    // (nothing is refused on the way out, see `may_end`, and this box must not be either)
    let e = with_stop(false, || Box::new(Raised(e)));
    // (what comes next is other work)
    WAITS.set(None);
    std::panic::resume_unwind(e)
}

/// What ends a search whose client is gone ([`crate::util::in_time`]).
pub const CANCELLED: &str = "task_cancelled_exception";

thread_local! {
    /// The [`guarded`] parts this thread is in, one within another.
    static GUARDS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Runs a request or a part of it: what [`raise`] sent up is its error. (That nobody waits for the request any more is one
/// of the whole: a part, as the script of one row, does not keep it.)
#[track_caller]
pub fn guarded<T>(f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
    not_firm("guarded");
    struct Back(u32);
    impl Drop for Back {
        fn drop(&mut self) {
            GUARDS.set(self.0);
        }
    }
    let back = Back(GUARDS.replace(GUARDS.get() + 1));
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    drop(back);
    match r {
        Ok(r) => r,
        Err(p) => match raised(p) {
            Ok(e) if GUARDS.get() > 0 && e.typ == CANCELLED && may_raise() => raise(e),
            Ok(e) => Err(e),
            Err(p) => std::panic::resume_unwind(p),
        },
    }
}

/// [`guarded`], of what may be cancelled by itself: the request it is a part of goes on.
pub fn cancellable<T>(f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
    struct Back(u32);
    impl Drop for Back {
        fn drop(&mut self) {
            GUARDS.set(self.0);
        }
    }
    let _back = Back(GUARDS.replace(0));
    guarded(f)
}

/// The error [`raise`] sent up, or the payload of another panic.
pub fn raised(p: Box<dyn std::any::Any + Send>) -> Result<EsError, Box<dyn std::any::Any + Send>> {
    p.downcast::<Raised>().map(|r| r.0)
}

/// Before `bytes` are allocated at once for a search (a decoded column): an error when they do not fit under
/// the ceiling.
pub fn check_room(bytes: usize, what: &str) -> EsResult<()> {
    if must() || has_room(bytes) {
        return Ok(());
    }
    // (the work that asked ends)
    WAITS.set(None);
    GOV.refused_searches.fetch_add(1, Ordering::Relaxed);
    Err(crate::qmem::parent_error(
        what,
        GOV.used().saturating_add(bytes),
        GOV.ceiling() / 100 * REFUSE,
    ))
}

/// The thread begins with other work: the waits of what it did before are not counted against that.
pub fn begin() {
    WAITS.set(None);
    WAITED.set(None);
}

/// [`begin`] with the work of somebody else (a thread of a pool, a connection of another node): it finds out for itself
/// that there is no room.
pub fn begin_other() {
    begin();
    VAIN.set(None);
}

/// The waits of a thread in [`has_room`] that follow each other closely.
#[derive(Clone, Copy)]
struct Waits {
    first: Instant,
    last: Instant,
    waited: Duration,
}

impl Waits {
    /// The wait from `start` to `end`, after those `before`.
    fn after(before: Option<Waits>, start: Instant, end: Instant) -> Waits {
        let near = before.filter(|w| start.saturating_duration_since(w.last) < Duration::from_secs(1));
        Waits {
            first: near.map_or(start, |w| w.first),
            last: end,
            waited: near.map_or(Duration::ZERO, |w| w.waited) + (end - start),
        }
    }

    /// Whether the work does little else but wait. At the very ceiling there is a little room after every wait, so each
    /// alone goes well, and a search that takes ten milliseconds goes on for hours with all the memory in its hands: a
    /// JVM ends such work as well ("GC overhead limit exceeded").
    fn too_much(&self) -> bool {
        self.waited >= Duration::from_secs(1) && self.waited * 2 > self.last - self.first
    }
}

thread_local! {
    static WAITS: std::cell::Cell<Option<Waits>> = const { std::cell::Cell::new(None) };
    /// The last [`WAITS`] of the thread, whatever became of the work: see [`command`].
    static WAITED: std::cell::Cell<Option<Waits>> = const { std::cell::Cell::new(None) };
    /// When the thread waited for memory last and none came free, and for how much. A client of the kv module may have sent thousands of
    /// commands at once: each that is refused would wait anew, and the connection keep for an hour what it holds.
    static VAIN: std::cell::Cell<Option<(Instant, usize)>> = const { std::cell::Cell::new(None) };
}

/// Whether `bytes` more fit under the ceiling; waits a moment for the caches to give way.
pub fn has_room(bytes: usize) -> bool {
    let c = GOV.ceiling();
    if c == 0 {
        return true;
    }
    let start = Instant::now();
    // (a refusal may be taken for a hint: a hash table that is not given twice its size asks for one more entry, for
    // each entry anew. The waits before the refusals count, until the work ends)
    let near = |w: &Waits| start.saturating_duration_since(w.last) < Duration::from_secs(1);
    if GOV.used().saturating_add(bytes) <= c / 100 * REFUSE {
        return true;
    }
    if WAITS.get().is_some_and(|w| w.too_much() && near(&w)) {
        return false;
    }
    if VAIN
        .get()
        .is_some_and(|(at, n)| bytes >= n && start.saturating_duration_since(at) < Duration::from_secs(1))
    {
        return false;
    }
    let came = came_free(bytes, c);
    VAIN.set((!came).then(|| (Instant::now(), bytes)));
    let waits = Waits::after(WAITS.get(), start, Instant::now());
    WAITS.set(Some(waits));
    WAITED.set(Some(waits));
    came && !waits.too_much()
}

fn came_free(bytes: usize, c: usize) -> bool {
    // (what does not fit in an empty server either)
    if bytes > c / 100 * REFUSE {
        return false;
    }
    // (caches give way first: ask for it and look again shortly. Not where it would not fit without them either: then
    // others have to end, and the caches would go for nothing)
    if bytes.saturating_add(FLOOR.load(Ordering::Relaxed)) <= c / 100 * REFUSE {
        WANTED.fetch_max(bytes, Ordering::Relaxed);
    }
    let end = Instant::now() + Duration::from_millis(300);
    while Instant::now() < end {
        std::thread::sleep(Duration::from_millis(10));
        if GOV.used().saturating_add(bytes) <= c / 100 * REFUSE {
            return true;
        }
    }
    false
}

/// What is in use besides the caches and buffers that can give way, when it was last looked at.
static FLOOR: AtomicUsize = AtomicUsize::new(0);

/// Bytes a search waits for ([`check_room`]): the next round of the governor makes room for them.
static WANTED: AtomicUsize = AtomicUsize::new(0);

/// Gauges of the metrics endpoint.
pub fn gauges() -> Vec<(&'static str, Vec<(&'static str, String)>, f64)> {
    let n = |x: &AtomicU64| x.load(Ordering::Relaxed) as f64;
    vec![
        ("memory_process_bytes", vec![], GOV.used() as f64),
        (
            "memory_allocated_bytes",
            vec![],
            LIVE.load(Ordering::Relaxed).max(0) as f64,
        ),
        ("memory_ceiling_bytes", vec![], GOV.ceiling() as f64),
        ("memory_indexing_limit_bytes", vec![], sizes().pending as f64),
        ("memory_refused_writes", vec![], n(&GOV.refused_writes)),
        ("memory_refused_searches", vec![], n(&GOV.refused_searches)),
        ("memory_pressure_evictions", vec![], n(&GOV.evictions)),
    ]
}

/// Sets the sizes for `limit` and says so when the memory is less than the server can keep within.
pub fn init(limit: usize, total: usize) -> Sizes {
    rdb_common::btree::looks_with(|bytes| match bytes {
        0 => {
            let looks = may_raise();
            tick("<map>");
            if looks && is_watched() {
                TAKEN.set(TAKEN.get().min(0));
            }
        }
        n => {
            // (it is a critical section of the map that takes them)
            let looks = may_raise();
            made(n, "<map>");
            if looks {
                granted(n);
            }
        }
    });
    let s = Sizes::of(limit, total);
    *SIZES.write().unwrap_or_else(|p| p.into_inner()) = s;
    if total < REACHABLE_TOTAL {
        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn,
            "the memory of this container or machine is below the supported minimum: the server may be killed by the kernel under load; give it at least 256 MB (512 MB for merges and aggregations over more than a few hundred thousand documents)";
            available_bytes = total as u64, minimum_bytes = REACHABLE_TOTAL as u64);
    }
    s
}

/// What the governor asks of the server when memory is short.
pub trait Relief: Send + Sync + 'static {
    /// Bytes the caches and the indexing buffers hold.
    fn held(&self) -> usize;
    /// Evicts about `bytes` from the caches; returns how many went.
    fn evict(&self, bytes: usize) -> usize;
    /// Writes out indexing buffers.
    fn flush(&self);
}

/// The measuring side of [`GOV`]: one runs per server.
pub struct Governor {
    probe: Probe,
    release: Option<fn()>,
}

impl Governor {
    /// `release`: returns the freed memory the allocator keeps to the system. `None` where nothing can be measured.
    pub fn new(release: Option<fn()>) -> Option<Governor> {
        Some(Governor {
            probe: Probe::new()?,
            release,
        })
    }

    /// [`Governor::run`], again after a panic of what it asked for memory: without it nothing would be measured any more.
    pub fn stay(self, relief: &impl Relief, end: &AtomicBool) {
        let governor = Mutex::new(self);
        rdb_common::thread::kept(
            || governor.lock().unwrap_or_else(|p| p.into_inner()).run(relief, end),
            |why| {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error,
                    "the thread that measures memory panicked, and goes on"; error = why);
            },
        );
    }

    /// Measures and acts until `end`; nobody waits for memory after that.
    pub fn run(&mut self, relief: &impl Relief, end: &AtomicBool) {
        let live = LIVE.load(Ordering::Relaxed);
        GOV.measured(self.probe.used(), live);
        GOV.ceiling.store(ceiling(total_memory()), Ordering::Relaxed);
        let mut purged = Instant::now();
        // (how long the next release waits, and what was in use before the last)
        const OFTEN: Duration = Duration::from_millis(10);
        const SELDOM: Duration = Duration::from_millis(250);
        let (mut between, mut before) = (OFTEN, usize::MAX);
        let mut flushed = Instant::now();
        // (since when what gives way first has not been enough)
        let mut short: Option<Instant> = None;
        while !end.load(Ordering::Relaxed) {
            let live = LIVE.load(Ordering::Relaxed);
            GOV.measured(self.probe.used(), live);
            let used = GOV.used();
            FLOOR.store(used.saturating_sub(relief.held()), Ordering::Relaxed);
            let wanted = WANTED.swap(0, Ordering::Relaxed);
            let c = GOV.ceiling();
            if c == 0 || !GOV.over(REFUSE) {
                short = None;
            } else if short.get_or_insert_with(Instant::now).elapsed() >= Duration::from_millis(100) {
                // (what they had has to be given back before the next look)
                short = Some(Instant::now() + Duration::from_millis(100));
                let n = rdb_common::holders::end_largest(used.saturating_sub(c / 100 * (REFUSE - 4)));
                if n > 0 {
                    crate::obs::count("connections_ended_for_memory_total", &[], n as u64);
                    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn,
                        "memory is short: connections that held the most were closed"; connections = n);
                }
            }
            if wanted == 0 && !GOV.over(PURGE) {
                // far from the ceiling a process cannot grow past it between two looks
                let far = used < c / 2;
                std::thread::sleep(Duration::from_millis(if far { 50 } else { 20 }));
                continue;
            }
            let over = (used + wanted).saturating_sub(c / 100 * EVICT);
            if over > 0 {
                if relief.evict(over) > 0 {
                    GOV.evictions.fetch_add(1, Ordering::Relaxed);
                }
                if flushed.elapsed() >= Duration::from_millis(200) {
                    relief.flush();
                    flushed = Instant::now();
                }
            }
            if wanted > 0 {
                between = OFTEN;
            }
            if purged.elapsed() >= if over > 0 { between } else { SELDOM } {
                if let Some(release) = self.release {
                    release();
                }
                // (where the last one gave nothing back, the next will not either)
                between = if used < before {
                    OFTEN
                } else {
                    (between * 2).min(SELDOM)
                };
                before = used;
                purged = Instant::now();
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        GOV.ceiling.store(0, Ordering::Relaxed);
        GOV.measured(0, LIVE.load(Ordering::Relaxed));
    }
}

/// The memory a test gives the server, 0: none (see [`pretend`]).
static PRETENDED: AtomicUsize = AtomicUsize::new(0);

/// For a process that does one piece of work: a [`request`] in it ends once the allocator has given out `most` bytes.
pub fn alone(most: usize) {
    PRETENDED.store(most, Ordering::Relaxed);
    end_requests();
    GOV.ceiling.store(most / REFUSE * 100, Ordering::Relaxed);
}

/// For tests, before a server starts: it has `total` bytes of memory and uses what the allocator counts
/// ([`allocated`]), whatever the machine has and whatever else runs in the same process.
pub fn pretend(total: usize) {
    PRETENDED.store(total, Ordering::Relaxed);
}

/// The memory of the container or machine.
pub fn total_memory() -> usize {
    match PRETENDED.load(Ordering::Relaxed) {
        0 => rdb_common::sysinfo::total_memory() as usize,
        n => n,
    }
}

/// Reads what the process uses.
struct Probe {
    page: usize,
    /// where the charges of the process are read (its own control group, and those above it that have a limit), with their
    /// limits
    cgroups: Vec<(std::path::PathBuf, Option<usize>)>,
}

impl Probe {
    #[cfg(target_os = "linux")]
    fn new() -> Option<Probe> {
        // SAFETY: asks for a constant of the system
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        Some(Probe {
            page: usize::try_from(page).ok().filter(|p| *p > 0)?,
            cgroups: limited(rdb_common::sysinfo::cgroups()),
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn new() -> Option<Probe> {
        // (only a test measures there)
        (PRETENDED.load(Ordering::Relaxed) != 0).then_some(Probe {
            page: 1,
            cgroups: Vec::new(),
        })
    }

    /// Anonymous memory of the process or what its cgroup is charged without the page cache, whichever is more.
    fn used(&mut self) -> usize {
        if PRETENDED.load(Ordering::Relaxed) != 0 {
            return LIVE.load(Ordering::Relaxed).max(0) as usize;
        }
        let read = |p: &str| std::fs::read_to_string(p).unwrap_or_default();
        let own = anon_of_statm(&read("/proc/self/statm")).unwrap_or(0) * self.page;
        own.max(charged_of(&self.cgroups, total_memory()))
    }
}

/// The control groups whose charges matter: the own one, the first of `all` with such a file, and those above it with a
/// limit.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn limited(all: Vec<std::path::PathBuf>) -> Vec<(std::path::PathBuf, Option<usize>)> {
    let limit = |d: &std::path::Path| {
        let read = |f: &str| std::fs::read_to_string(d.join(f)).ok()?.trim().parse::<usize>().ok();
        read("memory.max").into_iter().chain(read("memory.high")).min()
    };
    let there = all.into_iter().filter(|d| d.join("memory.max").exists());
    let with = there.map(|d| (limit(&d), d)).enumerate();
    with.filter(|(i, (l, _))| *i == 0 || l.is_some())
        .map(|(_, (l, d))| (d, l))
        .collect()
}

/// What is charged to the process, or as much of its `total` as others took of the limit of a group above it.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn charged_of(groups: &[(std::path::PathBuf, Option<usize>)], total: usize) -> usize {
    let of = |(d, limit): &(std::path::PathBuf, Option<usize>)| {
        let read = |f: &str| std::fs::read_to_string(d.join(f)).unwrap_or_default();
        let current = read("memory.current").trim().parse().unwrap_or(0);
        let taken = charged(current, &read("memory.stat"));
        match limit {
            Some(l) => total.saturating_sub(l.saturating_sub(taken)),
            None => taken,
        }
    };
    groups.iter().map(of).max().unwrap_or(0)
}

/// Pages of `/proc/self/statm` that are resident and not shared with files.
fn anon_of_statm(s: &str) -> Option<usize> {
    let mut f = s.split_ascii_whitespace().skip(1);
    let resident: usize = f.next()?.parse().ok()?;
    let shared: usize = f.next()?.parse().ok()?;
    Some(resident.saturating_sub(shared))
}

/// Memory charged to a cgroup that the kernel cannot reclaim: all but the page cache and reclaimable slabs.
fn charged(current: usize, stat: &str) -> usize {
    let get = |name: &str| -> usize {
        stat.lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
            .unwrap_or(0)
    };
    let cache = get("file").saturating_sub(get("shmem"));
    current.saturating_sub(cache + get("slab_reclaimable"))
}

#[cfg(test)]
mod tests {
    use super::*;
    const MB: usize = 1 << 20;

    #[test]
    fn what_others_take_of_a_limit_above_counts() {
        let root = std::env::temp_dir().join(format!("ryntar-charges-{}", std::process::id()));
        let own = root.join("slice/ryntar");
        std::fs::create_dir_all(&own).unwrap();
        for (d, max, current) in [(&own, "max", 100), (&root.join("slice"), "500", 450)] {
            std::fs::write(d.join("memory.max"), max).unwrap();
            std::fs::write(d.join("memory.current"), current.to_string()).unwrap();
        }
        let groups = limited(vec![own.clone(), root.join("slice"), root.clone()]);
        assert_eq!(groups.len(), 2);
        assert_eq!(charged_of(&groups, 500), 450);
        // (with a limit of its own that is lower: 50 are left of the one above)
        assert_eq!(charged_of(&groups, 300), 250);
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// A large body gets in though small ones that overlap never leave the room empty.
    #[test]
    fn a_large_body_is_not_passed_for_ever() {
        static ROOM: Gov = Gov::new();
        let (room, end) = (10 * MB, AtomicBool::new(false));
        rdb_common::thread::scope(|s| {
            for i in 0..3u64 {
                let end = &end;
                s.spawn(move || {
                    std::thread::sleep(Duration::from_millis(5 * i));
                    while !end.load(Ordering::SeqCst) {
                        let _held = ROOM.body(3 * MB, room, Duration::from_secs(10));
                        std::thread::sleep(Duration::from_millis(15));
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(20));
            let got = ROOM.body(50 * MB, room, Duration::from_secs(8)).is_some();
            end.store(true, Ordering::SeqCst);
            assert!(got);
        });
    }

    /// An empty room is for the one whose turn it is, whoever is woken first.
    #[test]
    fn an_empty_room_is_for_the_next() {
        static ROOM: Gov = Gov::new();
        let next = ROOM.line.place();
        let wait = Duration::from_millis(600);
        std::thread::sleep(wait);
        next.waits();
        assert!(ROOM.body(MB, 10 * MB, Duration::from_millis(30)).is_none());
        drop(next);
        assert!(ROOM.body(MB, 10 * MB, Duration::from_millis(30)).is_some());
    }

    #[test]
    fn a_part_does_not_keep_that_the_request_is_cancelled() {
        let rows = |typ: &'static str| {
            let mut seen = 0;
            let r = guarded(|| {
                stoppable(|| {
                    for _ in 0..3 {
                        seen += 1;
                        let _ = guarded(|| -> EsResult<()> { stoppable(|| raise(EsError::new(400, typ, "x"))) });
                    }
                    Ok(())
                })
            });
            (seen, r.err().map(|e| e.typ))
        };
        assert_eq!(rows(CANCELLED), (1, Some(CANCELLED.into())));
        assert_eq!(rows("script_exception"), (3, None));
        // (with nothing around it, it is an error like another)
        let alone = guarded(|| -> EsResult<()> { stoppable(|| raise(EsError::new(400, CANCELLED, "x"))) });
        assert_eq!(alone.unwrap_err().typ, CANCELLED);
    }

    #[test]
    fn what_a_thread_took_is_counted_when_it_ends() {
        rdb_common::thread::at_end(thread_ends);
        // (each less than it counts at once)
        let part = share() / 2;
        let run = |n: isize| {
            let before = LIVE.load(Ordering::Relaxed);
            for _ in 0..200 {
                rdb_common::thread::spawn(move || allocated(n)).join().unwrap();
            }
            LIVE.load(Ordering::Relaxed) - before
        };
        // (other tests run beside it)
        let (more, less) = (run(part), run(-part));
        assert!(more > 15 << 20, "{more}");
        assert!(less < -(15 << 20), "{less}");
    }

    #[test]
    fn sizes_are_full_at_normal_memory_and_shrink_below() {
        // the setting the server is measured with: everything as it was before there were sizes
        let s = Sizes::of(1500 * MB, 2560 * MB);
        assert_eq!((s.flush, s.flush_min), (48 * MB, 4 * MB));
        assert_eq!(
            (s.builds, s.merges, s.merge_shards, s.merge_cols),
            (usize::MAX, 4, 3, 4)
        );
        assert_eq!((s.sort_entries, s.text_run), (MB, 128 * MB));
        assert_eq!(s.pending, 150 * MB);
        let s = Sizes::of(384 * MB, 512 * MB);
        assert!(s.flush < 20 * MB && s.flush_min < 3 * MB);
        assert_eq!((s.builds, s.merges, s.merge_shards, s.merge_cols), (1, 1, 1, 1));
        // what can be held at once fits under the ceiling
        let c = ceiling(512 * MB);
        assert!(
            s.pending * 2 + s.bodies + s.merge_bytes + s.text_run < c,
            "{s:?} in {c}"
        );
        // a limit far below the container is followed too
        assert_eq!(Sizes::of(64 * MB, 4096 * MB).builds, 1);
    }

    #[test]
    fn parts_and_requests_within_each_other() {
        request(|| {
            stoppable(|| unstoppable(|| assert!(!STOPPABLE.get())));
            assert!(STOPPABLE.get());
            commit();
            assert!(!STOPPABLE.get());
            stoppable(|| {
                // (a part that changes nothing leaves the one around it as it was, though something changed before)
                stoppable(|| ());
                unstoppable(|| ());
                assert!(STOPPABLE.get());
                stoppable(commit);
                assert!(!STOPPABLE.get());
            });
            assert!(!STOPPABLE.get());
        });
        assert!(!STOPPABLE.get());
        request(|| {
            request(|| ());
            assert!(STOPPABLE.get() && !has_changed());
            apart(|| request(commit));
            assert!(STOPPABLE.get() && !has_changed());
            stoppable(|| {
                request(commit);
                assert!(!STOPPABLE.get());
            });
            assert!(!STOPPABLE.get() && has_changed());
        });
        assert!(!STOPPABLE.get() && PHASE.get() == Phase::None);
    }

    #[test]
    fn work_that_only_waits_for_memory_ends() {
        let (t, ms) = (Instant::now(), Duration::from_millis);
        // a wait of 10 ms and 1 ms of work, again and again
        let mut w = None;
        let mut n = 0;
        while !w.is_some_and(|w: Waits| w.too_much()) {
            let start = t + ms(11) * n;
            w = Some(Waits::after(w, start, start + ms(10)));
            n += 1;
        }
        assert_eq!(n, 100);
        // work that gets on, and waits now and then
        let mut w = None;
        for n in 0..1000 {
            let start = t + ms(40) * n;
            w = Some(Waits::after(w, start, start + ms(10)));
            assert!(!w.is_some_and(|w| w.too_much()));
        }
        // (long ago does not count)
        let w = Waits::after(w, t + ms(90_000), t + ms(90_300));
        assert_eq!(w.waited, ms(300));
    }

    #[test]
    fn the_ceiling_leaves_room() {
        assert_eq!(ceiling(256 * MB), 224 * MB);
        assert!(ceiling(512 * MB) < 462 * MB);
        assert_eq!(ceiling(64 << 30), 63 << 30);
        assert_eq!(ceiling(40 * MB), 20 * MB);
    }

    #[test]
    fn what_is_given_out_is_in_use_before_it_is_written_to() {
        static G: Gov = Gov::new();
        G.ceiling.store(100 * MB, Ordering::Relaxed);
        // 60 MB were given out, of which the system has seen 10 when the measurement came
        G.measured(10 * MB, 60 * MB as isize);
        assert_eq!(G.used_with(60 * MB as isize), 60 * MB);
        assert_eq!(G.used_with(80 * MB as isize), 80 * MB);
        // what the system sees and the allocator does not know of counts, too
        G.measured(70 * MB, 60 * MB as isize);
        assert_eq!(G.used_with(65 * MB as isize), 75 * MB);
        assert_eq!(G.used_with(20 * MB as isize), 70 * MB);
    }

    #[test]
    fn writers_wait_for_memory_and_are_refused_after_that() {
        static G: Gov = Gov::new();
        // nothing measured: nobody waits
        G.measured(1 << 40, 0);
        assert!(G.wait(Duration::ZERO));
        G.ceiling.store(100 * MB, Ordering::Relaxed);
        G.measured(90 * MB, 0);
        assert!(!G.wait(Duration::from_millis(5)));
        let e = G.write_error(10);
        assert_eq!((e.status, e.typ.as_str()), (429, "es_rejected_execution_exception"));
        assert_eq!(G.refused_writes.load(Ordering::Relaxed), 1);
        rdb_common::thread::scope(|s| {
            let h = s.spawn(|| G.wait(Duration::from_secs(20)));
            std::thread::sleep(Duration::from_millis(20));
            assert!(!h.is_finished());
            G.measured(50 * MB, 0);
            assert!(h.join().unwrap());
        });
    }

    #[test]
    fn request_bodies_share_the_room() {
        static G: Gov = Gov::new();
        let soon = Duration::from_millis(5);
        // one larger than the room, alone
        let big = G.body(50 * MB, 10 * MB, soon).unwrap();
        assert!(G.body(MB, 10 * MB, soon).is_none());
        drop(big);
        let a = G.body(6 * MB, 10 * MB, soon).unwrap();
        let _b = G.body(4 * MB, 10 * MB, soon).unwrap();
        assert!(G.body(MB, 10 * MB, soon).is_none());
        rdb_common::thread::scope(|s| {
            let h = s.spawn(|| G.body(5 * MB, 10 * MB, Duration::from_secs(20)).is_some());
            std::thread::sleep(Duration::from_millis(20));
            drop(a);
            assert!(h.join().unwrap());
        });
    }

    #[test]
    fn a_search_over_the_ceiling_fails_as_with_the_parent_breaker() {
        static G: Gov = Gov::new();
        G.ceiling.store(100 * MB, Ordering::Relaxed);
        G.measured(91 * MB, 0);
        assert!(!G.over(REFUSE));
        G.measured(93 * MB, 0);
        assert!(G.over(REFUSE));
        let e = G.search_error("<reduce_aggs>");
        assert_eq!((e.status, e.typ.as_str()), (429, "circuit_breaking_exception"));
        assert!(
            e.reason
                .starts_with("[parent] Data too large, data for [<reduce_aggs>] would be ["),
            "{}",
            e.reason
        );
    }

    #[test]
    fn what_ends_a_request_from_below_is_its_error() {
        let e = guarded(|| -> EsResult<()> { raise(EsError::illegal("too much")) }).unwrap_err();
        assert_eq!((e.status, e.reason.as_str()), (400, "too much"));
        // through the threads of a pool too
        let e = guarded(|| -> EsResult<()> {
            rayon::join(|| (), || raise(EsError::illegal("there")));
            Ok(())
        });
        assert_eq!(e.unwrap_err().reason, "there");
        let p = std::panic::catch_unwind(|| guarded(|| -> EsResult<()> { std::panic::resume_unwind(Box::new(7)) }));
        assert_eq!(p.unwrap_err().downcast_ref::<i32>(), Some(&7));
    }

    #[test]
    fn usage_is_read_without_the_page_cache() {
        assert_eq!(anon_of_statm("1000 300 40 10 0 200 0\n"), Some(260));
        assert_eq!(anon_of_statm(""), None);
        let stat = "anon 100\nfile 500\nkernel 30\nshmem 20\nfile_mapped 7\nslab_reclaimable 10\n";
        assert_eq!(charged(1000, stat), 1000 - 480 - 10);
        assert_eq!(charged(10, stat), 0);
    }
}
