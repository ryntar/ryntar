//! Memory that a command is refused.
//!
//! The program around the module may be able to refuse an allocation that does not fit (see `memgov` of the server). A
//! command then ends where it asked for the memory, and its client gets an `OOM` error; the server goes on. So each
//! command runs as a transaction does: until it changes the first key or anything else others see ([`commit`]) it may be
//! left at any allocation, from there on none is refused. What a command only reads or makes for its reply needs no
//! limit of its own.
//!
//! From the commit on nothing can be refused, so what the change takes has to be there before it: a command makes its
//! copies, its reply and its journal records first, a value that a snapshot or a `COPY` holds too is copied first, a
//! table that will hold more grows first ([`crate::ctx::Ctx::entry_mut`], [`crate::ctx::Ctx::str_grow`]), and for what
//! can only be made later (the copies of the keys it touches, the records written into the journal and for the replicas)
//! it asks for [`room`].
//!
//! What a command changes without a [`commit`], because it goes on reading after that (an expired key it removes, the
//! table a map keeps), is a critical section: `rdb_common::sync::Firm`. Ordered maps are those of `rdb_common::btree`: the
//! ones of the standard library do not expect to be left while they split a node.
use crate::resp::Reply;
use std::sync::OnceLock;

/// What the program gives the module to end commands with.
pub struct Refuser {
    /// The thread begins with a command of a client: how long the one before waited for memory is not counted against it.
    pub begin: fn(),
    /// Runs the work, which may be ended at any allocation; why it was.
    pub run: fn(&mut dyn FnMut()) -> Option<String>,
    /// The work begins to change something: it is not ended any more.
    pub commit: fn(),
    /// The work will take this many bytes after it began to change something: it ends here if there is no room for
    /// them.
    pub room: fn(usize),
    /// This many bytes of what `room` was asked for are taken now, before the change.
    pub taken: fn(usize),
    /// Whether there is room for this many bytes, which work that is no command, or is around one, takes now; why not.
    pub asks: fn(usize) -> Option<String>,
    /// How many bytes there is room for now, for work that has a limit of its own.
    pub left: fn() -> usize,
    /// Whether there is no room for this many bytes and a little more, as the memory is now.
    pub short: fn(usize) -> bool,
    /// So many bytes are taken from another allocator than that of the program, for as many as were taken there before
    /// (either may be none). False: they are refused.
    pub takes: fn(usize, usize) -> bool,
    /// So many bytes that [`left`] had room for are taken now.
    pub found: fn(usize),
    /// Runs the interpreter: what it takes has a limit of its own. The commands it calls stand for themselves.
    pub inner: fn(&mut dyn FnMut()),
    /// Runs work of which nothing is refused: what it brings was accepted before.
    pub accepted: fn(&mut dyn FnMut()),
    /// Runs the load of what this server has on its disk: nothing of it is refused, or it would not start again.
    pub stored: fn(&mut dyn FnMut()),
    /// Runs work that is not ended where it is, but for the parts of it that [`run`] on their own.
    pub whole: fn(&mut dyn FnMut()),
}

static REFUSER: OnceLock<Refuser> = OnceLock::new();

/// Commands may be ended from now on.
pub fn set(r: Refuser) {
    let _ = REFUSER.set(r);
}

/// See [`Refuser::takes`].
#[inline]
pub(crate) fn takes(new: usize, old: usize) -> bool {
    REFUSER.get().is_none_or(|r| (r.takes)(new, old))
}

/// See [`Refuser::found`].
#[inline]
pub(crate) fn found(bytes: usize) {
    if let Some(r) = REFUSER.get() {
        (r.found)(bytes);
    }
}

/// See [`Refuser::inner`].
pub(crate) fn inner<T>(f: impl FnOnce() -> T) -> T {
    within(|r| r.inner, f)
}

/// A command that stands for itself begins, and is no part of a script or a transaction.
#[inline]
pub(crate) fn begin() {
    if let Some(r) = REFUSER.get() {
        (r.begin)();
    }
}

/// Runs work that may be ended until it calls [`commit`].
#[inline]
pub(crate) fn run<T>(f: impl FnOnce() -> T) -> Result<T, Reply> {
    let Some(r) = REFUSER.get() else { return Ok(f()) };
    let (mut f, mut out) = (Some(f), None);
    let why = (r.run)(&mut || out = f.take().map(|f| f()));
    match (out, why) {
        (Some(x), _) => Ok(x),
        (None, why) => Err(Reply::err(format!("OOM {}", why.unwrap_or_default()))),
    }
}

/// Before the [`commit`]: the command will take about `bytes` more after it.
#[inline]
pub(crate) fn room(bytes: usize) {
    // (little of it is never refused)
    if bytes >= 128 << 10 {
        if let Some(r) = REFUSER.get() {
            (r.room)(bytes);
        }
    }
}

/// What there was [`room`] for is kept for what follows the [`commit`]: nothing else that the command takes until then may
/// use it up. So it says when it takes a part of it before that.
#[inline]
pub(crate) fn taken(bytes: usize) {
    if bytes >= 128 << 10 {
        if let Some(r) = REFUSER.get() {
            (r.taken)(bytes);
        }
    }
}

/// [`room`] for `n` things of `bytes` bytes together, which are copied into the journal, for the replicas and for those
/// that are told of them.
#[inline]
pub(crate) fn copies(n: usize, bytes: usize) {
    // (the list of what changed, the journal, the replicas, a message in either protocol, the key of a hash)
    room(bytes.saturating_mul(6).saturating_add(n.saturating_mul(250)));
}

/// [`copies`] of journal records.
pub(crate) fn records(recs: &[Vec<Vec<u8>>]) {
    let n = recs.iter().map(Vec::len).sum();
    copies(n, recs.iter().flatten().map(Vec::len).sum());
}

/// Whether there is room for `bytes`, for work that is no command and has another way out. It takes them now.
pub(crate) fn fits(bytes: usize) -> Result<(), String> {
    // (little of it is never refused)
    if bytes < 128 << 10 {
        found(bytes);
        return Ok(());
    }
    match REFUSER.get().and_then(|r| (r.asks)(bytes)) {
        None => Ok(()),
        Some(why) => Err(format!("OOM {why}")),
    }
}

/// Something of `bytes` bytes stays with a client or with what is shared by all when the command is over: a subscription,
/// a command of a transaction, a watched key. Each is little, and nothing else stands in the way of the next, so all of
/// them together are held against the memory there is, a megabyte at a time.
pub(crate) fn kept(bytes: usize) -> Result<(), Reply> {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    /// Since the memory was looked at last.
    static KEPT: AtomicUsize = AtomicUsize::new(0);
    let Some(refuser) = REFUSER.get() else { return Ok(()) };
    let all = KEPT.fetch_add(bytes, Relaxed).saturating_add(bytes);
    if all < 1 << 20 {
        found(bytes);
        return Ok(());
    }
    let r = match (refuser.asks)(all) {
        // (what the others kept is there by now)
        None => Ok(()),
        Some(why) => Err(Reply::err(format!("OOM {why}"))),
    };
    let _ = KEPT.try_update(Relaxed, Relaxed, |k| {
        Some(if r.is_ok() { 0 } else { k.saturating_sub(bytes) })
    });
    r
}

/// How many bytes there is room for now.
pub(crate) fn left() -> usize {
    REFUSER.get().map_or(usize::MAX, |r| (r.left)())
}

/// Whether memory is so short that a client may hold no more than it needs to go on.
pub(crate) fn short(bytes: usize) -> bool {
    REFUSER.get().is_some_and(|r| (r.short)(bytes))
}

/// The bytes that wait for clients to take them, of all clients. No command stands for them: what one client may have
/// is little, a client that does not read is as many clients as it likes, and what a write has to tell them cannot be
/// refused any more. So past [`FREE`] they are held against the memory there is with every message, and where that is
/// short the client goes for whom most waits.
static WAITING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
const FREE: usize = 8 << 20;

/// A part of [`WAITING`], as long as it lives.
#[derive(Default)]
pub(crate) struct Waiting(usize);

impl Waiting {
    pub fn bytes(&self) -> usize {
        self.0
    }
    pub fn add(&mut self, n: usize) {
        self.0 += n;
        WAITING.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn sub(&mut self, n: usize) {
        let n = n.min(self.0);
        self.0 -= n;
        WAITING.fetch_sub(n, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.sub(self.0);
    }
}

/// Whether the client of this thread may hold `n` bytes beside its buffers while it waits, see [`rdb_common::holders`].
#[inline]
pub(crate) fn may_hold(n: usize) -> bool {
    rdb_common::holders::fits(n, || short(0))
}

/// Whether `more` bytes for a client are too much beside those that wait.
pub(crate) fn clogged(more: usize) -> bool {
    let short = short(more);
    short && WAITING.load(std::sync::atomic::Ordering::Relaxed) + more > FREE
}

/// Runs the load of what this server has on its disk. It fitted when it was written, but the limit for what clients send
/// is below what there is, and a server that has reached it has to start again.
pub(crate) fn stored<T>(f: impl FnOnce() -> T) -> T {
    within(|r| r.stored, f)
}

/// Runs work of which nothing is refused, however short memory is.
pub(crate) fn accepted<T>(f: impl FnOnce() -> T) -> T {
    within(|r| r.accepted, f)
}

/// Runs work that is not ended where it is, whoever has it run, but for the parts of it that [`run`] on their own. The
/// Lua interpreter needs it: nothing may be thrown through its frames, and it asks for its memory from within them. It
/// has a limit of its own.
pub(crate) fn whole<T>(f: impl FnOnce() -> T) -> T {
    within(|r| r.whole, f)
}

fn within<T>(how: impl Fn(&Refuser) -> fn(&mut dyn FnMut()), f: impl FnOnce() -> T) -> T {
    let Some(r) = REFUSER.get() else { return f() };
    let (mut f, mut out) = (Some(f), None);
    how(r)(&mut || out = f.take().map(|f| f()));
    match out {
        Some(x) => x,
        None => unreachable!("the work was run"),
    }
}

/// The command begins to change what others see.
#[inline]
pub(crate) fn commit() {
    if let Some(r) = REFUSER.get() {
        (r.commit)();
    }
}
