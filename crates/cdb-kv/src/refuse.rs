//! Memory that a command is refused.
//!
//! The program around the module may be able to refuse an allocation that does not fit (see `memgov` of the server). A
//! command then ends where it asked for the memory, and its client gets an `OOM` error; the server goes on. So each
//! command runs as a transaction does: until it changes the first key or anything else others see ([`commit`]) it may be
//! left at any allocation, from there on none is refused. What a command only reads or makes for its reply needs no
//! limit of its own.
//!
//! What a command changes without a [`commit`], because it goes on reading after that (an expired key it removes, the
//! table a map keeps), is a critical section: `cdb_common::sync::Firm`. Those of `std::collections::BTreeMap` are, too:
//! the standard library does not expect one to be left while it splits a node.
use crate::resp::Reply;
use std::sync::OnceLock;

/// What the program gives the module to end commands with.
pub struct Refuser {
    /// Runs the work, which may be ended at any allocation; why it was.
    pub run: fn(&mut dyn FnMut()) -> Option<String>,
    /// The work begins to change something: it is not ended any more.
    pub commit: fn(),
}

static REFUSER: OnceLock<Refuser> = OnceLock::new();

/// Commands may be ended from now on.
pub fn set(r: Refuser) {
    let _ = REFUSER.set(r);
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

/// The command begins to change what others see.
#[inline]
pub(crate) fn commit() {
    if let Some(r) = REFUSER.get() {
        (r.commit)();
    }
}
