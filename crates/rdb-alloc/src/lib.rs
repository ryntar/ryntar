//! What happens when an allocation fails. The collections of the standard library call `handle_alloc_error` then, which
//! ends the process; before that it calls a hook, and one that unwinds ends only the work under way, as an exception
//! of `operator new` does in C++.
//!
//! The hook can be set only through an unstable interface. It is the one thing in this crate, so that no other needs
//! the permission.
#![cfg_attr(refusal_hook, feature(alloc_error_hook))]

/// Calls `f` when an allocation failed, before the process ends; `f` may unwind. `false`: this build cannot, a failed
/// allocation always ends the process.
pub fn on_failure(f: fn()) -> bool {
    #[cfg(refusal_hook)]
    {
        static F: std::sync::OnceLock<fn()> = std::sync::OnceLock::new();
        F.get_or_init(|| f);
        use std::io::Write as _;
        std::alloc::set_alloc_error_hook(|layout| {
            if let Some(f) = F.get() {
                f();
            }
            // (what the hook of the standard library says, which does not panic either where nobody reads it)
            let _ = writeln!(std::io::stderr(), "memory allocation of {} bytes failed", layout.size());
        });
        true
    }
    #[cfg(not(refusal_hook))]
    {
        let _ = f;
        false
    }
}
