//! Query executor (plan stage 3). For now only the switch that selects the legacy executor: the legacy path
//! (`ShardCtx::eval` and `Res`) stays reachable behind `RYNTAR_LEGACY_EXEC=1` until it is removed, and the oracle
//! tests (`oracle.rs`) run every request both ways.

// Nothing calls the switch in production code yet (stage 3.7 does).
#![allow(dead_code)]

use std::sync::OnceLock;

/// Whether the legacy executor is selected: env `RYNTAR_LEGACY_EXEC` set to `1` or `true`, read once.
/// Tests may override it for the current thread with [`with_legacy`].
pub fn legacy_enabled() -> bool {
    #[cfg(test)]
    if let Some(v) = OVERRIDE.with(|o| o.get()) {
        return v;
    }
    static ENV: OnceLock<bool> = OnceLock::new();
    *ENV.get_or_init(|| {
        std::env::var("RYNTAR_LEGACY_EXEC")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true"))
            .unwrap_or(false)
    })
}

#[cfg(test)]
thread_local! {
    static OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Runs `f` with [`legacy_enabled`] forced to `legacy` on this thread (the previous override is restored after,
/// also on panic). Lets one test process run the same request through both executors without touching the env.
#[cfg(test)]
pub fn with_legacy<R>(legacy: bool, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<bool>);
    impl Drop for Restore {
        fn drop(&mut self) {
            OVERRIDE.with(|o| o.set(self.0));
        }
    }
    let _restore = Restore(OVERRIDE.with(|o| o.replace(Some(legacy))));
    f()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn override_wins_and_is_restored() {
        let base = legacy_enabled();
        assert!(with_legacy(true, legacy_enabled));
        assert!(!with_legacy(false, legacy_enabled));
        assert!(with_legacy(true, || with_legacy(false, || !legacy_enabled()) && legacy_enabled()));
        assert_eq!(legacy_enabled(), base);
    }
}
