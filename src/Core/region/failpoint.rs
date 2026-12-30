//! Crash injection for tests.

/// Kill or pause this process here if `DMXP_FAILPOINT` names this point.
///
/// The format is `[stop:]name[@n]`: `stop:` pauses with `SIGSTOP` instead of killing with
/// `SIGKILL`, and `@n` lets the first `n` passes through. It acts once.
///
/// Compiled out of builds without debug assertions, so release builds can't be told to crash.
macro_rules! failpoint {
    ($name:literal) => {
        #[cfg(debug_assertions)]
        $crate::Core::region::failpoint::hit($name);
    };
}
pub(crate) use failpoint;

#[cfg(debug_assertions)]
pub(crate) fn hit(name: &str) {
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::OnceLock;

    struct Target {
        name: String,
        signal: libc::c_int,
        passes_left: AtomicI64,
    }
    static TARGET: OnceLock<Option<Target>> = OnceLock::new();
    let target = TARGET.get_or_init(|| {
        let spec = std::env::var("DMXP_FAILPOINT").ok()?;
        let (signal, spec) = match spec.strip_prefix("stop:") {
            Some(rest) => (libc::SIGSTOP, rest),
            None => (libc::SIGKILL, &*spec),
        };
        let (name, passes) = spec.split_once('@').unwrap_or((spec, "0"));
        Some(Target {
            name: name.to_string(),
            signal,
            passes_left: AtomicI64::new(passes.parse().unwrap_or(0)),
        })
    });
    let Some(target) = target else { return };
    if target.name == name && target.passes_left.fetch_sub(1, Ordering::Relaxed) == 0 {
        if target.signal == libc::SIGSTOP {
            // Not `kill`: Linux may give that signal to another thread, and this one would run
            // on for a moment. `raise` returns only after this thread was stopped and continued.
            // SAFETY: no preconditions.
            unsafe { libc::raise(libc::SIGSTOP) };
        } else {
            // SAFETY: no preconditions.
            unsafe { libc::kill(libc::getpid(), target.signal) };
            loop {
                std::thread::park();
            }
        }
    }
}
