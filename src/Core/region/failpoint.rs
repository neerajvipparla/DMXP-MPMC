//! Crash injection for tests.

/// Kill this process with `SIGKILL` if `DMXP_FAILPOINT` names this point.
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
    use std::sync::OnceLock;
    static TARGET: OnceLock<Option<String>> = OnceLock::new();
    let target = TARGET.get_or_init(|| std::env::var("DMXP_FAILPOINT").ok());
    if target.as_deref() == Some(name) {
        // SAFETY: no preconditions. SIGKILL can't be caught, so this doesn't return.
        unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
        loop {
            std::thread::park();
        }
    }
}
