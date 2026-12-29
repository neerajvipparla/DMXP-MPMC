//! Noticing that a ring has been stuck on one slot for too long.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// How long a slot may stay claimed before we check whether its owner is still alive.
/// Finishing with a slot takes microseconds, unless its owner lost the CPU.
pub const STALL_LIMIT: Duration = Duration::from_millis(10);

/// Time between checks while a live process keeps the slot.
const RETRY: Duration = Duration::from_millis(100);

/// Used only when a ring has nothing to receive, or no room. Private to this process. Several
/// threads can share it: they may confuse each other's timing, but a check too many or too
/// late does no harm.
#[derive(Debug)]
pub(crate) struct Stall {
    start: Instant,
    /// The position that nobody could get past.
    position: AtomicU64,
    /// It was already claimed by someone when we last looked.
    seen: AtomicBool,
    /// When to look again, in ns after `start`.
    next_look: AtomicU64,
}

impl Default for Stall {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            position: AtomicU64::new(u64::MAX),
            seen: AtomicBool::new(false),
            next_look: AtomicU64::new(0),
        }
    }
}

impl Stall {
    /// Call each time `position` stops us. True once `is_claimed` has been true for longer than
    /// `STALL_LIMIT`, and then again every `RETRY`.
    ///
    /// `is_claimed` reads cache lines that other threads are writing, so it is called at most
    /// once per `STALL_LIMIT`, however often we are called.
    pub(crate) fn is_stuck(&self, position: u64, is_claimed: impl FnOnce() -> bool) -> bool {
        let now = self.start.elapsed().as_nanos() as u64;
        let look_again_in = |time: Duration| self.next_look.store(now + time.as_nanos() as u64, Relaxed);
        if self.position.load(Relaxed) != position {
            self.position.store(position, Relaxed);
            self.seen.store(false, Relaxed);
            look_again_in(STALL_LIMIT);
            return false;
        }
        if now < self.next_look.load(Relaxed) {
            return false;
        }
        let claimed = is_claimed();
        let stuck = claimed && self.seen.load(Relaxed);
        self.seen.store(claimed, Relaxed);
        look_again_in(if stuck { RETRY } else { STALL_LIMIT });
        stuck
    }
}
