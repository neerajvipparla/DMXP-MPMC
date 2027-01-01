//! Waiting for room in a full channel, by looking again after pauses that grow.
//!
//! Receivers don't tell senders that there is room. That would cost every receive a look at
//! shared memory, and a full channel is rare.

use std::time::{Duration, Instant};

const FIRST_PAUSE: Duration = Duration::from_micros(1);
const LONGEST_PAUSE: Duration = Duration::from_millis(1);

/// Shorter pauses than this are spent spinning. Going to sleep and waking up takes longer.
const SHORTEST_SLEEP: Duration = Duration::from_micros(30);

/// How much longer one send will wait. Making one costs nothing: it reads the clock only once the
/// channel turned out to be full.
pub(crate) struct Patience {
    limit: Duration,
    start: Option<Instant>,
    next_pause: Duration,
}

impl Patience {
    /// `Duration::ZERO` never waits, and `Duration::MAX` waits for ever.
    #[inline]
    pub(crate) fn new(limit: Duration) -> Self {
        Self { limit, start: None, next_pause: FIRST_PAUSE }
    }

    /// Wait a little before another attempt. False, without waiting, if the time is up.
    #[cold]
    pub(crate) fn pause(&mut self) -> bool {
        if self.limit.is_zero() {
            return false;
        }
        let now = Instant::now();
        let waited = now.duration_since(*self.start.get_or_insert(now));
        // The last pause ends at the limit, so there is always an attempt after it.
        let pause = self.next_pause.min(self.limit.saturating_sub(waited));
        if pause.is_zero() {
            return false;
        }
        self.next_pause = (self.next_pause * 2).min(LONGEST_PAUSE);
        if pause < SHORTEST_SLEEP {
            while now.elapsed() < pause {
                std::hint::spin_loop();
            }
        } else {
            std::thread::sleep(pause);
        }
        true
    }

    /// Whether room is so long in coming that something may be wrong.
    pub(crate) fn is_thin(&self) -> bool {
        self.next_pause == LONGEST_PAUSE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_ends_at_its_limit_and_looks_at_least_every_millisecond() {
        let limit = Duration::from_millis(30);
        let (mut patience, start, mut attempts) = (Patience::new(limit), Instant::now(), 0);
        while patience.pause() {
            attempts += 1;
        }
        assert!(start.elapsed() >= limit);
        // Every pause is at least as long as it should be, and a busy computer makes it longer.
        assert!((10..=10 + 30).contains(&attempts) || start.elapsed() > 2 * limit, "{attempts}");
        assert!(patience.is_thin());
        assert!(!patience.pause(), "it stays at its end");
    }

    #[test]
    fn without_patience_there_is_no_waiting() {
        let mut patience = Patience::new(Duration::ZERO);
        assert!(!patience.pause());
        assert!(patience.start.is_none(), "it didn't even read the clock");
        assert!(Patience::new(Duration::MAX).pause());
    }
}
