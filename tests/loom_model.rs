//! Loom models of the lock-free protocols: every interleaving, and every reordering that the
//! memory model allows, of a few threads.
//!
//! These are models. They repeat the steps and orderings of the real code, whose atomics live
//! in shared memory where loom's can't. If you change the originals, change them here:
//! - `Operation::announce`, `ClaimCell::set_idle` and `read`, `RingBuffer::claim_tail` and `publish`,
//!   `repair_channel`
//! - `RingBuffer::wait_for_data` and `signal_consumers`
//! - `Operation::wait_step` and `Mapping::leaked_waiters`
//! - `RingBuffer::claim_tail`, `update_view`, `has_message` and `Mapping::finish_growth`
//! - `Claims::announce_storing`, the store's `reserve` and `seal`, and `Core::region::leftovers`
//!
//! The `should_panic` tests break one step each, to show that the model would notice.
//!
//! Run with `cargo test --release --features loom --test loom_model`.

use loom::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering::*};
use loom::sync::{Arc, Condvar, Mutex};
use loom::thread;

#[derive(Clone, Copy, PartialEq)]
enum Bug {
    None,
    AnnounceAfterClaim,
    RelaxedClaim,
    NoSecondLook,
    IdleBeforePublishing,
    RelaxedAnnouncement,
    NumberAfterClaim,
    RelaxedNumber,
    NoProducerFence,
    NoConsumerFence,
    NoFirstStep,
    OnePass,
    NoStoringFence,
    SearchBeforeNoting,
    NoGrowthsInTail,
    NoSeal,
    NoGrowthCheck,
}

// ── Claims ───────────────────────────────────────────────────────────────────

const IDLE: u64 = u64::MAX;

/// A claim cell. Kind, channel and count are left out: it holds `IDLE` or one position.
///
/// The owner never loads anything it wrote itself. When loom decides what may conflict, it
/// only looks at the last access to an atomic, so a load by the owner would hide its store.
struct ClaimCell(AtomicU64);

impl ClaimCell {
    fn announce(&self, position: u64, bug: Bug) {
        self.0.store(position, if bug == Bug::RelaxedAnnouncement { Relaxed } else { Release });
    }

    fn set_idle(&self) {
        self.0.store(IDLE, Release);
    }
}

struct Ring {
    tail: AtomicU64,
    sequence: [AtomicU64; 2],
    cells: [ClaimCell; 2],
}

/// One producer sends one message, and announces the next. It never dies, so nobody may touch
/// its slot. The next announcement may hide that the cell was idle, but not the publication.
fn send(ring: &Ring, cell: &ClaimCell, bug: Bug) {
    // Starts with a guess instead of a load, for the same reason as above. A wrong one fails
    // like any other stale value.
    let mut tail = 0;
    loop {
        if bug != Bug::AnnounceAfterClaim {
            cell.announce(tail, bug);
        }
        let success = if bug == Bug::RelaxedClaim { Relaxed } else { AcqRel };
        if let Err(actual) = ring.tail.compare_exchange(tail, tail + 1, success, Relaxed) {
            tail = actual;
            continue;
        }
        if bug == Bug::AnnounceAfterClaim {
            cell.announce(tail, bug);
        }
        if bug == Bug::IdleBeforePublishing {
            cell.set_idle();
        }
        ring.sequence[tail as usize].store(tail + 1, Release);
        cell.set_idle();
        cell.announce(tail + 1, bug);
        return;
    }
}

/// `repair_channel`, when every owner is alive.
fn look_for_abandoned(ring: &Ring, bug: Bug) {
    let tail = ring.tail.load(Acquire);
    for position in 0..tail {
        let sequence = &ring.sequence[position as usize];
        if sequence.load(Acquire) != position {
            continue;
        }
        if ring.cells.iter().any(|cell| cell.0.load(Acquire) == position) {
            continue;
        }
        let finished = bug != Bug::NoSecondLook && sequence.load(Acquire) != position;
        assert!(finished, "took the slot of a live producer");
    }
}

/// `preemptions` limits how often a running thread is interrupted; `None` tries everything.
fn check_claims(producers: usize, bug: Bug, preemptions: Option<usize>) {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = preemptions;
    model.check(move || {
        let cell = || ClaimCell(AtomicU64::new(IDLE));
        let ring = Arc::new(Ring {
            tail: AtomicU64::new(0),
            sequence: [AtomicU64::new(0), AtomicU64::new(1)],
            cells: [cell(), cell()],
        });
        let producers: Vec<_> = (0..producers)
            .map(|index| {
                let ring = Arc::clone(&ring);
                thread::spawn(move || send(&ring, &ring.cells[index], bug))
            })
            .collect();
        look_for_abandoned(&ring, bug);
        // Without this, loom ends a run when this thread does, and tries almost nothing.
        for producer in producers {
            producer.join().unwrap();
        }
    });
}

#[test]
fn a_live_claim_is_never_taken() {
    check_claims(1, Bug::None, None);
}

/// The loser announces a second position after losing the first.
#[test]
fn competing_live_claims_are_never_taken() {
    check_claims(2, Bug::None, Some(3));
}

#[test]
#[should_panic(expected = "took the slot of a live producer")]
fn announcing_after_the_claim_is_caught() {
    check_claims(1, Bug::AnnounceAfterClaim, None);
}

#[test]
#[should_panic(expected = "took the slot of a live producer")]
fn a_claim_without_release_is_caught() {
    check_claims(1, Bug::RelaxedClaim, None);
}

#[test]
#[should_panic(expected = "took the slot of a live producer")]
fn skipping_the_second_look_is_caught() {
    check_claims(1, Bug::NoSecondLook, None);
}

#[test]
#[should_panic(expected = "took the slot of a live producer")]
fn going_idle_before_publishing_is_caught() {
    check_claims(1, Bug::IdleBeforePublishing, None);
}

#[test]
#[should_panic(expected = "took the slot of a live producer")]
fn a_relaxed_announcement_is_caught() {
    check_claims(1, Bug::RelaxedAnnouncement, None);
}

// ── Operation numbers ────────────────────────────────────────────────────────

/// Whoever notes a busy cell's operation number, and later finds the cell idle or with another
/// number, may rely on the send that it saw having finished, and sees what that published.
///
/// The noted number can already be that of the next send. That one began after the look, so
/// nobody relies on it.
fn check_operation_numbers(bug: Bug) {
    loom::model(move || {
        // The claim, the operation number, and which sends have published.
        let shared = Arc::new((AtomicU64::new(IDLE), AtomicU64::new(0), [AtomicU64::new(0), AtomicU64::new(0)]));
        let sender = {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                let (claim, operation, published) = &*shared;
                let order = if bug == Bug::RelaxedNumber { Relaxed } else { Release };
                for number in [1, 2] {
                    if bug != Bug::NumberAfterClaim {
                        operation.store(number, order);
                    }
                    claim.store(number * 10, Release); // storing
                    if bug == Bug::NumberAfterClaim {
                        operation.store(number, order);
                    }
                    claim.store(number * 10 + 1, Release); // producing
                    published[number as usize - 1].store(1, Relaxed);
                    claim.store(IDLE, Release);
                }
            })
        };
        let (claim, operation, published) = &*shared;
        let look = || Some(claim.load(Acquire)).filter(|&claim| claim != IDLE).map(|claim| (claim / 10, operation.load(Acquire)));
        if let Some((send, noted)) = look() {
            if look().map(|(_, number)| number) != Some(noted) {
                assert_eq!(published[send as usize - 1].load(Relaxed), 1, "a live send looked finished");
            }
        }
        sender.join().unwrap();
    });
}

#[test]
fn a_changed_operation_number_means_finished() {
    check_operation_numbers(Bug::None);
}

#[test]
#[should_panic(expected = "a live send looked finished")]
fn numbering_after_the_claim_is_caught() {
    check_operation_numbers(Bug::NumberAfterClaim);
}

#[test]
#[should_panic(expected = "a live send looked finished")]
fn a_relaxed_operation_number_is_caught() {
    check_operation_numbers(Bug::RelaxedNumber);
}

// ── Waking ───────────────────────────────────────────────────────────────────

struct Channel {
    published: AtomicU32,
    signal: AtomicU32,
    waiters: AtomicU32,
    /// Stands for the kernel, which compares the word and goes to sleep in one step.
    kernel: Mutex<()>,
    sleepers: Condvar,
}

/// A missed wakeup leaves the consumer asleep for ever, which loom reports as a deadlock.
/// The real code would sleep for `MAX_SLEEP`.
fn check_wakeup(bug: Bug) {
    loom::model(move || {
        let channel = Arc::new(Channel {
            published: AtomicU32::new(0),
            signal: AtomicU32::new(0),
            waiters: AtomicU32::new(0),
            kernel: Mutex::new(()),
            sleepers: Condvar::new(),
        });
        let producer = {
            let channel = Arc::clone(&channel);
            thread::spawn(move || {
                channel.published.store(1, Release);
                if bug != Bug::NoProducerFence {
                    fence(SeqCst);
                }
                if channel.waiters.load(Relaxed) > 0 {
                    channel.signal.fetch_add(1, Release);
                    let _kernel = channel.kernel.lock().unwrap();
                    channel.sleepers.notify_one();
                }
            })
        };
        let seen = channel.signal.load(Acquire);
        channel.waiters.fetch_add(1, AcqRel);
        if bug != Bug::NoConsumerFence {
            fence(SeqCst);
        }
        if channel.published.load(Acquire) == 0 {
            let kernel = channel.kernel.lock().unwrap();
            if channel.signal.load(Acquire) == seen {
                drop(channel.sleepers.wait(kernel).unwrap());
            }
            assert_eq!(channel.published.load(Acquire), 1, "woken for nothing");
        }
        channel.waiters.fetch_sub(1, AcqRel);
        producer.join().unwrap();
    });
}

#[test]
fn no_wakeup_is_missed() {
    check_wakeup(Bug::None);
}

#[test]
#[should_panic(expected = "deadlock")]
fn a_missing_producer_fence_is_caught() {
    check_wakeup(Bug::NoProducerFence);
}

#[test]
#[should_panic(expected = "deadlock")]
fn a_missing_consumer_fence_is_caught() {
    check_wakeup(Bug::NoConsumerFence);
}

// ── Leaked waiters ───────────────────────────────────────────────────────────

/// One waiter was killed earlier. While another one comes and goes, an answer must be right.
fn check_leaked_waiters(bug: Bug) {
    loom::model(move || {
        let shared = Arc::new((AtomicU64::new(0), AtomicU32::new(1)));
        let waiter = {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                let (step, waiters) = &*shared;
                if bug != Bug::NoFirstStep {
                    step.store(1, Release);
                }
                waiters.fetch_add(1, AcqRel);
                step.store(2, Release);
                step.store(3, Release);
                waiters.fetch_sub(1, AcqRel);
                step.store(4, Release);
            })
        };
        let (step, waiters) = &*shared;
        let before = step.load(Acquire);
        if before % 4 == 0 || before % 4 == 2 {
            let counted = waiters.load(Acquire);
            if bug == Bug::OnePass || step.load(Acquire) == before {
                assert_eq!(counted - (before % 4 == 2) as u32, 1, "wrong number of leaked waiters");
            }
        }
        waiter.join().unwrap();
    });
}

#[test]
fn only_leaked_waiters_are_removed() {
    check_leaked_waiters(Bug::None);
}

#[test]
#[should_panic(expected = "wrong number of leaked waiters")]
fn changing_waiters_without_a_step_before_it_is_caught() {
    check_leaked_waiters(Bug::NoFirstStep);
}

#[test]
#[should_panic(expected = "wrong number of leaked waiters")]
fn looking_at_the_steps_only_once_is_caught() {
    check_leaked_waiters(Bug::OnePass);
}

// ── Leftovers ────────────────────────────────────────────────────────────────

const STORING: u64 = 0;
const SEALED: u64 = 1 << 32;

/// One sender stores a large message in a chunk and publishes it, while the chunk is sealed and
/// a cleaner looks for messages that nobody will send. This one is sent and never received, so
/// it must stay.
fn check_leftovers(bug: Bug) {
    loom::model(move || {
        /// The entries in the chunk and its seal; the slot; and the sender's claim cell.
        struct Shared {
            usage: AtomicU64,
            published: AtomicU64,
            cell: ClaimCell,
        }
        let shared = Arc::new(Shared {
            usage: AtomicU64::new(0),
            published: AtomicU64::new(0),
            cell: ClaimCell(AtomicU64::new(IDLE)),
        });
        let sender = {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                shared.cell.announce(STORING, bug);
                if bug != Bug::NoStoringFence {
                    fence(Release);
                }
                // If it fails, the chunk is sealed and the message goes elsewhere.
                let stored = shared.usage.compare_exchange(0, 1, Relaxed, Relaxed).is_ok();
                if bug == Bug::IdleBeforePublishing {
                    shared.cell.set_idle();
                }
                if stored {
                    shared.published.store(1, Release);
                }
                shared.cell.set_idle();
            })
        };
        shared.usage.fetch_or(SEALED, AcqRel);
        if shared.usage.load(Acquire) == SEALED | 1 {
            let is_referenced = || shared.published.load(Acquire) == 1;
            let early = bug == Bug::SearchBeforeNoting && is_referenced();
            // Otherwise the real one waits, and searches later.
            if shared.cell.0.load(Acquire) == IDLE {
                let referenced = if bug == Bug::SearchBeforeNoting { early } else { is_referenced() };
                assert!(referenced, "freed a message that was sent");
            }
        }
        sender.join().unwrap();
    });
}

#[test]
fn a_message_that_is_sent_is_no_leftover() {
    check_leftovers(Bug::None);
}

#[test]
#[should_panic(expected = "freed a message that was sent")]
fn storing_without_a_fence_is_caught() {
    check_leftovers(Bug::NoStoringFence);
}

#[test]
#[should_panic(expected = "freed a message that was sent")]
fn searching_before_noting_the_sends_is_caught() {
    check_leftovers(Bug::SearchBeforeNoting);
}

#[test]
#[should_panic(expected = "freed a message that was sent")]
fn ending_a_send_before_publishing_is_caught() {
    check_leftovers(Bug::IdleBeforePublishing);
}

// ── Growing ──────────────────────────────────────────────────────────────────

const GROWN: u64 = 1 << 8;
const GROWING: u64 = 1 << 16;
const POSITION: u64 = GROWN - 1;

/// While the channel grows, one sender sends two messages. Each must be in the ring where receivers
/// will look for it. Receivers take everything at once, so there is always room.
fn check_growing(bug: Bug) {
    loom::model(move || {
        struct Shared {
            tail: AtomicU64,
            /// Stands for `admin.lock`. Holds where the current ring starts, once it has grown.
            admin: Mutex<Option<u64>>,
            old: [AtomicU64; 2],
            new: [AtomicU64; 2],
        }
        let zeros = || [AtomicU64::new(0), AtomicU64::new(0)];
        let shared = Arc::new(Shared {
            tail: AtomicU64::new(0),
            admin: Mutex::new(None),
            old: zeros(),
            new: zeros(),
        });
        let sender = {
            let shared = Arc::clone(&shared);
            thread::spawn(move || {
                let mut view = None;
                for _ in 0..2 {
                    let position = loop {
                        let tail = shared.tail.load(Relaxed);
                        if tail & !POSITION != if view.is_some() { GROWN } else { 0 } {
                            view = *shared.admin.lock().unwrap();
                            continue;
                        }
                        if shared.tail.compare_exchange(tail, tail + 1, AcqRel, Relaxed).is_ok() {
                            break tail & POSITION;
                        }
                    };
                    let ring = if view.is_some() { &shared.new } else { &shared.old };
                    ring[position as usize].store(1, Release);
                }
            })
        };
        {
            let mut view = shared.admin.lock().unwrap();
            let tail = match bug {
                Bug::NoSeal => shared.tail.load(Acquire),
                _ => shared.tail.fetch_or(GROWING, AcqRel),
            };
            *view = Some(tail & POSITION);
            let grown = if bug == Bug::NoGrowthsInTail { 0 } else { GROWN };
            shared.tail.store(tail | grown, Release);
        }
        sender.join().unwrap();
        let start = shared.admin.lock().unwrap().unwrap();
        assert_eq!(shared.tail.load(Relaxed) & POSITION, 2, "a position was given out twice");
        for position in 0..2 {
            let ring = if position < start { &shared.old } else { &shared.new };
            assert_eq!(ring[position as usize].load(Relaxed), 1, "a message is in the wrong ring");
        }
    });
}

#[test]
fn a_message_is_always_in_the_right_ring() {
    check_growing(Bug::None);
}

#[test]
#[should_panic(expected = "a message is in the wrong ring")]
fn a_tail_that_does_not_count_growths_is_caught() {
    check_growing(Bug::NoGrowthsInTail);
}

#[test]
#[should_panic(expected = "a position was given out twice")]
fn growing_without_a_seal_is_caught() {
    check_growing(Bug::NoSeal);
}

/// The channel grows and gets a message in the new ring, while a receiver that only knows the old
/// one goes to sleep. As in `check_wakeup`, a missed wakeup is a deadlock.
fn check_wakeup_after_growth(bug: Bug) {
    loom::model(move || {
        let channel = Arc::new(Channel {
            published: AtomicU32::new(0), // `growths`; the message itself is in the new ring
            signal: AtomicU32::new(0),
            waiters: AtomicU32::new(0),
            kernel: Mutex::new(()),
            sleepers: Condvar::new(),
        });
        let message = Arc::new(AtomicU32::new(0));
        let producer = {
            let (channel, message) = (Arc::clone(&channel), Arc::clone(&message));
            thread::spawn(move || {
                channel.published.store(1, Release);
                message.store(1, Release);
                fence(SeqCst);
                if channel.waiters.load(Relaxed) > 0 {
                    channel.signal.fetch_add(1, Release);
                    let _kernel = channel.kernel.lock().unwrap();
                    channel.sleepers.notify_one();
                }
            })
        };
        let seen = channel.signal.load(Acquire);
        channel.waiters.fetch_add(1, AcqRel);
        fence(SeqCst);
        // It finds nothing in the old ring, whatever happens.
        if bug == Bug::NoGrowthCheck || channel.published.load(Acquire) == 0 {
            let kernel = channel.kernel.lock().unwrap();
            if channel.signal.load(Acquire) == seen {
                drop(channel.sleepers.wait(kernel).unwrap());
            }
            assert_eq!(message.load(Acquire), 1, "woken for nothing");
        }
        channel.waiters.fetch_sub(1, AcqRel);
        producer.join().unwrap();
    });
}

#[test]
fn no_wakeup_is_missed_when_the_channel_grows() {
    check_wakeup_after_growth(Bug::None);
}

#[test]
#[should_panic(expected = "deadlock")]
fn sleeping_without_looking_at_growths_is_caught() {
    check_wakeup_after_growth(Bug::NoGrowthCheck);
}
