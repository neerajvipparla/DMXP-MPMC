//! Freeing large messages that crashes left in the store.
//!
//! A large message counts against the store's limit until its receiver acknowledges it. If the
//! sender dies before publishing it, or the receiver before acknowledging it, nobody ever
//! will. The store frees whole chunks, so we look for *sealed* chunks (those that accept no
//! more data) that nothing refers to any more:
//!
//! 1. **List** sealed chunks that have unacknowledged entries.
//! 2. **Note** every send that is going on now, from the claim cells.
//! 3. **Wait** until each of those sends has ended, or its process is dead.
//! 4. **Search** every slot of every channel, under `admin.lock`, for handles into the chunks.
//! 5. **Free** the chunks without any.
//!
//! # Why no message is freed that someone can still receive
//!
//! *Every send that stored something in a listed chunk is noted in step 2, or has ended.* A
//! send announces `Storing` before it reserves space, with a release fence in between
//! (`RingBuffer::announce_storing`). Reserving and sealing are read-modify-writes of the same
//! word in the chunk, and `stale_chunks` loads that word with `Acquire`. So whoever sees the
//! seal also sees the announcement of every send that got in before it. Nobody gets in after.
//!
//! *When step 4 starts, every handle into a listed chunk is in a published slot, or never will
//! be.* A send keeps its operation number from `Storing` until it has published, and ends it
//! with `Release`. So after step 3 we see everything that those sends published. A dead
//! process publishes nothing more; recovery puts a marker without a handle in its slots.
//!
//! *Step 4 can't miss one while slots change.* A handle stays in one slot from publishing to
//! release. If a slot's sequence moved while we looked, its message was released, and what
//! came after it was sent later, so it can't point into a listed chunk. Receivers release a
//! slot only after copying the payload, so one that is reading, paused or not known to be dead
//! protects it. That is why their claim cells don't matter here.
//!
//! So once a chunk is unreferenced, it stays that way. Being slow, paused or killed between any
//! two steps is harmless, and so are several cleaners at once: the store frees a chunk only
//! once, and finishes what a dead process began. Neither age nor `admin.lock` is needed for
//! any of this. The age limit only avoids useless work, and the lock keeps channels from being
//! created or removed during step 4.
//!
//! Whenever we can't tell (a cell that is changing owners, an owner whose liveness is unknown, a
//! damaged channel), the chunk stays, and a later search looks again.
//!
//! # If you change how messages are received
//!
//! [`handle_in`] decides what counts as a reference. It holds for any slot that isn't released,
//! so messages that were received but must stay until they are acknowledged are covered, as
//! long as their slot is. Two rules must stay true:
//! - A slot is released only after the last use of its payload.
//! - A handle never moves to another slot, or step 4 could look at each of them at the wrong
//!   moment. To move a message (to a dead-letter channel, say), store its payload again, or
//!   hold `admin.lock` from before the new slot is published until the old one is released.
//!
//! # What has to wait
//!
//! - A leftover in a chunk that isn't sealed. That happens when the senders using the chunk
//!   need a new one, or when the store is full. There are at most 8 such chunks in use.
//! - A leftover in the same chunk as an unread message, until that is received.
//! - All leftovers, while a process is frozen (`SIGSTOP`, a debugger) in the middle of a send.
//!   We can't know what it stored. Nothing else waits for it, but if the store fills up meanwhile, large messages are refused until it goes on or dies.
//!   A process whose liveness is unknown has the same effect.

use std::io;
use std::mem::size_of;
use std::ptr::addr_of;
use std::sync::atomic::{fence, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use sfb::{ChunkRef, OverflowHandle, PinnedBlobStore};

use super::claims::{CellState, ClaimKind};
use super::failpoint::failpoint;
use super::locks::{AdminGuard, LockDir};
use super::mapping::{Geometry, Mapping};
use super::process::OwnerId;
use super::recovery::Survey;
use super::{monotonic_ns, RegionCore};
use crate::MPMC::Buffer::layout::{MAX_CHANNELS, MAX_CLAIM_CELLS};
use crate::MPMC::Buffer::Slot;

/// Time between searches by the maintenance threads of all processes together.
const SEARCH_INTERVAL: Duration = Duration::from_secs(30);

/// How long ago a chunk must have been sealed for those searches. Most are read by then.
const MIN_AGE: Duration = Duration::from_secs(30);

/// Time to the next search because the store is full, after one that freed nothing. The store
/// is probably full of unread messages then, and senders that keep trying must not keep
/// `admin.lock` busy.
const FULL_INTERVAL: Duration = Duration::from_millis(100);

/// How long a sender that found the store full waits for `admin.lock`. Whoever has it may be
/// making room.
const FULL_LOCK_TIMEOUT: Duration = Duration::from_millis(100);

/// How long to wait for other sends to end when the caller needs an answer now. Copying the
/// largest message takes a few milliseconds.
const SENDS_TIMEOUT: Duration = Duration::from_millis(20);

/// See [`RegionCore::store_counters`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreCounters {
    /// Chunks freed although they held messages that nobody had acknowledged, because the
    /// processes responsible for them had died.
    pub freed_chunks: u64,
}

/// A send that was going on when the search began.
struct Send {
    cell: usize,
    owner: OwnerId,
    /// `None` until we have seen the cell when it wasn't being written.
    operation: Option<u64>,
}

/// A search between steps 2 and 4.
pub(super) struct Search {
    chunks: Vec<ChunkRef>,
    sends: Vec<Send>,
}

impl Search {
    /// Steps 1 and 2. `None` if there is nothing to free.
    fn start(map: &Mapping, store: &PinnedBlobStore, min_age: Duration) -> Option<Self> {
        // The chunks must come first: see the module docs.
        let chunks = store.stale_chunks(min_age.as_millis() as u64);
        if chunks.is_empty() {
            return None;
        }
        failpoint!("leftovers.listed");
        let sends = (0..MAX_CLAIM_CELLS)
            .filter_map(|cell| match map.claim_cell(cell).read() {
                CellState::Claimed(claim) if may_have_stored(claim.kind) => {
                    Some(Send { cell, owner: claim.owner, operation: Some(claim.operation) })
                }
                CellState::Changing { owner } => Some(Send { cell, owner, operation: None }),
                _ => None,
            })
            .collect();
        failpoint!("leftovers.noted");
        Some(Self { chunks, sends })
    }

    /// Step 3: whether any of the noted sends may still be going on.
    fn is_waiting(&mut self, map: &Mapping, dir: &LockDir) -> bool {
        let mut survey = Survey::new(map, dir);
        self.sends.retain_mut(|send| {
            let same = match map.claim_cell(send.cell).read() {
                // A send never announces another kind. But if its thread has exited, the cell may
                // hold messages for a C consumer now, still with the number of the send.
                CellState::Claimed(claim) if claim.owner == send.owner && may_have_stored(claim.kind) => {
                    // If we don't know the number, this may be a later send, but we can't tell.
                    *send.operation.get_or_insert(claim.operation) == claim.operation
                }
                CellState::Changing { owner } => owner == send.owner,
                _ => false,
            };
            same && !survey.is_dead(send.owner)
        });
        !self.sends.is_empty()
    }

    /// Steps 4 and 5, once `is_waiting` has returned false. Returns how many chunks it freed.
    fn finish(mut self, map: &Mapping, guard: &AdminGuard, store: &PinnedBlobStore) -> usize {
        for channel in 0..MAX_CHANNELS {
            match map.geometry(guard, channel) {
                Ok(Some(channel)) => {
                    for handle in (0..channel.capacity).filter_map(|index| handle_in(&channel, index)) {
                        self.chunks.retain(|chunk| {
                            (chunk.id, chunk.generation) != (handle.page_id, handle.generation)
                        });
                    }
                }
                Ok(None) => {}
                Err(_) => return 0, // Damaged. Don't guess.
            }
            if self.chunks.is_empty() {
                return 0;
            }
        }
        failpoint!("leftovers.searched");
        // Those that were read since step 1 aren't leftovers, and the store frees them itself.
        // Receivers acknowledge before they release, so we see it if they have released.
        let stale = store.stale_chunks(0);
        self.chunks.retain(|chunk| stale.contains(chunk));
        let mut freed = 0;
        for chunk in self.chunks {
            if store.free_chunk(chunk) {
                failpoint!("leftovers.freed");
                // If we die before this, the count is one too low.
                map.recovery_log().freed_chunks.fetch_add(1, Ordering::Relaxed);
                failpoint!("leftovers.counted");
                freed += 1;
            } else if store.stale_chunks(0).contains(&chunk) {
                // Someone keeps the store's lock, and each try would wait for it again while we
                // have `admin.lock`. The next search finds the rest.
                break;
            }
        }
        freed
    }
}

/// Whether an operation in this state can have put something in the store that isn't in a
/// published slot yet. `Producing` doesn't say, so it may.
fn may_have_stored(kind: ClaimKind) -> bool {
    match kind {
        ClaimKind::Storing | ClaimKind::Producing => true,
        // Only what is in a slot, or was copied out of the store already.
        ClaimKind::Consuming | ClaimKind::Holding => false,
    }
}

/// The large message that someone can still get out of slot `index`, if there is one: from
/// publishing until the slot is released, whoever has claimed it.
fn handle_in(channel: &Geometry, index: usize) -> Option<OverflowHandle> {
    let mask = channel.capacity - 1;
    // SAFETY: the masked index is inside the band that `geometry` checked, and `admin.lock`
    // keeps the channel from being removed.
    let slot = unsafe { channel.band.cast::<Slot>().add(index & mask) };
    // SAFETY: as above. No reference to the whole slot, because others may be writing to it.
    let sequence = unsafe { &*addr_of!((*slot).sequence) };
    // Acquire: whoever sees a slot published also sees the message.
    let before = sequence.load(Ordering::Acquire);
    // Free slots have sequence `index` plus some laps, and so do claimed ones that aren't
    // published. Look at anything else, even if it makes no sense.
    if before as usize & mask == index {
        return None;
    }
    // SAFETY: as above, and every bit pattern is valid for these types. The slot may be
    // released and refilled while we copy; a torn copy is thrown away below.
    let (meta, bytes) = unsafe {
        let payload = addr_of!((*slot).payload).cast::<[u8; size_of::<OverflowHandle>()]>();
        (addr_of!((*slot).meta).read_volatile(), payload.read_volatile())
    };
    // Keeps the copies above from being reordered after this load.
    fence(Ordering::Acquire);
    if sequence.load(Ordering::Relaxed) != before {
        return None; // Released, so not needed any more. See the module docs.
    }
    if !meta.is_overflow() || meta.is_abandoned() {
        return None;
    }
    OverflowHandle::from_bytes(&bytes)
}

/// Whether nobody has set `last` to the current time within `interval`.
fn is_due(last: &AtomicU64, interval: Duration) -> bool {
    let (now, last) = (monotonic_ns(), last.load(Ordering::Relaxed));
    // A time in the future can only be garbage.
    last > now || now - last >= interval.as_nanos() as u64
}

impl RegionCore {
    /// Free large messages that processes left in the store when they died, whatever their age.
    /// Returns the number of 32 MB chunks freed.
    ///
    /// There is normally no need to call this. It also happens when the store is full, and about
    /// every 30 seconds while the region is open. Messages that someone can still receive, or is
    /// sending, are never freed. Returns 0 if a send takes too long to wait for.
    pub fn free_leftovers(&self) -> io::Result<usize> {
        let guard = self.lock_admin()?;
        Ok(self.free_leftovers_now(&guard))
    }

    /// The store is full. Free what dead processes left there, unless someone just did or just
    /// found nothing. The caller then tries again, in any case. Its own claim cell must be idle.
    #[cold]
    pub(crate) fn make_room(&self) {
        let last = &self.map.recovery_log().last_full_search_ns;
        let freed_before = self.store_counters();
        if !is_due(last, FULL_INTERVAL) {
            return;
        }
        let Ok(guard) = self.lock_admin_for(FULL_LOCK_TIMEOUT) else { return };
        // While we waited, someone else may have done it.
        if self.store_counters() == freed_before
            && is_due(last, FULL_INTERVAL)
            && self.free_leftovers_now(&guard) == 0
        {
            last.store(monotonic_ns(), Ordering::Relaxed);
        }
    }

    fn free_leftovers_now(&self, guard: &AdminGuard) -> usize {
        // First, because the slots of dead receivers still refer to their messages.
        self.map.recover_dead(&self.dir, guard);
        let Some(mut search) = Search::start(&self.map, &self.store, Duration::ZERO) else {
            return 0;
        };
        let start = Instant::now();
        while search.is_waiting(&self.map, &self.dir) {
            if start.elapsed() > SENDS_TIMEOUT {
                return 0;
            }
            std::thread::sleep(Duration::from_micros(500));
        }
        search.finish(&self.map, guard, &self.store)
    }

    /// The maintenance thread's search. It never waits: `search` keeps what is left to do for
    /// the next round.
    pub(super) fn sweep_leftovers(&self, search: &mut Option<Search>) {
        self.sweep_leftovers_every(SEARCH_INTERVAL, MIN_AGE, search);
    }

    fn sweep_leftovers_every(&self, interval: Duration, min_age: Duration, search: &mut Option<Search>) {
        if search.is_none() {
            let last = &self.map.recovery_log().last_search_ns;
            let seen = last.load(Ordering::Relaxed);
            // One process at a time is enough. If it dies on the way, another one follows.
            let my_turn = self.check_usable().is_ok()
                && is_due(last, interval)
                && last
                    .compare_exchange(seen, monotonic_ns(), Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok();
            if !my_turn {
                return;
            }
            *search = Search::start(&self.map, &self.store, min_age);
        }
        if search.as_mut().is_none_or(|search| search.is_waiting(&self.map, &self.dir)) {
            return;
        }
        if let Ok(guard) = self.try_lock_admin() {
            if let Some(search) = search.take() {
                search.finish(&self.map, &guard, &self.store);
            }
        }
    }

    /// What was freed from the store since the region was created.
    pub fn store_counters(&self) -> StoreCounters {
        // Relaxed: only statistics.
        StoreCounters { freed_chunks: self.map.recovery_log().freed_chunks.load(Ordering::Relaxed) }
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;
    use std::sync::Arc;

    use super::super::claims::HeldMessages;
    use super::super::{Region, RegionName, Role};
    use super::*;

    /// The maintenance thread gives up at a busy send, and goes on in a later round.
    #[test]
    fn a_search_continues_in_later_rounds() {
        let tag = format!("sweep_{}_{:x}", std::process::id(), fastrand::u64(..));
        let region = Region::open(&tag, 1024 * 1024).unwrap();
        // Stored without a claim and never sent. The second one seals the first one's chunk.
        let big = vec![1; 20 * 1024 * 1024];
        for _ in 0..2 {
            region.store().append_shared(&big).unwrap();
        }
        let mut search = None;
        let mut sweep = |interval, min_age| {
            region.sweep_leftovers_every(interval, min_age, &mut search);
            (search.is_some(), region.store_counters().freed_chunks)
        };
        let day = Duration::from_secs(24 * 60 * 60);
        assert_eq!(sweep(Duration::ZERO, day), (false, 0), "too young");
        assert_eq!(sweep(day, Duration::ZERO), (false, 0), "someone just did it");

        let mut send = region.begin_operation().unwrap();
        send.announce(ClaimKind::Storing, 0, 0, 0);
        assert_eq!(sweep(Duration::ZERO, Duration::ZERO), (true, 0));
        send.announce(ClaimKind::Producing, 0, 0, 1);
        assert_eq!(sweep(day, Duration::ZERO), (true, 0), "still the same send");
        send.finish();
        let guard = region.lock_admin().unwrap();
        assert_eq!(sweep(day, Duration::ZERO), (true, 0), "the lock is taken");
        drop(guard);
        assert_eq!(sweep(day, Duration::ZERO), (false, 1));

        drop(region);
        let name = RegionName::new(&tag).unwrap();
        Region::reset_named(&name, false).unwrap();
        std::fs::remove_dir_all(name.lock_dir().unwrap()).unwrap();
    }

    /// A cell that a send used can go to a C consumer, which keeps it until it closes.
    #[test]
    fn a_search_does_not_wait_for_the_next_user_of_a_cell() {
        let tag = format!("reuse_{}_{:x}", std::process::id(), fastrand::u64(..));
        let region = Region::open(&tag, 1024 * 1024).unwrap();
        let big = vec![1; 20 * 1024 * 1024];
        for _ in 0..2 {
            region.store().append_shared(&big).unwrap();
        }
        let mut guard = region.lock_admin().unwrap();
        let channel = region.create_channel(&mut guard, 2, None).unwrap();
        let consumer = Arc::new(region.open_channel(&mut guard, channel, Role::Consumer).unwrap());
        drop(guard);

        let mut search = None;
        let cell = std::thread::scope(|s| {
            // A thread returns its cells when it exits.
            s.spawn(|| {
                let mut send = region.begin_operation().unwrap();
                send.announce(ClaimKind::Storing, 0, 0, 0);
                region.sweep_leftovers_every(Duration::ZERO, Duration::ZERO, &mut search);
                send.cell_index()
            })
            .join()
            .unwrap()
        });
        assert!(search.is_some(), "the send was still going on");
        let held = HeldMessages::new(consumer).unwrap();
        assert!(
            matches!(region.claim_cell(cell), CellState::Claimed(claim) if claim.kind == ClaimKind::Holding),
            "the consumer got another cell, so this tests nothing"
        );
        region.sweep_leftovers_every(Duration::ZERO, Duration::ZERO, &mut search);
        assert_eq!((search.is_some(), region.store_counters().freed_chunks), (false, 1));

        drop(held);
        drop(region);
        let name = RegionName::new(&tag).unwrap();
        Region::reset_named(&name, false).unwrap();
        std::fs::remove_dir_all(name.lock_dir().unwrap()).unwrap();
    }

    /// Say, because the process that has the store's lock is frozen.
    #[test]
    fn a_busy_store_is_not_tried_once_per_chunk() {
        const LEFTOVERS: usize = 8;
        let tag = format!("busy_{}_{:x}", std::process::id(), fastrand::u64(..));
        let region = Region::open(&tag, 1024 * 1024).unwrap();
        let big = vec![1; 17 * 1024 * 1024];
        for _ in 0..=LEFTOVERS {
            region.store().append_shared(&big).unwrap();
        }
        let name = RegionName::new(&tag).unwrap();
        // The same path as `lock_path` in the store.
        let key = name.store_namespace().bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
        });
        let dir = if cfg!(target_os = "macos") {
            let home = std::env::var_os("HOME").unwrap();
            std::path::Path::new(&home).join("Library/Application Support/stable-fragmented-buffer")
        } else {
            "/dev/shm".into()
        };
        let lock = std::fs::File::open(dir.join(format!(".sfb-{key:016x}.lock"))).unwrap();
        // SAFETY: the descriptor is open.
        assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) }, 0);

        let start = Instant::now();
        region.make_room();
        // Each try waits for 100 ms.
        assert!(start.elapsed() < Duration::from_millis(500), "took {:?}", start.elapsed());
        assert_eq!(region.store_counters().freed_chunks, 0);
        drop(lock);
        assert_eq!(region.free_leftovers().unwrap(), LEFTOVERS);

        drop(region);
        Region::reset_named(&name, false).unwrap();
        std::fs::remove_dir_all(name.lock_dir().unwrap()).unwrap();
    }
}
