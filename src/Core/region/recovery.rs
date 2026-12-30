//! Repairing what a process that died left behind. All of it happens under `admin.lock`.
//!
//! A process can be killed after claiming a slot and before finishing with it. Nobody else
//! can get past that slot, so recovery finishes it:
//! - *Claimed for sending, not published:* publish a marker that consumers skip.
//! - *Claimed for receiving, not released:* release it, and count one lost message.
//!
//! The large-message store needs every message acknowledged exactly once: one too many can free
//! a chunk that is still in use. So recovery never acknowledges anything. A dead receiver may
//! have done it already, and what a dead sender left in its slot can be the handle of an
//! earlier message. Payloads that nobody acknowledged stay until [`super::leftovers`] frees them.
//!
//! The rules for telling an abandoned slot from a busy one are in [`super::claims`].
//!
//! The log is also used for growing a channel, see [`super::growth`].
//!
//! The recovering process can be killed too. Every repair is therefore first written to the
//! region's `RecoveryLog`, including the resulting counter values. Whoever takes `admin.lock`
//! next finishes a logged repair before doing anything else, and doing it twice is the same as
//! doing it once.

use std::sync::atomic::{fence, Ordering};

use super::claims::{CellState, Claim, ClaimKind};
use super::failpoint::failpoint;
use super::locks::{AdminGuard, LockDir, Liveness};
use super::mapping::Mapping;
use super::process::OwnerId;
use crate::Core::futex::futex_wake;
use crate::MPMC::Buffer::layout::{tail_position, ChannelEntry, MAX_CHANNELS, MAX_CLAIM_CELLS};
use crate::MPMC::Buffer::view::View;
use crate::MPMC::Structs::Buffer_Structs::{MessageMeta, ABANDONED};

/// Values of `RecoveryLog::action`.
mod action {
    pub const NONE: u32 = 0;
    pub const SKIP_SLOT: u32 = 1;
    pub const RELEASE_SLOT: u32 = 2;
    pub const FORGET_HELD: u32 = 3;
    pub const GROW: u32 = 4;
}

/// Remembers which owners are alive, because asking means opening a file. An owner that dies
/// after we asked still counts as alive, which only delays its recovery.
pub(super) struct Survey<'a> {
    map: &'a Mapping,
    dir: &'a LockDir,
    known: Vec<(OwnerId, bool)>,
}

impl<'a> Survey<'a> {
    pub(super) fn new(map: &'a Mapping, dir: &'a LockDir) -> Self {
        Self { map, dir, known: Vec::new() }
    }

    /// False if we can't tell.
    pub(super) fn is_dead(&mut self, owner: OwnerId) -> bool {
        if let Some(&(_, dead)) = self.known.iter().find(|(known, _)| *known == owner) {
            return dead;
        }
        let dead = self.map.liveness(self.dir, owner) == Liveness::Dead;
        self.known.push((owner, dead));
        dead
    }
}

/// Repair whatever the dead process `owner` left behind, then free its table entries.
///
/// The caller holds `admin.lock` and has established that `owner` is dead, not unknown.
/// If we die partway, the entry is still in use and still dead, so the next process to
/// look repeats this. Every step must therefore be safe to run twice.
pub(super) fn recover_process(map: &Mapping, dir: &LockDir, guard: &AdminGuard, owner: OwnerId) {
    failpoint!("recover.started");
    let mut channels = Vec::new();
    for (index, claim) in claims_of(map, owner) {
        match claim.kind {
            ClaimKind::Producing | ClaimKind::Consuming if !channels.contains(&claim.channel) => {
                channels.push(claim.channel);
            }
            ClaimKind::Holding => count_held(map, guard, index, claim),
            _ => {}
        }
    }
    for channel in channels {
        repair_channel(map, dir, guard, channel);
    }
    failpoint!("recover.repaired");
    // Last: this erases the claim cells, the record of what is left to repair.
    map.release_process(owner);
    failpoint!("recover.released");
}

fn claims_of(map: &Mapping, owner: OwnerId) -> impl Iterator<Item = (usize, Claim)> + '_ {
    (0..MAX_CLAIM_CELLS).filter_map(move |index| match map.claim_cell(index).read() {
        CellState::Claimed(claim) if claim.owner == owner => Some((index, claim)),
        _ => None,
    })
}

/// Finish every abandoned slot of a channel. Returns how many there were.
///
/// It looks at the slots, not at who died, so it also finds a slot that was passed over
/// earlier because a live thread's cell happened to cover it.
pub(super) fn repair_channel(
    map: &Mapping,
    dir: &LockDir,
    guard: &AdminGuard,
    channel: u32,
) -> usize {
    let Ok(Some(geometry)) = map.geometry(guard, channel as usize) else {
        return 0;
    };
    // SAFETY: `geometry` checked the entry, and it stays mapped as long as `map`.
    let entry = unsafe { &*geometry.entry };

    // Step 1 of the checking rules: find claims. Acquire makes the announcement of every claim
    // below these cursors visible to step 2. `head` first, so that it can't pass `tail`.
    let head = entry.head.load(Ordering::Acquire);
    let tail = tail_position(entry.tail.load(Ordering::Acquire));
    let view = geometry.view;
    if !view.can_hold(head, tail) {
        return 0; // Damaged. Don't guess.
    }
    // Nothing older can be unfinished: its slot was needed for the claims below `tail`, or the
    // channel couldn't have grown.
    let mut abandoned: Vec<(ClaimKind, u64)> = view
        .old_positions()
        .chain(view.current_positions(tail))
        .filter_map(|position| {
            let sequence = view.band(position).sequence(position).load(Ordering::Acquire);
            if sequence == position {
                Some((ClaimKind::Producing, position))
            } else if sequence == position + 1 && position < head {
                Some((ClaimKind::Consuming, position))
            } else {
                None
            }
        })
        .collect();

    // Step 2: whatever a cell covers is in use, unless its owner is known to be dead.
    let mut survey = Survey::new(map, dir);
    for index in 0..MAX_CLAIM_CELLS {
        if abandoned.is_empty() {
            return 0;
        }
        match map.claim_cell(index).read() {
            CellState::Claimed(claim) => {
                let covered = |&(kind, position): &_| claim.covers(kind, channel, position);
                if abandoned.iter().any(covered) && !survey.is_dead(claim.owner) {
                    abandoned.retain(|slot| !covered(slot));
                }
            }
            // It may cover anything. This lasts for an instant only, so look again later.
            CellState::Changing { .. } => return 0,
            _ => {}
        }
    }

    // Step 3: if the sequence moved, the owner finished before we read its cell.
    abandoned.retain(|&(kind, position)| {
        let sequence = view.band(position).sequence(position).load(Ordering::Acquire);
        sequence == unfinished_sequence(kind, position)
    });
    for &(kind, position) in &abandoned {
        // The consumer may have died on a slot without a message.
        // SAFETY: inside the checked ring, and nobody else can be using the slot.
        let lost = kind == ClaimKind::Consuming && !unsafe { &(*view.slot(position)).meta }.is_abandoned();
        let action = match kind {
            ClaimKind::Consuming => action::RELEASE_SLOT,
            _ => action::SKIP_SLOT,
        };
        repair(map, guard, Repair { action, channel, target: position, owner: 0, lost: lost as u64, slots: 1 });
    }
    if !abandoned.is_empty() {
        wake_consumers(entry);
    }
    abandoned.len()
}

fn unfinished_sequence(kind: ClaimKind, position: u64) -> u64 {
    position.wrapping_add((kind == ClaimKind::Consuming) as u64)
}

/// Messages that the dead process had received but its application never got.
fn count_held(map: &Mapping, guard: &AdminGuard, index: usize, claim: Claim) {
    let channel_exists = matches!(map.geometry(guard, claim.channel as usize), Ok(Some(_)));
    if claim.count > 0 && channel_exists {
        repair(map, guard, Repair {
            action: action::FORGET_HELD,
            channel: claim.channel,
            target: index as u64,
            owner: claim.owner.raw(),
            lost: claim.count,
            slots: 0,
        });
    }
}

struct Repair {
    action: u32,
    channel: u32,
    target: u64,
    owner: u64,
    /// What to add to the channel's counters.
    lost: u64,
    slots: u64,
}

/// Log a repair, then do it. `channel` must exist.
fn repair(map: &Mapping, guard: &AdminGuard, repair: Repair) {
    let log = map.recovery_log();
    let ext = map.channel_ext(repair.channel as usize);
    // These counters only change under admin.lock, so nobody adds to them meanwhile.
    let lost = ext.lost_messages.load(Ordering::Relaxed).wrapping_add(repair.lost);
    let slots = ext.recovered_slots.load(Ordering::Relaxed).wrapping_add(repair.slots);
    log.channel.store(repair.channel, Ordering::Relaxed);
    log.target.store(repair.target, Ordering::Relaxed);
    log.owner.store(repair.owner, Ordering::Relaxed);
    log.lost_messages.store(lost, Ordering::Relaxed);
    log.recovered_slots.store(slots, Ordering::Relaxed);
    failpoint!("recover.logging");
    // Release: whoever sees the action also sees the fields above.
    log.action.store(repair.action, Ordering::Release);
    failpoint!("recover.logged");
    finish_repair(map, guard);
}

/// Log that `channel` gets the ring at `offset`, then do it.
pub(super) fn grow(map: &Mapping, guard: &AdminGuard, channel: u32, offset: u64, capacity: usize) {
    let log = map.recovery_log();
    log.channel.store(channel, Ordering::Relaxed);
    log.target.store(offset, Ordering::Relaxed);
    log.owner.store(capacity as u64, Ordering::Relaxed);
    // Release: as in `repair`.
    log.action.store(action::GROW, Ordering::Release);
    failpoint!("grow.logged");
    finish_repair(map, guard);
}

/// Do the logged repair, if there is one. Safe to repeat from any point.
pub(super) fn finish_repair(map: &Mapping, guard: &AdminGuard) {
    let log = map.recovery_log();
    let action = log.action.load(Ordering::Acquire);
    if action == action::NONE {
        return;
    }
    let channel = log.channel.load(Ordering::Relaxed);
    let target = log.target.load(Ordering::Relaxed);
    if action == action::GROW {
        // Not below, because `geometry` doesn't accept a channel that is halfway.
        map.finish_growth(guard, channel, target, log.owner.load(Ordering::Relaxed));
        log.action.store(action::NONE, Ordering::Release);
        failpoint!("grow.finished");
        return;
    }
    // Channels only change under admin.lock, whose next holder comes here first. So a channel
    // that doesn't exist means that the log is damaged.
    if let Ok(Some(geometry)) = map.geometry(guard, channel as usize) {
        let view = geometry.view;
        match action {
            action::SKIP_SLOT => publish_marker(&view, target),
            action::RELEASE_SLOT => {
                let released = view.band(target).released(target);
                move_sequence(&view, target, target.wrapping_add(1), released);
            }
            action::FORGET_HELD => {
                let owner = OwnerId::from_raw(log.owner.load(Ordering::Relaxed));
                if let (Some(owner), 0..MAX_CLAIM_CELLS) = (owner, target as usize) {
                    map.claim_cell(target as usize).clear_held(owner);
                }
            }
            _ => {}
        }
        failpoint!("recover.applied");
        let ext = map.channel_ext(channel as usize);
        ext.lost_messages.store(log.lost_messages.load(Ordering::Relaxed), Ordering::Relaxed);
        ext.recovered_slots.store(log.recovered_slots.load(Ordering::Relaxed), Ordering::Relaxed);
        failpoint!("recover.counted");
    }
    // Release: the repair is complete before the log says so.
    log.action.store(action::NONE, Ordering::Release);
    failpoint!("recover.cleared");
}

fn publish_marker(view: &View, position: u64) {
    // Once the marker is out, the slot belongs to consumers, so a repeat must not write to it.
    if view.band(position).sequence(position).load(Ordering::Acquire) != position {
        return;
    }
    // Replaces all of it: an old large-message handle must not look valid.
    // SAFETY: inside the checked ring. The slot is claimed but unpublished and its owner is
    // dead, so nobody else reads or writes its contents.
    unsafe {
        let meta = std::ptr::addr_of_mut!((*view.slot(position)).meta);
        meta.write_volatile(MessageMeta { overflow: ABANDONED, ..Default::default() });
    }
    failpoint!("recover.marked");
    move_sequence(view, position, position, position.wrapping_add(1));
}

/// Like the owner's own store. A compare-and-swap, so that repeating it does nothing.
fn move_sequence(view: &View, position: u64, from: u64, to: u64) {
    let sequence = view.band(position).sequence(position);
    // Release: hands the slot over, as `publish` and `release` do.
    let _ = sequence.compare_exchange(from, to, Ordering::Release, Ordering::Relaxed);
}

/// Everyone, since any number of messages may have been behind the repaired slots. If we die
/// before this, they look again by themselves after `MAX_SLEEP`.
fn wake_consumers(entry: &ChannelEntry) {
    // As in `RingBuffer::signal_consumers`.
    fence(Ordering::SeqCst);
    if entry.waiters.load(Ordering::Relaxed) > 0 {
        entry.signal.fetch_add(1, Ordering::Release);
        futex_wake(&entry.signal, u32::MAX);
    }
}

impl Mapping {
    /// Recover every process that died without closing the region. Returns how many.
    pub(super) fn recover_dead(&self, dir: &LockDir, guard: &AdminGuard) -> usize {
        let dead: Vec<OwnerId> = self.dead_processes(dir).collect();
        for &owner in &dead {
            recover_process(self, dir, guard, owner);
        }
        self.remove_leaked_waiters(guard);
        dead.len()
    }

    /// Take killed consumers off the `waiters` counts. While a count is too high, every send
    /// makes a needless system call.
    fn remove_leaked_waiters(&self, _guard: &AdminGuard) {
        for (channel, leaked) in self.channels_with_leaked_waiters() {
            let waiters = self.waiters(channel);
            // Never below zero, whatever the memory holds.
            let _ = waiters.fetch_update(Ordering::AcqRel, Ordering::Relaxed, |waiters| {
                waiters.checked_sub(leaked)
            });
        }
    }

    /// Without `admin.lock` this is only a hint.
    pub(super) fn channels_with_leaked_waiters(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        (0..MAX_CHANNELS as u32).filter_map(|channel| {
            let waiters = self.waiters(channel);
            if !self.is_active(channel as usize) || waiters.load(Ordering::Relaxed) == 0 {
                return None;
            }
            let leaked = self.leaked_waiters(channel, waiters)?;
            (leaked > 0).then_some((channel, leaked))
        })
    }
}
