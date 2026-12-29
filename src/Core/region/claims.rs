//! Claim cells: each thread says which slots it is about to take, before taking them.
//!
//! This is what makes crash recovery safe. A slot that is claimed but unfinished may be
//! repaired only if no live process's cell covers it.
//!
//! # Using it
//!
//! ```ignore
//! let mut op = region.begin_operation()?;        // once per send or receive
//! op.announce(ClaimKind::Storing, channel, 0, 0); // only while writing a large payload
//! loop {
//!     let tail = entry.tail.load(Relaxed);
//!     // ... check that the slot is free ...
//!     op.announce(ClaimKind::Producing, channel, tail, 1);
//!     if entry.tail.compare_exchange(tail, tail + 1, AcqRel, Relaxed).is_ok() { break }
//! }
//! // ... write the slot, then publish its sequence with Release ...
//! op.finish();                                    // or drop it
//! ```
//!
//! Rules for the claiming side:
//! - Announce a position before the compare-and-swap that claims it, and again for each new
//!   position tried.
//! - That compare-and-swap needs `Release` (or stronger) on success.
//! - Finish only after the last claimed slot is published or released, with `Release`.
//!
//! Rules for the checking side (recovery), in this order:
//! 1. See the claim: load `tail` or `head` with `Acquire`, and find the position below it.
//! 2. Read every cell with [`RegionCore::claim_cells`]. A [`CellState::Claimed`] that
//!    [`covers`](Claim::covers) the position protects the slot unless its owner is
//!    [`Dead`](super::Liveness::Dead). `Unknown` counts as alive.
//! 3. Load the slot's sequence again with `Acquire`. If it moved, the owner just finished.
//!
//! Step 1 makes the winner's announcement visible to step 2. If step 2 finds the cell idle or
//! with a later claim instead, it also sees the publication that came before, so step 3
//! notices it.
//!
//! A claim is a single word, so a process that is killed or paused at any moment leaves
//! either the old claim or the new one, and never stops the recovery of slots that neither
//! covers. The word has no room for the exact count, nor for all of the position:
//! - The count is rounded up to a power of two. The extra positions are later than the claim.
//!   They are protected only until the owner finishes, which waits for nobody. An owner that
//!   is paused delays them no more than its real claim does: if it has claimed, its own slots
//!   come first, and if not, it protects slots of others in either case until it goes on.
//! - Positions repeat after 2^48 messages, which could only protect a slot needlessly.
//!
//! # Waiting consumers
//!
//! A channel's `waiters` counts consumers that sleep. A consumer that is killed asleep never
//! takes itself off, so each thread also records in its cell that it is counted, in steps
//! around every change ([`Operation::wait_step`]). [`Mapping::leaked_waiters`] compares the two.

use std::cell::{Cell, RefCell};
use std::io;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};

use super::channels::ChannelHandle;
use super::failpoint::failpoint;
use super::mapping::Mapping;
use super::process::OwnerId;
use super::RegionCore;
use crate::DmxpError;
use crate::MPMC::Buffer::layout::{ClaimCell, MAX_CHANNELS, MAX_CLAIM_CELLS};

/// `ClaimCell::claim` of a thread between operations. Otherwise, from the lowest bit up:
/// 48 bits position, 5 bits log2 of the count, 8 bits channel, 3 bits `ClaimKind`.
const IDLE: u64 = 0;
const POSITION_MASK: u64 = (1 << COUNT_SHIFT) - 1;
const COUNT_SHIFT: u32 = 48;
const CHANNEL_SHIFT: u32 = 53;
const KIND_SHIFT: u32 = 61;
const MAX_COUNT_LOG: u32 = 31;
const _: () = assert!(MAX_CHANNELS <= 1 << (KIND_SHIFT - CHANNEL_SHIFT));

#[inline]
fn pack(kind: ClaimKind, channel: u32, position: u64, count: u64) -> u64 {
    // Rounded up. The largest value stands for any number, see `unpack_count`.
    let count_log = (u64::BITS - count.saturating_sub(1).leading_zeros()).min(MAX_COUNT_LOG);
    (kind as u64) << KIND_SHIFT
        | (channel as u64 % MAX_CHANNELS as u64) << CHANNEL_SHIFT
        | (count_log as u64) << COUNT_SHIFT
        | position & POSITION_MASK
}

fn unpack_count(word: u64) -> u64 {
    match (word >> COUNT_SHIFT) as u32 & MAX_COUNT_LOG {
        MAX_COUNT_LOG => u64::MAX,
        log => 1 << log,
    }
}

/// What a claim is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum ClaimKind {
    /// Writing a large payload to the store. No slot is claimed yet, so position and count
    /// are unused.
    Storing = 1,
    /// Claiming slots at `tail`.
    Producing = 2,
    /// Claiming slots at `head`.
    Consuming = 3,
    /// Not a claim: `count` messages, exactly, that were received but not handed to the caller yet.
    /// See [`HeldMessages`].
    Holding = 4,
}

impl ClaimKind {
    fn from_raw(raw: u64) -> Option<Self> {
        match raw {
            1 => Some(Self::Storing),
            2 => Some(Self::Producing),
            3 => Some(Self::Consuming),
            4 => Some(Self::Holding),
            _ => None,
        }
    }
}

/// A consistent copy of a busy cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claim {
    pub owner: OwnerId,
    /// Unchanged from the first announcement of a send or receive to its end, so a changed
    /// number, or an idle cell, means that the operation has finished.
    pub operation: u64,
    pub kind: ClaimKind,
    pub channel: u32,
    /// The low 48 bits.
    pub position: u64,
    /// At least as many as were announced: rounded up to a power of two.
    pub count: u64,
}

impl Claim {
    /// Does this claim include slot `position` of `channel`?
    pub fn covers(&self, kind: ClaimKind, channel: u32, position: u64) -> bool {
        matches!(kind, ClaimKind::Producing | ClaimKind::Consuming)
            && self.kind == kind
            && self.channel == channel
            // Compared like the cursors, which wrap. Positions before the claim give a huge offset.
            && position.wrapping_sub(self.position) & POSITION_MASK < self.count
    }
}

/// What a checker sees in one cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CellState {
    /// Belongs to no thread.
    Free,
    /// Belongs to a thread that is between operations. `operation` is its latest one.
    Idle { owner: OwnerId, operation: u64 },
    Claimed(Claim),
    /// Passed from thread to thread faster than we could read it. Unlike the other states,
    /// this can't last, even if a process is paused: look again.
    Changing { owner: OwnerId },
}

impl ClaimCell {
    /// End the claim. Release: whoever sees this also sees the slot published or released.
    #[inline]
    fn set_idle(&self) {
        failpoint!("cell.clearing");
        self.claim.store(IDLE, Ordering::Release);
    }

    pub(super) fn read(&self) -> CellState {
        const ATTEMPTS: usize = 16;
        for _ in 0..ATTEMPTS {
            let Some(owner) = OwnerId::from_raw(self.owner.load(Ordering::Acquire)) else {
                return CellState::Free;
            };
            // Acquire pairs with `announce` and `set_idle`. The claim comes first. Then
            // `operation` is its number or, if that operation has finished meanwhile, a later
            // one, but never an earlier one. Acquire there too: whoever sees a later number
            // also sees what the earlier operation published.
            let claim = self.claim.load(Ordering::Acquire);
            let operation = self.operation.load(Ordering::Acquire);
            // The next owner's claim comes after its own change of `owner`, which we would see.
            if self.owner.load(Ordering::Acquire) != owner.raw() {
                std::hint::spin_loop();
                continue;
            }
            // Idle. Only damaged memory has another unknown kind, which says nothing about any slot.
            let Some(kind) = ClaimKind::from_raw(claim >> KIND_SHIFT) else {
                return CellState::Idle { owner, operation };
            };
            return CellState::Claimed(Claim {
                owner,
                operation,
                kind,
                channel: (claim >> CHANNEL_SHIFT) as u32 % MAX_CHANNELS as u32,
                position: claim & POSITION_MASK,
                count: match kind {
                    ClaimKind::Storing => 0,
                    ClaimKind::Holding => self.held.load(Ordering::Acquire),
                    _ => unpack_count(claim),
                },
            });
        }
        match OwnerId::from_raw(self.owner.load(Ordering::Acquire)) {
            Some(owner) => CellState::Changing { owner },
            None => CellState::Free,
        }
    }

    fn release(&self) {
        self.claim.store(IDLE, Ordering::Release);
        self.held.store(0, Ordering::Release);
        // Only a dead owner can have been counted as waiting. `waiters` is put right later,
        // when nothing accounts for the difference any more.
        let step = self.wait_step.load(Ordering::Relaxed);
        self.wait_step.store(step.wrapping_add(3) & !3, Ordering::Release);
        // Last, so that the next owner never inherits a busy cell.
        self.owner.store(0, Ordering::Release);
    }
}

impl Mapping {
    pub(super) fn release_claim_cells(&self, owner: OwnerId) {
        for index in 0..MAX_CLAIM_CELLS {
            let cell = self.claim_cell(index);
            if cell.owner.load(Ordering::Acquire) == owner.raw() {
                cell.release();
            }
        }
    }

    /// How many of a channel's `waiters` belong to nobody, because their threads were killed.
    /// `None` if threads kept starting and stopping to wait, so that we can't tell.
    ///
    /// Call after recovering dead processes, whose cells would otherwise still count. Under
    /// `admin.lock`, subtracting the result from `waiters` is right even if others change it
    /// meanwhile: what was leaked stays leaked.
    pub(super) fn leaked_waiters(&self, channel: u32, waiters: &AtomicU32) -> Option<u32> {
        const ATTEMPTS: usize = 50;
        // Every change of `waiters` lies between two steps of the cell. So if no cell moved
        // between the two passes, `waiters` held exactly the registered threads plus the leak.
        // The acquire loads make this work: whoever sees a changed `waiters` also sees the
        // step before that change, and whoever sees the step after it also sees the change.
        let steps = || (0..MAX_CLAIM_CELLS).map(|index| self.claim_cell(index)).map(|cell| {
            (cell.wait_step.load(Ordering::Acquire), cell.wait_channel.load(Ordering::Relaxed))
        });
        for _ in 0..ATTEMPTS {
            let before: Vec<(u64, u32)> = steps().collect();
            let on_channel = || before.iter().filter(|(step, on)| step % 4 != 0 && *on == channel);
            if on_channel().any(|(step, _)| step % 4 != 2) {
                continue; // Someone is just changing it.
            }
            let counted = waiters.load(Ordering::Acquire);
            if steps().zip(&before).all(|(now, before)| now.0 == before.0) {
                return Some(counted.saturating_sub(on_channel().count() as u32));
            }
        }
        None
    }

    fn allocate_claim_cell(&self, owner: OwnerId) -> io::Result<usize> {
        // Start at a different place in each process, so they rarely compete.
        let start = owner.index() * (MAX_CLAIM_CELLS / crate::MPMC::Buffer::layout::MAX_PROCESSES);
        (0..MAX_CLAIM_CELLS)
            .map(|i| (start + i) % MAX_CLAIM_CELLS)
            .find(|&index| {
                // Acquire pairs with the release in `ClaimCell::release`.
                self.claim_cell(index)
                    .owner
                    .compare_exchange(0, owner.raw(), Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            })
            .ok_or_else(|| DmxpError::TableFull("threads using this region").into())
    }
}

/// A cell that belongs to the current thread.
struct ThreadCell {
    region: Weak<RegionCore>,
    /// `RegionCore::local_id`; cheaper to compare than the `Weak`.
    region_id: u64,
    index: usize,
    /// Used by an `Operation`, or in `SPARE`. A nested operation gets a cell of its own.
    busy: bool,
}

#[derive(Default)]
struct ThreadCells(Vec<ThreadCell>);

impl Drop for ThreadCells {
    /// The thread is exiting: return its cells.
    fn drop(&mut self) {
        SPARE.set(NO_CELL);
        for cell in &self.0 {
            // If the region is closed, closing it already freed the cell. If we are in a
            // forked child, the cell belongs to the parent.
            if let Some(core) = cell.region.upgrade() {
                if core.check_fork().is_ok() {
                    core.map.claim_cell(cell.index).release();
                }
            }
        }
    }
}

thread_local! {
    static CELLS: RefCell<ThreadCells> = RefCell::default();
    /// The cell that this thread used last, as `region_id` and `index`, unless it is in use.
    /// This saves nearly every operation from searching `CELLS`.
    static SPARE: Cell<(u64, usize)> = const { Cell::new(NO_CELL) };
}

/// No region has the ID 0.
const NO_CELL: (u64, usize) = (0, 0);

/// One send or receive by the current thread. See the [module docs](self).
///
/// Dropping it is the same as `finish`. That includes a panic between claiming and
/// publishing, after which the slot counts as abandoned.
pub struct Operation<'r> {
    core: &'r RegionCore,
    cell: &'r ClaimCell,
    index: usize,
    number: u64,
    announced: bool,
    /// The cell belongs to this thread.
    _not_send: PhantomData<*const ()>,
}

impl RegionCore {
    /// Start a send or receive. The first call in each thread allocates a cell; after that it
    /// touches only this thread's memory. Fails if the table is full, or after `fork()`.
    #[inline]
    pub fn begin_operation(&self) -> io::Result<Operation<'_>> {
        self.check_usable()?;
        let spare = SPARE.with(|spare| {
            let (region_id, index) = spare.get();
            (region_id == self.local_id).then(|| {
                spare.set(NO_CELL);
                index
            })
        });
        let index = match spare {
            Some(index) => index,
            None => self.find_thread_cell()?,
        };
        let cell = self.map.claim_cell(index);
        Ok(Operation {
            core: self,
            cell,
            index,
            // Only this thread changes it. It keeps counting across owners of the cell, so a
            // number never comes back.
            number: cell.operation.load(Ordering::Relaxed).wrapping_add(1),
            announced: false,
            _not_send: PhantomData,
        })
    }

    /// Pick a cell of this thread that is not busy, or allocate one, and mark it busy.
    #[cold]
    fn find_thread_cell(&self) -> io::Result<usize> {
        CELLS
            .try_with(|cells| {
                let cells = &mut cells.borrow_mut().0;
                if let Some(cell) = cells.iter_mut().find(|cell| cell.region_id == self.local_id && !cell.busy) {
                    cell.busy = true;
                    return Ok(cell.index);
                }
                // Also forget regions that are closed.
                cells.retain(|cell| cell.region.strong_count() > 0);
                let index = self.map.allocate_claim_cell(self.owner)?;
                cells.push(ThreadCell {
                    region: self.weak.clone(),
                    region_id: self.local_id,
                    index,
                    busy: true,
                });
                Ok(index)
            })
            .unwrap_or_else(|_| Err(io::Error::other("this thread is exiting")))
    }

    /// Read one cell.
    ///
    /// Panics if `index` is `MAX_CLAIM_CELLS` or more.
    pub fn claim_cell(&self, index: usize) -> CellState {
        self.map.claim_cell(index).read()
    }

    /// Read every cell in turn, skipping free ones. Each is consistent in itself; they aren't
    /// read at a single moment, which the rules in the [module docs](self) allow for.
    pub fn claim_cells(&self) -> impl Iterator<Item = (usize, CellState)> + '_ {
        (0..MAX_CLAIM_CELLS)
            .map(|index| (index, self.claim_cell(index)))
            .filter(|(_, state)| *state != CellState::Free)
    }
}

impl Operation<'_> {
    /// Say what this thread is about to claim. Replaces the previous announcement.
    #[inline]
    pub fn announce(&mut self, kind: ClaimKind, channel: u32, position: u64, count: u64) {
        if !std::mem::replace(&mut self.announced, true) {
            // Before the claim, and Release: see `ClaimCell::read`.
            self.cell.operation.store(self.number, Ordering::Release);
        }
        failpoint!("cell.changing");
        // Release: whoever sees this claim also sees its operation number, and that the slots
        // of the thread's previous claim are published or released.
        self.cell.claim.store(pack(kind, channel, position, count), Ordering::Release);
    }

    /// Call before and after adding this thread to `channel`'s `waiters`, and again before and
    /// after taking it off.
    pub(crate) fn wait_step(&mut self, channel: u32) {
        let step = self.cell.wait_step.load(Ordering::Relaxed);
        if step % 4 == 0 {
            self.cell.wait_channel.store(channel, Ordering::Relaxed);
        }
        // Release: see `leaked_waiters`. Only this thread changes it.
        self.cell.wait_step.store(step.wrapping_add(1), Ordering::Release);
    }

    /// Index of the cell in use, for diagnostics.
    pub fn cell_index(&self) -> usize {
        self.index
    }

    /// Everything claimed is published or released.
    pub fn finish(self) {}
}

impl Drop for Operation<'_> {
    fn drop(&mut self) {
        // After a fork the shared cell belongs to the parent.
        if self.core.check_fork().is_err() {
            return;
        }
        if self.announced {
            self.cell.set_idle();
        }
        let previous = SPARE.replace((self.core.local_id, self.index));
        if previous != NO_CELL {
            put_back(previous);
        }
    }
}

/// `SPARE` holds one cell, so this one is no longer in it.
#[cold]
fn put_back((region_id, index): (u64, usize)) {
    // If this fails, the thread is exiting and has returned its cells.
    let _ = CELLS.try_with(|cells| {
        let cells = &mut cells.borrow_mut().0;
        if let Some(cell) = cells.iter_mut().find(|cell| (cell.region_id, cell.index) == (region_id, index)) {
            cell.busy = false;
        }
    });
}

/// Tells the region how many messages this process has taken off a channel without handing
/// them to the application yet. If the process dies, recovery counts them as lost.
///
/// Uses a claim cell of its own, because the messages belong to no thread.
pub(crate) struct HeldMessages {
    handle: Arc<ChannelHandle>,
    index: usize,
}

impl HeldMessages {
    /// Fails if the table is full.
    pub(crate) fn new(handle: Arc<ChannelHandle>) -> io::Result<Self> {
        let core = handle.region();
        core.check_usable()?;
        let index = core.map.allocate_claim_cell(core.owner)?;
        // The number itself is in `held`, which is 0 in a new cell.
        let claim = pack(ClaimKind::Holding, handle.channel(), 0, 0);
        core.map.claim_cell(index).claim.store(claim, Ordering::Release);
        Ok(Self { handle, index })
    }

    /// `&mut`, because only one thread at a time may write a cell.
    pub(crate) fn set(&mut self, count: usize) {
        let cell = self.handle.region().map.claim_cell(self.index);
        cell.held.store(count as u64, Ordering::Release);
    }
}

impl Drop for HeldMessages {
    fn drop(&mut self) {
        let core = self.handle.region();
        // After a fork the shared cell belongs to the parent.
        if core.check_fork().is_ok() {
            core.map.claim_cell(self.index).release();
        }
    }
}

impl ClaimCell {
    /// Forget the messages that dead process `owner` held. Does nothing if the cell has
    /// another owner by now.
    pub(super) fn clear_held(&self, owner: OwnerId) {
        if self.owner.load(Ordering::Acquire) == owner.raw() {
            self.held.store(0, Ordering::Release);
        }
    }
}
