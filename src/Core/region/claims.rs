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
//!    [`covers`](Claim::covers) the position, or a [`CellState::Changing`], protects the slot
//!    unless its owner is [`Dead`](super::Liveness::Dead). `Unknown` counts as alive.
//! 3. Load the slot's sequence again with `Acquire`. If it moved, the owner just finished.
//!
//! Step 1 makes the winner's announcement visible to step 2. If step 2 finds the cell idle
//! instead, it also sees the publication that came before, so step 3 notices it.
//!
//! A dead owner's `Changing` cell covers nothing: cells only change before the claim or
//! after the publication.
//!
//! # Waiting consumers
//!
//! A channel's `waiters` counts consumers that sleep. A consumer that is killed asleep never
//! takes itself off, so each thread also records in its cell that it is counted, in steps
//! around every change ([`Operation::wait_step`]). [`Mapping::leaked_waiters`] compares the two.

use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;
use std::sync::atomic::{fence, AtomicU32, Ordering};
use std::sync::{Arc, Weak};

use super::channels::ChannelHandle;
use super::failpoint::failpoint;
use super::mapping::Mapping;
use super::process::OwnerId;
use super::RegionCore;
use crate::DmxpError;
use crate::MPMC::Buffer::layout::{ClaimCell, MAX_CLAIM_CELLS};

const IDLE: u32 = 0;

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
    /// Not a claim: `count` messages that were received but not handed to the caller yet.
    /// See [`HeldMessages`].
    Holding = 4,
}

impl ClaimKind {
    fn from_raw(raw: u32) -> Option<Self> {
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
    pub position: u64,
    pub count: u64,
}

impl Claim {
    /// Does this claim include slot `position` of `channel`?
    pub fn covers(&self, kind: ClaimKind, channel: u32, position: u64) -> bool {
        matches!(kind, ClaimKind::Producing | ClaimKind::Consuming)
            && self.kind == kind
            && self.channel == channel
            // Subtracting first can't overflow, whatever the cell holds.
            && position.checked_sub(self.position).is_some_and(|offset| offset < self.count)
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
    /// Being written, or unreadable. If the owner is alive, assume that it covers everything
    /// and look again later.
    Changing { owner: OwnerId },
}

impl ClaimCell {
    /// Change the cell so that readers never use a half-written one. Only the owning thread
    /// may call this, or recovery once the owner is dead.
    ///
    /// `fields` must use `Release` for its stores: whoever sees one of the new fields must also
    /// see the odd version. (A release fence before relaxed stores does the same, but on ARM it
    /// costs several times as much, and this runs for every message.)
    #[inline]
    fn write(&self, fields: impl FnOnce(&Self)) {
        // `| 1`: a thread that died while writing leaves the version odd already.
        let changing = self.version.load(Ordering::Relaxed) | 1;
        self.version.store(changing, Ordering::Relaxed);
        failpoint!("cell.changing");
        fields(self);
        // Whoever sees the even version must also see the new fields, and everything this
        // thread did before, such as publishing the slot.
        self.version.store(changing.wrapping_add(1), Ordering::Release);
    }

    /// End the claim. This changes one field, so readers can't see it half done, and the
    /// version can stay. Release: whoever sees it also sees the slot published or released.
    #[inline]
    fn set_idle(&self) {
        failpoint!("cell.clearing");
        self.kind.store(IDLE, Ordering::Release);
    }

    pub(super) fn read(&self) -> CellState {
        /// A write takes nanoseconds, so a few tries nearly always get past it.
        const ATTEMPTS: usize = 16;
        for _ in 0..ATTEMPTS {
            // Acquire pairs with the last store in `write`.
            let before = self.version.load(Ordering::Acquire);
            let Some(owner) = OwnerId::from_raw(self.owner.load(Ordering::Acquire)) else {
                return CellState::Free;
            };
            if before & 1 == 0 {
                let operation = self.operation.load(Ordering::Relaxed);
                let kind = self.kind.load(Ordering::Relaxed);
                let channel = self.channel.load(Ordering::Relaxed);
                let position = self.position.load(Ordering::Relaxed);
                let count = self.count.load(Ordering::Relaxed);
                // Pairs with the release stores of the fields and of `set_idle`, and keeps the
                // second version load after the field loads.
                fence(Ordering::Acquire);
                if self.version.load(Ordering::Relaxed) == before
                    && self.owner.load(Ordering::Relaxed) == owner.raw()
                {
                    if kind == IDLE {
                        return CellState::Idle { owner, operation };
                    }
                    let Some(kind) = ClaimKind::from_raw(kind) else {
                        return CellState::Changing { owner };
                    };
                    return CellState::Claimed(Claim {
                        owner,
                        operation,
                        kind,
                        channel,
                        position,
                        count,
                    });
                }
            }
            std::hint::spin_loop();
        }
        match OwnerId::from_raw(self.owner.load(Ordering::Acquire)) {
            Some(owner) => CellState::Changing { owner },
            None => CellState::Free,
        }
    }

    fn release(&self) {
        // Not `set_idle`: a dead owner may have left the version odd.
        self.write(|cell| cell.kind.store(IDLE, Ordering::Release));
        // Only a dead owner can have been counted as waiting. `waiters` is put right later,
        // when nothing accounts for the difference any more.
        let step = self.wait_step.load(Ordering::Relaxed);
        self.wait_step.store(step.next_multiple_of(4), Ordering::Release);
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

/// Written twice per message, so it gets a cache line of its own: next to something that
/// another thread uses, it would slow both down.
#[derive(Default)]
#[repr(align(128))]
struct Busy(Cell<bool>);

/// A cell that belongs to the current thread.
struct ThreadCell {
    region: Weak<RegionCore>,
    /// `RegionCore::local_id`; cheaper to compare than the `Weak`.
    region_id: u64,
    index: usize,
    /// Used by an `Operation` right now, which clears it. A nested operation gets a cell of
    /// its own.
    busy: Rc<Busy>,
}

#[derive(Default)]
struct ThreadCells(Vec<ThreadCell>);

impl Drop for ThreadCells {
    /// The thread is exiting: return its cells.
    fn drop(&mut self) {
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
}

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
    /// `ThreadCell::busy`. Being an `Rc`, it also keeps the operation on its thread.
    busy: Rc<Busy>,
}

impl RegionCore {
    /// Start a send or receive. The first call in each thread allocates a cell; after that it
    /// touches only this thread's memory. Fails if the table is full, or after `fork()`.
    #[inline]
    pub fn begin_operation(&self) -> io::Result<Operation<'_>> {
        self.check_usable()?;
        let (index, busy) = CELLS
            .try_with(|cells| {
                let cells = &mut cells.borrow_mut().0;
                match cells.iter().find(|cell| cell.region_id == self.local_id && !cell.busy.0.get()) {
                    Some(cell) => Ok((cell.index, Rc::clone(&cell.busy))),
                    None => self.add_thread_cell(cells),
                }
            })
            .unwrap_or_else(|_| Err(io::Error::other("this thread is exiting")))?;
        busy.0.set(true);
        let cell = self.map.claim_cell(index);
        Ok(Operation {
            core: self,
            cell,
            index,
            // Only this thread changes it. It keeps counting across owners of the cell, so a
            // number never comes back.
            number: cell.operation.load(Ordering::Relaxed).wrapping_add(1),
            announced: false,
            busy,
        })
    }

    #[cold]
    fn add_thread_cell(&self, cells: &mut Vec<ThreadCell>) -> io::Result<(usize, Rc<Busy>)> {
        // Also forget regions that are closed.
        cells.retain(|cell| cell.region.strong_count() > 0);
        let index = self.map.allocate_claim_cell(self.owner)?;
        let busy: Rc<Busy> = Rc::default();
        cells.push(ThreadCell {
            region: self.weak.clone(),
            region_id: self.local_id,
            index,
            busy: Rc::clone(&busy),
        });
        Ok((index, busy))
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
        let first = !std::mem::replace(&mut self.announced, true);
        self.cell.write(|cell| {
            // Release: see `write`. Relaxed loads: only this thread changes the cell.
            if first {
                cell.operation.store(self.number, Ordering::Release);
            }
            cell.kind.store(kind as u32, Ordering::Release);
            // These two are nearly always the same as last time.
            if cell.channel.load(Ordering::Relaxed) != channel {
                cell.channel.store(channel, Ordering::Release);
            }
            if cell.count.load(Ordering::Relaxed) != count {
                cell.count.store(count, Ordering::Release);
            }
            cell.position.store(position, Ordering::Release);
        });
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
        self.busy.0.set(false);
    }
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
        Ok(Self { handle, index })
    }

    /// `&mut`, because only one thread at a time may write a cell.
    pub(crate) fn set(&mut self, count: usize) {
        self.handle.region().map.claim_cell(self.index).write(|cell| {
            cell.kind.store(ClaimKind::Holding as u32, Ordering::Release);
            cell.channel.store(self.handle.channel(), Ordering::Release);
            cell.position.store(0, Ordering::Release);
            cell.count.store(count as u64, Ordering::Release);
        });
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
            self.write(|cell| cell.count.store(0, Ordering::Release));
        }
    }
}
