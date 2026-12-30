//! Where a channel's slots are.
//!
//! A channel that has grown has two rings. Positions only go up: those from `start` on are in the
//! current ring, and lower ones in the old ring, which receivers empty before they go on.
//! See `Core::region::growth` for how a channel grows.
//!
//! Each process keeps its own checked copy, because looking it up needs `admin.lock`. A copy
//! made before the latest growth is *outdated*. Using one is harmless as long as nobody claims a
//! slot for sending with it, and nobody concludes from it that the channel is empty.

use std::ptr::{addr_of, null_mut};
use std::sync::atomic::{AtomicPtr, Ordering};

use parking_lot::Mutex;

use super::Buffer::Slot;

/// One ring of slots.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Band {
    pub(crate) slots: *mut Slot,
    /// A power of two.
    pub(crate) capacity: usize,
}

impl Band {
    /// The mask keeps the pointer inside the ring, whatever the position.
    #[inline]
    pub(crate) fn slot(&self, position: u64) -> *mut Slot {
        // SAFETY: whoever made the band has checked that it has `capacity` slots.
        unsafe { self.slots.add(position as usize & (self.capacity - 1)) }
    }

    /// The slot's sequence number. The slot's other fields may be changing.
    #[inline]
    pub(crate) fn sequence(&self, position: u64) -> &std::sync::atomic::AtomicU64 {
        // SAFETY: as for `slot`, and atomics are always valid to share.
        unsafe { &*addr_of!((*self.slot(position)).sequence) }
    }

    /// The sequence number that a slot has once the message at `position` was received.
    #[inline]
    pub(crate) fn released(&self, position: u64) -> u64 {
        position.wrapping_add(self.capacity as u64)
    }
}

/// Both rings of a channel, at the time of one growth.
///
/// Every send and receive reads this, so it has a cache line that nobody writes to.
#[derive(Clone, Copy, Debug)]
#[repr(align(128))]
pub(crate) struct View {
    /// How often the channel had grown.
    pub(crate) growths: u64,
    /// The first position in the current ring.
    pub(crate) start: u64,
    pub(crate) current: Band,
    /// Where positions before `start` are. The same as `current` if the channel never grew.
    pub(crate) old: Band,
}

// SAFETY: only pointers into shared memory, whose slots have their own protocol.
unsafe impl Send for View {}
unsafe impl Sync for View {}

impl View {
    pub(crate) fn single(band: Band) -> Self {
        Self { growths: 0, start: 0, current: band, old: band }
    }

    #[inline]
    pub(crate) fn band(&self, position: u64) -> &Band {
        if position < self.start {
            &self.old
        } else {
            &self.current
        }
    }

    #[inline]
    pub(crate) fn slot(&self, position: u64) -> *mut Slot {
        self.band(position).slot(position)
    }

    /// How far the slot at `position` is ahead of (positive) or behind (negative) the
    /// sequence `position + offset`. A producer needs offset 0 and a consumer 1.
    /// Wrapping, so damaged cursors can't cause an overflow panic.
    #[inline]
    pub(crate) fn sequence_distance(&self, position: u64, offset: u64) -> i64 {
        // Acquire: pairs with `publish` and `release`, which hand the slot over.
        let sequence = self.band(position).sequence(position).load(Ordering::Acquire);
        sequence.wrapping_sub(position.wrapping_add(offset)) as i64
    }

    /// The part of the old ring that may still be in use: its last lap before `start`.
    pub(crate) fn old_positions(&self) -> std::ops::Range<u64> {
        if self.growths == 0 {
            return 0..0;
        }
        self.start.saturating_sub(self.old.capacity as u64)..self.start
    }

    /// The last lap of the current ring before `tail`.
    pub(crate) fn current_positions(&self, tail: u64) -> std::ops::Range<u64> {
        tail.saturating_sub(self.current.capacity as u64).max(self.start)..tail
    }

    /// Whether the unread messages from `head` to `tail` fit where they must be. If not, the
    /// cursors are damaged.
    pub(crate) fn can_hold(&self, head: u64, tail: u64) -> bool {
        let fits = |from: u64, to: u64, band: &Band| to.saturating_sub(from) <= band.capacity as u64;
        head <= tail
            && fits(head.max(self.start), tail, &self.current)
            && fits(head, self.start, &self.old)
    }

    /// Both rings, or the only one.
    pub(crate) fn bands(&self) -> impl Iterator<Item = Band> {
        std::iter::once(self.current).chain((self.growths > 0).then_some(self.old))
    }
}

/// The newest view that this process knows of. Any thread may replace it while others use it.
#[repr(align(128))]
pub(crate) struct Views {
    newest: AtomicPtr<View>,
    /// All of them. Another thread may still be using an earlier one, and a channel can't grow
    /// often, so they stay until the end.
    all: Mutex<Vec<*mut View>>,
}

// SAFETY: the pointers are owned, and never written through while shared.
unsafe impl Send for Views {}
unsafe impl Sync for Views {}

impl Views {
    pub(crate) fn new(view: View) -> Self {
        let views = Self { newest: AtomicPtr::new(null_mut()), all: Mutex::default() };
        views.add(view);
        views
    }

    #[inline]
    pub(crate) fn newest(&self) -> &View {
        // SAFETY: `new` added one, and none is freed before `self`. Acquire: see its contents.
        unsafe { &*self.newest.load(Ordering::Acquire) }
    }

    /// Does nothing if there is one from the same growth or a later one.
    pub(crate) fn add(&self, view: View) {
        let mut all = self.all.lock();
        if !all.is_empty() && self.newest().growths >= view.growths {
            return;
        }
        let view = Box::into_raw(Box::new(view));
        all.push(view);
        self.newest.store(view, Ordering::Release);
    }
}

impl Drop for Views {
    fn drop(&mut self) {
        for view in self.all.get_mut().drain(..) {
            // SAFETY: from `Box::into_raw`, and nobody borrows from `self` any more.
            drop(unsafe { Box::from_raw(view) });
        }
    }
}
