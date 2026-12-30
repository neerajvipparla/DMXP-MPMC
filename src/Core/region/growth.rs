//! Growing a channel while it is in use.
//!
//! The channel gets a second, bigger ring. Messages stay where they are: positions from
//! `band_start` on are in the new ring, and receivers empty the old one first. The memory of the
//! old ring stays taken until the channel is removed.
//!
//! Every process has its own copy of where the rings are, a [`View`](crate::MPMC::Buffer::view).
//! Nobody may rely on an outdated one:
//! - **Senders** claim by a compare-and-swap of `tail`, which also counts growths. With an outdated
//!   view it fails, even if the position is the same again.
//! - **Receivers** can't mistake anything in the old ring for a message from after the growth, so an
//!   outdated view only makes the channel look empty. They compare `growths` before they believe
//!   that or go to sleep.
//!
//! All of it happens under `admin.lock`, and from the moment it is in the recovery log, whoever has
//! the lock next finishes it ([`super::recovery::finish_repair`]). So a sender that finds the tail
//! sealed only has to take the lock: then the growth is over, whether its process lived or not.
//!
//! There are only two rings. So before the next growth, everyone must be finished with the old one,
//! and not only have claimed its last message: recovery and the search for leftovers have to find
//! every slot that is in use.

use std::io;
use std::ptr::addr_of_mut;
use std::sync::atomic::Ordering;

use super::channels::number_slots;
use super::failpoint::failpoint;
use super::locks::AdminGuard;
use super::mapping::{capacity_is_valid, Mapping};
use super::{recovery, RegionCore};
use crate::DmxpError;
use crate::MPMC::Buffer::layout::*;

impl RegionCore {
    /// Make sure that a channel has at least `capacity` slots, while programs use it. Returns the
    /// capacity that it has now. No message is lost, moved or reordered.
    ///
    /// The memory of the smaller ring stays taken until the channel is removed or the region is
    /// reset. Fails with [`DmxpError::GrowthPending`] while messages from before the previous growth
    /// are unread or being received.
    ///
    /// Senders wait while the new slots are numbered: well under a millisecond for a few thousand.
    /// If this process is stopped meanwhile, they fail with `TimedOut` after 10 seconds.
    pub fn grow_channel(
        &self,
        guard: &mut AdminGuard,
        channel: u32,
        capacity: usize,
    ) -> io::Result<usize> {
        self.check_guard(guard)?;
        if !capacity_is_valid(capacity) {
            let what = format!("channel capacity must be a power of two and at least 2, not {capacity}");
            return Err(io::Error::new(io::ErrorKind::InvalidInput, what));
        }
        // What a dead process has claimed would look like it is still in use.
        self.map.recover_dead(&self.dir, guard);
        recovery::repair_channel(&self.map, &self.dir, guard, channel);

        let geometry = self.map.geometry(guard, channel as usize)?;
        let view = geometry.ok_or_else(|| self.channel_not_found(channel))?.view;
        if capacity <= view.current.capacity {
            return Ok(view.current.capacity);
        }
        let is_released = |position| {
            // Acquire: whoever released the slot is finished with it.
            view.old.sequence(position).load(Ordering::Acquire) == view.old.released(position)
        };
        if !view.old_positions().all(is_released) {
            return Err(DmxpError::GrowthPending { channel }.into());
        }
        if view.growths == MAX_GROWTHS {
            return Err(DmxpError::TableFull("growths of one channel").into());
        }
        let (offset, band) = self.map.free_band(guard, capacity)?;
        // Also makes the system provide the memory now, while sends and receives go on.
        self.map.clear_band(band);
        failpoint!("grow.prepared");
        recovery::grow(&self.map, guard, channel, offset, capacity);
        Ok(capacity)
    }
}

impl Mapping {
    /// Give `channel` the cleared ring at `offset`. Can be repeated from any point, until `tail` is
    /// open again; from then on it does nothing.
    pub(super) fn finish_growth(&self, _guard: &AdminGuard, channel: u32, offset: u64, capacity: u64) {
        let channel = channel as usize;
        // These can only fail if the log is damaged.
        let Some((band, _)) = self.band(offset, capacity) else { return };
        if channel >= MAX_CHANNELS || !self.is_active(channel) {
            return;
        }
        let entry = self.channel_ptr(channel);
        let ext = self.channel_ext(channel);
        // SAFETY: the table is mapped, and only the holder of admin.lock uses these two fields.
        let (now_offset, now_capacity) = unsafe {
            (addr_of_mut!((*entry).band_offset), addr_of_mut!((*entry).capacity))
        };
        // SAFETY: the table is mapped, and the field is atomic.
        let tail = unsafe { &(*entry).tail };

        // SAFETY: as above.
        let is_moved = unsafe { now_offset.read_volatile() } == offset;
        if is_moved && tail.load(Ordering::Acquire) & TAIL_SEALED == 0 {
            return;
        }
        // From here on no sender can claim a slot, so the position doesn't change.
        // Acquire and release: recovery must see the claims that came before.
        let sealed = tail.fetch_or(TAIL_SEALED, Ordering::AcqRel);
        let start = tail_position(sealed);
        let growths = tail_growths(sealed & !TAIL_SEALED) + 1;
        failpoint!("grow.sealed");
        number_slots(&band, start);
        failpoint!("grow.filled");
        if !is_moved {
            // SAFETY: as above.
            unsafe {
                ext.old_band_offset.store(now_offset.read_volatile(), Ordering::Relaxed);
                ext.old_capacity.store(now_capacity.read_volatile(), Ordering::Relaxed);
            }
            ext.band_start.store(start, Ordering::Relaxed);
            failpoint!("grow.recorded");
            // Release, so that the compiler keeps the order: once this has changed, the lines above
            // have been done and must not be repeated.
            std::sync::atomic::fence(Ordering::Release);
            // SAFETY: as above.
            unsafe { now_offset.write_volatile(offset) };
        }
        // SAFETY: as above.
        unsafe { now_capacity.write_volatile(capacity) };
        failpoint!("grow.moved");
        // Before the tail: a receiver that hears of a message in the new ring must see that the
        // channel has grown.
        ext.growths.store(growths, Ordering::Release);
        failpoint!("grow.counted");
        // Release: whoever sees it open also sees all of the above.
        tail.store(growths << TAIL_GROWTHS_SHIFT | start, Ordering::Release);
        failpoint!("grow.opened");
    }
}
