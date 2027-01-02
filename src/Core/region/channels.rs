//! Creating, opening and removing channels. All of it happens under `admin.lock`.

use std::io;
use std::mem::size_of;
use std::ptr::addr_of_mut;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::failpoint::failpoint;
use super::locks::{AdminGuard, Liveness};
use super::mapping::{capacity_is_valid, Geometry, Mapping};
use super::process::Role;
use super::recovery;
use super::registry::lock;
use super::{Region, RegionCore};
use crate::channel_key::{ChannelKey, ValidKey};
use crate::DmxpError;
use crate::MPMC::Buffer::layout::*;
use crate::MPMC::Buffer::view::{Band, View};
use crate::MPMC::Buffer::{RingBuffer, Slot};

/// Slots of a new channel when the code doesn't say.
const DEFAULT_CAPACITY: usize = 1024;

/// How many handles this process has open, per channel and role. The shared bitmap has one
/// bit per process, so this decides when to set and clear it.
pub(super) struct HandleCounts([[usize; MAX_CHANNELS]; 2]);

impl Default for HandleCounts {
    fn default() -> Self {
        Self([[0; MAX_CHANNELS]; 2])
    }
}

/// What a channel looked like at one moment. Having one doesn't keep the channel open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelStatus {
    pub id: u32,
    /// `None` if the channel has only a number.
    pub name: Option<String>,
    /// In slots. After a growth, there can be more unread messages than this for a while: those
    /// from before it are still in the old, smaller ring.
    pub capacity: usize,
    /// Positions of the next message to receive and to send, counted since the channel was
    /// created. They are read one after the other while others send and receive.
    pub head: u64,
    pub tail: u64,
    /// How many of the messages from `head` to `tail` are still in the old ring. The others are in
    /// the current one, and never more than `capacity`.
    pub in_old_ring: u64,
}

impl ChannelStatus {
    /// Messages that were sent, or are being sent, and that nobody has received yet.
    pub fn waiting(&self) -> u64 {
        self.tail.saturating_sub(self.head)
    }
}

/// Marks a channel as open for as long as it exists, so nobody can remove the channel.
pub struct ChannelHandle {
    region: Arc<Region>,
    channel: u32,
    role: Role,
}

impl ChannelHandle {
    #[inline]
    pub(crate) fn check_usable(&self) -> io::Result<()> {
        self.region.check_usable()
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub(crate) fn region(&self) -> &RegionCore {
        &self.region
    }

    pub(crate) fn channel(&self) -> u32 {
        self.channel
    }
}

impl Drop for ChannelHandle {
    fn drop(&mut self) {
        let core: &RegionCore = &self.region;
        // In a forked child the bitmap belongs to the parent.
        if core.check_fork().is_err() {
            return;
        }
        let mut counts = lock(&core.handles);
        let count = &mut counts.0[self.role as usize][self.channel as usize];
        *count -= 1;
        if *count == 0 {
            let entry = core.map.process(core.owner.index());
            entry.set_open(self.channel as usize, self.role, false);
        }
    }
}

fn invalid(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, what.into())
}

pub(super) fn check_capacity(capacity: usize) -> io::Result<()> {
    if capacity_is_valid(capacity) {
        return Ok(());
    }
    Err(invalid(format!("channel capacity must be a power of two and at least 2, not {capacity}")))
}

/// Make every slot of a ring free, for positions from `start` on.
pub(super) fn number_slots(band: &Band, start: u64) {
    for position in start..start + band.capacity as u64 {
        band.sequence(position).store(position, Ordering::Relaxed);
    }
}

impl Mapping {
    pub(super) fn is_active(&self, channel: usize) -> bool {
        self.channel_ext(channel).state.load(Ordering::Acquire) == channel_state::ACTIVE
    }

    /// RETIRED was published under admin.lock. Change every active signal even
    /// if a waiter is between checking the state and entering the kernel.
    pub(super) fn wake_after_reset(&self) {
        for channel in 0..MAX_CHANNELS {
            if self.is_active(channel) {
                // SAFETY: the channel table stays mapped throughout reset.
                let signal = unsafe { &(*self.channel_ptr(channel)).signal };
                signal.fetch_add(1, Ordering::Release);
                crate::Core::futex::futex_wake(signal, u32::MAX);
            }
        }
    }

    /// Undo channel creations that a crash interrupted, and correct the channel count.
    pub(super) fn repair_channels(&self, _guard: &AdminGuard) {
        for channel in 0..MAX_CHANNELS {
            let state = &self.channel_ext(channel).state;
            if state.load(Ordering::Acquire) != channel_state::ACTIVE {
                state.store(channel_state::FREE, Ordering::Release);
            }
        }
        self.store_channel_count();
    }

    pub(super) fn channel_count(&self) -> usize {
        (0..MAX_CHANNELS).filter(|&id| self.is_active(id)).count()
    }

    /// The header field is only for outside readers. We count the states instead.
    fn store_channel_count(&self) {
        let count = self.channel_count() as u32;
        // SAFETY: valid pointer; only written under admin.lock, which our callers hold.
        unsafe { addr_of_mut!((*self.header_ptr()).channel_count).write_volatile(count) };
    }

    /// The ID after the highest one in use, or else the lowest free one.
    pub(super) fn next_free_channel(&self) -> Option<usize> {
        let next = (0..MAX_CHANNELS)
            .rev()
            .find(|&id| self.is_active(id))
            .map_or(0, |highest| highest + 1);
        if next < MAX_CHANNELS {
            return Some(next);
        }
        (0..MAX_CHANNELS).find(|&id| !self.is_active(id))
    }

    /// Offset of the first byte after every channel band. Fails if a channel is corrupt,
    /// because then we can't tell which memory is free.
    pub(super) fn used(&self, guard: &AdminGuard) -> io::Result<usize> {
        let mut used = DATA_OFFSET;
        for channel in 0..MAX_CHANNELS {
            if let Some(geometry) = self.geometry(guard, channel)? {
                used = used.max(geometry.end);
            }
        }
        Ok(used)
    }

    /// Unused memory for a ring, and its offset. It stays unused until a channel refers to it.
    pub(super) fn free_band(&self, guard: &AdminGuard, capacity: usize) -> io::Result<(u64, Band)> {
        let offset = self.used(guard)? as u64;
        let (band, _) = self.band(offset, capacity as u64).ok_or(DmxpError::OutOfSharedMemory)?;
        Ok((offset, band))
    }

    /// The ring may have belonged to a removed channel, so clear the old message headers and the
    /// two delivery words. The payloads don't matter. Nobody else may be using it.
    pub(super) fn clear_band(&self, band: Band) {
        for index in 0..band.capacity {
            // SAFETY: inside the band, which `Mapping::band` checked.
            unsafe {
                let slot = band.slots.add(index).cast::<u8>();
                slot.write_bytes(0, std::mem::offset_of!(Slot, payload));
                slot.add(SLOT_OWNER_OFFSET).write_bytes(0, size_of::<Slot>() - SLOT_OWNER_OFFSET);
            }
        }
    }

    /// The channel with this name. If damage has given it to several, always the same one.
    fn named_channel(&self, guard: &AdminGuard, name: &str) -> Option<usize> {
        (0..MAX_CHANNELS).rev().find(|&id| self.channel_name(guard, id).as_deref() == Some(name))
    }

    /// A process can die at any point of this. Until the channel is `ACTIVE`, which is the last
    /// step, neither the channel nor its name exists, and whoever creates it next starts over.
    fn create_channel(
        &self,
        guard: &AdminGuard,
        channel: usize,
        capacity: usize,
        name: Option<&str>,
    ) -> io::Result<()> {
        check_capacity(capacity)?;
        let (offset, band) = self.free_band(guard, capacity)?;

        let entry = self.channel_ptr(channel);
        let ext = self.channel_ext(channel);
        ext.state.store(channel_state::INITIALISING, Ordering::Relaxed);
        failpoint!("channel.initialising");

        // SAFETY: we hold admin.lock and the channel isn't ACTIVE, so nobody else uses the
        // entry or its band. The band was just checked to lie inside the region.
        unsafe {
            addr_of_mut!((*entry).channel_id).write_volatile(channel as u32);
            addr_of_mut!((*entry).flags).write_volatile(0);
            addr_of_mut!((*entry).capacity).write_volatile(capacity as u64);
            addr_of_mut!((*entry).band_offset).write_volatile(offset as u64);
            (*entry).signal.store(0, Ordering::Relaxed);
            (*entry).waiters.store(0, Ordering::Relaxed);
            (*entry).tail.store(0, Ordering::Relaxed);
            (*entry).head.store(0, Ordering::Relaxed);

        }
        self.clear_band(band);
        number_slots(&band, 0);
        let defaults = ChannelExt::default();
        for (field, default) in [
            (&ext.delivery_mode, defaults.delivery_mode),
            (&ext.max_attempts, defaults.max_attempts),
            (&ext.dead_letter_channel, defaults.dead_letter_channel),
            (&ext.retry_pending, defaults.retry_pending),
        ] {
            field.store(default.into_inner(), Ordering::Relaxed);
        }
        for field in [
            &ext.ack_timeout_ms,
            &ext.lost_messages,
            &ext.recovered_slots,
            &ext.corrupt_messages,
            &ext.dead_lettered,
            &ext.growths,
            &ext.band_start,
            &ext.old_band_offset,
            &ext.old_capacity,
        ] {
            field.store(0, Ordering::Relaxed);
        }
        self.store_channel_info(guard, channel, name);
        ext.generation.fetch_add(1, Ordering::Relaxed);
        failpoint!("channel.filled");

        // Last, with release, so whoever sees ACTIVE also sees all of the above.
        ext.state.store(channel_state::ACTIVE, Ordering::Release);
        failpoint!("channel.active");
        self.store_channel_count();
        Ok(())
    }
}

impl RegionCore {
    pub(super) fn check_guard(&self, guard: &AdminGuard) -> io::Result<()> {
        self.check_usable()?;
        let Some((fork, id)) = guard.region else {
            return Err(invalid("unbound admin guard"));
        };
        fork.check()?;
        if id != self.local_id {
            return Err(invalid("admin guard belongs to another region"));
        }
        Ok(())
    }

    /// Make sure that a channel exists, and return its ID.
    ///
    /// With `requested` set to a channel that exists, returns that one, whatever its capacity.
    /// Without it, always creates a new channel. The new channel has no name.
    pub fn create_channel(
        &self,
        guard: &mut AdminGuard,
        capacity: usize,
        requested: Option<u32>,
    ) -> io::Result<u32> {
        self.check_guard(guard)?;
        let channel = match requested {
            Some(id) => {
                ChannelKey::from(id).check()?;
                if self.map.is_active(id as usize) {
                    return Ok(id);
                }
                id as usize
            }
            None => self
                .map
                .next_free_channel()
                .ok_or(DmxpError::TableFull("channels"))?,
        };
        self.map.create_channel(guard, channel, capacity, None)?;
        Ok(channel as u32)
    }

    /// The channel that `key` means, if it exists.
    fn find_channel(&self, guard: &AdminGuard, key: ValidKey) -> Option<usize> {
        match key {
            ValidKey::Number(number) => Some(number as usize).filter(|&id| self.map.is_active(id)),
            ValidKey::Name(name) => self.map.named_channel(guard, name),
        }
    }

    /// The channel that `key` means, for looking after it: a number also finds a channel that has
    /// a name. Fails with `ChannelNotFound` if there is none, which is always so for a bad key.
    fn existing_channel(&self, guard: &AdminGuard, key: ChannelKey) -> io::Result<u32> {
        let found = key.check().ok().and_then(|key| self.find_channel(guard, key));
        found.map(|channel| channel as u32).ok_or_else(|| self.channel_not_found(key))
    }

    /// The channel that `key` means, for sending or receiving, with at least `capacity` slots.
    /// Creates it if it's missing.
    fn ensure_channel(
        &self,
        guard: &mut AdminGuard,
        key: &ChannelKey,
        capacity: Option<usize>,
    ) -> io::Result<u32> {
        if let Some(capacity) = capacity {
            check_capacity(capacity)?;
        }
        let key = key.check()?;
        if let Some(index) = self.find_channel(guard, key) {
            let channel = index as u32;
            if let (ValidKey::Number(_), Some(name)) = (key, self.map.channel_name(guard, index)) {
                // Two programs that mean different channels would otherwise share this one.
                return Err(DmxpError::ChannelHasName { channel, name }.into());
            }
            if let Some(capacity) = capacity {
                self.grow_channel_locked(guard, channel, capacity)?;
            }
            return Ok(channel);
        }
        let (channel, name) = match key {
            ValidKey::Number(number) => (number as usize, None),
            // From the top, because people count from 0.
            ValidKey::Name(name) => {
                let free = (0..MAX_CHANNELS).rev().find(|&id| !self.map.is_active(id));
                (free.ok_or(DmxpError::TableFull("channels"))?, Some(name))
            }
        };
        self.map.create_channel(guard, channel, capacity.unwrap_or(DEFAULT_CAPACITY), name)?;
        Ok(channel as u32)
    }

    pub(crate) fn channel_not_found(&self, channel: impl Into<ChannelKey>) -> io::Error {
        let region = self.name.as_str().to_owned();
        DmxpError::ChannelNotFound { channel: channel.into(), region }.into()
    }

    /// Where the slots of a channel are now, which only changes when it grows.
    pub(crate) fn view_of(&self, channel: u32) -> io::Result<View> {
        let guard = self.lock_admin()?;
        let geometry = self.map.geometry(&guard, channel as usize)?;
        Ok(geometry.ok_or_else(|| self.channel_not_found(channel))?.view)
    }

    /// See [`Region::remove_channel`].
    pub fn remove_channel_locked(&self, guard: &mut AdminGuard, channel: u32) -> io::Result<()> {
        self.check_guard(guard)?;
        let index = channel as usize;
        let Some(Geometry { entry, view, .. }) = self.map.geometry(guard, index)? else {
            return Err(self.channel_not_found(channel));
        };
        for process in 0..MAX_PROCESSES {
            let Some(owner) = self.map.owner_of(process) else {
                continue;
            };
            let entry = self.map.process(process);
            if !entry.has_open(index, Role::Producer) && !entry.has_open(index, Role::Consumer) {
                continue;
            }
            // Our own lease reads as held, so our own handles count too.
            if self.map.liveness(&self.dir, owner) != Liveness::Dead {
                return Err(DmxpError::Busy("channel").into());
            }
            recovery::recover_process(&self.map, &self.dir, guard, owner);
        }
        // SAFETY: geometry checked the entry and band. No handles remain and
        // admin.lock prevents opening the channel or reusing its slots.
        let entry = unsafe { &*entry };
        let head = entry.head.load(Ordering::Acquire);
        let tail = tail_position(entry.tail.load(Ordering::Acquire));
        if !view.can_hold(head, tail) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid channel cursors"));
        }

        // Retire before acknowledging anything. A retry after an interrupted
        // removal must never acknowledge the same chunk entries twice.
        // This also frees the name.
        failpoint!("channel.removing");
        entry.ext.state.store(channel_state::FREE, Ordering::Release);
        failpoint!("channel.removed");
        for position in head..tail {
            // SAFETY: the slot lies in one of the still exclusively held rings.
            let slot = unsafe { &*view.slot(position) };
            // Skip unpublished reservations, including holes before later messages.
            if slot.sequence.load(Ordering::Acquire) != position.wrapping_add(1)
                || slot.meta.overflow != 1
                || slot.meta.payload_len as usize != size_of::<sfb::OverflowHandle>()
            {
                continue;
            }
            let bytes = &slot.payload[..size_of::<sfb::OverflowHandle>()];
            if let Some(handle) = sfb::OverflowHandle::from_bytes(bytes) {
                // The store checks the generation. No need to copy the discarded blob.
                self.store().acknowledge_shared(&handle);
                failpoint!("channel.acknowledged");
            }
        }
        self.map.store_channel_count();
        Ok(())
    }
}

impl Region {
    /// Every channel, in order of number, without opening any. Leaves out channels whose
    /// metadata is corrupt.
    pub fn list_channels(&self) -> io::Result<Vec<ChannelStatus>> {
        let guard = self.lock_admin()?;
        let channels = (0..MAX_CHANNELS).filter_map(|channel| {
            let Geometry { entry, view, .. } = self.map.geometry(&guard, channel).ok()??;
            // SAFETY: geometry checked the entry, and the table stays mapped.
            let entry = unsafe { &*entry };
            // Head first: it never passes the tail, so head <= tail in what we return.
            let head = entry.head.load(Ordering::Acquire);
            let tail = tail_position(entry.tail.load(Ordering::Acquire));
            // `geometry` checked that the current ring starts at or before `tail`.
            let in_old_ring = view.start.saturating_sub(head);
            let capacity = view.current.capacity;
            let name = self.map.channel_name(&guard, channel);
            Some(ChannelStatus { id: channel as u32, name, capacity, head, tail, in_old_ring })
        });
        Ok(channels.collect())
    }

    /// Make sure that a channel has at least `capacity` slots (a power of two), while programs use
    /// it. Returns the capacity that it has now. No message is lost, moved or reordered.
    ///
    /// The memory of the smaller ring stays taken until the channel is removed or the region is
    /// reset. Fails with [`DmxpError::GrowthPending`] while messages from before the previous growth
    /// are unread or being received.
    ///
    /// Senders wait while the new slots are numbered: well under a millisecond for a few thousand.
    /// If this process is stopped meanwhile, they fail with `TimedOut` after 10 seconds.
    pub fn grow_channel(&self, channel: impl Into<ChannelKey>, capacity: usize) -> io::Result<usize> {
        let mut guard = self.lock_admin()?;
        let channel = self.existing_channel(&guard, channel.into())?;
        self.grow_channel_locked(&mut guard, channel, capacity)
    }

    /// Remove a channel, its name and whatever messages it still holds.
    ///
    /// Fails with [`DmxpError::Busy`] if any handle in this process, or any other process that
    /// may be alive, has it open.
    pub fn remove_channel(&self, channel: impl Into<ChannelKey>) -> io::Result<()> {
        let mut guard = self.lock_admin()?;
        let channel = self.existing_channel(&guard, channel.into())?;
        self.remove_channel_locked(&mut guard, channel)
    }

    /// Open a channel for sending or receiving, creating it if it's missing. Returns its number too.
    ///
    /// With `capacity`, the channel has at least that many slots afterwards: a smaller one grows.
    /// Fails with [`DmxpError::ChannelHasName`] if `key` is the number of a channel with a name.
    pub(crate) fn use_channel(
        self: &Arc<Self>,
        key: &ChannelKey,
        capacity: Option<usize>,
        role: Role,
    ) -> io::Result<(u32, RingBuffer)> {
        // One lock for all steps, so nobody can remove the channel in between.
        let mut guard = self.lock_admin()?;
        let channel = self.ensure_channel(&mut guard, key, capacity)?;
        let ring = self.ring(&mut guard, channel, role)?;
        Ok((channel, ring.ok_or_else(|| self.channel_not_found(channel))?))
    }

    /// Open a ring, keeping its channel registered as a consumer until the last clone drops.
    #[doc(hidden)]
    pub fn view_channel(self: &Arc<Self>, channel: u32) -> io::Result<Option<RingBuffer>> {
        let mut guard = self.lock_admin()?;
        self.ring(&mut guard, channel, Role::Consumer)
    }

    pub(crate) fn ring(
        self: &Arc<Self>,
        guard: &mut AdminGuard,
        channel: u32,
        role: Role,
    ) -> io::Result<Option<RingBuffer>> {
        self.check_guard(guard)?;
        let Some(Geometry { entry, view, .. }) = self.map.geometry(guard, channel as usize)?
        else {
            return Ok(None);
        };
        let handle = self.open_channel(guard, channel, role)?;
        // SAFETY: geometry checked both rings under admin.lock. The handle keeps the region
        // mapped and prevents reuse of the rings after we release that lock.
        let ring = unsafe {
            RingBuffer::from_parts(entry, view, Arc::clone(self.store()), Some(Arc::new(handle)))
        };
        Ok(Some(ring))
    }

    /// Mark an existing channel as open by this process.
    #[doc(hidden)]
    pub fn open_channel(
        self: &Arc<Self>,
        guard: &mut AdminGuard,
        channel: u32,
        role: Role,
    ) -> io::Result<ChannelHandle> {
        self.check_guard(guard)?;
        let index = channel as usize;
        if index >= MAX_CHANNELS || !self.map.is_active(index) {
            return Err(self.channel_not_found(channel));
        }
        let mut counts = lock(&self.handles);
        let count = &mut counts.0[role as usize][index];
        *count += 1;
        if *count == 1 {
            self.map.process(self.owner.index()).set_open(index, role, true);
        }
        Ok(ChannelHandle {
            region: Arc::clone(self),
            channel,
            role,
        })
    }
}
