//! Typed access to a mapped region, and checking what is in it.

use std::io;
use std::mem::size_of;
use std::ptr::{addr_of, addr_of_mut};
use std::sync::atomic::{AtomicU32, Ordering};

use super::failpoint::failpoint;
use super::locks::{AdminGuard, FileId};
use super::name::RegionName;
use crate::Core::SharedMemory::{
    attach_shared_memory, shared_memory_size, SharedMemoryBackend,
};
use crate::channel_key::broken_rule;
use crate::DmxpError;
use crate::MPMC::Buffer::layout::*;
use crate::MPMC::Buffer::view::{Band, View};
use crate::MPMC::Buffer::RingBuffer;

/// Bytes of the header before the channel table. Enough to identify a region.
const HEADER_FIELDS: usize = 128;

/// A mapped region whose header has been checked, so every table is inside the mapping.
pub(super) struct Mapping {
    shm: Box<dyn SharedMemoryBackend>,
    /// Usable bytes, from the header. Never more than the mapping.
    size: usize,
}

/// What `Region::open` found under a name.
pub(super) enum Found {
    Nothing,
    /// The creator died before finishing, so nobody can have attached.
    /// Carries the creation ID once the magic number has been written.
    Unfinished(Option<u64>),
    Ready(Mapping),
}

/// A channel's checked position in the region.
pub(super) struct Geometry {
    pub(super) entry: *const ChannelEntry,
    pub(super) view: View,
    /// Offset of the first byte after both rings.
    pub(super) end: usize,
}

fn corrupt(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// Bytes needed for a channel of `capacity` slots, or `None` on overflow.
pub(super) fn band_size(capacity: usize) -> Option<usize> {
    capacity
        .checked_mul(RingBuffer::slot_stride())?
        .checked_next_multiple_of(128)
}

/// 1 can't work: a slot's "published" and "free again" sequence numbers would be equal.
pub(super) fn capacity_is_valid(capacity: usize) -> bool {
    capacity >= 2 && capacity.is_power_of_two()
}

/// Find out what exists under `name`. Read-only. Call with `admin.lock` held, or the answer
/// can be out of date at once.
pub(super) fn inspect(name: &RegionName) -> io::Result<Found> {
    let shm_name = name.shm_name();
    let object_size = match shared_memory_size(&shm_name) {
        // The only error that means "nothing there". Everything else is returned.
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Found::Nothing),
        Ok(0) => return Ok(Found::Unfinished(None)), // Created, but not sized yet.
        size => size?,
    };
    let shm = attach_shared_memory(&shm_name, object_size)?;
    if shm.size() < HEADER_FIELDS {
        return Err(incompatible(0));
    }
    let header = shm.as_ptr() as *const GlobalHeader;
    if header as usize % 128 != 0 {
        return Err(corrupt("region is not mapped at a 128-byte boundary".into()));
    }

    // SAFETY: the mapping is aligned and at least HEADER_FIELDS long, and each field read
    // here is within that. Any bit pattern is a valid integer.
    let (magic, version, state) = unsafe {
        // Acquire pairs with the release store of READY, so we see the finished header.
        let state = (*addr_of!((*header).state)).load(Ordering::Acquire);
        let magic = addr_of!((*header).magic).read_volatile();
        let version = addr_of!((*header).version).read_volatile();
        (magic, version, state)
    };
    // Before INITIALISING only the version may have been written.
    if state == region_state::EMPTY && magic == 0 && matches!(version, 0 | LAYOUT_VERSION) {
        // SAFETY: these are the remaining bytes of the checked header prefix.
        let blank = unsafe { (12..HEADER_FIELDS).all(|i| shm.as_ptr().add(i).read_volatile() == 0) };
        if blank {
            return Ok(Found::Unfinished(None));
        }
    }
    if version != LAYOUT_VERSION {
        return Err(incompatible(version));
    }
    // Magic is written after INITIALISING and before READY. Never turn
    // damage to a published header into permission to destroy its store.
    if magic == 0 && state == region_state::INITIALISING {
        return Ok(Found::Unfinished(None));
    }
    if magic != MAGIC_NUMBER {
        return Err(corrupt(format!("region {:?} has invalid magic", name.as_str())));
    }
    match state {
        region_state::READY => {}
        // RETIRED means an explicit reset stopped before unlinking the object.
        region_state::INITIALISING | region_state::RETIRED => {
            // SAFETY: region_id is within HEADER_FIELDS and written before magic.
            let id = unsafe { addr_of!((*header).region_id).read_volatile() };
            return Ok(Found::Unfinished(Some(id)));
        }
        _ => return Err(corrupt(format!("invalid region state {state}"))),
    }

    let mapped = shm.size();
    if mapped < DATA_OFFSET {
        return Err(corrupt(format!("region {:?} is truncated", name.as_str())));
    }
    // SAFETY: the mapping is aligned and longer than the header. These fields don't change
    // while the region is READY.
    let header = unsafe { &*header };
    let tables_ok = header.max_channels as usize == MAX_CHANNELS
        && header.process_table_offset as usize == PROCESS_TABLE_OFFSET
        && header.process_table_len as usize == MAX_PROCESSES
        && header.claim_table_offset as usize == CLAIM_TABLE_OFFSET
        && header.claim_table_len as usize == MAX_CLAIM_CELLS
        && header.data_offset == DATA_OFFSET as u64;
    let size_ok = header.region_size >= DATA_OFFSET as u64 && header.region_size <= mapped as u64;
    if !tables_ok || !size_ok {
        return Err(corrupt(format!("region {:?} has a corrupt header", name.as_str())));
    }
    if header.name != padded_name(name) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "region {:?} has the same file name as region {:?}; rename one of them",
                name.as_str(),
                String::from_utf8_lossy(&header.name).trim_end_matches('\0'),
            ),
        ));
    }
    let size = header.region_size as usize;
    Ok(Found::Ready(Mapping { shm, size }))
}

fn incompatible(found: u32) -> io::Error {
    DmxpError::IncompatibleVersion {
        found,
        expected: LAYOUT_VERSION,
    }
    .into()
}

fn padded_name(name: &RegionName) -> [u8; MAX_REGION_NAME] {
    let mut padded = [0; MAX_REGION_NAME];
    let bytes = name.as_str().as_bytes();
    padded[..bytes.len()].copy_from_slice(bytes);
    padded
}

impl Mapping {
    /// Fill in the header of a new, zeroed region. It isn't usable until `publish`.
    pub(super) fn initialise(
        shm: Box<dyn SharedMemoryBackend>,
        size: usize,
        name: &RegionName,
        region_id: u64,
        admin_lock: FileId,
    ) -> io::Result<Self> {
        let header = shm.as_ptr() as *mut GlobalHeader;
        if size < DATA_OFFSET || shm.size() < size || header as usize % 128 != 0 {
            return Err(corrupt("new region is too small or misaligned".into()));
        }
        // SAFETY: the mapping is aligned and longer than the header, and we hold admin.lock
        // on a region that isn't READY, so nobody else uses it. Volatile keeps the stores in
        // this order: `inspect` relies on the version being first and the magic last.
        unsafe {
            addr_of_mut!((*header).version).write_volatile(LAYOUT_VERSION);
            (*header).state.store(region_state::INITIALISING, Ordering::Relaxed);
            addr_of_mut!((*header).max_channels).write_volatile(MAX_CHANNELS as u32);
            addr_of_mut!((*header).region_id).write_volatile(region_id);
            addr_of_mut!((*header).region_size).write_volatile(size as u64);
            addr_of_mut!((*header).process_table_offset)
                .write_volatile(PROCESS_TABLE_OFFSET as u32);
            addr_of_mut!((*header).process_table_len).write_volatile(MAX_PROCESSES as u32);
            addr_of_mut!((*header).claim_table_offset).write_volatile(CLAIM_TABLE_OFFSET as u32);
            addr_of_mut!((*header).claim_table_len).write_volatile(MAX_CLAIM_CELLS as u32);
            addr_of_mut!((*header).data_offset).write_volatile(DATA_OFFSET as u64);
            // 0 would look like a message from before producer numbers existed.
            (*header).next_producer_number.store(1, Ordering::Relaxed);
            addr_of_mut!((*header).admin_lock_dev).write_volatile(admin_lock.dev);
            addr_of_mut!((*header).admin_lock_ino).write_volatile(admin_lock.ino);
            addr_of_mut!((*header).name).write_volatile(padded_name(name));
            addr_of_mut!((*header).magic).write_volatile(MAGIC_NUMBER);
        }
        Ok(Self { shm, size })
    }

    /// Let other processes attach.
    pub(super) fn publish(&self) {
        // Release, so whoever sees READY also sees the rest of the header and the store.
        self.state().store(region_state::READY, Ordering::Release);
    }

    pub(super) fn state(&self) -> &AtomicU32 {
        // SAFETY: `header_ptr` is valid for as long as `self`, and the field is atomic.
        unsafe { &*addr_of!((*self.header_ptr()).state) }
    }

    pub(super) fn next_producer_number(&self) -> &AtomicU32 {
        // SAFETY: as for `state`.
        unsafe { &*addr_of!((*self.header_ptr()).next_producer_number) }
    }

    pub(super) fn region_id(&self) -> u64 {
        // SAFETY: valid pointer, and the field doesn't change after creation.
        unsafe { (*self.header_ptr()).region_id }
    }

    pub(super) fn admin_lock(&self) -> FileId {
        // SAFETY: as for `region_id`.
        unsafe {
            FileId {
                dev: (*self.header_ptr()).admin_lock_dev,
                ino: (*self.header_ptr()).admin_lock_ino,
            }
        }
    }

    pub(super) fn header_ptr(&self) -> *mut GlobalHeader {
        self.shm.as_ptr() as *mut GlobalHeader
    }

    pub(super) fn shm(&self) -> &dyn SharedMemoryBackend {
        &*self.shm
    }

    pub(super) fn size(&self) -> usize {
        self.size
    }

    /// Panics if `index` is out of range; callers iterate over the table or hold a checked index.
    pub(super) fn process(&self, index: usize) -> &ProcessEntry {
        assert!(index < MAX_PROCESSES);
        let offset = PROCESS_TABLE_OFFSET + index * size_of::<ProcessEntry>();
        // SAFETY: the table is inside the mapping (checked on open), aligned to 128, and its
        // changing fields are atomic.
        unsafe { &*(self.shm.as_ptr().add(offset) as *const ProcessEntry) }
    }

    /// Panics if `index` is out of range, like `process`.
    pub(super) fn claim_cell(&self, index: usize) -> &ClaimCell {
        assert!(index < MAX_CLAIM_CELLS);
        let offset = CLAIM_TABLE_OFFSET + index * size_of::<ClaimCell>();
        // SAFETY: as for `process`.
        unsafe { &*(self.shm.as_ptr().add(offset) as *const ClaimCell) }
    }

    pub(super) fn recovery_log(&self) -> &RecoveryLog {
        // SAFETY: as for `process`.
        unsafe { &*(self.shm.as_ptr().add(RECOVERY_LOG_OFFSET) as *const RecoveryLog) }
    }

    /// Panics if `channel` is out of range, like `process`.
    pub(super) fn channel_ptr(&self, channel: usize) -> *mut ChannelEntry {
        assert!(channel < MAX_CHANNELS);
        // SAFETY: the channel table is inside the mapping.
        unsafe { addr_of_mut!((*self.header_ptr()).channels[channel]) }
    }

    pub(super) fn channel_ext(&self, channel: usize) -> &ChannelExt {
        // SAFETY: valid pointer, and the changing fields are atomic.
        unsafe { &*addr_of!((*self.channel_ptr(channel)).ext) }
    }

    /// Panics if `channel` is out of range, like `process`.
    fn channel_info_ptr(&self, channel: usize) -> *mut ChannelInfo {
        assert!(channel < MAX_CHANNELS);
        let offset = CHANNEL_INFO_OFFSET + channel * size_of::<ChannelInfo>();
        // SAFETY: as for `process`.
        unsafe { self.shm.as_ptr().add(offset).cast() }
    }

    /// The name of an `ACTIVE` channel. `None` if it has none, or if what is there can't be one.
    pub(super) fn channel_name(&self, _guard: &AdminGuard, channel: usize) -> Option<String> {
        if channel >= MAX_CHANNELS || !self.is_active(channel) {
            return None;
        }
        // SAFETY: inside the mapping and aligned, admin.lock excludes every writer, and any bytes
        // are valid for these types.
        let info = unsafe { self.channel_info_ptr(channel).read_volatile() };
        let bytes = info.name.get(..info.name_len as usize)?;
        let name = std::str::from_utf8(bytes).ok()?;
        broken_rule(name).is_none().then(|| name.to_owned())
    }

    /// Name a channel that isn't `ACTIVE` yet. Whatever a removed channel, or one that was never
    /// finished, left in the entry is replaced.
    pub(super) fn store_channel_info(&self, _guard: &AdminGuard, channel: usize, name: Option<&str>) {
        let name = name.unwrap_or_default().as_bytes();
        let info = self.channel_info_ptr(channel);
        let mut padded = [0; MAX_CHANNEL_NAME];
        padded[..name.len()].copy_from_slice(name);
        // SAFETY: inside the mapping and aligned. We hold admin.lock, and nobody reads the entry
        // of a channel that isn't ACTIVE.
        unsafe {
            info.write_bytes(0, 1);
            addr_of_mut!((*info).name).write_volatile(padded);
            failpoint!("channel.naming");
            addr_of_mut!((*info).name_len).write_volatile(name.len() as u32);
        }
    }

    /// Panics if `channel` is out of range, like `process`.
    pub(super) fn waiters(&self, channel: u32) -> &AtomicU32 {
        // SAFETY: valid pointer, and the field is atomic.
        unsafe { &*addr_of!((*self.channel_ptr(channel as usize)).waiters) }
    }

    /// Where an `ACTIVE` channel lives, after checking that it fits in the region.
    /// The caller holds this mapping's admin.lock across the entire snapshot.
    pub(super) fn geometry(
        &self,
        _guard: &AdminGuard,
        channel: usize,
    ) -> io::Result<Option<Geometry>> {
        if channel >= MAX_CHANNELS {
            return Ok(None);
        }
        let entry = self.channel_ptr(channel);
        let ext = self.channel_ext(channel);
        // Acquire pairs with the release store of ACTIVE, so we see the finished entry.
        if ext.state.load(Ordering::Acquire) != channel_state::ACTIVE {
            return Ok(None);
        }
        // SAFETY: the table is mapped, and admin.lock excludes every writer
        // of these non-atomic fields, including during removal, reuse and growth.
        let (capacity, offset) = unsafe { ((*entry).capacity, (*entry).band_offset) };
        let growths = ext.growths.load(Ordering::Relaxed);
        // SAFETY: as above, and the field is atomic.
        let tail = unsafe { &(*entry).tail }.load(Ordering::Relaxed);

        let view = || {
            let (current, end) = self.band(offset, capacity)?;
            if tail_growths(tail) != growths {
                return None;
            }
            if growths == 0 {
                return Some((View::single(current), end));
            }
            let start = ext.band_start.load(Ordering::Relaxed);
            let (old, old_end) = self.band(
                ext.old_band_offset.load(Ordering::Relaxed),
                ext.old_capacity.load(Ordering::Relaxed),
            )?;
            let ok = start <= tail_position(tail);
            ok.then_some((View { growths, start, current, old }, end.max(old_end)))
        };
        let Some((view, end)) = view() else {
            return Err(corrupt(format!(
                "channel {channel} has impossible metadata (capacity {capacity}, offset {offset})"
            )));
        };
        Ok(Some(Geometry { entry, view, end }))
    }

    /// The ring at `offset`, and the offset of the first byte after it. `None` if there can't be
    /// such a ring in this region.
    pub(super) fn band(&self, offset: u64, capacity: u64) -> Option<(Band, usize)> {
        let capacity = usize::try_from(capacity).ok()?;
        let offset = usize::try_from(offset).ok()?;
        let end = offset.checked_add(band_size(capacity)?)?;
        let ok = capacity_is_valid(capacity)
            && offset % 128 == 0
            && offset >= DATA_OFFSET
            && end <= self.size;
        // SAFETY: `offset` is inside the mapping, and aligned for slots.
        ok.then(|| (Band { slots: unsafe { self.shm.as_ptr().add(offset) }.cast(), capacity }, end))
    }
}
