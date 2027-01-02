//! Layout version 4 of the shared-memory region.
//!
//! ```text
//! [GlobalHeader]        98,432 B   header fields, then 256 ChannelEntry
//! [ProcessEntry × 128]  16 KB      who has the region open
//! [ClaimCell × 1,024]   128 KB     what each thread is claiming right now
//! [RecoveryLog]         128 B      the repair in progress after a crash
//! [reserved]            896 B      zeroed, for later versions of this layout
//! [ChannelInfo × 256]   32 KB      channel names
//! [channel bands …]                arrays of Slot
//! ```
//!
//! Every offset is checked at compile time at the end of this file.

use std::mem::{offset_of, size_of};
use std::sync::atomic::{AtomicU32, AtomicU64};

use super::Buffer::Slot;

/// Identifies a DMXP region ("DMXP_MEM"). Unchanged since version 1.
pub const MAGIC_NUMBER: u64 = 0x444D58505F4D454D;

/// Version of the layout in this file.
pub const LAYOUT_VERSION: u32 = 4;

/// The maximum number of channels that can be configured in the shared memory region.
/// This must be a constant to allow for a fixed-size array in the GlobalHeader.
pub const MAX_CHANNELS: usize = 256;

/// Entries in the process table.
pub const MAX_PROCESSES: usize = 128;

/// Entries in the thread claim-cell table.
pub const MAX_CLAIM_CELLS: usize = 1024;

/// Longest region name, in bytes.
pub const MAX_REGION_NAME: usize = 40;

/// Longest channel name, in bytes.
pub const MAX_CHANNEL_NAME: usize = 64;

/// Byte offset of the process table.
pub const PROCESS_TABLE_OFFSET: usize = size_of::<GlobalHeader>();

/// Byte offset of the claim-cell table.
pub const CLAIM_TABLE_OFFSET: usize =
    PROCESS_TABLE_OFFSET + MAX_PROCESSES * size_of::<ProcessEntry>();

/// Byte offset of the `RecoveryLog`.
pub const RECOVERY_LOG_OFFSET: usize =
    CLAIM_TABLE_OFFSET + MAX_CLAIM_CELLS * size_of::<ClaimCell>();

/// Byte offset of the zeroed area kept for later additions.
pub const RESERVED_OFFSET: usize = RECOVERY_LOG_OFFSET + size_of::<RecoveryLog>();

/// Byte offset of the `ChannelInfo` table.
pub const CHANNEL_INFO_OFFSET: usize = RECOVERY_LOG_OFFSET + 1024;

/// Byte offset of the first channel band, and so the smallest possible region.
pub const DATA_OFFSET: usize = CHANNEL_INFO_OFFSET + MAX_CHANNELS * size_of::<ChannelInfo>();

/// Offsets of the two spare words in every `Slot`, used by at-least-once channels:
/// the holder's `OwnerId`, then the delivery state. They are zero in a new channel.
pub const SLOT_OWNER_OFFSET: usize = 1072;
pub const SLOT_DELIVERY_OFFSET: usize = 1080;

/// Values of `GlobalHeader::state`. Anything but `READY` means nobody may attach.
pub mod region_state {
    pub const EMPTY: u32 = 0;
    pub const INITIALISING: u32 = 1;
    pub const READY: u32 = 2;
    /// Destroyed by `Region::reset`. Processes still mapping it must reopen.
    pub const RETIRED: u32 = 3;
}

/// Values of `ChannelExt::state`. Anything but `ACTIVE` must be ignored.
pub mod channel_state {
    pub const FREE: u32 = 0;
    pub const INITIALISING: u32 = 1;
    pub const ACTIVE: u32 = 2;
}

/// Values of `ProcessEntry::state`.
pub mod process_state {
    pub const FREE: u32 = 0;
    pub const IN_USE: u32 = 1;
}

/// Reliability fields of a channel, in what was padding at bytes 32-128 of
/// `ChannelEntry`. Offsets in the comments are relative to the entry.
#[repr(C)]
pub struct ChannelExt {
    /// 32: see [`channel_state`]. `ACTIVE` is stored last, with release ordering.
    pub state: AtomicU32,
    /// 36: 0 = at most once, 1 = at least once.
    pub delivery_mode: AtomicU32,
    /// 40: attempts before dead-lettering; 0 = the default.
    pub max_attempts: AtomicU32,
    /// 44: channel that takes dead letters; [`NO_CHANNEL`] = none.
    pub dead_letter_channel: AtomicU32,
    /// 48: redeliver after this long without an ack; 0 = never.
    pub ack_timeout_ms: AtomicU64,
    /// 56: hint that some slots are waiting for redelivery.
    pub retry_pending: AtomicU32,
    /// 60: goes up each time this entry is reused for a new channel.
    pub generation: AtomicU32,
    /// 64: messages lost to consumer crashes.
    pub lost_messages: AtomicU64,
    /// 72: slots repaired after a crash.
    pub recovered_slots: AtomicU64,
    /// 80: messages skipped because their metadata or payload was unusable.
    pub corrupt_messages: AtomicU64,
    /// 88: messages moved to the dead-letter channel.
    pub dead_lettered: AtomicU64,
    /// 96: how often the channel has grown. The other three fields only count if it has.
    pub growths: AtomicU64,
    /// 104: the first position in the current ring. Earlier ones are in the old ring.
    pub band_start: AtomicU64,
    /// 112: like `band_offset` and `capacity`, for the ring from before the latest growth.
    pub old_band_offset: AtomicU64,
    /// 120
    pub old_capacity: AtomicU64,
}

/// `ChannelEntry::tail` has the position in its low 56 bits, enough for 200 years at 10 million
/// messages per second. Above it are the low 7 bits of `growths`, and [`TAIL_SEALED`]. Senders
/// claim with a compare-and-swap of the whole word, so nobody can claim a slot in the wrong ring.
pub const TAIL_GROWTHS_SHIFT: u32 = 56;

/// Set in `tail` while the channel is growing: nobody can send.
pub const TAIL_SEALED: u64 = 1 << 63;

/// What 7 bits can count. Each growth at least doubles the channel, so no region has room for
/// more than a few dozen.
pub const MAX_GROWTHS: u64 = 127;

#[inline]
pub fn tail_position(tail: u64) -> u64 {
    tail & ((1 << TAIL_GROWTHS_SHIFT) - 1)
}

/// `growths`, or more than [`MAX_GROWTHS`] if the tail is sealed.
#[inline]
pub fn tail_growths(tail: u64) -> u64 {
    tail >> TAIL_GROWTHS_SHIFT
}

/// `ChannelExt::dead_letter_channel` when there is none.
pub const NO_CHANNEL: u32 = u32::MAX;

impl Default for ChannelExt {
    fn default() -> Self {
        Self {
            state: AtomicU32::new(channel_state::FREE),
            delivery_mode: AtomicU32::new(0),
            max_attempts: AtomicU32::new(0),
            dead_letter_channel: AtomicU32::new(NO_CHANNEL),
            ack_timeout_ms: AtomicU64::new(0),
            retry_pending: AtomicU32::new(0),
            generation: AtomicU32::new(0),
            lost_messages: AtomicU64::new(0),
            recovered_slots: AtomicU64::new(0),
            corrupt_messages: AtomicU64::new(0),
            dead_lettered: AtomicU64::new(0),
            growths: AtomicU64::new(0),
            band_start: AtomicU64::new(0),
            old_band_offset: AtomicU64::new(0),
            old_capacity: AtomicU64::new(0),
        }
    }
}

/// A persisted cursor occupies exactly 128 bytes on every architecture.
/// The atomic lives at the start of that space for readers in other languages.
#[repr(C, align(128))]
#[derive(Debug, Default)]
pub struct Cursor(AtomicU64);

impl Cursor {
    pub const fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }
}

impl std::ops::Deref for Cursor {
    type Target = AtomicU64;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Defines the metadata for a single MPMC channel within the global header.
///
/// This struct contains the atomic cursors and layout information necessary
/// to manage one channel's ring buffer. By centralizing these here, we keep
/// the control plane separate from the data plane and optimize memory layout.
#[repr(C, align(128))]
pub struct ChannelEntry {
    /// Logical identifier (0xFFFF_FFFF if unused).
    pub channel_id: u32,

    /// Per-channel flags (e.g., drop-on-full, notify-on-write).
    pub flags: u32,

    /// The capacity of this channel's ring buffer in number of slots.
    /// Recommended power-of-two.
    pub capacity: u64,

    /// The byte offset from the start of the shared memory region to the
    /// beginning of this channel's data band (its ring buffer).
    pub band_offset: u64,

    /// Signal word for futex-based blocking/waking.
    /// Producers write to this (and wake), consumers wait on this.
    pub signal: std::sync::atomic::AtomicU32,

    /// Number of consumers currently sleeping (or about to sleep) on `signal`.
    /// Producers skip the wake system call when it is zero.
    pub waiters: std::sync::atomic::AtomicU32,

    /// Channel state, delivery settings and counters.
    pub ext: ChannelExt,

    /// The "tail" cursor for producers. Atomically incremented to claim a slot for writing.
    /// Not only a position: see [`tail_position`].
    /// Padded to prevent false sharing with adjacent channel metadata.
    pub tail: Cursor,

    /// The "head" cursor for consumers. Atomically incremented to claim a slot for reading.
    /// Padded to prevent false sharing with adjacent channel metadata.
    pub head: Cursor,

    /// Padding to ensure the struct size is aligned to 128 bytes (or 64 bytes).
    /// We use explicit padding if necessary, but `align(128)` handles the stride.
    /// Note: The design asks for 64B alignment, but 128B is safer for modern CPUs (prefetchers).
    /// We'll stick to 128B alignment for the entry as a whole.
    pub _pad: [u64; 0],
}

/// The global header located at the very beginning of the shared memory region.
///
/// It acts as the entry point for any process, containing versioning info
/// and the table of channel entries.
#[repr(C, align(128))]
pub struct GlobalHeader {
    /// A "magic number" to identify the memory region as a DMXP-mpmc buffer.
    pub magic: u64,

    /// The version of the memory layout.
    pub version: u32,

    /// Compiled/allocated maximum channel entries.
    pub max_channels: u32,

    /// The number of channels currently active and configured.
    pub channel_count: u32,

    /// See [`region_state`]. `READY` is stored last, with release ordering.
    pub state: AtomicU32,

    /// Random ID of this region. The large-message store carries the same one.
    pub region_id: u64,

    /// Usable size in bytes. The mapping can be larger, because macOS rounds up to a page.
    pub region_size: u64,

    /// Where the tables are and how many entries they have.
    pub process_table_offset: u32,
    pub process_table_len: u32,
    pub claim_table_offset: u32,
    pub claim_table_len: u32,

    /// Where channel bands start.
    pub data_offset: u64,

    /// Next producer number; the high half of a message ID.
    pub next_producer_number: AtomicU32,

    pub _reserved: u32,

    /// Identity of the `admin.lock` that guards this region. If the file on disk differs,
    /// someone deleted the lock files and the lock no longer excludes anyone.
    pub admin_lock_dev: u64,
    pub admin_lock_ino: u64,

    /// Readable region name, padded with zeros.
    pub name: [u8; MAX_REGION_NAME],

    /// The table of metadata for each channel.
    pub channels: [ChannelEntry; MAX_CHANNELS],
}

/// One process that has the region open.
///
/// Changed only under `admin.lock`, except that a process clears its own bitmap bits and
/// frees its own entry without it.
#[repr(C, align(128))]
pub struct ProcessEntry {
    /// See [`process_state`].
    pub state: AtomicU32,
    /// For display only; never used to decide whether the process is alive.
    pub pid: AtomicU32,
    /// Goes up each time the entry is reused, so old owners can be told apart.
    pub incarnation: AtomicU64,
    /// Identity of the lease file that the process holds locked.
    pub lease_dev: AtomicU64,
    pub lease_ino: AtomicU64,
    /// Unix time in milliseconds, for display only.
    pub started_at_ms: AtomicU64,
    pub _reserved: [u64; 3],
    /// One bit per channel that the process has open for producing.
    pub producing: [AtomicU64; MAX_CHANNELS / 64],
    /// One bit per channel that the process has open for consuming.
    pub consuming: [AtomicU64; MAX_CHANNELS / 64],
}

/// What one thread is claiming. See `Core::region::claims` for the protocol.
#[repr(C, align(128))]
pub struct ClaimCell {
    /// Kind, channel, position and count in one word, so that it can't be left half-written.
    /// See `Core::region::claims` for the format. 0 = idle.
    pub claim: AtomicU64,
    /// `OwnerId` of the process the cell belongs to; 0 = free.
    pub owner: AtomicU64,
    /// Goes up once per send or receive, and is never reset.
    pub operation: AtomicU64,
    /// Messages held for a C caller, in a cell that is used for that.
    pub held: AtomicU64,
    /// Whether this thread counts in a channel's `waiters`. Goes up by one at each step, and
    /// the remainder of 4 says which: 0 = no, 1 = about to, 2 = yes, 3 = about to stop.
    pub wait_step: AtomicU64,
    /// Which channel. Changes only while `wait_step` says "no".
    pub wait_channel: AtomicU32,
    pub _pad: u32,
    pub _reserved: [u64; 10],
}

/// The one repair in progress, so that it can be finished if the repairing process dies.
/// Used only under `admin.lock`. See `Core::region::recovery`.
#[repr(C, align(128))]
pub struct RecoveryLog {
    /// What to do; 0 = nothing in progress. Stored last.
    pub action: AtomicU32,
    pub channel: AtomicU32,
    /// The slot's position, or the index of a claim cell.
    pub target: AtomicU64,
    /// Owner of that claim cell. For a growth, the new capacity; `target` is the new ring's offset.
    pub owner: AtomicU64,
    /// Values of the channel's counters once this repair is done.
    pub lost_messages: AtomicU64,
    pub recovered_slots: AtomicU64,
    /// When a process last looked for dead ones, in ns of the system-wide monotonic clock.
    /// Not part of the log; it only keeps processes from all looking at once.
    pub last_sweep_ns: AtomicU64,
    /// Likewise for the searches of `Core::region::leftovers`: the regular ones, and those
    /// because the store was full that found nothing.
    pub last_search_ns: AtomicU64,
    pub last_full_search_ns: AtomicU64,
    /// Chunks of the large-message store that those searches freed. Not part of the log either.
    pub freed_chunks: AtomicU64,
    pub _reserved: [u64; 7],
}

/// What a channel is called. Written only under `admin.lock`, before the channel becomes
/// `ACTIVE`, and means nothing unless the channel is. So a name exists exactly as long as its
/// channel, wherever a process dies.
///
/// Sending and receiving never read it.
#[repr(C, align(128))]
#[derive(Clone, Copy)]
pub struct ChannelInfo {
    /// Bytes of `name` in use. 0 = the channel has only a number.
    pub name_len: u32,
    pub _reserved: u32,
    /// UTF-8, padded with zeros.
    pub name: [u8; MAX_CHANNEL_NAME],
    /// For message schemas. Zero, and not read.
    pub schema: [u8; 32],
    /// For at-least-once delivery. Zero, and not read.
    pub delivery: [u64; 3],
}

// Every process must agree on these, whatever compiler built it.
const _: () = {
    assert!(size_of::<Slot>() == 1088);
    assert!(offset_of!(Slot, sequence) == 0);
    assert!(offset_of!(Slot, meta) == 8);
    assert!(offset_of!(Slot, payload) == 48);
    assert!(SLOT_OWNER_OFFSET == offset_of!(Slot, payload) + super::Buffer::MSG_INLINE);
    assert!(SLOT_DELIVERY_OFFSET + 8 == size_of::<Slot>());

    assert!(size_of::<Cursor>() == 128);
    assert!(std::mem::align_of::<Cursor>() == 128);
    assert!(offset_of!(Cursor, 0) == 0);
    assert!(size_of::<ChannelEntry>() == 384);
    assert!(offset_of!(ChannelEntry, channel_id) == 0);
    assert!(offset_of!(ChannelEntry, flags) == 4);
    assert!(offset_of!(ChannelEntry, capacity) == 8);
    assert!(offset_of!(ChannelEntry, band_offset) == 16);
    assert!(offset_of!(ChannelEntry, signal) == 24);
    assert!(offset_of!(ChannelEntry, waiters) == 28);
    assert!(offset_of!(ChannelEntry, ext) == 32);
    assert!(offset_of!(ChannelEntry, tail) == 128);
    assert!(offset_of!(ChannelEntry, head) == 256);

    assert!(size_of::<ChannelExt>() == 96);
    assert!(offset_of!(ChannelExt, state) == 0);
    assert!(offset_of!(ChannelExt, delivery_mode) == 4);
    assert!(offset_of!(ChannelExt, max_attempts) == 8);
    assert!(offset_of!(ChannelExt, dead_letter_channel) == 12);
    assert!(offset_of!(ChannelExt, ack_timeout_ms) == 16);
    assert!(offset_of!(ChannelExt, retry_pending) == 24);
    assert!(offset_of!(ChannelExt, generation) == 28);
    assert!(offset_of!(ChannelExt, lost_messages) == 32);
    assert!(offset_of!(ChannelExt, recovered_slots) == 40);
    assert!(offset_of!(ChannelExt, corrupt_messages) == 48);
    assert!(offset_of!(ChannelExt, dead_lettered) == 56);
    assert!(offset_of!(ChannelExt, growths) == 64);
    assert!(offset_of!(ChannelExt, band_start) == 72);
    assert!(offset_of!(ChannelExt, old_band_offset) == 80);
    assert!(offset_of!(ChannelExt, old_capacity) == 88);

    assert!(size_of::<GlobalHeader>() == 98_432);
    assert!(offset_of!(GlobalHeader, magic) == 0);
    assert!(offset_of!(GlobalHeader, version) == 8);
    assert!(offset_of!(GlobalHeader, max_channels) == 12);
    assert!(offset_of!(GlobalHeader, channel_count) == 16);
    assert!(offset_of!(GlobalHeader, state) == 20);
    assert!(offset_of!(GlobalHeader, region_id) == 24);
    assert!(offset_of!(GlobalHeader, region_size) == 32);
    assert!(offset_of!(GlobalHeader, process_table_offset) == 40);
    assert!(offset_of!(GlobalHeader, process_table_len) == 44);
    assert!(offset_of!(GlobalHeader, claim_table_offset) == 48);
    assert!(offset_of!(GlobalHeader, claim_table_len) == 52);
    assert!(offset_of!(GlobalHeader, data_offset) == 56);
    assert!(offset_of!(GlobalHeader, next_producer_number) == 64);
    assert!(offset_of!(GlobalHeader, _reserved) == 68);
    assert!(offset_of!(GlobalHeader, admin_lock_dev) == 72);
    assert!(offset_of!(GlobalHeader, admin_lock_ino) == 80);
    assert!(offset_of!(GlobalHeader, name) == 88);
    assert!(offset_of!(GlobalHeader, channels) == 128);

    assert!(size_of::<ProcessEntry>() == 128);
    assert!(offset_of!(ProcessEntry, state) == 0);
    assert!(offset_of!(ProcessEntry, pid) == 4);
    assert!(offset_of!(ProcessEntry, incarnation) == 8);
    assert!(offset_of!(ProcessEntry, lease_dev) == 16);
    assert!(offset_of!(ProcessEntry, lease_ino) == 24);
    assert!(offset_of!(ProcessEntry, started_at_ms) == 32);
    assert!(offset_of!(ProcessEntry, _reserved) == 40);
    assert!(offset_of!(ProcessEntry, producing) == 64);
    assert!(offset_of!(ProcessEntry, consuming) == 96);

    assert!(size_of::<ClaimCell>() == 128);
    assert!(offset_of!(ClaimCell, claim) == 0);
    assert!(offset_of!(ClaimCell, owner) == 8);
    assert!(offset_of!(ClaimCell, operation) == 16);
    assert!(offset_of!(ClaimCell, held) == 24);
    assert!(offset_of!(ClaimCell, wait_step) == 32);
    assert!(offset_of!(ClaimCell, wait_channel) == 40);
    assert!(offset_of!(ClaimCell, _reserved) == 48);

    assert!(size_of::<RecoveryLog>() == 128);
    assert!(offset_of!(RecoveryLog, action) == 0);
    assert!(offset_of!(RecoveryLog, channel) == 4);
    assert!(offset_of!(RecoveryLog, target) == 8);
    assert!(offset_of!(RecoveryLog, owner) == 16);
    assert!(offset_of!(RecoveryLog, lost_messages) == 24);
    assert!(offset_of!(RecoveryLog, recovered_slots) == 32);
    assert!(offset_of!(RecoveryLog, last_sweep_ns) == 40);
    assert!(offset_of!(RecoveryLog, last_search_ns) == 48);
    assert!(offset_of!(RecoveryLog, last_full_search_ns) == 56);
    assert!(offset_of!(RecoveryLog, freed_chunks) == 64);

    assert!(size_of::<ChannelInfo>() == 128);
    assert!(offset_of!(ChannelInfo, name_len) == 0);
    assert!(offset_of!(ChannelInfo, _reserved) == 4);
    assert!(offset_of!(ChannelInfo, name) == 8);
    assert!(offset_of!(ChannelInfo, schema) == 72);
    assert!(offset_of!(ChannelInfo, delivery) == 104);

    assert!(PROCESS_TABLE_OFFSET == 98_432);
    assert!(CLAIM_TABLE_OFFSET == 114_816);
    assert!(RECOVERY_LOG_OFFSET == 245_888);
    assert!(RESERVED_OFFSET == 246_016);
    assert!(CHANNEL_INFO_OFFSET == 246_912);
    assert!(DATA_OFFSET == 279_680);
    assert!(DATA_OFFSET % 128 == 0);
};
