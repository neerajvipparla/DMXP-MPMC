//! Channels in a shared-memory region.
//!
//! [`SharedMemoryAllocator`] is a thin layer over [`Region`], which does the hard parts:
//! safe startup, locking and tracking who uses what.

use crate::Core::region::{AdminGuard, ChannelInfo, Region, RegionName, Role};
use crate::MPMC::Buffer::layout::MAX_CHANNELS;
use crate::MPMC::Buffer::RingBuffer;
use std::io;
use std::sync::Arc;

mod debug;
mod getters;

/// A view of one channel.
///
/// The ring and all its clones keep the channel open. Setup and monitoring views
/// register as consumers. Drop them before removing the channel.
#[derive(Clone)]
pub struct ChannelPartition {
    /// The underlying ring buffer for this channel
    pub buffer: RingBuffer,
    /// The unique identifier for this channel
    pub channel_id: u32,
    /// The capacity of the channel
    pub capacity: usize,
    region: Arc<Region>,
}

/// Access to the channels of one region.
#[derive(Clone)]
pub struct SharedMemoryAllocator {
    region: Arc<Region>,
}

impl SharedMemoryAllocator {
    /// Open the region named by `DMXP_REGION`, or the default one, creating it if needed.
    ///
    /// An existing region keeps its contents and its size; `size` matters only when creating.
    /// To start empty, call [`Region::reset`] first.
    pub fn new(size: usize) -> io::Result<Self> {
        Region::open_named(&RegionName::from_env()?, Some(size)).map(Self::from_region)
    }

    /// Open the region named by `DMXP_REGION`, or the default one. Returns `NotFound` if it
    /// doesn't exist. The size is ignored: the region's real size counts.
    pub fn attach(_size: usize) -> io::Result<Self> {
        Region::open_named(&RegionName::from_env()?, None).map(Self::from_region)
    }

    pub fn from_region(region: Arc<Region>) -> Self {
        Self { region }
    }

    /// The region that these channels live in.
    pub fn region(&self) -> &Arc<Region> {
        &self.region
    }

    /// Create a channel. `capacity` is in slots and must be a power of two, at least 2.
    ///
    /// If `requested_id` is given and that channel exists, returns the existing one, whatever
    /// its capacity.
    pub fn create_channel(
        &self,
        capacity: usize,
        requested_id: Option<u32>,
    ) -> io::Result<ChannelPartition> {
        let mut guard = self.region.lock_admin()?;
        let channel_id = self.region.create_channel(&mut guard, capacity, requested_id)?;
        self.partition(&mut guard, channel_id, Role::Consumer)?
            .ok_or_else(|| self.region.channel_not_found(channel_id))
    }

    /// Open a channel for sending or receiving. With `create_capacity`, creates it if missing.
    pub fn open_channel(
        &self,
        channel_id: u32,
        create_capacity: Option<usize>,
        role: Role,
    ) -> io::Result<ChannelPartition> {
        // One lock for both steps, so nobody can remove the channel in between.
        let mut guard = self.region.lock_admin()?;
        if let Some(capacity) = create_capacity {
            self.region.create_channel(&mut guard, capacity, Some(channel_id))?;
        }
        self.partition(&mut guard, channel_id, role)?
            .ok_or_else(|| self.region.channel_not_found(channel_id))
    }

    fn partition(
        &self,
        guard: &mut AdminGuard,
        channel_id: u32,
        role: Role,
    ) -> io::Result<Option<ChannelPartition>> {
        let view = self.region.ring(guard, channel_id, role)?;
        Ok(view.map(|buffer| ChannelPartition {
            capacity: buffer.capacity(),
            buffer,
            channel_id,
            region: Arc::clone(&self.region),
        }))
    }

    /// Get a channel by ID. `None` if it doesn't exist or its metadata is corrupt.
    pub fn get_channel(&self, channel_id: u32) -> Option<ChannelPartition> {
        let mut guard = self.region.lock_admin().ok()?;
        self.partition(&mut guard, channel_id, Role::Consumer).ok().flatten()
    }

    /// Every channel, in order of ID, without opening any.
    pub fn list_channels(&self) -> io::Result<Vec<ChannelInfo>> {
        self.region.list_channels()
    }

    /// Open every channel, in order of ID. Nobody can remove them until the result is
    /// dropped. Returns nothing if the channels can't be read; to look at them, use
    /// [`list_channels`](Self::list_channels).
    pub fn get_channels(&self) -> Vec<ChannelPartition> {
        let Ok(mut guard) = self.region.lock_admin() else {
            return Vec::new();
        };
        (0..MAX_CHANNELS as u32)
            .filter_map(|id| self.partition(&mut guard, id, Role::Consumer).ok().flatten())
            .collect()
    }

    /// Remove a channel and the messages in it. Returns `DmxpError::Busy` if a producer or
    /// consumer in any process that may be alive has it open.
    pub fn remove_channel(&self, channel_id: u32) -> io::Result<()> {
        let mut guard = self.region.lock_admin()?;
        self.region.remove_channel(&mut guard, channel_id)
    }

    /// Make sure that a channel has at least `capacity` slots, while programs use it. No message
    /// is lost or reordered. Returns the capacity that the channel has now. See
    /// [`RegionCore::grow_channel`](crate::Core::region::RegionCore::grow_channel).
    pub fn grow_channel(&self, channel_id: u32, capacity: usize) -> io::Result<usize> {
        let mut guard = self.region.lock_admin()?;
        self.region.grow_channel(&mut guard, channel_id, capacity)
    }

    /// Bytes in use, including the tables and any gaps left by removed channels. If a
    /// channel's metadata is corrupt, nothing more can be allocated, so it's the whole region.
    pub fn used_memory(&self) -> usize {
        self.region.used().unwrap_or(self.region.size())
    }

    /// Bytes left for new channels.
    pub fn available_memory(&self) -> usize {
        self.region.size().saturating_sub(self.used_memory())
    }

    /// Number of channels that exist.
    pub fn channel_count(&self) -> u32 {
        self.region.channel_count() as u32
    }
}

impl ChannelPartition {
    /// Get the channel ID
    pub fn id(&self) -> u32 {
        self.channel_id
    }

    /// Get a reference to the underlying ring buffer
    pub fn buffer(&self) -> &RingBuffer {
        &self.buffer
    }

    /// The region that the channel lives in.
    pub fn region(&self) -> &Arc<Region> {
        &self.region
    }
}
