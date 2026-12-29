//! Channels in a shared-memory region.
//!
//! [`SharedMemoryAllocator`] is a thin layer over [`Region`], which does the hard parts:
//! safe startup, locking and tracking who uses what.

use crate::Core::region::{ChannelHandle, Region, RegionName, Role};
use crate::MPMC::Buffer::layout::MAX_CHANNELS;
use crate::MPMC::Buffer::RingBuffer;
use std::io;
use std::sync::Arc;

mod debug;
mod getters;

/// A view of one channel.
///
/// A partition inside a `Producer` or `Consumer` also marks the channel as open, so that it
/// can't be removed. One from `create_channel`, `get_channel` or `get_channels` doesn't: use
/// those to set up and monitor channels, not to send or receive while others remove them.
#[derive(Clone)]
pub struct ChannelPartition {
    /// The underlying ring buffer for this channel
    pub buffer: RingBuffer,
    /// The unique identifier for this channel
    pub channel_id: u32,
    /// The capacity of the channel
    pub capacity: usize,
    /// Keeps the channel open. Dropping the last clone closes it.
    _handle: Option<Arc<ChannelHandle>>,
    /// Keeps the memory behind `buffer` mapped.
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
        let guard = self.region.lock_admin()?;
        let channel_id = self.region.create_channel(&guard, capacity, requested_id)?;
        self.partition(channel_id, None)?
            .ok_or_else(|| channel_not_found(channel_id))
    }

    /// Open a channel for sending or receiving. With `create_capacity`, creates it if missing.
    pub fn open_channel(
        &self,
        channel_id: u32,
        create_capacity: Option<usize>,
        role: Role,
    ) -> io::Result<ChannelPartition> {
        // One lock for both steps, so nobody can remove the channel in between.
        let guard = self.region.lock_admin()?;
        if let Some(capacity) = create_capacity {
            self.region.create_channel(&guard, capacity, Some(channel_id))?;
        }
        let handle = self.region.open_channel(&guard, channel_id, role)?;
        self.partition(channel_id, Some(Arc::new(handle)))?
            .ok_or_else(|| channel_not_found(channel_id))
    }

    fn partition(
        &self,
        channel_id: u32,
        handle: Option<Arc<ChannelHandle>>,
    ) -> io::Result<Option<ChannelPartition>> {
        let view = self.region.view_channel(channel_id)?;
        Ok(view.map(|buffer| ChannelPartition {
            capacity: buffer.capacity(),
            buffer,
            channel_id,
            _handle: handle,
            region: Arc::clone(&self.region),
        }))
    }

    /// Get a channel by ID. `None` if it doesn't exist or its metadata is corrupt.
    pub fn get_channel(&self, channel_id: u32) -> Option<ChannelPartition> {
        self.partition(channel_id, None).ok().flatten()
    }

    /// Every channel, in order of ID.
    pub fn get_channels(&self) -> Vec<ChannelPartition> {
        (0..MAX_CHANNELS as u32)
            .filter_map(|channel_id| self.get_channel(channel_id))
            .collect()
    }

    /// Remove a channel and the messages in it. Returns `DmxpError::Busy` if a producer or
    /// consumer in any process that may be alive has it open.
    pub fn remove_channel(&self, channel_id: u32) -> io::Result<()> {
        let guard = self.region.lock_admin()?;
        self.region.remove_channel(&guard, channel_id)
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

fn channel_not_found(channel_id: u32) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        format!("Channel {channel_id} not found"),
    )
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
