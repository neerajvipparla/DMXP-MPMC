use super::{Consumer, Producer, DISCONNECT_AFTER};
use crate::Core::alloc::SharedMemoryAllocator;
use crate::Core::sfu::DEFAULT_MAX_CHUNKS;
use crate::Core::region::{default_region_size, CreateOptions, Region, RegionName, Role};
use std::sync::Arc;
use std::time::Duration;

pub struct ChannelBuilder {
    buffer_size: Option<usize>,
    channel_id: u32,
    capacity: usize,
    region: Option<String>,
    max_store_chunks: u32,
    disconnect_after: Option<Duration>,
}

impl Default for ChannelBuilder {
    fn default() -> Self {
        Self {
            buffer_size: None,              // DMXP_REGION_SIZE, or 128 MB
            channel_id: 0,                  // Default channel ID
            capacity: 1024,                 // Default capacity
            region: None,                   // DMXP_REGION, or the default region
            max_store_chunks: DEFAULT_MAX_CHUNKS,
            disconnect_after: Some(DISCONNECT_AFTER),
        }
    }
}

impl ChannelBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Size of the region in bytes. Only matters if this call creates the region. The default
    /// is [`default_region_size`](crate::Core::region::default_region_size).
    pub fn with_buffer_size(mut self, size: usize) -> Self {
        self.buffer_size = Some(size);
        self
    }

    /// Limit on the memory for messages that don't fit in a slot, in chunks of 32 MB. The
    /// default is 32, or 1 GB. Only matters if this call creates the region.
    ///
    /// Unread messages never expire. Once the limit is reached, sending a large message fails
    /// with [`DmxpError::OutOfSharedMemory`](crate::DmxpError) until consumers catch up.
    pub fn with_max_store_chunks(mut self, chunks: u32) -> Self {
        self.max_store_chunks = chunks;
        self
    }

    pub fn with_channel_id(mut self, channel_id: u32) -> Self {
        self.channel_id = channel_id;
        self
    }

    /// Use the region with this name instead of `DMXP_REGION` or the default one.
    ///
    /// Regions are fully separate: channel 0 of one has nothing to do with channel 0 of
    /// another. Names can be up to 40 bytes long.
    pub fn with_region(mut self, name: impl Into<String>) -> Self {
        self.region = Some(name.into());
        self
    }

    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    /// For consumers: a blocking receive fails with `DmxpError::Disconnected` once the channel
    /// is empty and has had no live producer for this long. `None` waits forever. The default
    /// is 5 seconds. A paused producer is alive.
    pub fn with_disconnect_after(mut self, grace: Option<Duration>) -> Self {
        self.disconnect_after = grace;
        self
    }

    fn region_name(&self) -> std::io::Result<RegionName> {
        match &self.region {
            Some(name) => RegionName::new(name),
            None => RegionName::from_env(),
        }
    }

    /// Open the channel for sending. Creates the region and the channel if they don't exist;
    /// existing ones keep their size and capacity.
    pub fn build_producer(self) -> std::io::Result<Producer> {
        let options = CreateOptions {
            size: self.buffer_size.map_or_else(default_region_size, Ok)?,
            max_store_chunks: self.max_store_chunks,
        };
        let region = Region::open_with(&self.region_name()?, Some(options))?;
        let allocator = SharedMemoryAllocator::from_region(region);
        let channel =
            allocator.open_channel(self.channel_id, Some(self.capacity), Role::Producer)?;
        Ok(Producer::new(Arc::new(allocator), channel, self.channel_id))
    }

    /// Open the channel for receiving. Returns `NotFound` if the region or channel doesn't
    /// exist yet.
    pub fn build_consumer(self) -> std::io::Result<Consumer> {
        let region = Region::open_named(&self.region_name()?, None)?;
        let allocator = SharedMemoryAllocator::from_region(region);
        let channel = allocator.open_channel(self.channel_id, None, Role::Consumer)?;
        Ok(Consumer::new(Arc::new(allocator), channel, self.channel_id, self.disconnect_after))
    }
}
