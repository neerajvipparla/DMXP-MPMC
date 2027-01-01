use super::{Consumer, Producer};
use crate::ChannelKey;
use crate::Core::alloc::{ChannelPartition, SharedMemoryAllocator};
use crate::Core::region::{default_region_size, CreateOptions, Region, RegionName, Role};
use crate::Core::sfu::DEFAULT_MAX_CHUNKS;
use std::io;
use std::time::Duration;

/// Opens a [`Producer`] or a [`Consumer`] with settings of your own. For the usual ones, use
/// [`Producer::open`] or [`Consumer::open`].
///
/// ```no_run
/// # fn main() -> std::io::Result<()> {
/// use dmxp::ChannelBuilder;
/// let producer = ChannelBuilder::new("jobs").region("myapp").capacity(4096).producer()?;
/// # Ok(())
/// # }
/// ```
///
/// Opening creates the region and the channel if they don't exist, so programs can start in any
/// order. What exists keeps its messages.
#[derive(Clone, Debug)]
#[must_use]
pub struct ChannelBuilder {
    channel: ChannelKey,
    region: Option<String>,
    region_size: Option<usize>,
    max_store_chunks: u32,
    capacity: Option<usize>,
    disconnect_after: Option<Duration>,
}

impl ChannelBuilder {
    /// A channel is a name, or a number from 0 to 255. See [`ChannelKey`].
    ///
    /// The same name always means the same channel. A channel with a name can't be opened by its
    /// number: that fails with [`DmxpError::ChannelHasName`](crate::DmxpError).
    pub fn new(channel: impl Into<ChannelKey>) -> Self {
        Self {
            channel: channel.into(),
            region: None,
            region_size: None,
            max_store_chunks: DEFAULT_MAX_CHUNKS,
            capacity: None,
            disconnect_after: None,
        }
    }

    /// Use the region with this name, of 1 to 40 bytes. The default is the one named by the
    /// environment variable `DMXP_REGION`, or else `default`.
    ///
    /// Regions are fully separate: a channel of one has nothing to do with a channel of the same
    /// name in another.
    pub fn region(mut self, name: impl Into<String>) -> Self {
        self.region = Some(name.into());
        self
    }

    /// Give the channel at least this many slots, for one message each: a power of two, at least
    /// 2. A channel that exists and is smaller grows, while others use it; see
    /// [`Region::grow_channel`] for when that fails.
    ///
    /// Without this, a new channel gets 1,024 slots, and one that exists stays as it is.
    pub fn capacity(mut self, slots: usize) -> Self {
        self.capacity = Some(slots);
        self
    }

    /// Size of the region in bytes, if this creates it. The default is the environment variable
    /// `DMXP_REGION_SIZE`, or else 128 MB, or less where shared memory is small.
    pub fn region_size(mut self, bytes: usize) -> Self {
        self.region_size = Some(bytes);
        self
    }

    /// Limit on the memory for messages that don't fit in a slot, in chunks of 32 MB, if this
    /// creates the region. The default is 32, or 1 GB.
    ///
    /// Unread messages never expire. Once the limit is reached, sending a large message fails
    /// with [`DmxpError::OutOfSharedMemory`](crate::DmxpError) until consumers catch up.
    pub fn max_store_chunks(mut self, chunks: u32) -> Self {
        self.max_store_chunks = chunks;
        self
    }

    /// For consumers: let [`Consumer::receive`] fail with
    /// [`DmxpError::Disconnected`](crate::DmxpError) once the channel is empty and has had no live
    /// producer for this long. Without this, it waits for ever. A paused producer is alive.
    pub fn disconnect_after(mut self, grace: Duration) -> Self {
        self.disconnect_after = Some(grace);
        self
    }

    /// Open the channel for sending.
    pub fn producer(self) -> io::Result<Producer> {
        Ok(Producer::new(self.open(Role::Producer)?, self.channel.name()))
    }

    /// Open the channel for receiving.
    pub fn consumer(self) -> io::Result<Consumer> {
        let channel = self.open(Role::Consumer)?;
        Ok(Consumer::new(channel, self.channel.name(), self.disconnect_after))
    }

    fn open(&self, role: Role) -> io::Result<ChannelPartition> {
        // Before creating anything.
        self.channel.check()?;
        let region = match &self.region {
            Some(name) => RegionName::new(name)?,
            None => RegionName::from_env()?,
        };
        let options = CreateOptions {
            size: self.region_size.map_or_else(default_region_size, Ok)?,
            max_store_chunks: self.max_store_chunks,
        };
        let region = Region::open_with(&region, Some(options))?;
        SharedMemoryAllocator::from_region(region).open_channel(self.channel.clone(), self.capacity, role)
    }
}
