// src/MPMC/consumer.rs

use crate::error::DmxpError;
use crate::Core::region::claims::HeldMessages;
use crate::MPMC::Structs::Buffer_Structs::MessageMeta;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long to poll an empty channel before sleeping. Waking a sleeping thread takes
/// 3-6 us (Apple silicon, `ring_bench`), so this is worth it when messages come close
/// together. With one every 3 us, 2 us of polling halved the median latency.
const SPIN: Duration = Duration::from_micros(2);

/// While blocked on an empty channel, look for live producers this often.
const PRODUCER_CHECK: Duration = Duration::from_millis(100);

/// How long a blocking receive waits without any live producer, unless configured otherwise.
pub const DISCONNECT_AFTER: Duration = Duration::from_secs(5);

/// A consumer for receiving messages from a shared memory channel.
/// The consumer is responsible for reading messages from the ring buffer
/// and managing the lifecycle of the shared memory region.
pub struct Consumer {
    _allocator: Arc<crate::Core::alloc::SharedMemoryAllocator>,
    channel: crate::Core::alloc::ChannelPartition,
    channel_id: u32,
    /// See `ChannelBuilder::with_disconnect_after`.
    disconnect_after: Option<Duration>,
}

impl Clone for Consumer {
    fn clone(&self) -> Self {
        Self {
            _allocator: self._allocator.clone(),
            channel: self.channel.clone(),
            channel_id: self.channel_id,
            disconnect_after: self.disconnect_after,
        }
    }
}

impl Consumer {
    pub(crate) fn new(
        allocator: Arc<crate::Core::alloc::SharedMemoryAllocator>,
        channel: crate::Core::alloc::ChannelPartition,
        channel_id: u32,
        disconnect_after: Option<Duration>,
    ) -> Self {
        Self {
            _allocator: allocator,
            channel,
            channel_id,
            disconnect_after,
        }
    }

    pub(crate) fn check_usable(&self) -> std::io::Result<()> {
        self.channel.region().check_usable()
    }

    /// Receives a message from the channel if one is available.
    ///
    /// # Returns
    /// * `Ok(Some(data))` if a message was received
    /// * `Ok(None)` if no message is available
    /// * `Err(io::Error)` if an error occurred. An unreadable message is one, once
    pub fn receive(&self) -> std::io::Result<Option<Vec<u8>>> {
        self.receive_with_meta()
            .map(|opt| opt.map(|(_, payload)| payload))
    }

    /// Receives a message and metadata from the channel if one is available.
    pub fn receive_with_meta(&self) -> std::io::Result<Option<(MessageMeta, Vec<u8>)>> {
        self.channel.buffer().dequeue()
    }

    /// Receives a message, blocking until one is available.
    ///
    /// Fails with [`DmxpError::Disconnected`] if the channel is empty and no live process has
    /// had a producer for it for 5 seconds, or as long as
    /// [`ChannelBuilder::with_disconnect_after`](crate::MPMC::ChannelBuilder::with_disconnect_after)
    /// says. The handle stays usable: call again to wait for a new producer.
    pub fn receive_blocking(&self) -> std::io::Result<Vec<u8>> {
        self.receive_blocking_with_meta()
            .map(|(_, payload)| payload)
    }

    /// Like [`receive_blocking`](Self::receive_blocking), with the message's metadata.
    pub fn receive_blocking_with_meta(&self) -> std::io::Result<(MessageMeta, Vec<u8>)> {
        self.block_on(|| self.receive_with_meta())
    }

    /// Whether the channel is empty and no live process has a producer for it. A new producer
    /// may still come.
    pub fn is_disconnected(&self) -> bool {
        // In this order: the last producer may send something just before it closes.
        !self.channel.region().has_producer(self.channel_id) && self.channel.buffer().is_empty()
    }

    /// Call `attempt` until it returns something, or until the producers are gone.
    fn block_on<T>(
        &self,
        mut attempt: impl FnMut() -> std::io::Result<Option<T>>,
    ) -> std::io::Result<T> {
        let mut alone_since = None;
        loop {
            let next_check = Instant::now() + PRODUCER_CHECK;
            if let Some(value) = self.wait_until(Some(next_check), &mut attempt)? {
                return Ok(value);
            }
            let Some(grace) = self.disconnect_after else {
                continue;
            };
            if self.channel.region().has_producer(self.channel_id) {
                alone_since = None;
                continue;
            }
            if alone_since.get_or_insert_with(Instant::now).elapsed() < grace {
                continue;
            }
            // The last producer may have sent something between our last attempt and closing.
            if let Some(value) = attempt()? {
                return Ok(value);
            }
            // Otherwise a dead producer's slot is in the way, and recovery is still to come.
            if self.channel.buffer().is_empty() {
                return Err(DmxpError::Disconnected.into());
            }
        }
    }

    /// Call `attempt` until it returns something, sleeping while the channel is empty.
    /// `None` once `deadline` has passed; no deadline means no limit.
    fn wait_until<T>(
        &self,
        deadline: Option<Instant>,
        mut attempt: impl FnMut() -> std::io::Result<Option<T>>,
    ) -> std::io::Result<Option<T>> {
        let buffer = self.channel.buffer();
        loop {
            // Always before the deadline check: a wake that arrives together with the
            // deadline was meant for a message, and nobody else was woken for it.
            if let Some(value) = attempt()? {
                return Ok(Some(value));
            }
            let start = Instant::now();
            let remaining = match deadline {
                Some(deadline) => deadline.saturating_duration_since(start),
                None => Duration::MAX,
            };
            if remaining.is_zero() {
                return Ok(None);
            }
            let spin = SPIN.min(remaining);
            while !buffer.has_message() {
                if start.elapsed() >= spin {
                    buffer.wait_for_data(remaining.saturating_sub(spin));
                    break;
                }
                std::hint::spin_loop();
            }
        }
    }

    /// Receives a message from the channel, waiting up to the specified timeout.
    ///
    /// # Arguments
    /// * `timeout` - Maximum time to wait for a message
    ///
    /// # Returns
    /// * `Ok(Some(data))` if a message was received
    /// * `Ok(None)` if the timeout was reached
    /// * `Err(io::Error)` if an error occurred
    pub fn receive_timeout(&self, timeout: Duration) -> std::io::Result<Option<Vec<u8>>> {
        self.receive_timeout_with_meta(timeout)
            .map(|opt| opt.map(|(_, payload)| payload))
    }

    /// Receives a message and metadata with timeout.
    pub fn receive_timeout_with_meta(
        &self,
        timeout: Duration,
    ) -> std::io::Result<Option<(MessageMeta, Vec<u8>)>> {
        // A timeout too large for the clock means no deadline.
        let deadline = Instant::now().checked_add(timeout);
        self.wait_until(deadline, || self.receive_with_meta())
    }

    /// Peeks at a message without consuming it.
    /// Returns a copy of the message and metadata, but leaves the message in the queue.
    /// If no message is available, returns None.
    /// An unreadable message is an error, and stays there until it is received.
    pub fn peek(&self) -> std::io::Result<Option<(MessageMeta, Vec<u8>)>> {
        self.channel.buffer().peek()
    }

    /// Peeks at a message with timeout without consuming it.
    /// Returns a copy of the message and metadata, but leaves the message in the queue.
    /// `Duration::MAX` waits forever.
    pub fn peek_timeout(&self, timeout: Duration) -> std::io::Result<Option<(MessageMeta, Vec<u8>)>> {
        let deadline = Instant::now().checked_add(timeout);
        let found = self.wait_until(deadline, || self.peek())?;
        if found.is_some() {
            // We may have been woken in place of a consumer that would take the message.
            self.channel.buffer().pass_on_wake();
        }
        Ok(found)
    }

    /// Like [`peek`](Self::peek), but blocks. Ends as [`receive_blocking`](Self::receive_blocking)
    /// does if the producers are gone.
    pub fn peek_blocking(&self) -> std::io::Result<(MessageMeta, Vec<u8>)> {
        let message = self.block_on(|| self.peek())?;
        // As in `peek_timeout`.
        self.channel.buffer().pass_on_wake();
        Ok(message)
    }

    /// Keep count of messages that were received but not handed on. See `HeldMessages`.
    pub(crate) fn held_messages(&self) -> std::io::Result<Option<HeldMessages>> {
        let handle = self.channel.buffer().handle.clone();
        handle.map(HeldMessages::new).transpose()
    }

    /// Returns the channel ID for this consumer
    pub fn channel_id(&self) -> u32 {
        self.channel_id
    }
}
