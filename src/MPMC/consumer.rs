// src/MPMC/consumer.rs

use crate::MPMC::Structs::Buffer_Structs::MessageMeta;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long to poll an empty channel before sleeping. Waking a sleeping thread takes
/// 3-6 us (Apple silicon, `ring_bench`), so this is worth it when messages come close
/// together. With one every 3 us, 2 us of polling halved the median latency.
const SPIN: Duration = Duration::from_micros(2);

/// A consumer for receiving messages from a shared memory channel.
/// The consumer is responsible for reading messages from the ring buffer
/// and managing the lifecycle of the shared memory region.
pub struct Consumer {
    _allocator: Arc<crate::Core::alloc::SharedMemoryAllocator>,
    channel: crate::Core::alloc::ChannelPartition,
    channel_id: u32,
    producer_alive: Arc<AtomicBool>,
    last_message_time: Arc<std::sync::atomic::AtomicI64>,
}

impl Clone for Consumer {
    fn clone(&self) -> Self {
        Self {
            _allocator: self._allocator.clone(),
            channel: self.channel.clone(),
            channel_id: self.channel_id,
            producer_alive: self.producer_alive.clone(),
            last_message_time: self.last_message_time.clone(),
        }
    }
}

impl Consumer {
    pub(crate) fn new(
        allocator: Arc<crate::Core::alloc::SharedMemoryAllocator>,
        channel: crate::Core::alloc::ChannelPartition,
        channel_id: u32,
    ) -> Self {
        Self {
            _allocator: allocator,
            channel,
            channel_id,
            producer_alive: Arc::new(AtomicBool::new(true)),
            last_message_time: Arc::new(std::sync::atomic::AtomicI64::new(0)),
        }
    }

    /// Create a consumer with a shared lifecycle flag.
    /// The `alive_flag` should be the same Arc shared with the Producer
    /// so the consumer can detect when the producer terminates via its Drop impl.
    pub(crate) fn new_with_lifecycle(
        allocator: Arc<crate::Core::alloc::SharedMemoryAllocator>,
        channel: crate::Core::alloc::ChannelPartition,
        channel_id: u32,
        alive_flag: Arc<AtomicBool>,
    ) -> Self {
        Self {
            _allocator: allocator,
            channel,
            channel_id,
            producer_alive: alive_flag,
            last_message_time: Arc::new(std::sync::atomic::AtomicI64::new(0)),
        }
    }

    pub(crate) fn check_usable(&self) -> std::io::Result<()> {
        self.channel.region().check_usable()
    }

    /// Updates the last message timestamp to now
    fn update_last_message_time(&self) {
        use std::time::{SystemTime, UNIX_EPOCH};
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        self.last_message_time.store(now, Ordering::Release);
    }

    /// Receives a message from the channel if one is available.
    ///
    /// # Returns
    /// * `Ok(Some(data))` if a message was received
    /// * `Ok(None)` if no message is available
    /// * `Err(io::Error)` if the producer has terminated or an error occurred
    pub fn receive(&self) -> std::io::Result<Option<Vec<u8>>> {
        self.receive_with_meta()
            .map(|opt| opt.map(|(_, payload)| payload))
    }

    /// Receives a message and metadata from the channel if one is available.
    pub fn receive_with_meta(&self) -> std::io::Result<Option<(MessageMeta, Vec<u8>)>> {
        let buffer = self.channel.buffer();

        match buffer.dequeue()? {
            Some((meta, payload)) => {
                self.update_last_message_time();
                Ok(Some((meta, payload)))
            }
            None => {
                // Check if producer is still alive
                if !self.is_producer_alive() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "Producer has terminated",
                    ));
                }
                Ok(None)
            }
        }
    }

    /// Receives a message, blocking until one is available or the producer terminates.
    pub fn receive_blocking(&self) -> std::io::Result<Vec<u8>> {
        self.receive_blocking_with_meta()
            .map(|(_, payload)| payload)
    }

    /// Receives a message and metadata, blocking until one is available.
    pub fn receive_blocking_with_meta(&self) -> std::io::Result<(MessageMeta, Vec<u8>)> {
        loop {
            // Without a deadline there is always a message or an error.
            if let Some(message) = self.wait_until(None, || self.receive_with_meta())? {
                return Ok(message);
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

    /// Checks if the producer is still alive
    fn is_producer_alive(&self) -> bool {
        // If we've received a message recently, assume the producer is still alive
        let last_msg_time = self.last_message_time.load(Ordering::Acquire);
        if last_msg_time > 0 {
            use std::time::{SystemTime, UNIX_EPOCH};
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;

            // If we've received a message in the last 5 seconds, assume producer is alive
            if now - last_msg_time < 5 {
                return true;
            }
        }

        // Fall back to the keep-alive flag
        self.producer_alive.load(Ordering::Acquire)
    }

    /// Receives a message from the channel, waiting up to the specified timeout.
    ///
    /// # Arguments
    /// * `timeout` - Maximum time to wait for a message
    ///
    /// # Returns
    /// * `Ok(Some(data))` if a message was received
    /// * `Ok(None)` if the timeout was reached
    /// * `Err(io::Error)` if the producer has terminated or an error occurred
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

    /// Returns the channel ID for this consumer
    pub fn channel_id(&self) -> u32 {
        self.channel_id
    }

    /// Returns a reference to the producer alive flag
    ///
    /// This can be used to check if the producer is still alive.
    /// When the producer drops, this flag will be set to false.
    pub fn producer_alive(&self) -> &Arc<AtomicBool> {
        &self.producer_alive
    }
}
