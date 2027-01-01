use super::ChannelBuilder;
use crate::ChannelKey;
use crate::Core::alloc::ChannelPartition;
use crate::MPMC::Buffer::MSG_INLINE;
use crate::MPMC::Structs::Buffer_Structs::MessageMeta;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// A producer for sending messages through a shared memory channel.
/// The producer is responsible for writing messages to the ring buffer
/// and managing the lifecycle of the shared memory region.
#[derive(Clone)]
pub struct Producer {
    channel: ChannelPartition,
    /// `None` if the channel was opened by its number. Then it has no name.
    name: Option<Arc<str>>,
    /// Asking the system each time can cost a system call. It can't change: after a fork the
    /// child may not use this producer.
    pid: u32,
    sequence_counter: Arc<AtomicU64>,
}

impl Producer {
    /// Open a channel for sending, by its name or its number. Creates the region and the channel
    /// if they don't exist. [`ChannelBuilder`](crate::ChannelBuilder) has more settings.
    pub fn open(channel: impl Into<ChannelKey>) -> std::io::Result<Self> {
        ChannelBuilder::new(channel).producer()
    }

    pub(crate) fn new(channel: ChannelPartition, name: Option<&str>) -> Self {
        Self {
            channel,
            name: name.map(Arc::from),
            pid: std::process::id(),
            sequence_counter: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Send a batch of messages.
    ///
    /// Either every message is sent or none is, unless this process is killed on the way: then
    /// a first part of the batch can still arrive. Errors are as for [`send`](Self::send),
    /// plus `InvalidInput` if the batch has more messages than the channel has slots.
    pub fn send_batch(&self, messages: &[&[u8]]) -> std::io::Result<()> {
        if messages.is_empty() {
            return self.channel.region().check_usable();
        }

        let batch_size = messages.len();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;

        // Pre-allocate IDs (gaps on failure are acceptable for now)
        let base_msg_id = self
            .sequence_counter
            .fetch_add(batch_size as u64, Ordering::Relaxed);

        // Prepare metadata objects
        let mut meta_storage: Vec<MessageMeta> = Vec::with_capacity(batch_size);

        for (i, msg) in messages.iter().enumerate() {
            meta_storage.push(MessageMeta {
                message_id: base_msg_id + i as u64,
                timestamp_ns: now,
                channel_id: self.channel.channel_id,
                message_type: 1,
                sender_pid: self.pid,
                sender_runtime: 1,
                overflow: self.overflow_flag(msg),
                flags: 0,
                payload_len: msg.len() as u32,
            });
        }

        // Create the slice of references required by enqueue_batch
        let batch_args: Vec<(&MessageMeta, &[u8])> = messages
            .iter()
            .enumerate()
            .map(|(i, msg)| (&meta_storage[i], *msg))
            .collect();

        self.channel.buffer().enqueue_batch(&batch_args)?;
        self.channel.buffer().signal_consumers(batch_size);
        Ok(())
    }

    /// Sends a message through the channel.
    ///
    /// Messages smaller than 90% of MSG_INLINE are stored inline in the slot.
    /// Larger messages are automatically overflowed to SFB (Stable Fragmented Buffer).
    ///
    /// # Arguments
    /// * `message` - The message to send
    ///
    /// # Returns
    /// * `Ok(())` if the message was sent successfully
    /// * `WouldBlock` if the channel is full; try again later
    /// * [`DmxpError::MessageTooLarge`](crate::DmxpError) if it can never be sent
    /// * [`DmxpError::OutOfSharedMemory`](crate::DmxpError) if the large-message store is full
    pub fn send<T: AsRef<[u8]>>(&self, message: T) -> std::io::Result<()> {
        let message = message.as_ref();

        let buffer = self.channel.buffer();

        // Create metadata
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;

        let overflow = self.overflow_flag(message);

        let meta = MessageMeta {
            message_id: self.sequence_counter.fetch_add(1, Ordering::Relaxed),
            timestamp_ns: now,
            channel_id: self.channel.channel_id,
            message_type: 1,
            sender_pid: self.pid,
            sender_runtime: 1,
            overflow,
            flags: 0,
            payload_len: message.len() as u32,
        };

        buffer.enqueue(meta, message)?;
        buffer.signal_consumers(1);
        Ok(())
    }

    /// Returns the overflow flag as u8: 1 if the message should be overflowed to SFB, 0 otherwise.
    /// Overflow threshold is 90% of MSG_INLINE.
    fn overflow_flag(&self, message: &[u8]) -> u8 {
        let overflow_threshold = (MSG_INLINE * 90) / 100;
        if message.len() > overflow_threshold {
            1
        } else {
            0
        }
    }

    /// The channel's number.
    pub fn channel_id(&self) -> u32 {
        self.channel.channel_id
    }

    /// The channel's name, if it has one.
    pub fn channel_name(&self) -> Option<&str> {
        self.name.as_deref()
    }
}
