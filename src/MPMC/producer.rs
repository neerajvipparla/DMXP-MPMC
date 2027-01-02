use super::ChannelBuilder;
use crate::ChannelKey;
use crate::Core::alloc::ChannelPartition;
use crate::MPMC::Buffer::MSG_INLINE;
use crate::MPMC::Structs::Buffer_Structs::MessageMeta;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How long a send without a limit of its own waits for room.
pub(crate) const SEND_LIMIT: Duration = Duration::from_secs(5);

/// Sends messages to a channel. A clone sends to the same channel, and threads can share one.
///
/// ```no_run
/// # fn main() -> std::io::Result<()> {
/// use dmxp::Producer;
/// let producer = Producer::open("jobs")?;
/// producer.send("hello")?;
/// # Ok(())
/// # }
/// ```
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
    pub fn open(channel: impl Into<ChannelKey>) -> io::Result<Self> {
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

    /// Send a message. If the channel is full, wait up to 5 seconds for room.
    ///
    /// Fails with one of these, and then nothing was sent:
    /// * [`DmxpError::ChannelFull`](crate::DmxpError) if there was no room in time
    /// * [`DmxpError::MessageTooLarge`](crate::DmxpError) if it can never be sent
    /// * [`DmxpError::OutOfSharedMemory`](crate::DmxpError) at once if the store for messages that
    ///   don't fit in a slot is full
    pub fn send(&self, message: impl AsRef<[u8]>) -> io::Result<()> {
        self.send_within(SEND_LIMIT, message.as_ref())
    }

    /// Like [`send`](Self::send), but wait for room for as long as `limit`. `Duration::MAX` waits
    /// for ever.
    pub fn send_timeout(&self, message: impl AsRef<[u8]>, limit: Duration) -> io::Result<()> {
        self.send_within(limit, message.as_ref())
    }

    /// Like [`send`](Self::send), but never wait. A full channel is an error of the kind
    /// `WouldBlock`.
    pub fn try_send(&self, message: impl AsRef<[u8]>) -> io::Result<()> {
        self.send_within(Duration::ZERO, message.as_ref())
    }

    /// Send several messages, in this order and with nothing from others in between. Waits for
    /// room for all of them as [`send`](Self::send) does, and fails for the same reasons.
    ///
    /// Either every message is sent or none is, unless this process is killed on the way: then
    /// a first part of the batch can still arrive. A batch with more messages than the channel has
    /// slots fails at once with `InvalidInput`.
    pub fn send_batch(&self, messages: &[&[u8]]) -> io::Result<()> {
        self.send_batch_within(SEND_LIMIT, messages)
    }

    /// Like [`send_batch`](Self::send_batch), but wait for room for as long as `limit`.
    /// `Duration::MAX` waits for ever.
    pub fn send_batch_timeout(&self, messages: &[&[u8]], limit: Duration) -> io::Result<()> {
        self.send_batch_within(limit, messages)
    }

    /// Like [`send_batch`](Self::send_batch), but never wait.
    pub fn try_send_batch(&self, messages: &[&[u8]]) -> io::Result<()> {
        self.send_batch_within(Duration::ZERO, messages)
    }

    fn send_batch_within(&self, limit: Duration, messages: &[&[u8]]) -> io::Result<()> {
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

        self.channel.buffer().enqueue_batch_within(limit, &batch_args)?;
        self.channel.buffer().signal_consumers(batch_size);
        Ok(())
    }

    fn send_within(&self, limit: Duration, message: &[u8]) -> io::Result<()> {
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

        buffer.enqueue_within(limit, meta, message)?;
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
