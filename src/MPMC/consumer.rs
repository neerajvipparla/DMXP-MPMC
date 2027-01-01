use super::ChannelBuilder;
use crate::ChannelKey;
use crate::Core::alloc::ChannelPartition;
use crate::error::DmxpError;
use crate::Core::region::claims::HeldMessages;
use crate::MPMC::Structs::Buffer_Structs::MessageMeta;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long to poll an empty channel before sleeping. Waking a sleeping thread takes
/// 3-6 us (Apple silicon, `ring_bench`), so this is worth it when messages come close
/// together. With one every 3 us, 2 us of polling halved the median latency.
const SPIN: Duration = Duration::from_micros(2);

/// While blocked on an empty channel, look for live producers this often.
const PRODUCER_CHECK: Duration = Duration::from_millis(100);

/// Receives messages from a channel. Each message goes to one consumer. A clone receives from the
/// same channel, and threads can share one.
///
/// ```no_run
/// # fn main() -> std::io::Result<()> {
/// use dmxp::Consumer;
/// let consumer = Consumer::open("jobs")?;
/// let message = consumer.receive()?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Consumer {
    channel: ChannelPartition,
    /// As in `Producer`.
    name: Option<Arc<str>>,
    /// See `ChannelBuilder::disconnect_after`.
    disconnect_after: Option<Duration>,
}

impl Consumer {
    /// Open a channel for receiving, by its name or its number. Creates the region and the channel
    /// if they don't exist, so the consumer may start first.
    /// [`ChannelBuilder`](crate::ChannelBuilder) has more settings.
    pub fn open(channel: impl Into<ChannelKey>) -> io::Result<Self> {
        ChannelBuilder::new(channel).consumer()
    }

    pub(crate) fn new(
        channel: ChannelPartition,
        name: Option<&str>,
        disconnect_after: Option<Duration>,
    ) -> Self {
        Self { channel, name: name.map(Arc::from), disconnect_after }
    }

    pub(crate) fn check_usable(&self) -> io::Result<()> {
        self.channel.region().check_usable()
    }

    /// Receive a message, waiting for one for ever.
    ///
    /// With [`ChannelBuilder::disconnect_after`](crate::ChannelBuilder::disconnect_after), fails
    /// with [`DmxpError::Disconnected`] once the channel is empty and no live process has had a
    /// producer for it for so long. Call again to wait for a new producer.
    ///
    /// An unreadable message is an error, once. The next call goes on after it.
    pub fn receive(&self) -> io::Result<Vec<u8>> {
        self.receive_with_meta().map(|(_, payload)| payload)
    }

    /// Like [`receive`](Self::receive), with the message's metadata.
    pub fn receive_with_meta(&self) -> io::Result<(MessageMeta, Vec<u8>)> {
        self.block_on(|| self.try_receive_with_meta())
    }

    /// Like [`receive`](Self::receive), but wait for as long as `limit`, and then return `None`.
    /// `Duration::MAX` waits for ever.
    pub fn receive_timeout(&self, limit: Duration) -> io::Result<Option<Vec<u8>>> {
        Ok(self.receive_timeout_with_meta(limit)?.map(|(_, payload)| payload))
    }

    /// Like [`receive_timeout`](Self::receive_timeout), with the message's metadata.
    pub fn receive_timeout_with_meta(
        &self,
        limit: Duration,
    ) -> io::Result<Option<(MessageMeta, Vec<u8>)>> {
        self.wait_for(limit, || self.try_receive_with_meta())
    }

    /// Receive a message if there is one. Never waits.
    pub fn try_receive(&self) -> io::Result<Option<Vec<u8>>> {
        Ok(self.try_receive_with_meta()?.map(|(_, payload)| payload))
    }

    /// Like [`try_receive`](Self::try_receive), with the message's metadata.
    pub fn try_receive_with_meta(&self) -> io::Result<Option<(MessageMeta, Vec<u8>)>> {
        self.channel.buffer().dequeue()
    }

    /// Whether the channel is empty and no live process has a producer for it. A new producer
    /// may still come.
    pub fn is_disconnected(&self) -> bool {
        // In this order: the last producer may send something just before it closes.
        !self.channel.region().has_producer(self.channel_id()) && self.channel.buffer().is_empty()
    }

    /// Call `attempt` until it returns something, or until the producers are gone for longer than
    /// this consumer accepts.
    fn block_on<T>(&self, mut attempt: impl FnMut() -> io::Result<Option<T>>) -> io::Result<T> {
        let mut alone_since = None;
        loop {
            let limit = self.disconnect_after.map_or(Duration::MAX, |_| PRODUCER_CHECK);
            if let Some(value) = self.wait_for(limit, &mut attempt)? {
                return Ok(value);
            }
            let Some(grace) = self.disconnect_after else {
                continue;
            };
            if self.channel.region().has_producer(self.channel_id()) {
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

    /// Call `attempt` until it returns something, sleeping while the channel is empty. `None` once
    /// `limit` is over. Reads the clock only after the first attempt.
    fn wait_for<T>(
        &self,
        limit: Duration,
        mut attempt: impl FnMut() -> io::Result<Option<T>>,
    ) -> io::Result<Option<T>> {
        let mut deadline = None;
        let buffer = self.channel.buffer();
        loop {
            // Always before the deadline check: a wake that arrives together with the
            // deadline was meant for a message, and nobody else was woken for it.
            if let Some(value) = attempt()? {
                return Ok(Some(value));
            }
            let start = Instant::now();
            // A limit too large for the clock means none.
            let remaining = match *deadline.get_or_insert_with(|| start.checked_add(limit)) {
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

    /// Copy the next message without receiving it, if there is one. Never waits.
    ///
    /// Another consumer may receive it meanwhile. An unreadable message is an error, and stays
    /// there until it is received.
    pub fn peek(&self) -> io::Result<Option<(MessageMeta, Vec<u8>)>> {
        self.channel.buffer().peek()
    }

    /// Like [`peek`](Self::peek), but wait for as long as `limit`. `Duration::MAX` waits for ever.
    pub fn peek_timeout(&self, limit: Duration) -> io::Result<Option<(MessageMeta, Vec<u8>)>> {
        let found = self.wait_for(limit, || self.peek())?;
        if found.is_some() {
            // We may have been woken in place of a consumer that would take the message.
            self.channel.buffer().pass_on_wake();
        }
        Ok(found)
    }

    /// Like [`peek`](Self::peek), but waits, and ends as [`receive`](Self::receive) does. Only for
    /// the C interface.
    pub(crate) fn peek_blocking(&self) -> io::Result<(MessageMeta, Vec<u8>)> {
        let message = self.block_on(|| self.peek())?;
        // As in `peek_timeout`.
        self.channel.buffer().pass_on_wake();
        Ok(message)
    }

    /// Keep count of messages that were received but not handed on. See `HeldMessages`.
    pub(crate) fn held_messages(&self) -> io::Result<Option<HeldMessages>> {
        let handle = self.channel.buffer().handle.clone();
        handle.map(HeldMessages::new).transpose()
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
