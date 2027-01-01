//! Error type shared by every layer.
//!
//! Public APIs keep returning `std::io::Result`. A `DmxpError` travels inside the
//! `io::Error`, so callers that need the exact cause use [`DmxpError::from_io`].

use std::fmt;
use std::io;

use crate::ChannelKey;

/// The specific reason an operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DmxpError {
    /// The message can never fit, however empty the store is.
    MessageTooLarge { size: usize, max: usize },
    /// The channel has no free slot, and none became free while the call waited. Nothing was sent.
    ChannelFull,
    /// A slot held impossible metadata. The slot was released; keep receiving.
    CorruptMessage(&'static str),
    /// A large message's data is gone. The slot was released; keep receiving.
    PayloadMissing,
    /// Something has overwritten the channel's shared memory. No message was sent, received or
    /// skipped, and trying again won't help.
    ChannelDamaged { channel: u32 },
    /// The channel is empty and has had no live producer for the grace period.
    Disconnected,
    /// No region has this name. Opening a channel in it creates it.
    RegionNotFound(String),
    /// The region exists, but has no such channel. Opening the channel creates it.
    ChannelNotFound { channel: ChannelKey, region: String },
    /// A program tried to send or receive on a channel by its number, but it has a name. Use that.
    ChannelHasName { channel: u32, name: String },
    /// The shared memory was written by an incompatible version.
    IncompatibleVersion { found: u32, expected: u32 },
    /// The region's large-message store has another layout version.
    IncompatibleStore,
    /// The region's large-message store is missing, damaged or from another generation.
    StoreUnusable(&'static str),
    /// `/dev/shm`, the region or the large-message store is full.
    OutOfSharedMemory,
    /// A fixed-size shared table (processes, threads, channels) is full.
    TableFull(&'static str),
    /// Other live processes are still using this.
    Busy(&'static str),
    /// The channel has grown before, and messages from before that are still unread or being
    /// received. Receive them before growing it again.
    GrowthPending { channel: u32 },
    /// The handle was created before `fork()`; open a new one in the child.
    UsedAfterFork,
    /// The region was retired by a reset. Open a new handle.
    RegionReset,
    /// The channel exists with a different delivery mode, or the call doesn't suit its mode.
    DeliveryModeMismatch,
    /// This delivery was already settled or was handed to another consumer.
    StaleDelivery,
}

impl DmxpError {
    /// The closest standard error kind.
    pub fn kind(&self) -> io::ErrorKind {
        use io::ErrorKind as K;
        match self {
            Self::MessageTooLarge { .. }
            | Self::DeliveryModeMismatch
            | Self::ChannelHasName { .. } => K::InvalidInput,
            Self::ChannelFull => K::WouldBlock,
            Self::CorruptMessage(_)
            | Self::PayloadMissing
            | Self::ChannelDamaged { .. }
            | Self::StoreUnusable(_) => K::InvalidData,
            Self::Disconnected | Self::RegionReset => K::BrokenPipe,
            Self::RegionNotFound(_) | Self::ChannelNotFound { .. } => K::NotFound,
            Self::IncompatibleVersion { .. } | Self::IncompatibleStore => K::Unsupported,
            Self::OutOfSharedMemory | Self::TableFull(_) => K::OutOfMemory,
            Self::Busy(_) | Self::GrowthPending { .. } => K::ResourceBusy,
            Self::UsedAfterFork | Self::StaleDelivery => K::Other,
        }
    }

    /// Recover the specific cause from an `io::Error`, if it has one.
    pub fn from_io(err: &io::Error) -> Option<&DmxpError> {
        err.get_ref()?.downcast_ref::<DmxpError>()
    }
}

impl fmt::Display for DmxpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MessageTooLarge { size, max } => {
                write!(f, "message is {size} bytes; the maximum is {max}")
            }
            Self::ChannelFull => write!(f, "the channel is full"),
            Self::CorruptMessage(why) => write!(f, "corrupt message skipped: {why}"),
            Self::PayloadMissing => write!(f, "large message data is missing; message skipped"),
            Self::ChannelDamaged { channel } => write!(
                f,
                "the shared memory of channel {channel} is damaged; \
                 stop the programs that use it and remove it, or reset the region"
            ),
            Self::Disconnected => write!(f, "channel is empty and has no live producer"),
            Self::RegionNotFound(region) => write!(
                f,
                "region {region:?} doesn't exist; check its name, or DMXP_REGION. \
                 The first program that opens a channel creates it"
            ),
            Self::ChannelNotFound { channel, region } => write!(
                f,
                "region {region:?} has no channel {channel}; check its name or number. \
                 The first program that opens it creates it"
            ),
            Self::ChannelHasName { channel, name } => {
                write!(f, "channel {channel} has the name {name:?}; open it by that name")
            }
            Self::IncompatibleVersion { found, expected } => write!(
                f,
                "shared memory has layout version {found}, this build needs {expected}; \
                 stop all processes using it, then reset the region"
            ),
            Self::IncompatibleStore => write!(
                f,
                "the large-message store has an incompatible layout version; \
                 stop all processes using it, then reset the region with the newest \
                 DMXP version that used it"
            ),
            Self::StoreUnusable(why) => write!(
                f,
                "the large-message store doesn't match its region: {why}; reset the region"
            ),
            Self::OutOfSharedMemory => write!(f, "out of shared memory"),
            Self::TableFull(what) => write!(f, "too many {what}"),
            Self::Busy(what) => write!(f, "{what} is in use by a live process"),
            Self::GrowthPending { channel } => write!(
                f,
                "channel {channel} still holds messages from before it last grew; \
                 receive them before growing it again"
            ),
            Self::UsedAfterFork => write!(f, "handle was created before fork(); open a new one"),
            Self::RegionReset => write!(f, "the region was reset; open it again"),
            Self::DeliveryModeMismatch => write!(f, "wrong delivery mode for this channel"),
            Self::StaleDelivery => write!(f, "delivery was already settled or reassigned"),
        }
    }
}

impl std::error::Error for DmxpError {}

impl From<DmxpError> for io::Error {
    fn from(err: DmxpError) -> Self {
        io::Error::new(err.kind(), err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn survives_a_round_trip_through_io_error() {
        let err = DmxpError::MessageTooLarge { size: 9, max: 5 };
        let io_err: io::Error = err.clone().into();
        assert_eq!(io_err.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(DmxpError::from_io(&io_err), Some(&err));
        assert_eq!(DmxpError::from_io(&io::Error::from(io::ErrorKind::NotFound)), None);
    }
}
