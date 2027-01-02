//! A message queue in shared memory, for programs on one machine.
//!
//! ```no_run
//! # fn main() -> std::io::Result<()> {
//! use dmxp::{Consumer, Producer};
//!
//! // In one program:
//! Producer::open("jobs")?.send("hello")?;
//!
//! // In another:
//! let message = Consumer::open("jobs")?.receive()?;
//! assert_eq!(message, b"hello");
//! # Ok(())
//! # }
//! ```
//!
//! A channel has a name or a number: see [`ChannelKey`]. Programs can start in any order, because
//! whoever is first creates the channel. [`ChannelBuilder`] has settings such as the capacity.
//!
//! Errors are [`std::io::Error`]s. [`DmxpError::from_io`] tells what happened.
//!
//! Modules that these docs don't show are internal, and can change in any version.

// Module naming follows project convention (MPMC = Multi-Producer Multi-Consumer)
#[allow(non_snake_case)]
#[doc(hidden)]
pub mod MPMC;

// Debug implementations for various types
#[allow(non_snake_case)]
#[doc(hidden)]
pub mod Debug {
    #[allow(non_snake_case)]
    pub mod StructDebug;
}

#[allow(non_snake_case)]
#[doc(hidden)]
pub mod Core;

mod channel_key;
#[doc(hidden)]
pub mod error;
#[doc(hidden)]
pub mod ffi;
#[doc(hidden)]
pub mod ffi_status;
#[doc(hidden)]
pub mod status;

pub use channel_key::ChannelKey;
pub use error::DmxpError;
pub use Core::region::{ChannelStatus, Region};
pub use MPMC::Structs::MessageMeta;
pub use MPMC::{ChannelBuilder, Consumer, Producer};
