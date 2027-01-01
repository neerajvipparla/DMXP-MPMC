// Module naming follows project convention (MPMC = Multi-Producer Multi-Consumer)
#[allow(non_snake_case)]
pub mod MPMC;

// Debug implementations for various types
#[allow(non_snake_case)]
pub mod Debug {
    #[allow(non_snake_case)]
    pub mod StructDebug;
}

#[allow(non_snake_case)]
pub mod Core;

mod channel_key;
pub mod error;
pub mod ffi;

pub use channel_key::ChannelKey;
pub use error::DmxpError;
pub use Core::region::Region;
pub use MPMC::Structs::MessageMeta;
pub use MPMC::{ChannelBuilder, Consumer, Producer};
