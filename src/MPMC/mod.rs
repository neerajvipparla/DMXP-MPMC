mod builder;
mod consumer;
mod producer;

pub use builder::ChannelBuilder;
pub use consumer::Consumer;
pub use producer::Producer;
pub(crate) use producer::SEND_LIMIT;

pub mod Buffer {
    pub mod Buffer;
    pub mod Buffer_impl;
    pub mod layout;
    pub(crate) mod patience;
    pub(crate) mod stall;
    pub(crate) mod view;
    pub use Buffer::{RingBuffer, Slot, MSG_INLINE}; // re-export for stable path
}

pub mod Structs {
    pub mod Buffer_Structs;
    pub use Buffer_Structs::MessageMeta; // re-export for stable path
}
