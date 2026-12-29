// This is the struct of the bounded lockfree MPMC shard buffer

// no atomics in MessageMeta; keep as plain integral types for ABI

/// Transport-only metadata that precedes each payload in a Slot.
/// ABI-stable across languages; all fields are little-endian.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct MessageMeta {
    pub message_id: u64,
    pub timestamp_ns: u64,
    pub channel_id: u32,
    pub message_type: u32,
    pub sender_pid: u32,
    pub sender_runtime: u16,
    pub flags: u16,
    pub payload_len: u32,
    /// 0 = inline payload, 1 = overflow (BlobHandle stored in payload).
    /// Uses u8 instead of bool for guaranteed C ABI stability.
    /// [`ABANDONED`] in a slot whose producer died before publishing it.
    pub overflow: u8,
}

/// Value of `MessageMeta::overflow` in a slot that holds no message. Crash recovery
/// publishes it in place of a dead producer's message, and consumers skip it. Senders can't
/// produce it: the ring sets `overflow` itself.
pub const ABANDONED: u8 = 2;

impl MessageMeta {
    /// Whether consumers must skip this slot.
    #[inline]
    pub fn is_abandoned(&self) -> bool {
        self.overflow == ABANDONED
    }

    /// Check if this message is overflowed to SFB.
    #[inline]
    pub fn is_overflow(&self) -> bool {
        self.overflow != 0
    }
}
