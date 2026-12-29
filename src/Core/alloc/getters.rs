use super::*;
use crate::Core::SharedMemory::SharedMemoryBackend;
use crate::MPMC::Buffer::layout::GlobalHeader;

/// Extension trait providing getter methods for SharedMemoryAllocator
/// 
/// These methods provide safe access to the private fields of SharedMemoryAllocator
/// for debugging and monitoring purposes.
impl SharedMemoryAllocator {
    /// Get a reference to the underlying shared memory backend
    /// 
    /// # Safety
    /// The returned reference must not outlive the SharedMemoryAllocator
    pub unsafe fn shm(&self) -> &dyn SharedMemoryBackend {
        self.region.shm()
    }

    /// Get the raw pointer to the GlobalHeader
    /// 
    /// # Safety
    /// The caller must ensure the pointer is valid for the duration of its use
    pub fn header_ptr(&self) -> *const GlobalHeader {
        self.region.header_ptr()
    }

    /// The ID that the next automatically numbered channel gets, or `MAX_CHANNELS` if none is
    /// free. For debugging and monitoring: another process can take it at any moment.
    pub fn next_channel_id(&self) -> u64 {
        self.region.next_free_channel().unwrap_or(MAX_CHANNELS) as u64
    }

    /// Can this allocator still be used? False in a forked child, and once the region has
    /// been reset.
    pub fn is_initialized(&self) -> bool {
        self.region.check_usable().is_ok()
    }

    /// Get a reference to the shared SFB (Stable Fragmented Buffer) blob store.
    ///
    /// Returns a reference to the Arc — no clone, no new owner.
    /// Callers (e.g. TUI monitor) can read SFB stats through this reference
    /// as long as the allocator is alive.
    pub fn sfu(&self) -> &std::sync::Arc<sfb::PinnedBlobStore> {
        self.region.store()
    }
}
