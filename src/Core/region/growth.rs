//! Growing a channel while it is in use.

use std::io;

use super::locks::AdminGuard;
use super::RegionCore;

impl RegionCore {
    /// Being written.
    pub fn grow_channel(
        &self,
        _guard: &mut AdminGuard,
        _channel: u32,
        _capacity: usize,
    ) -> io::Result<usize> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
