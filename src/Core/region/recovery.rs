//! Cleaning up after a process that died without closing the region.

use super::locks::AdminGuard;
use super::mapping::Mapping;
use super::process::OwnerId;

/// Repair whatever the dead process `owner` left behind, then free its table entries.
///
/// The caller holds `admin.lock` and has established that `owner` is dead, not unknown.
/// If we die partway, the entry is still in use and still dead, so the next process to
/// look repeats this. Every step must therefore be safe to run twice.
///
/// TODO(phase 4): before releasing anything, use the owner's claim cells to publish or
/// release the slots it had claimed (spec 7.4). Freeing the cells first would lose the
/// only record of them.
pub(super) fn recover_process(map: &Mapping, _guard: &AdminGuard, owner: OwnerId) {
    map.release_process(owner);
}
