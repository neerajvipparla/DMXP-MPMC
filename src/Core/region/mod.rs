//! Opening a shared-memory region safely, whatever other processes are doing.
//!
//! - `mod.rs`: opening, attaching, resetting and closing
//! - `name`: region names and file names
//! - `locks`, `fork`: `admin.lock`, leases, and what happens to them after `fork()`
//! - `mapping`: checked access to the shared tables
//! - `process`: which processes are attached
//! - `recovery`: cleaning up after dead ones
//! - `leftovers`: freeing the large messages that they left behind
//! - `channels`: creating, opening and removing channels
//! - `claims`: what each thread is claiming
//! - `maintenance`: the background thread
//! - `snapshot`: looking at a region without opening it
//!
//! Lock order: registry slot, then `admin.lock`, then the handle counts.

mod channels;
pub mod claims;
pub(crate) mod failpoint;
mod fork;
mod growth;
mod leftovers;
mod locks;
pub mod maintenance;
mod mapping;
mod name;
mod process;
mod recovery;
mod registry;
mod size;
pub(crate) mod snapshot;

use std::fs::File;
use std::io::{self, Read};
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use sfb::PinnedBlobStore;

use crate::Core::sfu::{self, StoreMode};
use crate::Core::SharedMemory::{
    create_shared_memory_exclusive, shared_memory_size, unlink_shared_memory, SharedMemoryBackend,
};
use crate::DmxpError;
use crate::MPMC::Buffer::layout::{region_state, GlobalHeader, DATA_OFFSET, MAX_CHANNELS};

pub use channels::{ChannelHandle, ChannelStatus};
pub use fork::ForkGeneration;
pub use leftovers::StoreCounters;
pub use locks::{AdminGuard, Liveness, ADMIN_LOCK_TIMEOUT};
pub use name::{RegionName, DEFAULT_REGION, REGION_ENV};
pub use process::{OwnerId, ProcessInfo, Role};
pub use size::{default_region_size, REGION_SIZE_ENV};

use channels::HandleCounts;
use failpoint::failpoint;
use locks::{LockDir, LockFile};
use maintenance::{Maintenance, MaintenanceTask, MAINTENANCE_INTERVAL};
use mapping::{Found, Mapping};

/// How to create a region. One that exists keeps what it was created with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreateOptions {
    /// Usable size in bytes, without the large-message store.
    pub size: usize,
    /// Most 32 MB chunks that the large-message store may have at once. When they are full,
    /// sending a large message fails with `DmxpError::OutOfSharedMemory`.
    pub max_store_chunks: u32,
}

impl CreateOptions {
    pub fn new(size: usize) -> Self {
        Self { size, max_store_chunks: sfu::DEFAULT_MAX_CHUNKS }
    }
}

/// An open region. Each process has at most one per name, shared by all its handles.
///
/// Dropping the last `Arc` closes it. The shared memory and its messages stay.
pub struct Region {
    core: Arc<RegionCore>,
    maintenance: Maintenance,
}

/// Everything about an open region except its background thread, which itself works on this.
pub struct RegionCore {
    map: Mapping,
    /// Not dropped in a forked child, where its locks may be stuck.
    store: ManuallyDrop<Arc<PinnedBlobStore>>,
    name: RegionName,
    dir: LockDir,
    owner: OwnerId,
    handles: Mutex<HandleCounts>,
    fork: ForkGeneration,
    /// Tells apart regions that this process opened, even under the same name.
    local_id: u64,
    weak: Weak<RegionCore>,
    created: bool,
    /// Held for as long as this process has the region open. Dropped after `Drop::drop` has
    /// freed the process entry.
    _lease: LockFile,
}

impl Deref for Region {
    type Target = RegionCore;

    fn deref(&self) -> &RegionCore {
        &self.core
    }
}

impl Region {
    /// Open region `name`, creating it if it doesn't exist.
    ///
    /// `size` matters only when creating. An existing region keeps its size and contents.
    pub fn open(name: &str, size: usize) -> io::Result<Arc<Self>> {
        Self::open_named(&RegionName::new(name)?, Some(size))
    }

    /// Open region `name`. Returns `NotFound` if it doesn't exist.
    pub fn attach(name: &str) -> io::Result<Arc<Self>> {
        Self::open_named(&RegionName::new(name)?, None)
    }

    /// `open` if `create_size` is given, else `attach`.
    #[doc(hidden)]
    pub fn open_named(name: &RegionName, create_size: Option<usize>) -> io::Result<Arc<Self>> {
        Self::open_with(name, create_size.map(CreateOptions::new))
    }

    /// Open region `name`, creating it if it doesn't exist and `create` is given.
    #[doc(hidden)]
    pub fn open_with(name: &RegionName, create_options: Option<CreateOptions>) -> io::Result<Arc<Self>> {
        // Before touching the registry, which the fork handler resets.
        fork::install_handlers()?;
        let slot = registry::slot(name.as_str());
        let mut slot = registry::lock(&slot);
        if let Some(region) = slot.upgrade() {
            if region.check_usable().is_ok() {
                return Ok(region);
            }
        }

        let not_found = || io::Error::from(DmxpError::RegionNotFound(name.as_str().to_owned()));
        // Lets a consumer poll for a region without creating lock files.
        if create_options.is_none() {
            shared_memory_size(&name.shm_name()).map_err(|err| match err.kind() {
                io::ErrorKind::NotFound => not_found(),
                _ => err,
            })?;
        }

        let dir = LockDir::new(name.lock_dir()?);
        dir.prepare()?;
        let guard = dir.lock_admin(ADMIN_LOCK_TIMEOUT)?;
        failpoint!("region.locked");

        // Only "nothing there" and "never finished" lead to creating. Every error is returned.
        let (map, store, created) = match (mapping::inspect(name)?, create_options) {
            (Found::Ready(map), _) => {
                check_admin_lock(&map, &guard, name)?;
                let namespace = name.store_namespace();
                let store = sfu::open_store(&namespace, StoreMode::Attach, map.region_id())?;
                (map, store, false)
            }
            (found @ (Found::Nothing | Found::Unfinished(_)), Some(options)) => {
                let (map, store) = create(name, options, &dir, &guard, found)?;
                (map, store, true)
            }
            (Found::Nothing | Found::Unfinished(_), None) => return Err(not_found()),
        };

        recovery::finish_repair(&map, &guard);
        map.repair_channels(&guard);
        map.recover_dead(&dir, &guard);
        let (owner, lease) = map.register(&dir, &guard)?;

        static NEXT_LOCAL_ID: AtomicU64 = AtomicU64::new(1);
        let core = Arc::new_cyclic(|weak| RegionCore {
            map,
            store: ManuallyDrop::new(store),
            name: name.clone(),
            dir,
            owner,
            handles: Mutex::default(),
            fork: ForkGeneration::current(),
            local_id: NEXT_LOCAL_ID.fetch_add(1, Ordering::Relaxed),
            weak: Weak::clone(weak),
            created,
            _lease: lease,
        });
        let maintenance = Maintenance::start(Arc::downgrade(&core))?;
        maintenance.add(Box::new(RegionCore::sweep));
        let mut search = None;
        maintenance.add(Box::new(move |core| core.sweep_leftovers(&mut search)));
        let region = Arc::new(Self { core, maintenance });
        *slot = Arc::downgrade(&region);
        Ok(region)
    }

    /// Destroy region `name` with all its messages. The next `open` creates a new one.
    ///
    /// Returns `DmxpError::Busy` if a process that may be alive has it open, this one
    /// included. `force` skips that check; processes that still use the old region must then
    /// be restarted. Regions of another layout version don't record who uses them, so stop
    /// those processes first. Succeeds if there is no such region.
    ///
    /// Changes nothing and returns `DmxpError::IncompatibleStore`, even with `force`, if a newer
    /// version made the large-message store: only that version knows how to delete it.
    pub fn reset(name: &str, force: bool) -> io::Result<()> {
        Self::reset_named(&RegionName::new(name)?, force)
    }

    #[doc(hidden)]
    pub fn reset_named(name: &RegionName, force: bool) -> io::Result<()> {
        fork::install_handlers()?;
        let slot = registry::slot(name.as_str());
        let mut slot = registry::lock(&slot);
        let dir = LockDir::new(name.lock_dir()?);
        dir.prepare()?;
        let _guard = dir.lock_admin(ADMIN_LOCK_TIMEOUT)?;
        sfu::check_removable(&name.store_namespace())?;

        match mapping::inspect(name) {
            Ok(Found::Ready(map)) => {
                let in_use = map
                    .processes(&dir)
                    .iter()
                    .any(|process| process.liveness != Liveness::Dead);
                if in_use && !force {
                    return Err(DmxpError::Busy("region").into());
                }
                // Tells processes that still have it mapped to stop using it.
                map.state().store(region_state::RETIRED, Ordering::Release);
                map.wake_after_reset();
            }
            Ok(Found::Nothing | Found::Unfinished(_)) => {}
            Err(err) if is_incompatible(&err) || force => {}
            Err(err) => return Err(err),
        }
        unlink_if_present(&name.shm_name())?;
        sfu::remove_store(&name.store_namespace())?;
        *slot = Weak::new();
        Ok(())
    }

    /// Run `task` about every 500 ms until the region is closed. See [`MaintenanceTask`].
    /// Don't call this from a task.
    #[doc(hidden)]
    pub fn add_maintenance_task(&self, task: impl FnMut(&RegionCore) + Send + 'static) {
        let task: MaintenanceTask = Box::new(task);
        self.maintenance.add(task);
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        if self.core.check_fork().is_ok() {
            // Wait, so that the region is really closed once the last handle is gone.
            self.maintenance.stop();
        } else {
            self.maintenance.abandon();
        }
    }
}

impl Drop for RegionCore {
    fn drop(&mut self) {
        // In a forked child, the entry belongs to the parent.
        if self.check_fork().is_err() {
            return;
        }
        self.map.release_process(self.owner);
        // SAFETY: dropped once, here, and not used afterwards.
        unsafe { ManuallyDrop::drop(&mut self.store) };
    }
}

impl RegionCore {
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Random ID, different for each creation of the region.
    pub fn id(&self) -> u64 {
        self.map.region_id()
    }

    /// Usable size in bytes, which is the size the creator asked for.
    pub fn size(&self) -> usize {
        self.map.size()
    }

    /// Did this process create the region, rather than attach to it?
    pub fn was_created(&self) -> bool {
        self.created
    }

    /// This process's entry in the process table.
    pub fn owner(&self) -> OwnerId {
        self.owner
    }

    /// Fails with `DmxpError::UsedAfterFork` in a child forked after the region was opened.
    /// One relaxed load of process-local memory.
    #[inline]
    pub fn check_fork(&self) -> Result<(), DmxpError> {
        self.fork.check()
    }

    /// Like `check_fork`, and also fails with `BrokenPipe` once someone has reset the region.
    /// Adds a load of a shared cache line that is almost never written.
    #[inline]
    pub fn check_usable(&self) -> io::Result<()> {
        self.check_fork()?;
        if self.map.state().load(Ordering::Relaxed) == region_state::READY {
            return Ok(());
        }
        Err(DmxpError::RegionReset.into())
    }

    /// Wait for `admin.lock`, then finish or undo whatever a crash of its last holder
    /// interrupted.
    ///
    /// Needed to change channels or recover processes. Not reentrant: calling this, or
    /// opening a region of the same name, while holding the guard waits until the timeout.
    pub fn lock_admin(&self) -> io::Result<AdminGuard> {
        self.lock_admin_for(ADMIN_LOCK_TIMEOUT)
    }

    /// Like `lock_admin`, but fails with `TimedOut` at once if another process has the lock.
    pub fn try_lock_admin(&self) -> io::Result<AdminGuard> {
        self.lock_admin_for(Duration::ZERO)
    }

    fn lock_admin_for(&self, timeout: Duration) -> io::Result<AdminGuard> {
        self.check_usable()?;
        let mut guard = self.dir.lock_admin(timeout)?;
        self.check_usable()?; // It may have been reset while we waited.
        check_admin_lock(&self.map, &guard, &self.name)?;
        recovery::finish_repair(&self.map, &guard);
        self.map.repair_channels(&guard);
        guard.region = Some((self.fork, self.local_id));
        Ok(guard)
    }

    /// Clean up after processes that died without closing the region. Returns how many.
    ///
    /// There is normally no need to call this. It also happens when a region is opened, about
    /// every 500 ms while it is open, and when a sender or receiver is stuck. The slots that
    /// dead processes had claimed are given back, so no channel stays blocked. What was lost
    /// is counted in [`channel_counters`](Self::channel_counters).
    pub fn recover(&self) -> io::Result<usize> {
        let guard = self.lock_admin()?;
        let recovered = self.map.recover_dead(&self.dir, &guard);
        for channel in 0..MAX_CHANNELS as u32 {
            recovery::repair_channel(&self.map, &self.dir, &guard, channel);
        }
        Ok(recovered)
    }

    /// A sender or receiver has waited too long for someone else to finish with a slot of
    /// `channel`. If that someone is dead, clean up. Never waits for `admin.lock`: whoever has
    /// it may be doing the same, and the caller tries again anyway.
    pub(crate) fn unblock(&self, channel: u32) {
        if let Ok(guard) = self.try_lock_admin() {
            self.map.recover_dead(&self.dir, &guard);
            recovery::repair_channel(&self.map, &self.dir, &guard, channel);
        }
    }

    /// Runs on the maintenance thread. Takes `admin.lock` only if there is something to do.
    fn sweep(&self) {
        // One process per round is enough. If it dies on the way, another one follows.
        let last = &self.map.recovery_log().last_sweep_ns;
        let (now, seen) = (monotonic_ns(), last.load(Ordering::Relaxed));
        let recent = MAINTENANCE_INTERVAL.as_nanos() as u64 * 9 / 10;
        // A time in the future can only be garbage.
        let someone_just_did = seen <= now && now - seen < recent;
        if someone_just_did
            || last.compare_exchange(seen, now, Ordering::Relaxed, Ordering::Relaxed).is_err()
        {
            return;
        }
        let needed = self.map.dead_processes(&self.dir).next().is_some()
            || self.map.channels_with_leaked_waiters().next().is_some();
        if needed {
            if let Ok(guard) = self.try_lock_admin() {
                self.map.recover_dead(&self.dir, &guard);
            }
        }
    }

    /// What went wrong on a channel since it was created. `None` if it doesn't exist.
    pub fn channel_counters(&self, channel: u32) -> Option<ChannelCounters> {
        let index = channel as usize;
        if index >= MAX_CHANNELS || !self.map.is_active(index) {
            return None;
        }
        let ext = self.map.channel_ext(index);
        // Relaxed: these are only statistics.
        Some(ChannelCounters {
            lost_messages: ext.lost_messages.load(Ordering::Relaxed),
            recovered_slots: ext.recovered_slots.load(Ordering::Relaxed),
            corrupt_messages: ext.corrupt_messages.load(Ordering::Relaxed),
        })
    }

    /// Whether any process that may be alive, this one included, has a `Producer` for
    /// `channel`. Opens files, like `liveness`.
    pub fn has_producer(&self, channel: u32) -> bool {
        (channel as usize) < MAX_CHANNELS && self.map.has_producer(&self.dir, channel as usize)
    }

    /// Is this owner still running? Opens a file, so keep it off the send and receive paths.
    pub fn liveness(&self, owner: OwnerId) -> Liveness {
        self.map.liveness(&self.dir, owner)
    }

    /// Every process with an entry, including dead ones that nobody has recovered yet.
    pub fn processes(&self) -> Vec<ProcessInfo> {
        self.map.processes(&self.dir)
    }

    /// A number that no other caller in this region gets, for the high half of message IDs.
    /// It repeats only after 4 billion calls.
    pub fn next_producer_number(&self) -> u32 {
        // Relaxed: only uniqueness matters.
        self.map.next_producer_number().fetch_add(1, Ordering::Relaxed)
    }

    /// The store for large messages.
    pub fn store(&self) -> &Arc<PinnedBlobStore> {
        &self.store
    }

    pub fn channel_count(&self) -> usize {
        self.map.channel_count()
    }

    pub(crate) fn next_free_channel(&self) -> Option<usize> {
        self.map.next_free_channel()
    }

    /// Bytes in use, counting any gaps left by removed channels.
    pub fn used(&self) -> io::Result<usize> {
        let guard = self.lock_admin()?;
        self.map.used(&guard)
    }

    pub(crate) fn header_ptr(&self) -> *const GlobalHeader {
        self.map.header_ptr()
    }

    pub(crate) fn shm(&self) -> &dyn SharedMemoryBackend {
        self.map.shm()
    }
}

/// See [`RegionCore::channel_counters`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChannelCounters {
    /// Messages that a consumer had taken, but not finished receiving, when it died.
    pub lost_messages: u64,
    /// Slots that dead processes had claimed, for sending or receiving.
    pub recovered_slots: u64,
    /// Messages skipped because their metadata or payload was unusable.
    pub corrupt_messages: u64,
}

/// Comparable between processes, and never set back.
fn monotonic_ns() -> u64 {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: `time` is a valid destination.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut time) };
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

fn is_incompatible(err: &io::Error) -> bool {
    matches!(DmxpError::from_io(err), Some(DmxpError::IncompatibleVersion { .. }))
}

/// Someone may have deleted the lock files while the region was in use. Then its processes
/// hold locks that we can't see, and working on it would be unsafe.
fn check_admin_lock(map: &Mapping, guard: &AdminGuard, name: &RegionName) -> io::Result<()> {
    if map.admin_lock() == guard.id() {
        return Ok(());
    }
    Err(io::Error::other(format!(
        "the lock files of region {:?} were deleted or replaced; \
         stop all processes using it, then reset it with force",
        name.as_str()
    )))
}

/// Create a region and its store, replacing only a known unfinished region.
fn create(
    name: &RegionName,
    options: CreateOptions,
    dir: &LockDir,
    guard: &AdminGuard,
    found: Found,
) -> io::Result<(Mapping, Arc<PinnedBlobStore>)> {
    let CreateOptions { size, max_store_chunks } = options;
    if max_store_chunks == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the large-message store needs at least one chunk",
        ));
    }
    let too_small = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("region size {size} is too small; the tables alone need {DATA_OFFSET} bytes"),
        )
    };
    let size = size.checked_next_multiple_of(128).ok_or_else(too_small)?;
    if size < DATA_OFFSET {
        return Err(too_small());
    }
    let (shm_name, namespace) = (name.shm_name(), name.store_namespace());
    sfu::check_removable(&namespace)?;

    let region_id = random_id()?;
    if let Found::Unfinished(previous) = found {
        // Only unlink an interrupted creation or reset seen under this same lock.
        if !matches!(mapping::inspect(name)?, Found::Unfinished(id) if id == previous)
            || !guard.is_current(dir)
        {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        unlink_shared_memory(&shm_name)?;
    }
    // No cleanup on exclusive-create failure. Another creator may own both names.
    let shm = create_shared_memory_exclusive(size, &shm_name)?;
    failpoint!("region.sized");
    let map = Mapping::initialise(shm, size, name, region_id, guard.id())?;
    failpoint!("region.header");

    let check_ownership = || {
        if matches!(mapping::inspect(name)?, Found::Unfinished(Some(id)) if id == region_id)
            && guard.is_current(dir)
        {
            Ok(())
        } else {
            Err(io::Error::other("region or admin.lock replaced during startup"))
        }
    };
    check_ownership()?;
    // Only after acquiring the name can we discard a previous store. If that
    // fails, leave the unpublished header for the next locked startup to retry.
    sfu::remove_store(&namespace)?;
    let mode = StoreMode::Create { max_chunks: max_store_chunks };
    let store = sfu::open_store(&namespace, mode, region_id).inspect_err(|_| {
        if check_ownership().is_ok() {
            let _ = sfu::remove_store(&namespace);
            let _ = unlink_if_present(&shm_name);
        }
    })?;
    failpoint!("region.store");
    check_ownership()?;
    map.publish();
    failpoint!("region.ready");
    Ok((map, store))
}

fn unlink_if_present(shm_name: &str) -> io::Result<()> {
    match unlink_shared_memory(shm_name) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Never zero, so that zero can mean "no ID".
fn random_id() -> io::Result<u64> {
    let mut bytes = [0; 8];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(u64::from_ne_bytes(bytes).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn losing_exclusive_create_preserves_the_winners_region_and_store() {
        let tag = format!("winner_{}_{:x}", std::process::id(), fastrand::u64(..));
        let name = RegionName::new(&tag).unwrap();
        let size = 1024 * 1024;
        let winner = Region::open(name.as_str(), size).unwrap();
        let id = winner.id();
        let dir = LockDir::new(name.lock_dir().unwrap());
        let guard = winner.lock_admin().unwrap();
        // Simulate an absent name at inspection, occupied by the time we create.
        for stale in [Found::Nothing, Found::Unfinished(None)] {
            let err = create(&name, CreateOptions::new(size), &dir, &guard, stale).err().unwrap();
            assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        }
        drop((guard, winner));
        // A real attach has to reopen both objects.
        assert_eq!(Region::attach(name.as_str()).unwrap().id(), id);
        Region::reset_named(&name, false).unwrap();
        std::fs::remove_dir_all(name.lock_dir().unwrap()).unwrap();
    }

    /// Somebody deletes the lock files, so the next process takes a different `admin.lock`
    /// while we still believe that we hold it.
    #[test]
    fn a_creator_whose_lock_was_replaced_changes_nothing() {
        let tag = format!("replaced_{}_{:x}", std::process::id(), fastrand::u64(..));
        let name = RegionName::new(&tag).unwrap();
        let size = 1024 * 1024;
        let dir = LockDir::new(name.lock_dir().unwrap());
        dir.prepare().unwrap();
        let old = dir.lock_admin(ADMIN_LOCK_TIMEOUT).unwrap();
        let namespace = name.store_namespace();
        drop(sfu::open_store(&namespace, StoreMode::Create { max_chunks: 1 }, 1).unwrap());
        std::fs::remove_file(name.lock_dir().unwrap().join("admin.lock")).unwrap();
        let new = dir.lock_admin(ADMIN_LOCK_TIMEOUT).unwrap();

        // It may take an unused name, but then neither publish it nor delete the store.
        let first = create(&name, CreateOptions::new(size), &dir, &old, Found::Nothing).err();
        let unfinished = |name| match mapping::inspect(name) {
            Ok(Found::Unfinished(id)) => id,
            _ => None,
        };
        let left = unfinished(&name);
        let store = sfu::open_store(&namespace, StoreMode::Attach, 1).map(drop);
        // Nor may it replace what a creator with the new lock is working on.
        let second = create(&name, CreateOptions::new(size), &dir, &old, Found::Unfinished(left)).err();
        let left_after = unfinished(&name);

        drop((old, new));
        Region::reset_named(&name, true).unwrap();
        std::fs::remove_dir_all(name.lock_dir().unwrap()).unwrap();
        assert_eq!(first.map(|err| err.kind()), Some(io::ErrorKind::Other));
        store.unwrap();
        assert!(left.is_some());
        assert_eq!(second.map(|err| err.kind()), Some(io::ErrorKind::AlreadyExists));
        assert_eq!(left_after, left);
    }
}
