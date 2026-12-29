//! Opening a shared-memory region safely, whatever other processes are doing.
//!
//! - `mod.rs`: opening, attaching, resetting and closing
//! - `name`: region names and file names
//! - `locks`, `fork`: `admin.lock`, leases, and what happens to them after `fork()`
//! - `mapping`: checked access to the shared tables
//! - `process`, `recovery`: which processes are attached, and cleaning up after dead ones
//! - `channels`: creating, opening and removing channels
//! - `claims`: what each thread is claiming
//! - `maintenance`: the background thread
//!
//! Lock order: registry slot, then `admin.lock`, then the handle counts.

mod channels;
pub mod claims;
pub(crate) mod failpoint;
mod fork;
mod locks;
pub mod maintenance;
mod mapping;
mod name;
mod process;
mod recovery;
mod registry;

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
use crate::MPMC::Buffer::layout::{region_state, GlobalHeader, DATA_OFFSET};

pub use channels::ChannelHandle;
pub use fork::ForkGeneration;
pub use locks::{AdminGuard, Liveness, ADMIN_LOCK_TIMEOUT};
pub use name::{RegionName, DEFAULT_REGION, REGION_ENV};
pub use process::{OwnerId, ProcessInfo, Role};

use channels::HandleCounts;
use failpoint::failpoint;
use locks::{LockDir, LockFile};
use maintenance::{Maintenance, MaintenanceTask};
use mapping::{Found, Mapping};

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
    pub fn open_named(name: &RegionName, create_size: Option<usize>) -> io::Result<Arc<Self>> {
        // Before touching the registry, which the fork handler resets.
        fork::install_handlers()?;
        let slot = registry::slot(name.as_str());
        let mut slot = registry::lock(&slot);
        if let Some(region) = slot.upgrade() {
            if region.check_usable().is_ok() {
                return Ok(region);
            }
        }

        let not_found = || {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("region {:?} doesn't exist", name.as_str()),
            )
        };
        // Lets a consumer poll for a region without creating lock files.
        if create_size.is_none() {
            shared_memory_size(&name.shm_name())?;
        }

        let dir = LockDir::new(name.lock_dir()?);
        dir.prepare()?;
        let guard = dir.lock_admin(ADMIN_LOCK_TIMEOUT)?;
        failpoint!("region.locked");

        // Only "nothing there" and "never finished" lead to creating. Every error is returned.
        let (map, store, created) = match (mapping::inspect(name)?, create_size) {
            (Found::Ready(map), _) => {
                check_admin_lock(&map, &guard, name)?;
                let namespace = name.store_namespace();
                let store = sfu::open_store(&namespace, StoreMode::Attach, map.region_id())?;
                (map, store, false)
            }
            (Found::Nothing | Found::Unfinished, Some(size)) => {
                let (map, store) = create(name, size, &guard)?;
                (map, store, true)
            }
            (Found::Nothing | Found::Unfinished, None) => return Err(not_found()),
        };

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
    pub fn reset(name: &str, force: bool) -> io::Result<()> {
        Self::reset_named(&RegionName::new(name)?, force)
    }

    pub fn reset_named(name: &RegionName, force: bool) -> io::Result<()> {
        fork::install_handlers()?;
        let slot = registry::slot(name.as_str());
        let mut slot = registry::lock(&slot);
        let dir = LockDir::new(name.lock_dir()?);
        dir.prepare()?;
        let _guard = dir.lock_admin(ADMIN_LOCK_TIMEOUT)?;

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
            }
            Ok(Found::Nothing | Found::Unfinished) => {}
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
        Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "the region was reset; open it again",
        ))
    }

    /// Wait for `admin.lock`, then undo any channel change that a crash interrupted.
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
        self.map.repair_channels(&guard);
        guard.region = Some((self.fork, self.local_id));
        Ok(guard)
    }

    /// Clean up after processes that died without closing the region. Returns how many.
    /// Opening a region does this too.
    pub fn recover(&self) -> io::Result<usize> {
        let guard = self.lock_admin()?;
        Ok(self.map.recover_dead(&self.dir, &guard))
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
    pub(crate) fn used(&self) -> io::Result<usize> {
        self.map.used()
    }

    pub(crate) fn header_ptr(&self) -> *const GlobalHeader {
        self.map.header_ptr()
    }

    pub(crate) fn shm(&self) -> &dyn SharedMemoryBackend {
        self.map.shm()
    }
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

/// Create a region and its store. On failure, remove what was made so far.
fn create(
    name: &RegionName,
    size: usize,
    guard: &AdminGuard,
) -> io::Result<(Mapping, Arc<PinnedBlobStore>)> {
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

    // What is there belongs to a creator that died, or to a region that was reset.
    sfu::remove_store(&namespace)?;
    unlink_if_present(&shm_name)?;

    let build = || {
        let shm = create_shared_memory_exclusive(size, &shm_name)?;
        failpoint!("region.sized");
        let region_id = random_id()?;
        let map = Mapping::initialise(shm, size, name, region_id, guard.id())?;
        failpoint!("region.header");
        let store = sfu::open_store(&namespace, StoreMode::Create, region_id)?;
        failpoint!("region.store");
        map.publish();
        failpoint!("region.ready");
        Ok((map, store))
    };
    build().inspect_err(|_| {
        let _ = unlink_if_present(&shm_name);
        let _ = sfu::remove_store(&namespace);
    })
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
