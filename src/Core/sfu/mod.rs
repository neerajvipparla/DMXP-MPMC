//! The store for large messages, kept in shared memory next to each region.

use sfb::backend::shared::SharedBackend;
use sfb::lifecycle::BlobStoreLifecycleExt;
use sfb::{BlobError, Config, PinnedBlobStore, SharedOptions};
use std::ffi::CString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use std::time::Duration;

use crate::DmxpError;

/// Size of one data chunk, and so roughly the largest message.
const CHUNK_SIZE: usize = 32 * 1024 * 1024;

/// Most chunks a store may have at once, unless the region's creator chose another limit: 1 GB.
pub const DEFAULT_MAX_CHUNKS: u32 = 32;

/// How often each process looks for chunks to free.
const CLEANUP_INTERVAL: Duration = Duration::from_millis(100);

/// What a control object of the store starts with, in every version: this, then the version.
const STORE_MAGIC: u64 = 0x444D_5850_5F4F_5646;

/// The store version that this build uses, and the newest that it may delete.
const STORE_VERSION: u32 = 4;

/// Whether `open_store` makes a new store or uses the existing one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreMode {
    /// The limit is stored in the store and applies to every process.
    Create { max_chunks: u32 },
    Attach,
}

/// Open the large-message store of a region. Every process goes through here, with the
/// region's `admin.lock` held.
///
/// The store carries `region_id`, so one left by another generation of the region is refused.
/// It stays when its handles are dropped, and its messages never expire. `Create` expects that
/// `remove_store` ran first.
pub fn open_store(
    namespace: &str,
    mode: StoreMode,
    region_id: u64,
) -> io::Result<Arc<PinnedBlobStore>> {
    let config = Config {
        default_ttl_ms: None,
        ..Config::default()
    };
    let options = |max_chunks| SharedOptions {
        max_chunks,
        store_id: region_id,
        unlink_on_drop: false,
    };
    let store = match mode {
        StoreMode::Create { max_chunks } => {
            PinnedBlobStore::create_shared(config, namespace, CHUNK_SIZE, options(Some(max_chunks)))
        }
        StoreMode::Attach => PinnedBlobStore::open_shared(config, namespace, options(None)),
    };
    let store = Arc::new(store.map_err(open_error)?);
    store.start_cleanup(CLEANUP_INTERVAL);
    Ok(store)
}

/// Delete a region's store, if there is one, however incomplete or old it is. Processes that
/// have it open can still read what they have mapped, but can't add to it.
///
/// Fails with `DmxpError::IncompatibleStore` if a newer version made it. The caller holds the
/// region's `admin.lock`.
pub fn remove_store(namespace: &str) -> io::Result<()> {
    check_removable(namespace)?;
    SharedBackend::cleanup_namespace(namespace).map_err(open_error)
}

/// Fails if the store was made by a newer version. We don't know how that names its chunks,
/// so deleting it would leave them behind for good, and may destroy data still in use.
pub fn check_removable(namespace: &str) -> io::Result<()> {
    match control_header(namespace)? {
        Some((STORE_MAGIC, version)) if version > STORE_VERSION => {
            Err(DmxpError::IncompatibleStore.into())
        }
        _ => Ok(()),
    }
}

/// Magic number and version of a store, or `None` if there is no store or it is too short to
/// have them. sfb reports only that a version differs, not whether it is newer.
fn control_header(namespace: &str) -> io::Result<Option<(u64, u32)>> {
    const LEN: usize = 128;
    let name = CString::new(format!("/{namespace}_ctrl"))?;
    // SAFETY: `name` is a valid C string.
    let fd = unsafe { libc::shm_open(name.as_ptr(), libc::O_RDONLY, 0 as libc::c_uint) };
    if fd < 0 {
        return match io::Error::last_os_error() {
            err if err.kind() == io::ErrorKind::NotFound => Ok(None),
            err => Err(err),
        };
    }
    // SAFETY: `shm_open` just returned this descriptor, and nothing else owns it.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: an all-zero `stat` is valid, and `fd` is open.
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut stat) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if stat.st_size < LEN as libc::off_t {
        return Ok(None); // Reading past its end would be fatal.
    }
    // SAFETY: a new mapping, at an address that the kernel picks.
    let map = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            LEN,
            libc::PROT_READ,
            libc::MAP_SHARED,
            fd.as_raw_fd(),
            0,
        )
    };
    if map == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: page-aligned and at least LEN bytes, and any bits are valid integers. Unmapped
    // once, after the last use.
    unsafe {
        let magic = map.cast::<u64>().read_volatile();
        let version = map.cast::<u32>().add(2).read_volatile();
        libc::munmap(map, LEN);
        Ok(Some((magic, version)))
    }
}

const STORE_BUSY: DmxpError = DmxpError::Busy("large-message store");

/// Another process kept the store's own lock for too long.
fn is_lock_timeout(err: &io::Error) -> bool {
    matches!(err.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock)
}

/// Why a store can't be opened, created or removed.
pub(crate) fn open_error(err: BlobError) -> io::Error {
    match err {
        BlobError::OutOfMemory => DmxpError::OutOfSharedMemory.into(),
        BlobError::IncompatibleVersion => DmxpError::IncompatibleStore.into(),
        // A region becomes READY after its store, so under admin.lock none of these three can
        // be a creator that is still busy. Creating a new store would hide the lost messages.
        BlobError::NotFound => DmxpError::StoreUnusable("it is missing").into(),
        BlobError::NotReady => DmxpError::StoreUnusable("it is incomplete").into(),
        BlobError::StoreIdMismatch => {
            DmxpError::StoreUnusable("it belongs to another generation of the region").into()
        }
        // We just removed it, so someone is creating it without holding our admin.lock.
        BlobError::AlreadyExists => STORE_BUSY.into(),
        BlobError::Io(err) if is_lock_timeout(&err) => STORE_BUSY.into(),
        BlobError::Io(err) => err,
        err => io::Error::new(io::ErrorKind::InvalidData, err),
    }
}

/// Why a message can't be stored.
pub(crate) fn append_error(err: BlobError) -> io::Error {
    match err {
        BlobError::DataTooLarge { size, max } => DmxpError::MessageTooLarge { size, max }.into(),
        BlobError::OutOfMemory => DmxpError::OutOfSharedMemory.into(),
        // Only a reset deletes a store that is in use.
        BlobError::NotFound => DmxpError::RegionReset.into(),
        BlobError::Io(err) if is_lock_timeout(&err) => STORE_BUSY.into(),
        // Wrapped, because a system error of kind WouldBlock would look like a full channel.
        err => io::Error::other(err),
    }
}

pub struct BlobStoreBuilder {
    config: Config,
    cleanup_interval: Option<Duration>,
    /// If set, the store uses cross-process shared memory mode.
    shared_mode: Option<SharedModeConfig>,
}

/// Configuration for shared (cross-process) mode.
struct SharedModeConfig {
    /// Name of the store; its control object is `{namespace}_ctrl`.
    namespace: String,
    /// Byte size of each data chunk (default: 32 MB).
    chunk_size: usize,
    /// If true, this process creates the shared region. If false, it attaches.
    is_creator: bool,
}

impl BlobStoreBuilder {
    /// Create a new builder with the default configuration
    pub fn new() -> Self {
        Self {
            config: Config::default(),
            cleanup_interval: Some(Duration::from_millis(100)),
            shared_mode: None,
        }
    }

    /// Create a builder starting from a performance-oriented configuration
    pub fn performance() -> Self {
        Self {
            config: Config::performance(),
            cleanup_interval: Some(Duration::from_millis(100)),
            shared_mode: None,
        }
    }

    /// Create a builder starting from a memory-efficient configuration
    pub fn memory_efficient() -> Self {
        Self {
            config: Config::memory_efficient(),
            cleanup_interval: Some(Duration::from_millis(500)),
            shared_mode: None,
        }
    }

    /// Set the page size in bytes
    pub fn with_page_size(mut self, size: usize) -> Self {
        self.config.page_size = size;
        self
    }

    /// Set the threshold for prefetching the next page (0.0 to 1.0)
    pub fn with_prefetch_threshold(mut self, threshold: f32) -> Self {
        self.config.prefetch_threshold = threshold;
        self
    }

    /// Set how long to keep empty pages before freeing (in milliseconds)
    pub fn with_decay_timeout(mut self, timeout_ms: u64) -> Self {
        self.config.decay_timeout_ms = timeout_ms;
        self
    }

    /// Set the default TTL for stored data (in milliseconds)
    pub fn with_ttl(mut self, ttl_ms: u64) -> Self {
        self.config.default_ttl_ms = Some(ttl_ms);
        self
    }

    /// Set the background cleanup interval. Set to None to disable background cleanup.
    pub fn with_cleanup_interval(mut self, interval: Option<Duration>) -> Self {
        self.cleanup_interval = interval;
        self
    }

    /// Enable cross-process shared memory mode (creator).
    ///
    /// `build` returns `AlreadyExists` if the store exists, and dropping the built store
    /// deletes it. Regions use `open_store` instead.
    /// Subsequent processes should use `with_shared_attach()`.
    #[cfg(unix)]
    pub fn with_shared_mode(mut self, namespace: &str, chunk_size: usize) -> Self {
        self.shared_mode = Some(SharedModeConfig {
            namespace: namespace.to_string(),
            chunk_size,
            is_creator: true,
        });
        self
    }

    /// Enable cross-process shared memory mode (attacher).
    ///
    /// Attaches to an existing store created by another process, which decides the chunk size.
    #[cfg(unix)]
    pub fn with_shared_attach(mut self, namespace: &str, chunk_size: usize) -> Self {
        self.shared_mode = Some(SharedModeConfig {
            namespace: namespace.to_string(),
            chunk_size,
            is_creator: false,
        });
        self
    }

    /// Consume the builder and return an Arc<PinnedBlobStore>,
    /// automatically starting background cleanup if an interval is configured.
    pub fn build(self) -> Result<Arc<PinnedBlobStore>, sfb::BlobError> {
        let store = match self.shared_mode {
            #[cfg(unix)]
            Some(shared_cfg) => {
                if shared_cfg.is_creator {
                    Arc::new(PinnedBlobStore::new_shared(
                        self.config,
                        &shared_cfg.namespace,
                        shared_cfg.chunk_size,
                    )?)
                } else {
                    Arc::new(PinnedBlobStore::attach_shared(
                        self.config,
                        &shared_cfg.namespace,
                    )?)
                }
            }
            _ => Arc::new(PinnedBlobStore::new(self.config)?),
        };

        if let Some(interval) = self.cleanup_interval {
            store.start_cleanup(interval);
        }

        Ok(store)
    }
}

impl Default for BlobStoreBuilder {
    fn default() -> Self {
        Self::memory_efficient()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lock_timeout_is_busy_and_never_looks_like_a_full_channel() {
        for map in [open_error, append_error] {
            for kind in [io::ErrorKind::TimedOut, io::ErrorKind::WouldBlock] {
                let err = map(BlobError::Io(kind.into()));
                assert_eq!(DmxpError::from_io(&err), Some(&STORE_BUSY));
                assert_eq!(err.kind(), io::ErrorKind::ResourceBusy);
            }
        }
    }

    #[test]
    fn test_builder_defaults() {
        let store = BlobStoreBuilder::default().build().unwrap();
        let handle = store.append(b"test data").unwrap();
        let data = store.get(&handle).unwrap();
        println!("Data: {:?}", String::from_utf8_lossy(&data));
        assert_eq!(data, b"test data");
        store.acknowledge(&handle);
    }
}
