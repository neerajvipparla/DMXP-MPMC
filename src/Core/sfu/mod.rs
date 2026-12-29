use sfb::lifecycle::BlobStoreLifecycleExt;
use sfb::{Config, PinnedBlobStore};
use std::ffi::CString;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use crate::DmxpError;

/// Size of one data chunk, and so roughly the largest message.
const CHUNK_SIZE: usize = 32 * 1024 * 1024;

/// Smallest valid control file of this sfb version.
const CONTROL_SIZE: usize = 128;

/// Whether `open_store` makes a new store or uses the existing one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreMode {
    Create,
    Attach,
}

/// Open the large-message store of a region. Every process goes through here, with the
/// region's `admin.lock` held.
///
/// `Create` expects that `remove_store` ran first. The store stays when its handles are
/// dropped, and its messages never expire.
///
/// TODO: move to `create_shared` / `open_shared` when sfb v4 lands. Until then `region_id`
/// isn't stored, and only the lock and the order of creation keep region and store paired.
pub fn open_store(
    namespace: &str,
    mode: StoreMode,
    _region_id: u64,
) -> io::Result<Arc<PinnedBlobStore>> {
    let builder = || {
        BlobStoreBuilder::new().with_ttl(u64::MAX) // never expire
    };
    if mode == StoreMode::Create {
        let creator = builder()
            .with_cleanup_interval(None)
            .with_shared_mode(namespace, CHUNK_SIZE)
            .build()
            .map_err(|err| store_error(namespace, err))?;
        // This sfb version deletes the store for everyone when its creator drops it. Leak the
        // creator's handle instead, and attach like any other process. The cost is one chunk
        // mapped until this process exits.
        std::mem::forget(creator);
    }
    // sfb maps the whole header without checking the object length. Reading
    // a short mapping can raise SIGBUS. The region's admin.lock excludes reset.
    match raw_size(&control_name(namespace))? {
        Some(size) if size >= CONTROL_SIZE => {}
        _ => return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("large-message store {namespace:?} has a missing or truncated control file"),
        )),
    }
    builder()
        .with_shared_attach(namespace, CHUNK_SIZE)
        .build()
        .map_err(|err| store_error(namespace, err))
}

fn store_error(namespace: &str, err: sfb::BlobError) -> io::Error {
    match err {
        // sfb reports every failed system call as this, including a missing file.
        sfb::BlobError::OutOfMemory => match raw_size(&control_name(namespace)) {
            Ok(None) => io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the large-message store {namespace:?} is missing; reset the region"),
            ),
            _ => DmxpError::OutOfSharedMemory.into(),
        },
        err => io::Error::new(
            io::ErrorKind::InvalidData,
            format!("can't open the large-message store {namespace:?}: {err}"),
        ),
    }
}

/// Delete a region's store, if there is one. Processes that have it mapped keep their mapping.
pub fn remove_store(namespace: &str) -> io::Result<()> {
    let control = control_name(namespace);
    match raw_size(&control)? {
        None => Ok(()),
        // Its creator died before sizing it. sfb would read past its end, which is fatal.
        Some(size) if size < CONTROL_SIZE => raw_unlink(&control),
        Some(_) => sfb::backend::shared::SharedBackend::cleanup_namespace(namespace)
            .map_err(|err| store_error(namespace, err)),
    }
}

/// Size of a shared-memory object, or `None` if there is no such object.
fn raw_size(name: &CString) -> io::Result<Option<usize>> {
    // SAFETY: `name` is a valid C string.
    let fd = unsafe { libc::shm_open(name.as_ptr(), libc::O_RDWR, 0o600 as libc::c_uint) };
    if fd < 0 {
        let err = io::Error::last_os_error();
        return if err.kind() == io::ErrorKind::NotFound {
            Ok(None)
        } else {
            Err(err)
        };
    }
    // SAFETY: an all-zero `stat` is valid, and `fd` is open until the `close` below.
    let (code, stat, err) = unsafe {
        let mut stat: libc::stat = std::mem::zeroed();
        let code = libc::fstat(fd, &mut stat);
        let err = io::Error::last_os_error();
        libc::close(fd);
        (code, stat, err)
    };
    if code != 0 {
        return Err(err);
    }
    Ok(Some(stat.st_size.max(0) as usize))
}

fn raw_unlink(name: &CString) -> io::Result<()> {
    // SAFETY: `name` is a valid C string.
    if unsafe { libc::shm_unlink(name.as_ptr()) } == 0 {
        return Ok(());
    }
    match io::Error::last_os_error() {
        err if err.kind() == io::ErrorKind::NotFound => Ok(()),
        err => Err(err),
    }
}

/// Region names never contain NUL, so neither do their namespaces.
fn control_name(namespace: &str) -> CString {
    CString::new(format!("/{namespace}_ctrl").replace('\0', "")).unwrap_or_default()
}

pub struct BlobStoreBuilder {
    config: Config,
    cleanup_interval: Option<Duration>,
    /// If set, the store uses cross-process shared memory mode.
    shared_mode: Option<SharedModeConfig>,
}

/// Configuration for shared (cross-process) mode.
struct SharedModeConfig {
    /// Namespace prefix for `/dev/shm/{namespace}_ctrl`, `_data_*` files.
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
        self.config.default_ttl_ms = ttl_ms;
        self
    }

    /// Set the background cleanup interval. Set to None to disable background cleanup.
    pub fn with_cleanup_interval(mut self, interval: Option<Duration>) -> Self {
        self.cleanup_interval = interval;
        self
    }

    /// Enable cross-process shared memory mode (creator).
    ///
    /// The first process to call this creates the `/dev/shm` files.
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
    /// Attaches to an existing shared region created by another process.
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
    fn test_builder_defaults() {
        let store = BlobStoreBuilder::default().build().unwrap();
        let handle = store.append(b"test data").unwrap();
        let data = store.get(&handle).unwrap();
        println!("Data: {:?}", String::from_utf8_lossy(&data));
        assert_eq!(data, b"test data");
        store.acknowledge(&handle);
    }
}