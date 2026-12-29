//! # Shared Memory Module
//!
//! This module provides a cross-platform abstraction for shared memory using memory-mapped files.
//! It's designed for high-performance inter-process communication (IPC).

#![warn(missing_docs)]

use std::fmt::Debug;
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, OwnedFd, RawFd};

/// Defines the interface for shared memory backends across different platforms.
pub trait SharedMemoryBackend: Send + Sync + Debug {
    /// Returns a raw pointer to the start of the shared memory region.
    fn as_ptr(&self) -> *mut u8;

    /// Returns the size of the shared memory region in bytes.
    fn size(&self) -> usize;

    /// Returns a platform-specific handle to the shared memory.
    fn raw_handle(&self) -> RawHandle;
}

/// Platform-specific handle type
#[derive(Debug, Clone, Copy)]
pub enum RawHandle {
    /// Unix file descriptor (Linux, macOS)
    #[cfg(unix)]
    Fd(RawFd),
}

/// Creates a new shared memory region with the specified size.
#[cfg(target_os = "linux")]
pub fn create_shared_memory(
    size: usize,
    name: Option<&str>,
) -> io::Result<Box<dyn SharedMemoryBackend>> {
    Ok(Box::new(linux::create(size, name)?))
}

/// Attaches to an existing shared memory region.
#[cfg(target_os = "linux")]
pub fn attach_shared_memory(name: &str, size: usize) -> io::Result<Box<dyn SharedMemoryBackend>> {
    Ok(Box::new(linux::attach(name, size)?))
}

/// Creates a new shared memory region (macOS).
#[cfg(target_os = "macos")]
pub fn create_shared_memory(
    size: usize,
    name: Option<&str>,
) -> io::Result<Box<dyn SharedMemoryBackend>> {
    Ok(Box::new(macos::create(size, name)?))
}

/// Attaches to an existing shared memory region (macOS).
#[cfg(target_os = "macos")]
pub fn attach_shared_memory(name: &str, size: usize) -> io::Result<Box<dyn SharedMemoryBackend>> {
    Ok(Box::new(macos::attach(name, size)?))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
/// Creates a new shared memory region (unsupported platform).
pub fn create_shared_memory(
    _size: usize,
    _name: Option<&str>,
) -> io::Result<Box<dyn SharedMemoryBackend>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "Shared memory not supported on this platform",
    ))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
/// Attaches to an existing shared memory region (unsupported platform).
pub fn attach_shared_memory(_name: &str, _size: usize) -> io::Result<Box<dyn SharedMemoryBackend>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "Shared memory not supported on this platform",
    ))
}

/// Creates a named region only if none exists; never truncates one.
///
/// Fails with `AlreadyExists` if the name is taken, and with `InvalidInput` if
/// `name` is empty or contains `/` or NUL.
pub fn create_shared_memory_exclusive(
    size: usize,
    name: &str,
) -> io::Result<Box<dyn SharedMemoryBackend>> {
    check_name(name)?;
    #[cfg(target_os = "linux")]
    return Ok(Box::new(linux::create_exclusive(size, name)?));
    #[cfg(target_os = "macos")]
    return Ok(Box::new(macos::create_exclusive(size, name)?));
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = size;
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Removes a region's name. Processes that have it mapped keep their mapping.
///
/// Fails with `NotFound` if there is no such region.
pub fn unlink_shared_memory(name: &str) -> io::Result<()> {
    check_name(name)?;
    #[cfg(target_os = "linux")]
    return linux::unlink(name);
    #[cfg(target_os = "macos")]
    return macos::unlink_named(name);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    Err(io::ErrorKind::Unsupported.into())
}

/// Asks Linux to back this mapping with transparent huge pages (`MADV_HUGEPAGE`).
///
/// Off unless you call it. It is only a hint: for shared memory the kernel also needs
/// `/sys/kernel/mm/transparent_hugepage/shmem_enabled` set to `advise` or higher.
/// Returns `Unsupported` on other platforms.
pub fn advise_huge_pages(shm: &dyn SharedMemoryBackend) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: the backend keeps `as_ptr()..size()` mapped while borrowed, and this
        // advice does not change the contents.
        if unsafe { libc::madvise(shm.as_ptr().cast(), shm.size(), libc::MADV_HUGEPAGE) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = shm;
        Err(io::ErrorKind::Unsupported.into())
    }
}

fn check_name(name: &str) -> io::Result<()> {
    if matches!(name, "" | "." | "..") || name.contains(['/', '\0']) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid shared memory name: {name:?}"),
        ));
    }
    Ok(())
}

/// Turns an errno into an error, naming a full filesystem as `OutOfSharedMemory`.
#[cfg(any(target_os = "linux", all(test, target_os = "macos")))]
fn os_error(code: i32) -> io::Error {
    match code {
        libc::ENOSPC => crate::DmxpError::OutOfSharedMemory.into(),
        code => io::Error::from_raw_os_error(code),
    }
}

/// A read/write shared mapping of a whole object, plus the descriptor behind it.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Debug)]
struct Mapping {
    ptr: std::ptr::NonNull<u8>,
    size: usize,
    fd: OwnedFd,
}

// SAFETY: the mapping and descriptor are owned by this value and valid from any thread.
// Synchronising access to the bytes is the job of whoever uses `as_ptr`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
unsafe impl Send for Mapping {}
// SAFETY: `&Mapping` only exposes the pointer, size and descriptor, none of which change.
#[cfg(any(target_os = "linux", target_os = "macos"))]
unsafe impl Sync for Mapping {}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Mapping {
    /// Map the first `size` bytes of `fd`. `fd` is closed if this fails.
    fn new(fd: OwnedFd, size: usize) -> io::Result<Self> {
        // mmap is page-aligned, which is stricter than the 128 bytes we need. Mapping
        // past the end of the object fails with EINVAL on macOS, so map exactly `size`.
        // SAFETY: a null hint lets the kernel pick an unused range; `fd` is open.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let ptr = std::ptr::NonNull::new(ptr.cast::<u8>())
            .ok_or_else(|| io::Error::other("mmap returned a null mapping"))?;
        Ok(Self { ptr, size, fd })
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `size` are exactly what mmap returned, unmapped only here.
        unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.size) };
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl SharedMemoryBackend for Mapping {
    fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    fn size(&self) -> usize {
        self.size
    }

    fn raw_handle(&self) -> RawHandle {
        RawHandle::Fd(self.fd.as_raw_fd())
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::ffi::CStr;
    use std::fs::{File, OpenOptions};
    use std::os::fd::FromRawFd;
    use std::os::unix::fs::OpenOptionsExt;

    /// `None` gives an anonymous memfd, `Some` a file in `/dev/shm`.
    pub(super) fn create(size: usize, name: Option<&str>) -> io::Result<Mapping> {
        match name {
            Some(name) => create_file_backed(size, name),
            None => create_anonymous(size),
        }
    }

    fn create_anonymous(size: usize) -> io::Result<Mapping> {
        let name: &CStr = c"dmxp_shm";
        // SAFETY: `name` is NUL-terminated.
        let fd = unsafe { libc::memfd_create(name.as_ptr(), libc::MFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: memfd_create just returned this descriptor and nothing else owns it.
        let file = File::from(unsafe { OwnedFd::from_raw_fd(fd) });
        size_and_map(file, size)
    }

    fn create_file_backed(size: usize, name: &str) -> io::Result<Mapping> {
        let path = format!("/dev/shm/{}", name);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .map_err(|e| {
                io::Error::new(
                    io::ErrorKind::Other,
                    format!("Failed to create shared memory file at {}: {}", path, e),
                )
            })?;
        // The file is already truncated, so on failure remove it rather than leave a
        // sparse region that others could attach to.
        size_and_map(file, size).inspect_err(|_| {
            let _ = std::fs::remove_file(&path);
        })
    }

    pub(super) fn create_exclusive(size: usize, name: &str) -> io::Result<Mapping> {
        let path = format!("/dev/shm/{}", name);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        // This call made the file, so it may remove it again.
        size_and_map(file, size).inspect_err(|_| {
            let _ = std::fs::remove_file(&path);
        })
    }

    pub(super) fn unlink(name: &str) -> io::Result<()> {
        std::fs::remove_file(format!("/dev/shm/{}", name))
    }

    /// Allocate the pages now: on a full tmpfs, a sparse file would raise SIGBUS at the
    /// first write instead.
    fn reserve(file: &File, size: usize) -> io::Result<()> {
        if size == 0 {
            return Ok(()); // fallocate rejects this; mmap reports it.
        }
        loop {
            // SAFETY: the descriptor is open. The error is returned, not put in errno.
            match unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, size as libc::off_t) } {
                0 => return Ok(()),
                libc::EINTR => continue,
                code => return Err(os_error(code)),
            }
        }
    }

    fn size_and_map(file: File, size: usize) -> io::Result<Mapping> {
        file.set_len(size as u64)?;
        reserve(&file, size)?;
        Mapping::new(file.into(), size)
    }

    pub(super) fn attach(name: &str, expected_size: usize) -> io::Result<Mapping> {
        let path = format!("/dev/shm/{}", name);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("Failed to open shared memory at {}: {}", path, e),
                )
            })?;

        let size = file.metadata()?.len() as usize;
        if size < expected_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "Shared memory size too small: expected at least {}, got {}",
                    expected_size, size
                ),
            ));
        }
        Mapping::new(file.into(), size)
    }
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;
    use std::ffi::{CStr, CString};
    use std::fs::File;
    use std::os::fd::FromRawFd;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn object_name(name: &str) -> io::Result<CString> {
        CString::new(format!("/dmxp_{}", name))
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
    }

    fn open(name: &CStr, flags: libc::c_int) -> io::Result<File> {
        // SAFETY: `name` is NUL-terminated; the mode is passed as the variadic argument.
        let fd = unsafe { libc::shm_open(name.as_ptr(), flags, 0o600 as libc::c_uint) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: shm_open just returned this descriptor and nothing else owns it.
        Ok(File::from(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    fn unlink(name: &CStr) -> io::Result<()> {
        // SAFETY: `name` is NUL-terminated.
        if unsafe { libc::shm_unlink(name.as_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    const CREATE_NEW: libc::c_int = libc::O_CREAT | libc::O_EXCL | libc::O_RDWR;

    /// Size and map an object this call has just created, removing it on failure.
    fn size_and_map(file: File, name: &CStr, size: usize) -> io::Result<Mapping> {
        file.set_len(size as u64)
            .and_then(|()| Mapping::new(file.into(), size))
            .inspect_err(|_| {
                let _ = unlink(name);
            })
    }

    /// `Some` replaces any existing object of that name.
    pub(super) fn create(size: usize, name: Option<&str>) -> io::Result<Mapping> {
        let Some(name) = name else {
            return create_anonymous(size);
        };
        let name = object_name(name)?;
        let file = match open(&name, CREATE_NEW) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let _ = unlink(&name);
                open(&name, CREATE_NEW)?
            }
            other => other?,
        };
        size_and_map(file, &name, size)
    }

    pub(super) fn create_exclusive(size: usize, name: &str) -> io::Result<Mapping> {
        let name = object_name(name)?;
        size_and_map(open(&name, CREATE_NEW)?, &name, size)
    }

    pub(super) fn unlink_named(name: &str) -> io::Result<()> {
        unlink(&object_name(name)?)
    }

    /// macOS has no memfd: create a uniquely named object and unlink it at once.
    fn create_anonymous(size: usize) -> io::Result<Mapping> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            // Relaxed: only uniqueness matters.
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = object_name(&format!("anon_{}_{}", std::process::id(), n))?;
            match open(&name, CREATE_NEW) {
                // Left behind by an earlier process with our PID: try the next number.
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                opened => {
                    let mapping = size_and_map(opened?, &name, size)?;
                    let _ = unlink(&name);
                    return Ok(mapping);
                }
            }
        }
    }

    pub(super) fn attach(name: &str, expected_size: usize) -> io::Result<Mapping> {
        let c_name = object_name(name)?;
        let file = open(&c_name, libc::O_RDWR).map_err(|e| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("Failed to open shared memory /dmxp_{}: {}", name, e),
            )
        })?;

        let size = file.metadata()?.len() as usize;
        if size < expected_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "Shared memory too small: expected {}, got {}",
                    expected_size, size
                ),
            ));
        }
        Mapping::new(file.into(), size)
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use crate::DmxpError;

    #[test]
    fn a_full_filesystem_is_reported_as_out_of_shared_memory() {
        let err = os_error(libc::ENOSPC);
        assert_eq!(err.kind(), io::ErrorKind::OutOfMemory);
        assert_eq!(
            DmxpError::from_io(&err),
            Some(&DmxpError::OutOfSharedMemory)
        );
        assert_eq!(
            os_error(libc::EACCES).kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
