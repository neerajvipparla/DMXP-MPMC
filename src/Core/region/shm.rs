//! Looking up and removing shared-memory objects by name.
//!
//! Creating and mapping them is `SharedMemory.rs`'s job. This module exists because startup
//! must tell "doesn't exist" apart from every other error.

use std::ffi::CString;
use std::io;

/// The system-wide name of the object that `create_shared_memory(_, Some(name))` makes.
fn posix_name(name: &str) -> io::Result<CString> {
    let name = if cfg!(target_os = "macos") {
        format!("/dmxp_{name}")
    } else {
        format!("/{name}")
    };
    CString::new(name).map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))
}

/// Size of the object in bytes, or `None` if there is no such object.
pub(super) fn size_of_object(name: &str) -> io::Result<Option<usize>> {
    raw_size(&posix_name(name)?)
}

/// Remove the object. Processes that have it mapped keep their mapping. Succeeds if missing.
pub(super) fn unlink(name: &str) -> io::Result<()> {
    raw_unlink(&posix_name(name)?)
}

pub(crate) fn raw_size(name: &CString) -> io::Result<Option<usize>> {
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

pub(crate) fn raw_unlink(name: &CString) -> io::Result<()> {
    // SAFETY: `name` is a valid C string.
    if unsafe { libc::shm_unlink(name.as_ptr()) } == 0 {
        return Ok(());
    }
    match io::Error::last_os_error() {
        err if err.kind() == io::ErrorKind::NotFound => Ok(()),
        err => Err(err),
    }
}
