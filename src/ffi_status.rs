//! The part of the C interface that is about a whole region: its status, and resetting it.

use std::ffi::{c_char, CStr};
use std::io;
use std::ptr;

use crate::ffi::{fail_io, guard, DMXP_ERROR_INTERNAL, DMXP_SUCCESS};
use crate::status::RegionStatus;
use crate::Core::region::{Region, RegionName};

/// The region that the caller means: null is the one named by `DMXP_REGION`, or the default.
///
/// # Safety
/// `region` must be null or a null-terminated string.
unsafe fn region_name(region: *const c_char) -> io::Result<RegionName> {
    if region.is_null() {
        return RegionName::from_env();
    }
    // SAFETY: not null, and a string per this function's contract.
    let name = unsafe { CStr::from_ptr(region) };
    let name = name.to_str().map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    RegionName::new(name)
}

/// Describe a region as JSON, without opening, creating or changing it. The fields are documented
/// in `include/dmxp.h`.
///
/// Copies the text into `buf`, truncated to fit and null-terminated. Returns the length of the
/// whole text, without the terminator, or a negative error code.
///
/// # Safety
/// `region` must be null or a null-terminated string; `buf` must be null or valid for writes of
/// `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn dmxp_status_json(
    region: *const c_char,
    buf: *mut c_char,
    len: usize,
) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: the same contract.
        let status = unsafe { region_name(region) }.and_then(|name| RegionStatus::read(&name));
        let json = match status {
            Ok(status) => status.to_json(),
            Err(err) => return fail_io(&err),
        };
        if !buf.is_null() && len > 0 {
            let mut n = json.len().min(len - 1);
            while !json.is_char_boundary(n) {
                n -= 1;
            }
            // SAFETY: n + 1 <= len bytes, which the caller says are writable.
            unsafe {
                ptr::copy_nonoverlapping(json.as_ptr(), buf.cast::<u8>(), n);
                *buf.add(n) = 0;
            }
        }
        // At most 256 channels with 128 processes each, so a few megabytes.
        json.len() as i32
    })
}

/// Destroy a region with all its messages, see [`Region::reset`].
///
/// # Safety
/// `region` must be null or a null-terminated string.
#[no_mangle]
pub unsafe extern "C" fn dmxp_region_reset(region: *const c_char, force: bool) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: the same contract.
        let result =
            unsafe { region_name(region) }.and_then(|name| Region::reset_named(&name, force));
        match result {
            Ok(()) => DMXP_SUCCESS,
            Err(err) => fail_io(&err),
        }
    })
}
