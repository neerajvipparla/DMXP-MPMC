//! Region names, and the file names derived from them.

use sha2::{Digest, Sha256};
use std::io;
use std::path::PathBuf;

use crate::MPMC::Buffer::layout::MAX_REGION_NAME;

/// Name of the region used when none is given. Its objects are isolated from v1 binaries.
pub const DEFAULT_REGION: &str = "default";

/// Environment variable that names the region to use when the code doesn't.
pub const REGION_ENV: &str = "DMXP_REGION";

/// A validated region name.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RegionName(String);

impl RegionName {
    /// Accepts 1 to 40 bytes of anything but NUL.
    pub fn new(name: &str) -> io::Result<Self> {
        if name.is_empty() || name.len() > MAX_REGION_NAME || name.contains('\0') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("region name must be 1 to {MAX_REGION_NAME} bytes without NUL: {name:?}"),
            ));
        }
        Ok(Self(name.to_string()))
    }

    /// The region named by `DMXP_REGION`, or the default one if that is unset or empty.
    pub fn from_env() -> io::Result<Self> {
        match std::env::var(REGION_ENV) {
            Ok(name) if !name.is_empty() => Self::new(&name),
            Ok(_) | Err(std::env::VarError::NotPresent) => Self::new(DEFAULT_REGION),
            Err(err) => Err(io::Error::new(io::ErrorKind::InvalidInput, err)),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// First 10 hex digits of the name's SHA-256. The full name is also in the region's
    /// header, so a collision is reported instead of mixing two regions up.
    fn hash(&self) -> String {
        Sha256::digest(self.0.as_bytes())
            .iter()
            .take(5)
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    /// Shared-memory name, as passed to `create_shared_memory_exclusive`. At most 25 bytes, because
    /// macOS limits names to 31 and the library adds `/dmxp_`.
    pub fn shm_name(&self) -> String {
        if self.0 == DEFAULT_REGION {
            "dmxp_alloc_v2".to_string()
        } else {
            format!("dmxp_r_{}", self.hash())
        }
    }

    /// Namespace of the large-message store. At most 14 bytes, because macOS limits names
    /// to 31 and the store builds names like `/{namespace}_data_4294967295`.
    pub fn store_namespace(&self) -> String {
        if self.0 == DEFAULT_REGION {
            "dmxp_ovf_v2".to_string()
        } else {
            format!("dmxp{}", self.hash())
        }
    }

    /// Directory with `admin.lock` and the leases. It must be the same for every process
    /// that can open the region, so it doesn't depend on `$HOME` or `$TMPDIR`.
    pub fn lock_dir(&self) -> io::Result<PathBuf> {
        #[cfg(target_os = "macos")]
        {
            let mut dir = home_dir()?;
            dir.push("Library/Application Support/dmxp");
            dir.push(self.shm_name());
            Ok(dir)
        }
        #[cfg(not(target_os = "macos"))]
        Ok(PathBuf::from(format!("/dev/shm/{}.locks", self.shm_name())))
    }
}

/// The user's home directory from the user database.
#[cfg(target_os = "macos")]
fn home_dir() -> io::Result<PathBuf> {
    use std::ffi::{CStr, OsStr};
    use std::os::unix::ffi::OsStrExt;

    let mut buf = vec![0 as libc::c_char; 4096];
    // SAFETY: an all-zero `passwd` is valid; it is only read if the call fills it in.
    let mut entry: libc::passwd = unsafe { std::mem::zeroed() };
    let mut found = std::ptr::null_mut();
    // SAFETY: all pointers are valid, and `buf.len()` is the real length.
    let code = unsafe {
        libc::getpwuid_r(
            libc::geteuid(),
            &mut entry,
            buf.as_mut_ptr(),
            buf.len(),
            &mut found,
        )
    };
    if code != 0 {
        return Err(io::Error::from_raw_os_error(code));
    }
    if found.is_null() || entry.pw_dir.is_null() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "the current user has no home directory for lock files",
        ));
    }
    // SAFETY: on success `pw_dir` is a C string inside `buf`, which is still alive.
    let dir = unsafe { CStr::from_ptr(entry.pw_dir) };
    Ok(PathBuf::from(OsStr::from_bytes(dir.to_bytes())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_region_uses_stable_v2_names_isolated_from_v1() {
        let name = RegionName::new(DEFAULT_REGION).unwrap();
        assert_eq!(name.shm_name(), "dmxp_alloc_v2");
        assert_eq!(name.store_namespace(), "dmxp_ovf_v2");
        // v1 attaches without checking the version and can unlink both objects.
        assert_ne!(name.shm_name(), "dmxp_alloc");
        assert_ne!(name.store_namespace(), "dmxp_ovf");
    }

    #[test]
    fn every_name_fits_the_macos_limit() {
        for name in ["default", "orders", "a/b ç", &"x".repeat(MAX_REGION_NAME)] {
            let name = RegionName::new(name).unwrap();
            let region = format!("/dmxp_{}", name.shm_name());
            let chunk = format!("/{}_data_{}", name.store_namespace(), u32::MAX);
            assert!(region.len() <= 31, "{region}");
            assert!(chunk.len() <= 31, "{chunk}");
        }
    }

    #[test]
    fn different_regions_get_different_names() {
        let a = RegionName::new("orders").unwrap();
        let b = RegionName::new("payments").unwrap();
        assert_ne!(a.shm_name(), b.shm_name());
        assert_ne!(a.store_namespace(), b.store_namespace());
        assert_ne!(a.lock_dir().unwrap(), b.lock_dir().unwrap());
    }

    #[test]
    fn bad_names_are_rejected() {
        for name in ["", "a\0b", &"x".repeat(MAX_REGION_NAME + 1)] {
            assert!(RegionName::new(name).is_err(), "{name:?}");
        }
    }
}
