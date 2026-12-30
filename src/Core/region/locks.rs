//! `admin.lock` and the per-process lease files.
//!
//! Both use `flock`, which the kernel releases when the last copy of the descriptor is
//! closed, however the process died. A paused process keeps its locks.

use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use super::fork::{self, LockFd};

/// How long to wait for `admin.lock`. Holders need it for milliseconds, so running out means
/// that one is frozen.
pub const ADMIN_LOCK_TIMEOUT: Duration = Duration::from_secs(10);

/// Which file this is, as opposed to what it is called.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FileId {
    pub(super) dev: u64,
    pub(super) ino: u64,
}

/// Whether the owner of a process entry is still running.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Liveness {
    /// It holds its lease. It may be paused.
    Alive,
    /// The kernel released its lease, or it closed the region itself.
    Dead,
    /// The lease file is missing, was replaced or can't be read. Never treat this as dead.
    Unknown,
}

#[derive(Debug)]
pub(super) struct LockFile {
    fd: LockFd,
    id: FileId,
}

/// Pin the directory while resolving a lock. Revalidate on every open, since
/// an administrator might have removed the original directory.
fn trusted_directory(path: &Path) -> io::Result<File> {
    let dir = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    let meta = dir.metadata()?;
    // SAFETY: geteuid has no preconditions.
    if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "lock directory must be private and owned by the current user",
        ));
    }
    Ok(dir)
}

impl LockFile {
    fn open(path: &Path, create: bool) -> io::Result<Self> {
        // Both paths come from LockDir, with a fixed single-component file name.
        let dir = trusted_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
        let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let name = CString::new(name.as_bytes())
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
        let fd = LockFd::open_at(dir.as_raw_fd(), &name, create)?;
        // SAFETY: an all-zero `stat` is valid, and `fd` is open.
        let mut stat: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: as above; `stat` is a valid destination.
        if unsafe { libc::fstat(fd.raw(), &mut stat) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // Reject hard links before any PID write. No links means that the file was just removed,
        // which `is_at` handles.
        // SAFETY: geteuid has no preconditions.
        if stat.st_mode & libc::S_IFMT != libc::S_IFREG
            || stat.st_uid != unsafe { libc::geteuid() }
            || stat.st_mode & 0o077 != 0
            || stat.st_nlink > 1
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "expected a private regular lock file owned by the current user",
            ));
        }
        Ok(Self {
            fd,
            id: FileId {
                dev: stat.st_dev as u64,
                ino: stat.st_ino as u64,
            },
        })
    }

    /// `Ok(false)` if someone else holds a conflicting lock. That includes another
    /// descriptor in this same process.
    fn try_lock(&self, mode: libc::c_int) -> io::Result<bool> {
        loop {
            // SAFETY: `fd` is open.
            if unsafe { libc::flock(self.fd.raw(), mode | libc::LOCK_NB) } == 0 {
                return Ok(true);
            }
            match io::Error::last_os_error() {
                err if err.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                err if err.kind() == io::ErrorKind::Interrupted => continue,
                err => return Err(err),
            }
        }
    }

    pub(super) fn id(&self) -> FileId {
        self.id
    }

    /// Open and lock exclusively. `None` if someone else holds the lock, or if the file was
    /// replaced meanwhile, so the lock we got would exclude nobody.
    fn acquire(path: &Path) -> io::Result<Option<Self>> {
        let file = Self::open(path, true)?;
        Ok((file.try_lock(libc::LOCK_EX)? && file.is_at(path)).then_some(file))
    }

    fn is_at(&self, path: &Path) -> bool {
        std::fs::symlink_metadata(path).is_ok_and(|meta| meta.dev() == self.id.dev && meta.ino() == self.id.ino)
    }
}

/// Paths of one region's lock files.
#[derive(Clone, Debug)]
pub(super) struct LockDir(PathBuf);

impl LockDir {
    pub(super) fn new(path: PathBuf) -> Self {
        Self(path)
    }

    /// Create the directory and get ready to open lock files.
    pub(super) fn prepare(&self) -> io::Result<()> {
        fork::install_handlers()?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&self.0)
            .map_err(|err| with_path(err, "can't create lock directory", &self.0))?;
        trusted_directory(&self.0)
            .map(drop)
            .map_err(|err| with_path(err, "unsafe lock directory", &self.0))
    }

    fn admin(&self) -> PathBuf {
        self.0.join("admin.lock")
    }

    fn lease(&self, index: usize) -> PathBuf {
        self.0.join(format!("lease.{index}"))
    }

    /// Try to take the lease of process entry `index`, for as long as the result lives.
    pub(super) fn take_lease(&self, index: usize) -> io::Result<Option<LockFile>> {
        let path = self.lease(index);
        LockFile::acquire(&path).map_err(|err| with_path(err, "can't lock", &path))
    }

    /// Is lease `index`, which had identity `expected`, still held?
    pub(super) fn probe_lease(&self, index: usize, expected: FileId) -> Liveness {
        // Any failure means that we can't tell. In particular, don't create a missing file.
        let Ok(file) = LockFile::open(&self.lease(index), false) else {
            return Liveness::Unknown;
        };
        if file.id != expected || !file.is_at(&self.lease(index)) {
            return Liveness::Unknown;
        }
        // Shared, so that two processes probing at once don't look like an owner.
        match file.try_lock(libc::LOCK_SH) {
            Ok(true) => Liveness::Dead,
            Ok(false) => Liveness::Alive,
            Err(_) => Liveness::Unknown,
        }
    }

    /// Wait for `admin.lock`, up to `timeout`.
    ///
    /// Not reentrant: a thread that already holds it waits for itself and times out.
    pub(super) fn lock_admin(&self, timeout: Duration) -> io::Result<AdminGuard> {
        let path = self.admin();
        let deadline = Instant::now() + timeout;
        let mut pause = Duration::from_micros(100);
        loop {
            // Reopening each time also picks up a file that was replaced while we waited.
            let file = LockFile::open(&path, true).map_err(|e| with_path(e, "can't lock", &path))?;
            if file.try_lock(libc::LOCK_EX)? && file.is_at(&path) {
                let guard = AdminGuard { file, region: None };
                guard.write_pid();
                return Ok(guard);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                // Read only the PID, through the already verified descriptor.
                let mut pid = [0u8; 11];
                // SAFETY: the file is open and the destination has room for 11 bytes.
                let n = unsafe { libc::pread(file.fd.raw(), pid.as_mut_ptr().cast(), pid.len(), 0) };
                let holder = String::from_utf8_lossy(&pid[..n.max(0) as usize]);
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "waited {timeout:?} for {}; it was last taken by process {}",
                        path.display(),
                        holder.trim(),
                    ),
                ));
            }
            std::thread::sleep(pause.min(left));
            pause = (pause * 2).min(Duration::from_millis(5));
        }
    }
}

fn with_path(err: io::Error, what: &str, path: &Path) -> io::Error {
    if crate::DmxpError::from_io(&err).is_some() {
        return err;
    }
    io::Error::new(err.kind(), format!("{what} {}: {err}", path.display()))
}

/// Proof that this thread holds `admin.lock`. Released on drop.
#[derive(Debug)]
pub struct AdminGuard {
    file: LockFile,
    // Startup takes the filesystem lock before a RegionCore exists. Only a
    // verified RegionCore can bind that lock to a public mutation capability.
    pub(super) region: Option<(super::ForkGeneration, u64)>,
}

impl AdminGuard {
    pub(super) fn id(&self) -> FileId {
        self.file.id
    }

    /// A replaced lock no longer serializes changes to shared object names.
    pub(super) fn is_current(&self, dir: &LockDir) -> bool {
        self.file.is_at(&dir.admin())
    }

    /// Leave our PID in the file, for the timeout message only. Fixed width, so a shorter
    /// PID fully replaces a longer one.
    fn write_pid(&self) {
        let text = format!("{:<10}\n", std::process::id());
        // SAFETY: `fd` is open and the buffer is valid for its length. Failure is harmless.
        unsafe { libc::pwrite(self.file.fd.raw(), text.as_ptr().cast(), text.len(), 0) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(LockDir);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!("dmxp_lock_{}_{tag}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            let dir = LockDir::new(path);
            dir.prepare().unwrap();
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0 .0);
        }
    }

    #[test]
    fn unsafe_lock_directories_are_refused() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let tmp = TempDir::new("mode");
        let alias = LockDir::new(tmp.0 .0.join("alias"));
        symlink(&tmp.0 .0, &alias.0).unwrap();
        assert!(alias.prepare().is_err());
        std::fs::set_permissions(&tmp.0 .0, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(tmp.0.prepare().unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        assert!(tmp.0.lock_admin(Duration::ZERO).is_err());
        assert!(!tmp.0.admin().exists());
    }

    #[test]
    fn lock_links_and_special_files_are_refused_before_writing() {
        use std::os::unix::fs::symlink;
        let tmp = TempDir::new("links");
        let target = tmp.0 .0.join("target");
        OpenOptions::new().write(true).create_new(true).mode(0o600).open(&target).unwrap();
        std::fs::write(&target, b"unchanged").unwrap();
        symlink(&target, tmp.0.admin()).unwrap();
        symlink(&target, tmp.0.lease(1)).unwrap();
        assert!(tmp.0.lock_admin(Duration::ZERO).is_err());
        assert!(tmp.0.take_lease(1).is_err());
        std::fs::remove_file(tmp.0.admin()).unwrap();
        std::fs::hard_link(&target, tmp.0.admin()).unwrap();
        assert!(tmp.0.lock_admin(Duration::ZERO).is_err());
        assert_eq!(std::fs::read(target).unwrap(), b"unchanged");
        let fifo = CString::new(tmp.0.lease(2).as_os_str().as_bytes()).unwrap();
        // SAFETY: the path is a valid C string in this test's private directory.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        assert!(tmp.0.take_lease(2).is_err());
    }

    #[test]
    fn lease_is_alive_while_held_and_dead_after() {
        let tmp = TempDir::new("lease");
        let lease = tmp.0.take_lease(3).unwrap().unwrap();
        let id = lease.id();
        assert_eq!(tmp.0.probe_lease(3, id), Liveness::Alive);
        assert!(tmp.0.take_lease(3).unwrap().is_none());
        drop(lease);
        assert_eq!(tmp.0.probe_lease(3, id), Liveness::Dead);
    }

    #[test]
    fn missing_or_replaced_lease_is_unknown() {
        let tmp = TempDir::new("unknown");
        let lease = tmp.0.take_lease(0).unwrap().unwrap();
        let id = lease.id();
        std::fs::remove_file(tmp.0.lease(0)).unwrap();
        assert_eq!(tmp.0.probe_lease(0, id), Liveness::Unknown);
        assert!(!tmp.0.lease(0).exists(), "probing must not create the file");

        let replacement = tmp.0.take_lease(0).unwrap().unwrap();
        assert_ne!(replacement.id(), id);
        assert_eq!(tmp.0.probe_lease(0, id), Liveness::Unknown);
    }

    #[test]
    fn waiting_for_the_admin_lock_times_out_with_the_holder() {
        let tmp = TempDir::new("admin");
        let guard = tmp.0.lock_admin(Duration::from_secs(5)).unwrap();
        let err = tmp.0.lock_admin(Duration::from_millis(50)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(err.to_string().contains(&std::process::id().to_string()), "{err}");
        drop(guard);
        tmp.0.lock_admin(Duration::from_millis(50)).unwrap();
    }

    #[test]
    fn admin_lock_survives_deletion_of_its_file() {
        let tmp = TempDir::new("deleted");
        let old = tmp.0.lock_admin(Duration::from_secs(5)).unwrap();
        std::fs::remove_file(tmp.0.admin()).unwrap();
        let new = tmp.0.lock_admin(Duration::from_secs(5)).unwrap();
        assert_ne!(old.id(), new.id());
    }
}
