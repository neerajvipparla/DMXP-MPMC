//! Fork safety.
//!
//! `flock` locks belong to the open file, which a forked child shares. If the child kept
//! its copies, the parent would look alive for as long as the child runs. So every lock
//! file descriptor is recorded here, and a `pthread_atfork` handler closes them in the
//! child. Closing is safe: only unlocking, or closing the last copy, releases the lock.
//!
//! The handler also bumps a process-local counter, which is how handles made before the
//! fork notice that they are being used in the child.

use std::ffi::CStr;
use std::io;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering};
use std::sync::OnceLock;

use crate::DmxpError;

/// Most lock files one process can have open at once.
const MAX_LOCK_FDS: usize = 512;

static GENERATION: AtomicU32 = AtomicU32::new(0);
static LOCK_FDS: [AtomicI32; MAX_LOCK_FDS] = [const { AtomicI32::new(-1) }; MAX_LOCK_FDS];

/// Held while a descriptor is opened and recorded, or erased and closed, and across
/// `fork()`. Without it a child could inherit a descriptor that isn't recorded yet.
/// A plain flag, because the child must be able to release it.
static FD_TABLE_BUSY: AtomicBool = AtomicBool::new(false);

struct FdTable;

impl FdTable {
    fn lock() -> Self {
        raw_lock();
        FdTable
    }
}

impl Drop for FdTable {
    fn drop(&mut self) {
        raw_unlock();
    }
}

fn raw_lock() {
    while FD_TABLE_BUSY.swap(true, Ordering::Acquire) {
        // SAFETY: no preconditions. Async-signal-safe, unlike `thread::yield_now` in theory.
        unsafe { libc::sched_yield() };
    }
}

fn raw_unlock() {
    FD_TABLE_BUSY.store(false, Ordering::Release);
}

extern "C" fn before_fork() {
    raw_lock();
}

extern "C" fn after_fork_in_parent() {
    raw_unlock();
}

/// Only async-signal-safe calls are allowed here.
extern "C" fn after_fork_in_child() {
    GENERATION.fetch_add(1, Ordering::Relaxed);
    for slot in &LOCK_FDS {
        let fd = slot.swap(-1, Ordering::Relaxed);
        if fd >= 0 {
            // SAFETY: the table only holds descriptors that nothing else closes.
            unsafe { libc::close(fd) };
        }
    }
    super::registry::forget_after_fork();
    raw_unlock();
}

/// Install the fork handlers, once per process. Call before opening any lock file.
pub(super) fn install_handlers() -> io::Result<()> {
    static INSTALLED: OnceLock<i32> = OnceLock::new();
    let code = *INSTALLED.get_or_init(|| {
        // SAFETY: the handlers are `extern "C"` functions that live as long as the library.
        unsafe {
            libc::pthread_atfork(
                Some(before_fork),
                Some(after_fork_in_parent),
                Some(after_fork_in_child),
            )
        }
    });
    match code {
        0 => Ok(()),
        code => Err(io::Error::from_raw_os_error(code)),
    }
}

/// Which side of a fork we are on. Remember it when creating a handle, and compare later.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkGeneration(u32);

impl ForkGeneration {
    pub fn current() -> Self {
        // Relaxed: it only changes in a new child, before any other code runs there.
        Self(GENERATION.load(Ordering::Relaxed))
    }

    /// One relaxed load, so it's fine on the send and receive paths.
    #[inline]
    pub fn check(self) -> Result<(), DmxpError> {
        if self == Self::current() {
            Ok(())
        } else {
            Err(DmxpError::UsedAfterFork)
        }
    }
}

/// A lock file descriptor that a forked child closes automatically.
#[derive(Debug)]
pub(super) struct LockFd {
    fd: RawFd,
    slot: usize,
    generation: ForkGeneration,
}

impl LockFd {
    /// Open a single file name relative to the validated lock directory.
    pub(super) fn open_at(dir: RawFd, name: &CStr, create: bool) -> io::Result<Self> {
        let flags = libc::O_RDWR | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK
            | if create { libc::O_CREAT } else { 0 };
        let _table = FdTable::lock();
        let slot = LOCK_FDS
            .iter()
            .position(|slot| slot.load(Ordering::Relaxed) < 0)
            .ok_or(DmxpError::TableFull("open lock files in this process"))?;
        // On macOS, `openat` with O_CREAT can report ENOENT while another process creates the
        // same file. Trying again finds it. The limit is for a directory that is really gone.
        let mut attempts = if create { 100 } else { 1 };
        let fd = loop {
            // SAFETY: `name` is a valid C string and the mode matches `O_CREAT`.
            let fd = unsafe { libc::openat(dir, name.as_ptr(), flags, 0o600 as libc::c_int) };
            if fd >= 0 {
                break fd;
            }
            let err = io::Error::last_os_error();
            attempts -= 1;
            if attempts == 0 || err.kind() != io::ErrorKind::NotFound {
                return Err(err);
            }
        };
        LOCK_FDS[slot].store(fd, Ordering::Relaxed);
        Ok(Self {
            fd,
            slot,
            generation: ForkGeneration::current(),
        })
    }

    pub(super) fn raw(&self) -> RawFd {
        self.fd
    }
}

impl Drop for LockFd {
    fn drop(&mut self) {
        if self.generation.check().is_err() {
            return; // We are in a child, and the fork handler closed it.
        }
        let _table = FdTable::lock();
        LOCK_FDS[self.slot].store(-1, Ordering::Relaxed);
        // SAFETY: we own `fd`. Unlocking first matters if a child was forked a moment ago and
        // hasn't closed its copy yet: closing ours alone would leave the lock held.
        unsafe {
            libc::flock(self.fd, libc::LOCK_UN);
            libc::close(self.fd);
        }
    }
}
