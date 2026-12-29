//! Sleep until another process changes a word in shared memory.
//!
//! Every wait has a timeout and may also return early for no reason, so callers must
//! loop: check the condition, wait, check again.

use std::sync::atomic::AtomicU32;
use std::time::Duration;

/// Sleep while `*word == expected`, until woken or until `timeout` has passed.
pub fn futex_wait(word: &AtomicU32, expected: u32, timeout: Duration) {
    if !timeout.is_zero() {
        platform::wait(word, expected, timeout);
    }
}

/// Wake up to `count` waiters of `word`, in any process. Change the word first.
pub fn futex_wake(word: &AtomicU32, count: u32) {
    if count > 0 {
        platform::wake(word, count);
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use super::*;
    use std::ptr;

    // No FUTEX_PRIVATE_FLAG on either call: that would limit them to one process.

    pub fn wait(word: &AtomicU32, expected: u32, timeout: Duration) {
        let timeout = libc::timespec {
            tv_sec: timeout.as_secs().min(i32::MAX as u64) as _,
            tv_nsec: timeout.subsec_nanos() as _,
        };
        // SAFETY: `word` and `timeout` outlive the call. The kernel only reads them.
        unsafe {
            libc::syscall(
                libc::SYS_futex,
                word.as_ptr(),
                libc::FUTEX_WAIT,
                expected,
                &timeout as *const libc::timespec,
                ptr::null::<u32>(),
                0u32,
            );
        }
    }

    pub fn wake(word: &AtomicU32, count: u32) {
        // SAFETY: a wake only uses the address to find waiters.
        unsafe {
            libc::syscall(
                libc::SYS_futex,
                word.as_ptr(),
                libc::FUTEX_WAKE,
                count.min(i32::MAX as u32),
                ptr::null::<libc::timespec>(),
                ptr::null::<u32>(),
                0u32,
            );
        }
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use super::*;
    use std::ffi::{c_int, c_void, CStr};
    use std::mem::transmute;
    use std::sync::OnceLock;

    pub fn wait(word: &AtomicU32, expected: u32, timeout: Duration) {
        match os_sync() {
            Some(api) => api.wait(word, expected, timeout),
            None => ulock::wait(word, expected, timeout),
        }
    }

    pub fn wake(word: &AtomicU32, count: u32) {
        // Each call wakes one waiter, and reports an error once there are none left.
        let wake_one = |_| match os_sync() {
            Some(api) => api.wake_one(word),
            None => ulock::wake_one(word),
        };
        (0..count).all(wake_one);
    }

    type Wait = unsafe extern "C" fn(*mut c_void, u64, usize, u32, u32, u64) -> c_int;
    type Wake = unsafe extern "C" fn(*mut c_void, usize, u32) -> c_int;

    /// The public API from <os/os_sync_wait_on_address.h>, macOS 14.4 and later.
    pub struct OsSync {
        wait: Wait,
        wake: Wake,
    }

    /// Both OS_SYNC_WAIT_ON_ADDRESS_SHARED and OS_SYNC_WAKE_BY_ADDRESS_SHARED.
    const SHARED: u32 = 1;
    const OS_CLOCK_MACH_ABSOLUTE_TIME: u32 = 32;

    /// `None` on older systems. Looked up once, so the library still loads there.
    pub fn os_sync() -> Option<&'static OsSync> {
        static API: OnceLock<Option<OsSync>> = OnceLock::new();
        API.get_or_init(|| {
            let find = |name: &CStr| {
                // SAFETY: `name` is a valid C string.
                let f = unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) };
                (!f.is_null()).then_some(f)
            };
            let wait = find(c"os_sync_wait_on_address_with_timeout")?;
            let wake = find(c"os_sync_wake_by_address_any")?;
            // SAFETY: the types match the declarations in the system header.
            unsafe {
                Some(OsSync {
                    wait: transmute::<*mut c_void, Wait>(wait),
                    wake: transmute::<*mut c_void, Wake>(wake),
                })
            }
        })
        .as_ref()
    }

    impl OsSync {
        pub fn wait(&self, word: &AtomicU32, expected: u32, timeout: Duration) {
            let ns = timeout.as_nanos().min(u64::MAX as u128) as u64;
            // SAFETY: `word` outlives the call, is aligned, and 4 is its size.
            unsafe {
                (self.wait)(
                    word.as_ptr() as *mut c_void,
                    expected as u64,
                    4,
                    SHARED,
                    OS_CLOCK_MACH_ABSOLUTE_TIME,
                    ns,
                );
            }
        }

        /// Whether someone was woken.
        pub fn wake_one(&self, word: &AtomicU32) -> bool {
            // SAFETY: a wake only uses the address to find waiters.
            unsafe { (self.wake)(word.as_ptr() as *mut c_void, 4, SHARED) >= 0 }
        }
    }

    /// The private calls that older systems have.
    pub mod ulock {
        use super::*;

        /// Operation 1, UL_COMPARE_AND_WAIT, never wakes another process.
        const UL_COMPARE_AND_WAIT_SHARED: u32 = 3;

        extern "C" {
            fn __ulock_wait(op: u32, addr: *mut c_void, value: u64, timeout_us: u32) -> c_int;
            fn __ulock_wake(op: u32, addr: *mut c_void, wake_value: u64) -> c_int;
        }

        pub fn wait(word: &AtomicU32, expected: u32, timeout: Duration) {
            // Zero would mean forever.
            let us = timeout.as_micros().clamp(1, u32::MAX as u128) as u32;
            let addr = word.as_ptr() as *mut c_void;
            // SAFETY: `word` outlives the call and is aligned.
            unsafe { __ulock_wait(UL_COMPARE_AND_WAIT_SHARED, addr, expected as u64, us) };
        }

        /// Whether someone was woken.
        pub fn wake_one(word: &AtomicU32) -> bool {
            let addr = word.as_ptr() as *mut c_void;
            // SAFETY: a wake only uses the address to find waiters.
            unsafe { __ulock_wake(UL_COMPARE_AND_WAIT_SHARED, addr, 0) >= 0 }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod platform {
    use super::*;

    pub fn wait(_: &AtomicU32, _: u32, timeout: Duration) {
        std::thread::sleep(timeout.min(Duration::from_millis(1)));
    }

    pub fn wake(_: &AtomicU32, _: u32) {}
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::Instant;

    /// One shared word mapped at two addresses, as two processes would see it.
    /// A process-private wait is keyed by address and would never see the wake.
    fn two_views() -> [&'static AtomicU32; 2] {
        // Tests run at the same time, so each call needs its own name.
        static CALLS: AtomicU32 = AtomicU32::new(0);
        let call = CALLS.fetch_add(1, SeqCst);
        let name = format!("/dmxp_futex_{}_{call}", std::process::id());
        let name = std::ffi::CString::new(name).unwrap();
        unsafe {
            let flags = libc::O_CREAT | libc::O_EXCL | libc::O_RDWR;
            let fd = libc::shm_open(name.as_ptr(), flags, 0o600);
            assert!(fd >= 0, "{}", std::io::Error::last_os_error());
            libc::shm_unlink(name.as_ptr());
            assert_eq!(libc::ftruncate(fd, 4096), 0);
            [(); 2].map(|_| {
                let prot = libc::PROT_READ | libc::PROT_WRITE;
                let p = libc::mmap(std::ptr::null_mut(), 4096, prot, libc::MAP_SHARED, fd, 0);
                assert_ne!(p, libc::MAP_FAILED);
                &*(p as *const AtomicU32)
            })
        }
    }

    type WaitFn = fn(&AtomicU32, u32, Duration);
    type WakeFn = fn(&AtomicU32, u32);

    /// Waiters on one view must be woken through the other, well before their timeout.
    fn check(wait: WaitFn, wake: WakeFn) {
        const LONG: Duration = Duration::from_secs(20);
        let [ours, theirs] = two_views();
        for round in 0..20 {
            let waiters: Vec<_> = (0..3)
                .map(|_| {
                    std::thread::spawn(move || {
                        let start = Instant::now();
                        while theirs.load(SeqCst) == round {
                            wait(theirs, round, LONG);
                        }
                        start.elapsed()
                    })
                })
                .collect();
            std::thread::sleep(Duration::from_millis(5));
            ours.fetch_add(1, SeqCst);
            wake(ours, 3);
            for w in waiters {
                assert!(w.join().unwrap() < LONG / 2, "only the timeout ended the wait");
            }
        }
        // Nobody left to wake.
        wake(ours, u32::MAX);

        let timeout = Duration::from_millis(30);
        let start = Instant::now();
        while start.elapsed() < timeout {
            wait(ours, 20, timeout - start.elapsed());
        }
        assert!(start.elapsed() < LONG / 2, "the timeout was ignored");

        let start = Instant::now();
        wait(ours, 999, LONG);
        assert!(start.elapsed() < LONG / 2, "slept although the word had changed");
    }

    #[test]
    fn wakes_waiters_in_another_mapping() {
        check(futex_wait, futex_wake);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_fallback_for_older_macos_works_too() {
        use super::platform::{os_sync, ulock};
        check(ulock::wait, |word, count| {
            (0..count).all(|_| ulock::wake_one(word));
        });
        assert!(os_sync().is_some(), "this system should have the public API");
    }
}
