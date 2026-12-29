// Shared memory backend tests
// Run with: cargo test --test shared_memory -- --nocapture

#[cfg(target_os = "linux")]
mod linux_tests {
    use dmxp_mpmc::Core::SharedMemory::{
        attach_shared_memory, create_shared_memory, unlink_shared_memory,
    };

    /// A per-test region name, unlinked on drop.
    struct Name(String);

    impl Name {
        fn new(tag: &str) -> Self {
            Name(format!("{tag}_{}", std::process::id()))
        }
    }

    impl Drop for Name {
        fn drop(&mut self) {
            let _ = unlink_shared_memory(&self.0);
        }
    }

    #[test]
    fn test_create_shared_memory() {
        let size = 4096;
        let name = Name::new("test_create");
        let shm = create_shared_memory(size, Some(&name.0)).unwrap();

        assert_eq!(shm.size(), size);
        assert!(!shm.as_ptr().is_null());

        // Test writing to the memory
        unsafe {
            let slice = std::slice::from_raw_parts_mut(shm.as_ptr(), size);
            slice[0] = 0x42;
            assert_eq!(slice[0], 0x42);
        }
    }

    #[test]
    fn test_shared_memory_size() {
        let sizes = vec![1024, 4096, 65536, 1024 * 1024];

        for size in sizes {
            let shm = create_shared_memory(size, None).unwrap();
            assert_eq!(shm.size(), size);
        }
    }

    #[test]
    fn test_shared_memory_read_write() {
        let size = 8192;
        let name = Name::new("test_rw");
        let shm = create_shared_memory(size, Some(&name.0)).unwrap();

        unsafe {
            let slice = std::slice::from_raw_parts_mut(shm.as_ptr(), size);

            // Write test pattern
            for i in 0..100 {
                slice[i] = (i % 256) as u8;
            }

            // Read back
            for i in 0..100 {
                assert_eq!(slice[i], (i % 256) as u8);
            }
        }
    }

    #[test]
    fn test_raw_handle() {
        let name = Name::new("test_handle");
        let shm = create_shared_memory(4096, Some(&name.0)).unwrap();
        let handle = shm.raw_handle();

        match handle {
            dmxp_mpmc::Core::RawHandle::Fd(fd) => {
                assert!(fd > 0, "File descriptor should be positive");
            }
        }
    }

    #[test]
    fn test_attach_not_implemented() {
        let result = attach_shared_memory("test_attach", 4096);
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    }

    #[test]
    fn test_mmap_write_persistence() {
        // Verify that writes to the mmap'd region persist
        let size = 4096;
        let name = Name::new("test_persistence");
        let shm = create_shared_memory(size, Some(&name.0)).unwrap();

        unsafe {
            let slice = std::slice::from_raw_parts_mut(shm.as_ptr(), size);

            // Write a pattern
            for i in 0..size {
                slice[i] = (i % 256) as u8;
            }

            // Verify the pattern is still there (mmap'd memory persists)
            for i in 0..size {
                assert_eq!(
                    slice[i],
                    (i % 256) as u8,
                    "Write to mmap'd region should persist"
                );
            }

            // Write a different pattern and verify
            slice[0] = 0xFF;
            slice[1000] = 0xAA;
            assert_eq!(slice[0], 0xFF);
            assert_eq!(slice[1000], 0xAA);
        }
    }

    #[test]
    fn test_mmap_zero_initialized() {
        // Verify mmap'd memory is zero-initialized
        let size = 1024;
        let name = Name::new("test_zero");
        let shm = create_shared_memory(size, Some(&name.0)).unwrap();

        unsafe {
            let slice = std::slice::from_raw_parts_mut(shm.as_ptr(), size);
            for i in 0..size {
                assert_eq!(slice[i], 0, "Mmap'd memory should be zero-initialized");
            }
        }
    }
}

#[cfg(target_os = "macos")]
mod macos_tests {
    use dmxp_mpmc::Core::{attach_shared_memory, create_shared_memory};
    use std::io::ErrorKind;

    /// A per-test region name, unlinked on drop. macOS allows 31 characters
    /// including the `/dmxp_` prefix the library adds.
    struct Name(String);

    impl Name {
        fn new(tag: &str) -> Self {
            Name(format!("t{}_{}", std::process::id(), tag))
        }
    }

    impl Drop for Name {
        fn drop(&mut self) {
            let path = std::ffi::CString::new(format!("/dmxp_{}", self.0)).unwrap();
            // SAFETY: `path` is a valid NUL-terminated string.
            unsafe { libc::shm_unlink(path.as_ptr()) };
        }
    }

    fn page_size() -> usize {
        // SAFETY: sysconf has no memory-safety preconditions.
        unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize }
    }

    #[test]
    fn create_and_attach_see_the_same_bytes() {
        let name = Name::new("same");
        let creator = create_shared_memory(4096, Some(&name.0)).unwrap();
        let other = attach_shared_memory(&name.0, 4096).unwrap();
        assert!(other.size() >= 4096);
        assert_ne!(creator.as_ptr(), other.as_ptr(), "two separate mappings");

        // SAFETY: both mappings are at least 4096 bytes and outlive these accesses.
        unsafe {
            creator.as_ptr().add(4095).write_volatile(0xAB);
            assert_eq!(other.as_ptr().add(4095).read_volatile(), 0xAB);
            other.as_ptr().write_volatile(0xCD);
            assert_eq!(creator.as_ptr().read_volatile(), 0xCD);
        }
    }

    #[test]
    fn new_memory_is_zeroed() {
        let name = Name::new("zero");
        let size = 2 * page_size() + 5;
        let shm = create_shared_memory(size, Some(&name.0)).unwrap();
        // SAFETY: the mapping is `size` bytes and nothing else writes to it.
        let bytes = unsafe { std::slice::from_raw_parts(shm.as_ptr(), size) };
        assert!(bytes.iter().all(|&b| b == 0));
    }

    #[test]
    fn page_aligned_and_unaligned_sizes_work() {
        let page = page_size();
        for (i, size) in [1, 1000, page - 1, page, page + 1, 64 * page]
            .into_iter()
            .enumerate()
        {
            for (label, shm, _name) in [
                {
                    let name = Name::new(&format!("sz{i}"));
                    let shm = create_shared_memory(size, Some(&name.0)).unwrap();
                    ("named", shm, Some(name))
                },
                ("anonymous", create_shared_memory(size, None).unwrap(), None),
            ] {
                assert_eq!(shm.size(), size, "{label} {size}");
                // SAFETY: the mapping is `size` bytes long.
                unsafe {
                    shm.as_ptr().add(size - 1).write_volatile(7);
                    assert_eq!(shm.as_ptr().add(size - 1).read_volatile(), 7);
                }
            }
        }
    }

    #[test]
    fn attaching_a_missing_region_is_not_found() {
        let name = Name::new("missing");
        let err = attach_shared_memory(&name.0, 4096).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
    }

    #[test]
    fn attaching_a_too_small_region_fails() {
        let name = Name::new("small");
        let _creator = create_shared_memory(4096, Some(&name.0)).unwrap();
        // macOS rounds objects up to whole pages, so ask for well beyond one page.
        let err = attach_shared_memory(&name.0, 4 * page_size()).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod exclusive_and_unlink {
    use dmxp_mpmc::Core::SharedMemory::{
        attach_shared_memory, create_shared_memory, create_shared_memory_exclusive,
        shared_memory_size, unlink_shared_memory,
    };
    use std::io::ErrorKind;

    /// A per-test region name, unlinked on drop even if the test fails.
    struct Name(String);

    impl Name {
        fn new(tag: &str) -> Self {
            Name(format!("x{}_{}", std::process::id(), tag))
        }
    }

    impl Drop for Name {
        fn drop(&mut self) {
            let _ = unlink_shared_memory(&self.0);
        }
    }

    #[test]
    fn exclusive_create_never_truncates_an_existing_region() {
        let name = Name::new("excl");
        let first = create_shared_memory_exclusive(4096, &name.0).unwrap();
        // SAFETY: the mapping is 4096 bytes.
        unsafe { first.as_ptr().write_volatile(0x5A) };

        let err = create_shared_memory_exclusive(1, &name.0).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::AlreadyExists);

        let other = attach_shared_memory(&name.0, 4096).unwrap();
        // SAFETY: both mappings are at least 4096 bytes.
        unsafe {
            assert_eq!(first.as_ptr().read_volatile(), 0x5A);
            assert_eq!(other.as_ptr().read_volatile(), 0x5A);
        }
    }

    #[test]
    fn plain_create_never_replaces_an_existing_region_either() {
        let name = Name::new("plain");
        let first = create_shared_memory(4096, Some(&name.0)).unwrap();
        // SAFETY: the mapping is 4096 bytes.
        unsafe { first.as_ptr().write_volatile(0x5A) };
        let err = create_shared_memory(4096, Some(&name.0)).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::AlreadyExists);
        let other = attach_shared_memory(&name.0, 4096).unwrap();
        // SAFETY: the mapping is at least 4096 bytes.
        assert_eq!(unsafe { other.as_ptr().read_volatile() }, 0x5A);
    }

    #[test]
    fn a_region_we_may_not_open_is_not_reported_as_missing() {
        // SAFETY: no preconditions.
        if unsafe { libc::geteuid() } == 0 {
            return; // Root may open anything.
        }
        let name = Name::new("mode0");
        let prefix = if cfg!(target_os = "macos") { "/dmxp_" } else { "/" };
        let path = std::ffi::CString::new(format!("{prefix}{}", name.0)).unwrap();
        // SAFETY: `path` is a valid C string and the descriptor is closed once.
        unsafe {
            let fd = libc::shm_open(path.as_ptr(), libc::O_CREAT | libc::O_RDWR, 0);
            assert!(fd >= 0);
            libc::close(fd);
        }
        let err = attach_shared_memory(&name.0, 0).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{err}");
        let err = shared_memory_size(&name.0).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{err}");
    }

    #[test]
    fn unlink_removes_the_name_but_keeps_existing_mappings() {
        let name = Name::new("unlink");
        let shm = create_shared_memory_exclusive(4096, &name.0).unwrap();
        unlink_shared_memory(&name.0).unwrap();

        let err = attach_shared_memory(&name.0, 4096).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        let err = unlink_shared_memory(&name.0).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        // SAFETY: unlinking removes the name only; the 4096-byte mapping stays valid.
        unsafe {
            shm.as_ptr().write_volatile(1);
            assert_eq!(shm.as_ptr().read_volatile(), 1);
        }
        create_shared_memory_exclusive(4096, &name.0).unwrap();
    }

    #[test]
    fn names_that_could_escape_the_namespace_are_rejected() {
        for bad in ["", ".", "..", "a/b", "../x", "a\0b"] {
            let err = create_shared_memory_exclusive(4096, bad).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput, "create {bad:?}");
            let err = unlink_shared_memory(bad).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput, "unlink {bad:?}");
        }
    }
}

/// Needs a `/dev/shm` smaller than 1 GiB, so CI runs it in a container:
/// `cargo test --test shared_memory -- --ignored`
#[cfg(target_os = "linux")]
mod full_dev_shm {
    use dmxp_mpmc::Core::SharedMemory::{create_shared_memory, create_shared_memory_exclusive};
    use dmxp_mpmc::DmxpError;

    #[test]
    #[ignore = "needs a small /dev/shm"]
    fn create_fails_instead_of_raising_sigbus_later() {
        let name = format!("full_{}", std::process::id());
        let path = format!("/dev/shm/{name}");
        for create in [
            create_shared_memory_exclusive as fn(usize, &str) -> _,
            |size, name| create_shared_memory(size, Some(name)),
        ] {
            let err = create(1 << 30, &name).unwrap_err();
            assert_eq!(
                DmxpError::from_io(&err),
                Some(&DmxpError::OutOfSharedMemory)
            );
            assert!(!std::path::Path::new(&path).exists(), "nothing left behind");
        }
    }
}

/// See `full_dev_shm`, which this belongs to by name.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "needs a small /dev/shm"]
fn full_dev_shm_is_reported_when_opening_a_region() {
    use dmxp_mpmc::Core::region::Region;
    use dmxp_mpmc::DmxpError;

    let name = format!("full_{}", std::process::id());
    let err = Region::open(&name, 1 << 30).err().unwrap();
    assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::OutOfSharedMemory));
    // Nothing was left behind, so there is nothing to attach to either.
    let err = Region::attach(&name).err().unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn huge_page_hint_is_optional_and_leaves_the_memory_usable() {
    use dmxp_mpmc::Core::SharedMemory::{advise_huge_pages, create_shared_memory};

    let shm = create_shared_memory(4 << 20, None).unwrap();
    let result = advise_huge_pages(shm.as_ref());
    if cfg!(target_os = "linux") {
        // EINVAL means the kernel was built without transparent huge pages.
        if let Err(e) = result {
            assert_eq!(e.raw_os_error(), Some(libc::EINVAL));
        }
    } else {
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::Unsupported);
    }
    // SAFETY: the mapping is 4 MiB.
    unsafe {
        shm.as_ptr().write_volatile(9);
        assert_eq!(shm.as_ptr().read_volatile(), 9);
    }
}
