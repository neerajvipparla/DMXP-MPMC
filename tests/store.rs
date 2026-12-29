//! The large-message store of a region: which one a process gets, and who may change it.

mod common;

use common::{TestChild, TestRegion, MB};
use dmxp_mpmc::Core::alloc::SharedMemoryAllocator;
use dmxp_mpmc::Core::region::Region;
use dmxp_mpmc::Core::sfu::{open_store, remove_store, StoreMode};
use dmxp_mpmc::DmxpError;
use dmxp_mpmc::MPMC::ChannelBuilder;
use serial_test::serial;
use std::io;
use std::time::{Duration, Instant};

/// Two of these don't fit in one 32 MB chunk.
const BIG: usize = 17 * MB;

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

fn builder(region: &TestRegion) -> ChannelBuilder {
    ChannelBuilder::new()
        .with_region(&region.0)
        .with_buffer_size(MB)
        .with_capacity(16)
}

fn dmxp_error<T>(result: io::Result<T>) -> DmxpError {
    let err = result.err().expect("should fail");
    DmxpError::from_io(&err).unwrap_or_else(|| panic!("not a DmxpError: {err}")).clone()
}

fn assert_unusable(region: &TestRegion) {
    for result in [Region::attach(&region.0), Region::open(&region.0, MB)] {
        let err = dmxp_error(result);
        assert!(matches!(err, DmxpError::StoreUnusable(_)), "{err:?}");
    }
}

/// A process that missed a forced reset still has the old store open, with a thread that
/// frees chunks. It must not reach the new store, although both have the same namespace.
#[test]
#[serial]
fn a_process_from_before_a_forced_reset_cant_delete_new_messages() {
    let region = TestRegion::new("oldproc");
    let mut old = TestChild::with_region(&region, MB);
    old.ok("producer 0 16");
    old.ok("consumer 0");
    old.ok("keep-store");
    // Fully read chunks, so the old process has something to free.
    for _ in 0..3 {
        old.ok(&format!("send 1 {BIG}"));
        assert_eq!(old.ok("receive"), format!("1 {BIG}"));
    }

    Region::reset(&region.0, true).unwrap();
    let producer = builder(&region).build_producer().unwrap();
    for i in 0..3 {
        producer.send(vec![10 + i; BIG]).unwrap();
    }

    old.ok("use-store");
    assert!(old.ask("receive").starts_with("error RegionReset"));
    assert!(old.ask(&format!("send 1 {BIG}")).starts_with("error RegionReset"));
    old.ok("close");
    old.exit();

    // A process that maps the chunks only now has to find them by name.
    let mut new = TestChild::with_region(&region, MB);
    new.ok("consumer 0");
    for i in 0..3 {
        assert_eq!(new.ask("receive"), format!("{} {BIG}", 10 + i));
    }
    assert_eq!(new.ask("receive"), "empty");
    new.exit();
}

/// Descriptors this process has open, and the bytes of address space it uses.
fn resources() -> (usize, usize) {
    let descriptors = std::fs::read_dir("/dev/fd").unwrap().count();
    (descriptors, mapped_bytes())
}

/// Shared memory only: glibc reserves 64 MB of address space for a new thread's heap.
#[cfg(target_os = "linux")]
fn mapped_bytes() -> usize {
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    let shared = maps.lines().filter(|line| line.contains(" /dev/shm/"));
    shared
        .map(|line| {
            let (start, end) = line.split_once(' ').unwrap().0.split_once('-').unwrap();
            usize::from_str_radix(end, 16).unwrap() - usize::from_str_radix(start, 16).unwrap()
        })
        .sum()
}

#[cfg(not(target_os = "linux"))]
fn mapped_bytes() -> usize {
    memory_stats::memory_stats().unwrap().virtual_mem
}

#[test]
#[serial]
fn creating_and_resetting_regions_leaks_nothing() {
    const ROUNDS: usize = 20;
    let region = TestRegion::new("leak");
    let round = || {
        let producer = builder(&region).build_producer().unwrap();
        let consumer = builder(&region).build_consumer().unwrap();
        producer.send([1; 5000]).unwrap();
        assert_eq!(consumer.receive().unwrap().unwrap(), [1; 5000]);
        drop((producer, consumer));
        Region::reset(&region.0, false).unwrap();
    };
    // The first rounds also set up things that stay, such as thread stacks.
    (0..3).for_each(|_| round());
    std::thread::sleep(Duration::from_millis(500));
    let before = resources();
    (0..ROUNDS).for_each(|_| round());

    // The store's cleanup thread may hold it for one more round.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let after = resources();
        // One chunk per round would be 640 MB.
        if after.0 <= before.0 && after.1 <= before.1 + 64 * MB {
            return;
        }
        assert!(Instant::now() < deadline, "leak: {before:?} -> {after:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
#[serial]
fn a_store_that_doesnt_belong_to_the_region_is_refused() {
    let region = TestRegion::new("pairing");
    let id = Region::open(&region.0, MB).unwrap().id();
    let namespace = region.names().store_namespace();
    let create = |id| open_store(&namespace, StoreMode::Create { max_chunks: 2 }, id);
    assert!(matches!(dmxp_error(create(id)), DmxpError::Busy(_)), "it exists");

    remove_store(&namespace).unwrap();
    assert_unusable(&region);
    drop(create(id ^ 1).unwrap());
    assert_unusable(&region);
    // It was refused, not replaced.
    drop(open_store(&namespace, StoreMode::Attach, id ^ 1).unwrap());

    Region::reset(&region.0, false).unwrap();
    let region = Region::open(&region.0, MB).unwrap();
    assert!(region.was_created());
    region.store().append_shared(b"works").unwrap();
}

/// Change the version of a region's store, and return the previous one.
fn set_store_version(region: &TestRegion, version: u32) -> u32 {
    let name = format!("/{}_ctrl", region.names().store_namespace());
    let name = std::ffi::CString::new(name).unwrap();
    // SAFETY: a new mapping of one page, which the control object has. The version is an
    // aligned u32 at offset 8.
    unsafe {
        let fd = libc::shm_open(name.as_ptr(), libc::O_RDWR, 0);
        assert!(fd >= 0, "{}", io::Error::last_os_error());
        let flags = libc::PROT_READ | libc::PROT_WRITE;
        let map = libc::mmap(std::ptr::null_mut(), 4096, flags, libc::MAP_SHARED, fd, 0);
        assert_ne!(map, libc::MAP_FAILED);
        let field = map.cast::<u32>().add(2);
        let previous = field.read_volatile();
        field.write_volatile(version);
        libc::munmap(map, 4096);
        libc::close(fd);
        previous
    }
}

#[test]
#[serial]
fn an_older_store_is_refused_and_can_be_reset() {
    let region = TestRegion::new("storeold");
    drop(Region::open(&region.0, MB).unwrap());
    set_store_version(&region, 3);
    assert_eq!(dmxp_error(Region::attach(&region.0)), DmxpError::IncompatibleStore);
    Region::reset(&region.0, false).unwrap();
    assert!(Region::open(&region.0, MB).unwrap().was_created());
}

#[test]
#[serial]
fn a_newer_store_is_never_deleted() {
    let region = TestRegion::new("storenew");
    let producer = builder(&region).build_producer().unwrap();
    producer.send([3; 5000]).unwrap();
    drop(producer);
    let ours = set_store_version(&region, 99);

    assert_eq!(dmxp_error(Region::open(&region.0, MB)), DmxpError::IncompatibleStore);
    for force in [false, true] {
        assert_eq!(dmxp_error(Region::reset(&region.0, force)), DmxpError::IncompatibleStore);
    }
    set_store_version(&region, ours);
    let consumer = builder(&region).build_consumer().unwrap();
    assert_eq!(consumer.receive().unwrap().unwrap(), [3; 5000], "nothing was changed");
    drop(consumer);

    // Nor may it be replaced when the region itself is gone.
    set_store_version(&region, 99);
    dmxp_mpmc::Core::SharedMemory::unlink_shared_memory(&region.names().shm_name()).unwrap();
    assert_eq!(dmxp_error(Region::open(&region.0, MB)), DmxpError::IncompatibleStore);
    assert_eq!(Region::attach(&region.0).err().unwrap().kind(), io::ErrorKind::NotFound);
    assert_eq!(set_store_version(&region, ours), 99);
}

#[test]
#[serial]
fn the_store_has_a_limit_and_accepts_messages_again_once_read() {
    let region = TestRegion::new("limit");
    let err = builder(&region).with_max_store_chunks(0).build_producer().err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    let producer = builder(&region).with_max_store_chunks(2).build_producer().unwrap();
    // Only the creator decides.
    let consumer = builder(&region).with_max_store_chunks(9).build_consumer().unwrap();
    let message = vec![5; BIG];
    producer.send(&message).unwrap();
    producer.send(&message).unwrap();
    assert_eq!(dmxp_error(producer.send(&message)), DmxpError::OutOfSharedMemory);
    producer.send(b"small ones still fit").unwrap();

    for _ in 0..2 {
        assert!(consumer.receive().unwrap().unwrap() == message);
    }
    assert_eq!(consumer.receive().unwrap().unwrap(), b"small ones still fit");
    producer.send(&message).unwrap();
    assert!(consumer.receive().unwrap().unwrap() == message);

    let other = TestRegion::new("nolimit");
    let stats = Region::open(&other.0, MB).unwrap().store().shared_stats();
    assert_eq!(stats.max_chunks, Some(32));
}

/// An acknowledgement too many would hide the entry that is still unread, and let its chunk
/// be freed.
#[test]
#[serial]
fn every_path_acknowledges_a_message_exactly_once() {
    let region = TestRegion::new("ackonce");
    let allocator = SharedMemoryAllocator::from_region(Region::open(&region.0, MB).unwrap());
    let kept = builder(&region).with_channel_id(1).build_producer().unwrap();
    kept.send([7; 5000]).unwrap();
    let unread = || allocator.sfu().shared_stats().unacked_entries;
    assert_eq!(unread(), 1);

    let producer = builder(&region).with_capacity(4).build_producer().unwrap();
    let consumer = builder(&region).build_consumer().unwrap();
    let large: &[u8] = &[1; 5000];

    // Peeking doesn't acknowledge; receiving does.
    producer.send(large).unwrap();
    assert!(consumer.peek().unwrap().is_some());
    assert_eq!(unread(), 2);
    consumer.receive().unwrap().unwrap();
    assert_eq!(unread(), 1);

    // Batches that fail early, and a full channel.
    let too_large = vec![1; 33 * MB];
    producer.send_batch(&[large, &too_large]).unwrap_err();
    assert_eq!(unread(), 1);
    producer.send_batch(&[large; 4]).unwrap();
    producer.send(large).unwrap_err();
    producer.send_batch(&[large; 2]).unwrap_err();
    assert_eq!(unread(), 5);

    // Removing a channel with one message read and three unread.
    consumer.receive().unwrap().unwrap();
    drop((producer, consumer));
    allocator.remove_channel(0).unwrap();
    assert_eq!(unread(), 1);
    allocator.remove_channel(0).unwrap_err();
    assert_eq!(unread(), 1);

    let consumer = builder(&region).with_channel_id(1).build_consumer().unwrap();
    assert_eq!(consumer.receive().unwrap().unwrap(), [7; 5000]);
    assert_eq!(unread(), 0);
}
