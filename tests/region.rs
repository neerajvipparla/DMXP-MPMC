//! Safe startup: opening, attaching, resetting and leaving regions, across processes.

mod common;

use common::{TestChild, TestRegion, MB};
use dmxp::Core::alloc::SharedMemoryAllocator;
use dmxp::Core::region::{ChannelStatus, Liveness, Region, Role};
use dmxp::Core::SharedMemory::{attach_shared_memory, create_shared_memory};
use dmxp::DmxpError;
use dmxp::MPMC::Buffer::layout::{
    ChannelEntry, GlobalHeader, LAYOUT_VERSION, MAGIC_NUMBER, MAX_PROCESSES,
};
use dmxp::MPMC::ChannelBuilder;
use serial_test::serial;
use std::collections::HashSet;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

fn dmxp_error(err: &io::Error) -> &DmxpError {
    DmxpError::from_io(err).unwrap_or_else(|| panic!("not a DmxpError: {err}"))
}

fn is_busy<T>(result: io::Result<T>) -> bool {
    result.is_err_and(|err| matches!(DmxpError::from_io(&err), Some(DmxpError::Busy(_))))
}

fn liveness_of(region: &Region, pid: u32) -> Option<Liveness> {
    region
        .processes()
        .into_iter()
        .find(|process| process.pid == pid)
        .map(|process| process.liveness)
}

fn open(region: &TestRegion) -> SharedMemoryAllocator {
    SharedMemoryAllocator::from_region(Region::open(&region.0, MB).unwrap())
}

/// Builder for channel 0 in a small region.
fn builder(region: &TestRegion) -> ChannelBuilder {
    channel(region, 0)
}

fn channel(region: &TestRegion, id: u32) -> ChannelBuilder {
    ChannelBuilder::new(id)
        .region(&region.0)
        .region_size(MB)
        .capacity(16)
}

/// The system-wide name of a region's shared-memory object.
fn object_name(region: &TestRegion) -> std::ffi::CString {
    let prefix = if cfg!(target_os = "macos") { "/dmxp_" } else { "/" };
    std::ffi::CString::new(format!("{prefix}{}", region.names().shm_name())).unwrap()
}

/// Create an empty shared-memory object with these permissions.
fn create_empty_object(name: &std::ffi::CStr, mode: libc::c_uint) {
    // SAFETY: `name` is a valid C string, and the descriptor is closed once.
    unsafe {
        let flags = libc::O_CREAT | libc::O_EXCL | libc::O_RDWR;
        let fd = libc::shm_open(name.as_ptr(), flags, mode);
        assert!(fd >= 0, "{}", io::Error::last_os_error());
        libc::close(fd);
    }
}

// ── Opening ──────────────────────────────────────────────────────────────────

/// `DMXP_TEST_ROUNDS` sets how often to try.
#[test]
#[serial]
fn sixteen_processes_opening_at_once_get_one_region() {
    let rounds = std::env::var("DMXP_TEST_ROUNDS").map_or(200, |n| n.parse().unwrap());
    for round in 0..rounds {
        let region = TestRegion::new("race");
        let mut children: Vec<_> = (0..16).map(|_| TestChild::spawn()).collect();
        for child in &mut children {
            assert_eq!(child.answer(), "ready");
        }
        // They all wait for a command, so this starts them within microseconds.
        for child in &mut children {
            child.send(&format!("open {} {MB}", region.0));
        }
        let answers: Vec<String> = children.iter_mut().map(TestChild::answer).collect();
        let ids: HashSet<_> = answers.iter().map(|a| a.split(' ').next().unwrap()).collect();
        assert_eq!(ids.len(), 1, "round {round}: {answers:?}");
        let created = answers.iter().filter(|a| a.ends_with("true")).count();
        assert_eq!(created, 1, "round {round}: {answers:?}");

        let mine = Region::attach(&region.0).unwrap();
        let processes = mine.processes();
        assert_eq!(processes.len(), 17, "round {round}");
        assert!(processes.iter().all(|p| p.liveness == Liveness::Alive));
    }
}

#[test]
#[serial]
fn threads_of_one_process_share_one_region_object() {
    let region = TestRegion::new("threads");
    let barrier = Arc::new(Barrier::new(8));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let (barrier, name) = (Arc::clone(&barrier), region.0.clone());
            std::thread::spawn(move || {
                barrier.wait();
                Region::open(&name, MB).unwrap()
            })
        })
        .collect();
    let regions: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(regions.iter().all(|r| Arc::ptr_eq(r, &regions[0])));
    assert_eq!(regions[0].processes().len(), 1);
}

#[test]
#[serial]
fn attaching_never_creates() {
    let region = TestRegion::new("attach");
    let err = Region::attach(&region.0).err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    let missing = DmxpError::RegionNotFound(region.0.clone());
    assert_eq!(DmxpError::from_io(&err), Some(&missing));
    let err = attach_shared_memory(&region.names().shm_name(), 0).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
}

#[test]
#[serial]
fn a_region_we_may_not_open_is_an_error_and_is_not_replaced() {
    // SAFETY: no preconditions.
    if unsafe { libc::geteuid() } == 0 {
        return; // Root may open anything.
    }
    let region = TestRegion::new("mode0");
    let name = object_name(&region);
    create_empty_object(&name, 0);
    for result in [Region::open(&region.0, MB), Region::attach(&region.0)] {
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::PermissionDenied);
    }
    // Still the same object: a replacement would be ours to open.
    let err = attach_shared_memory(&region.names().shm_name(), 0).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
}

#[test]
#[serial]
fn a_different_size_never_destroys_data() {
    let region = TestRegion::new("size");
    let mut producer = TestChild::spawn();
    producer.answer();
    let created = producer.ok(&format!("open {} {MB}", region.0));
    producer.ok("producer 0 16");
    producer.ok("send 7 100");

    for size in [0, 1, 64 * MB, usize::MAX] {
        let opened = Region::open(&region.0, size).unwrap();
        assert_eq!(created, format!("{} true", opened.id()));
        assert_eq!(opened.size(), MB);
        assert!(!opened.was_created());
    }
    let consumer = builder(&region).region_size(64 * MB).consumer().unwrap();
    assert_eq!(consumer.try_receive().unwrap(), Some(vec![7; 100]));
}

#[test]
#[serial]
fn an_impossible_size_is_an_error() {
    let region = TestRegion::new("badsize");
    for size in [0, 1000, usize::MAX] {
        let err = Region::open(&region.0, size).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{size}: {err}");
    }
    Region::open(&region.0, MB).unwrap();
}

#[test]
#[serial]
fn other_versions_are_refused_and_left_alone() {
    let region = TestRegion::new("v1");
    let shm = create_shared_memory(MB, Some(&region.names().shm_name())).unwrap();
    let header = shm.as_ptr() as *mut GlobalHeader;
    // SAFETY, here and below: the mapping is larger than the header and stays alive.
    unsafe {
        (*header).magic = MAGIC_NUMBER;
        (*header).version = 1;
        (*header).channel_count = 3;
    }
    for result in [Region::open(&region.0, MB), Region::attach(&region.0)] {
        let err = result.err().unwrap();
        let expected = DmxpError::IncompatibleVersion { found: 1, expected: LAYOUT_VERSION };
        assert_eq!(dmxp_error(&err), &expected);
    }
    unsafe {
        assert_eq!((*header).version, 1);
        assert_eq!((*header).channel_count, 3);
        // Something that isn't a DMXP region at all.
        (*header).magic = 0x1234;
    }
    let err = Region::open(&region.0, MB).err().unwrap();
    assert!(matches!(dmxp_error(&err), DmxpError::IncompatibleVersion { .. }));

    Region::reset(&region.0, false).unwrap();
    assert!(Region::open(&region.0, MB).unwrap().was_created());
}

#[test]
#[serial]
fn truncated_store_control_is_refused_before_attachment() {
    let region = TestRegion::new("shortctrl");
    let id = Region::open(&region.0, MB).unwrap().id();
    let namespace = region.names().store_namespace();
    dmxp::Core::sfu::remove_store(&namespace).unwrap();
    let control = std::ffi::CString::new(format!("/{namespace}_ctrl")).unwrap();
    create_empty_object(&control, 0o600);

    // Probe in a child first so a regression that raises SIGBUS fails this test alone.
    let mut child = TestChild::spawn();
    child.answer();
    let response = child.ask(&format!("open {} {MB}", region.0));
    assert!(response.starts_with("error StoreUnusable"), "{response}");
    child.exit();
    assert_eq!(Region::attach(&region.0).err().unwrap().kind(), io::ErrorKind::InvalidData);
    let shm = attach_shared_memory(&region.names().shm_name(), 0).unwrap();
    // SAFETY: the complete region header is still mapped.
    assert_eq!(unsafe { (*shm.as_ptr().cast::<GlobalHeader>()).region_id }, id);
}

#[test]
#[serial]
fn damaged_ready_magic_preserves_the_region_and_store() {
    let region = TestRegion::new("badmagic");
    let payload = vec![42; 5000];
    builder(&region).producer().unwrap().send(&payload).unwrap();
    let shm = attach_shared_memory(&region.names().shm_name(), 0).unwrap();
    let header = shm.as_ptr() as *mut GlobalHeader;
    // SAFETY: the producer has closed and the entire header stays mapped.
    let id = unsafe { (*header).region_id };
    unsafe { (*header).magic = 0 };
    for result in [Region::open(&region.0, MB), Region::attach(&region.0)] {
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::InvalidData);
    }
    assert_eq!(unsafe { (*header).magic }, 0);
    unsafe { (*header).magic = MAGIC_NUMBER };
    assert_eq!(Region::attach(&region.0).unwrap().id(), id);
    let reader = builder(&region).consumer().unwrap();
    assert_eq!(reader.try_receive().unwrap(), Some(payload));
}

#[test]
#[serial]
fn a_corrupt_header_is_an_error() {
    let region = TestRegion::new("header");
    drop(open(&region));
    let shm = attach_shared_memory(&region.names().shm_name(), 0).unwrap();
    let header = shm.as_ptr() as *mut GlobalHeader;
    // SAFETY, here and below: the mapping is larger than the header and stays alive.
    unsafe { (*header).region_size = u64::MAX };
    let err = Region::attach(&region.0).err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    assert_eq!(unsafe { (*header).region_size }, u64::MAX);
    // Without a usable process table, only force can say that nobody uses it.
    assert!(Region::reset(&region.0, false).is_err());
    Region::reset(&region.0, true).unwrap();
}

// ── Crashes during creation ──────────────────────────────────────────────────

/// Failpoints exist only in builds with debug assertions.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_creator_killed_at_any_step_doesnt_block_the_next_process() {
    let steps = [
        // (failpoint, is the region finished by then?)
        ("region.locked", false),
        ("region.sized", false),
        ("region.header", false),
        ("region.store", false),
        ("region.ready", true),
        ("process.filled", true),
        ("process.registered", true),
    ];
    for (step, finished) in steps {
        let region = TestRegion::new("crash");
        let mut creator = TestChild::spawn_with(&[("DMXP_FAILPOINT", step)]);
        creator.answer();
        creator.send(&format!("open {} {MB}", region.0));
        assert_eq!(creator.killed_by(), Some(libc::SIGKILL), "{step}");

        let opened = Region::open(&region.0, MB).unwrap_or_else(|err| panic!("{step}: {err}"));
        assert_eq!(opened.was_created(), !finished, "{step}");
        assert_eq!(opened.processes().len(), 1, "{step}");

        // Large and small messages work, so both the region and its store are usable.
        let producer = builder(&region).producer().unwrap();
        let consumer = builder(&region).consumer().unwrap();
        for size in [10, 100_000] {
            producer.send(vec![1; size]).unwrap();
            assert_eq!(consumer.try_receive().unwrap(), Some(vec![1; size]), "{step}");
        }
    }
}

#[test]
#[serial]
fn an_object_that_was_never_sized_is_replaced() {
    let region = TestRegion::new("unsized");
    // What a creator leaves if it dies between `shm_open` and `ftruncate`.
    create_empty_object(&object_name(&region), 0o600);
    let control = format!("/{}_ctrl", region.names().store_namespace());
    create_empty_object(&std::ffi::CString::new(control).unwrap(), 0o600);

    let err = Region::attach(&region.0).err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    assert!(Region::open(&region.0, MB).unwrap().was_created());
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_channel_creator_killed_at_any_step_leaves_no_trace() {
    for (step, exists) in [
        ("channel.initialising", false),
        ("channel.filled", false),
        ("channel.active", true),
    ] {
        let region = TestRegion::new("chcrash");
        let allocator = open(&region);
        let other = channel(&region, 1).producer().unwrap();
        other.send(b"keep me").unwrap();

        let mut creator = TestChild::spawn_with(&[("DMXP_FAILPOINT", step)]);
        creator.answer();
        creator.ok(&format!("open {} {MB}", region.0));
        creator.send("producer 2 32");
        assert_eq!(creator.killed_by(), Some(libc::SIGKILL), "{step}");

        assert_eq!(allocator.get_channel(2).is_some(), exists, "{step}");
        assert_eq!(allocator.channel_count(), 1 + exists as u32, "{step}");

        let producer = channel(&region, 2).producer().unwrap();
        let consumer = channel(&region, 2).consumer().unwrap();
        producer.send(b"new").unwrap();
        assert_eq!(consumer.try_receive().unwrap().unwrap(), b"new", "{step}");
        assert_eq!(allocator.channel_count(), 2, "{step}");
        // SAFETY: the header stays mapped while `allocator` lives.
        assert_eq!(unsafe { (*allocator.header_ptr()).channel_count }, 2, "{step}");
        let consumer = channel(&region, 1).consumer().unwrap();
        assert_eq!(consumer.try_receive().unwrap().unwrap(), b"keep me", "{step}");
    }
}

// ── Lifetime of data ─────────────────────────────────────────────────────────

#[test]
#[serial]
fn unread_messages_survive_every_process_exiting() {
    for kill in [false, true] {
        let region = TestRegion::new("survive");
        let mut producer = TestChild::with_region(&region, MB);
        producer.ok("producer 0 16");
        producer.ok("send 1 50");
        producer.ok("send 2 200000");
        if kill {
            producer.kill();
        } else {
            producer.exit();
        }

        let mut consumer = TestChild::spawn();
        consumer.answer();
        assert!(consumer.ok(&format!("open {} {MB}", region.0)).ends_with("false"));
        consumer.ok("consumer 0");
        assert_eq!(consumer.ok("receive"), "1 50");
        assert_eq!(consumer.ok("receive"), "2 200000");
    }
}

#[test]
#[serial]
fn reset_refuses_while_anyone_is_attached() {
    let region = TestRegion::new("reset");
    let child = TestChild::with_region(&region, MB);
    assert!(is_busy(Region::reset(&region.0, false)));

    let mine = Region::attach(&region.0).unwrap();
    child.exit();
    assert!(is_busy(Region::reset(&region.0, false)), "our own handle counts");
    let old_id = mine.id();
    drop(mine);
    Region::reset(&region.0, false).unwrap();
    Region::reset(&region.0, false).unwrap(); // Nothing there is fine.

    let new = Region::open(&region.0, MB).unwrap();
    assert!(new.was_created());
    assert_ne!(new.id(), old_id);
}

#[test]
#[serial]
fn a_forced_reset_tells_old_handles() {
    let region = TestRegion::new("force");
    let old = Region::open(&region.0, MB).unwrap();
    let producer = builder(&region).producer().unwrap();
    let consumer = builder(&region).consumer().unwrap();
    producer.send(b"old").unwrap();
    Region::reset(&region.0, true).unwrap();
    assert_eq!(old.check_usable().unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert!(old.lock_admin().is_err());
    assert!(old.begin_operation().is_err());

    let new = Region::open(&region.0, MB).unwrap();
    assert!(!Arc::ptr_eq(&old, &new));
    new.check_usable().unwrap();
    let fresh = builder(&region).producer().unwrap();
    let reader = builder(&region).consumer().unwrap();
    for error in [
        producer.send(b"lost").unwrap_err(),
        producer.send_batch(&[b"lost"]).unwrap_err(),
        producer.send_batch(&[]).unwrap_err(),
        consumer.try_receive().unwrap_err(),
        consumer.try_receive_with_meta().unwrap_err(),
        consumer.peek().unwrap_err(),
    ] {
        assert_eq!(dmxp_error(&error), &DmxpError::RegionReset);
    }
    fresh.send(b"new").unwrap();
    assert_eq!(reader.try_receive().unwrap().unwrap(), b"new");
    assert_eq!(reader.try_receive().unwrap(), None);
    drop((producer, consumer));
    drop(old);
    assert_eq!(new.processes().len(), 1);
}

#[test]
#[serial]
fn reset_rejects_even_a_pending_ffi_message() {
    use dmxp::ffi::*;
    use std::ptr;

    let region = TestRegion::new("pending");
    let producer = builder(&region).producer().unwrap();
    producer.send(b"pending").unwrap();
    let name = std::ffi::CString::new(region.0.as_str()).unwrap();
    let options = DmxpOptions {
        size: size_of::<DmxpOptions>(),
        region: name.as_ptr(),
        capacity: 0,
        disconnect_after_ms: 0,
    };
    // SAFETY: the strings and the options are valid.
    let consumer = unsafe { dmxp_consumer_open(c"0".as_ptr(), &options) };
    assert!(!consumer.is_null());
    let mut buf = [0; 16];
    let mut len = 1;
    // SAFETY: the handle stays live and the buffer fits each requested length.
    unsafe {
        assert_eq!(dmxp_consumer_receive(consumer, false, buf.as_mut_ptr(), &mut len), -2);
        assert_eq!(len, 7);
        Region::reset(&region.0, true).unwrap();
        assert_eq!(dmxp_consumer_peek(consumer, buf.as_mut_ptr(), &mut len, ptr::null_mut()), -6);
        assert_eq!(dmxp_consumer_receive(consumer, false, buf.as_mut_ptr(), &mut len), -6);
        dmxp_consumer_free(consumer);
    }
}

#[test]
#[serial]
fn forced_reset_wakes_blocked_receivers_and_peekers() {
    let region = TestRegion::new("blocked");
    let allocator = open(&region);
    let producer = builder(&region).producer().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let mut workers = Vec::new();
    for mode in 0..3 {
        let consumer = builder(&region).consumer().unwrap();
        let tx = tx.clone();
        workers.push(std::thread::spawn(move || {
            let result = match mode {
                0 => consumer.receive().map(drop),
                1 => consumer.receive_timeout(Duration::MAX).map(drop),
                _ => consumer.peek_timeout(Duration::MAX).map(drop),
            };
            tx.send(result).unwrap();
        }));
    }
    // SAFETY: the producer pins this entry and the allocator keeps it mapped.
    let entry = unsafe { &(*allocator.header_ptr()).channels[0] };
    let deadline = Instant::now() + Duration::from_secs(5);
    while entry.waiters.load(Ordering::Acquire) < 3 {
        assert!(Instant::now() < deadline, "receivers did not start waiting");
        std::thread::yield_now();
    }
    let before = entry.signal.load(Ordering::Acquire);
    Region::reset(&region.0, true).unwrap();
    assert_ne!(entry.signal.load(Ordering::Acquire), before);
    for worker in workers {
        let err = rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap_err();
        assert_eq!(dmxp_error(&err), &DmxpError::RegionReset);
        worker.join().unwrap();
    }
    drop(producer);
}

#[test]
#[serial]
fn regions_are_isolated() {
    let (a, b) = (TestRegion::new("iso_a"), TestRegion::new("iso_b"));
    let (send_a, send_b) = (
        builder(&a).producer().unwrap(),
        builder(&b).producer().unwrap(),
    );
    let (recv_a, recv_b) = (
        builder(&a).consumer().unwrap(),
        builder(&b).consumer().unwrap(),
    );
    send_a.send(vec![1; 5000]).unwrap();
    assert_eq!(recv_b.try_receive().unwrap(), None);
    send_b.send(vec![2; 5000]).unwrap();
    assert_eq!(recv_a.try_receive().unwrap(), Some(vec![1; 5000]));
    assert_eq!(recv_b.try_receive().unwrap(), Some(vec![2; 5000]));

    drop((send_a, recv_a));
    Region::reset(&a.0, false).unwrap();
    send_b.send(vec![3; 5000]).unwrap();
    assert_eq!(recv_b.try_receive().unwrap(), Some(vec![3; 5000]));
}

#[test]
#[serial]
fn test_setup_preserves_an_externally_selected_region() {
    let application = TestRegion::new("external");
    let producer = builder(&application).producer().unwrap();
    producer.send(b"keep").unwrap();
    std::env::set_var("DMXP_REGION", &application.0);
    {
        let private = common::isolated_default_region();
        let allocator = SharedMemoryAllocator::new(MB).unwrap();
        assert_eq!(allocator.region().name(), private.0);
        assert_ne!(private.0, application.0);
    }
    std::env::remove_var("DMXP_REGION");
    let reader = builder(&application).consumer().unwrap();
    assert_eq!(reader.try_receive().unwrap().unwrap(), b"keep");
}

#[test]
#[serial]
fn the_environment_names_the_region() {
    let region = TestRegion::new("env");
    // Serialised with every other test that opens a region, so nobody else reads it now.
    std::env::set_var("DMXP_REGION", &region.0);
    let allocator = SharedMemoryAllocator::new(MB);
    let producer = ChannelBuilder::new(0).capacity(16).producer();
    std::env::remove_var("DMXP_REGION");
    let allocator = allocator.unwrap();
    assert_eq!(allocator.region().name(), region.0);
    producer.unwrap();
    assert!(allocator.get_channel(0).is_some());
}

// ── Channels ─────────────────────────────────────────────────────────────────

#[test]
#[serial]
fn remove_channel_is_busy_while_a_live_process_has_it_open() {
    let region = TestRegion::new("remove");
    let allocator = open(&region);
    let mut child = TestChild::with_region(&region, MB);
    child.ok("producer 3 16");
    assert!(is_busy(allocator.remove_channel(3)));
    child.ok("close");
    allocator.remove_channel(3).unwrap();
    assert!(allocator.get_channel(3).is_none());

    // A consumer counts too, but a killed process doesn't.
    child.ok(&format!("open {} {MB}", region.0));
    allocator.create_channel(16, Some(3)).unwrap();
    child.ok("consumer 3");
    assert!(is_busy(allocator.remove_channel(3)));
    child.kill();
    allocator.remove_channel(3).unwrap();
}

#[test]
#[serial]
fn remove_channel_is_busy_while_this_process_has_it_open() {
    let region = TestRegion::new("removeown");
    let allocator = open(&region);
    let first = builder(&region).producer().unwrap();
    let second = builder(&region).producer().unwrap();
    let clone = second.clone();
    let consumer = builder(&region).consumer().unwrap();

    let me = || allocator.region().processes().remove(0);
    assert_eq!((me().producing, me().consuming), (vec![0], vec![0]));
    drop((first, second));
    assert_eq!(me().producing, vec![0], "a clone is still open");
    assert!(is_busy(allocator.remove_channel(0)));
    drop(clone);
    assert!(me().producing.is_empty());
    assert!(is_busy(allocator.remove_channel(0)), "the consumer is still open");
    drop(consumer);
    allocator.remove_channel(0).unwrap();
}

#[test]
#[serial]
fn a_list_of_channels_doesnt_keep_them_open() {
    let region = TestRegion::new("list");
    let allocator = open(&region);
    let producer = channel(&region, 3).producer().unwrap();
    let consumer = channel(&region, 3).consumer().unwrap();
    for _ in 0..2 {
        producer.send(b"x").unwrap();
    }
    consumer.try_receive().unwrap().unwrap();
    drop((producer, consumer));

    let list = allocator.list_channels().unwrap();
    let expected = ChannelStatus { id: 3, name: None, capacity: 16, head: 1, tail: 2, in_old_ring: 0 };
    assert_eq!(list, [expected]);
    let me = allocator.region().processes().remove(0);
    assert!(me.producing.is_empty() && me.consuming.is_empty());
    allocator.remove_channel(3).unwrap();
    assert_eq!(allocator.list_channels().unwrap(), []);
}

#[test]
#[serial]
fn channel_mutations_reject_another_regions_guard() {
    let a = TestRegion::new("guarda");
    let b = TestRegion::new("guardb");
    let (a, b) = (open(&a), open(&b));
    b.create_channel(16, Some(0)).unwrap();
    let mut wrong = a.region().lock_admin().unwrap();
    let target = b.region();
    for error in [
        target.create_channel(&mut wrong, 16, None).unwrap_err(),
        target.open_channel(&mut wrong, 0, Role::Consumer).err().unwrap(),
        target.remove_channel_locked(&mut wrong, 0).unwrap_err(),
    ] {
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
    assert_eq!(b.channel_count(), 1);
    b.remove_channel(0).unwrap();
}

#[test]
#[serial]
fn detached_rings_keep_the_mapping_and_channel_open() {
    let region = TestRegion::new("rings");
    open(&region).create_channel(16, Some(0)).unwrap();
    for via_partition in [false, true] {
        let allocator = open(&region);
        let weak = Arc::downgrade(allocator.region());
        let ring = if via_partition {
            allocator.open_channel(0, None, Role::Producer).unwrap().buffer.clone()
        } else {
            allocator.region().view_channel(0).unwrap().unwrap()
        };
        drop(allocator);
        let allocator = SharedMemoryAllocator::from_region(weak.upgrade().unwrap());
        assert!(is_busy(allocator.remove_channel(0)));
        assert_eq!(ring.head(), 0);
        drop((ring, allocator));
        assert!(weak.upgrade().is_none());
    }
    open(&region).remove_channel(0).unwrap();
}

#[test]
#[serial]
fn removal_acknowledges_only_unread_overflow_payloads() {
    let region = TestRegion::new("discard");
    let allocator = open(&region);
    let removed = builder(&region).producer().unwrap();
    let reader = builder(&region).consumer().unwrap();
    let kept = channel(&region, 1).producer().unwrap();
    let other = channel(&region, 1).consumer().unwrap();

    // A consumed entry, an unread one and an entry for another channel
    // share the first chunk. Advance this thread's writer to the next chunk.
    removed.send([1; 2048]).unwrap();
    assert_eq!(reader.try_receive().unwrap().unwrap(), vec![1; 2048]);
    kept.send([2; 2048]).unwrap();
    let blob = vec![3; 17 * MB];
    removed.send(&blob).unwrap();
    removed.send(b"inline").unwrap();
    removed.send(&blob).unwrap();
    let sweep = store_of(&region);
    assert!(is_busy(allocator.remove_channel(0)));
    drop((removed, reader));
    allocator.remove_channel(0).unwrap();
    assert_eq!(sweep.cleanup_shared(), 0, "channel 1 still owns a payload");
    assert_eq!(other.try_receive().unwrap().unwrap(), vec![2; 2048]);
    assert_eq!(sweep.cleanup_shared(), 1, "the first chunk is fully acknowledged");
}

/// Attach to the large-message store of `region`, to free chunks that are done with.
fn store_of(region: &TestRegion) -> Arc<sfb::PinnedBlobStore> {
    dmxp::Core::sfu::BlobStoreBuilder::new()
        .with_shared_attach(&region.names().store_namespace(), 32 * MB)
        .with_decay_timeout(0)
        .with_ttl(u64::MAX)
        .with_cleanup_interval(None)
        .build()
        .unwrap()
}

/// Move this thread's writes on to the store's next chunk, so the first can be freed.
/// Its part of the first chunk is acknowledged.
fn fill_first_chunk(region: &TestRegion) {
    let producer = channel(region, 9).producer().unwrap();
    let consumer = channel(region, 9).consumer().unwrap();
    for _ in 0..2 {
        producer.send(vec![9; 17 * MB]).unwrap();
        consumer.try_receive().unwrap().unwrap();
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_removal_killed_halfway_never_acknowledges_twice() {
    let region = TestRegion::new("halfway");
    let allocator = open(&region);
    let removed = builder(&region).producer().unwrap();
    let kept = channel(&region, 1).producer().unwrap();
    let other = channel(&region, 1).consumer().unwrap();
    removed.send([1; 2048]).unwrap();
    kept.send([2; 2048]).unwrap();
    drop(removed);
    fill_first_chunk(&region);

    let mut child = TestChild::spawn_with(&[("DMXP_FAILPOINT", "channel.acknowledged")]);
    child.answer();
    child.ok(&format!("open {} {MB}", region.0));
    child.send("remove 0");
    assert_eq!(child.killed_by(), Some(libc::SIGKILL));

    // The channel is gone, so nobody can acknowledge its payload again. That would count
    // for channel 1's payload in the same chunk, and free it.
    let retry = allocator.remove_channel(0);
    let sweep = store_of(&region);
    assert_eq!(sweep.cleanup_shared(), 0, "channel 1 still owns a payload");
    assert_eq!(other.try_receive().unwrap().unwrap(), vec![2; 2048]);
    assert_eq!(retry.unwrap_err().kind(), io::ErrorKind::NotFound);
    assert_eq!(sweep.cleanup_shared(), 1, "the child acknowledged its payload");
}

#[test]
#[serial]
fn removal_ignores_inline_messages_that_look_like_handles() {
    use dmxp::MPMC::Buffer::layout::ChannelEntry;
    use dmxp::MPMC::Buffer::Slot;

    let region = TestRegion::new("lookalike");
    let allocator = open(&region);
    let kept = channel(&region, 1).producer().unwrap();
    let other = channel(&region, 1).consumer().unwrap();
    kept.send([2; 2048]).unwrap();
    // SAFETY: the producer keeps the channel open and `allocator` keeps it mapped. Its
    // first slot is published and nobody has received it.
    let handle: [u8; 24] = unsafe {
        let header = allocator.header_ptr();
        let entry: *const ChannelEntry = std::ptr::addr_of!((*header).channels[1]);
        let slot = header.cast::<u8>().add((*entry).band_offset as usize).cast::<Slot>();
        assert_eq!((*slot).meta.overflow, 1);
        (&(*slot).payload)[..24].try_into().unwrap()
    };
    builder(&region).producer().unwrap().send(handle).unwrap();
    fill_first_chunk(&region);

    allocator.remove_channel(0).unwrap();
    assert_eq!(store_of(&region).cleanup_shared(), 0, "channel 1 still owns the payload");
    assert_eq!(other.try_receive().unwrap().unwrap(), vec![2; 2048]);
}

#[test]
#[serial]
fn waiting_on_a_reset_region_returns_at_once() {
    let region = TestRegion::new("waitreset");
    let allocator = open(&region);
    allocator.create_channel(16, Some(0)).unwrap();
    let ring = allocator.region().view_channel(0).unwrap().unwrap();
    Region::reset(&region.0, true).unwrap();
    let start = Instant::now();
    for _ in 0..20 {
        // Up to 100 ms each if it sleeps.
        ring.wait_for_data(Duration::from_secs(1));
    }
    assert!(start.elapsed() < Duration::from_secs(1), "{:?}", start.elapsed());
}

#[test]
#[serial]
fn a_reused_channel_starts_clean() {
    let region = TestRegion::new("reuse");
    let allocator = open(&region);
    let producer = builder(&region).producer().unwrap();
    for _ in 0..3 {
        producer.send([0xFF; 900]).unwrap();
    }
    drop(producer);
    allocator.remove_channel(0).unwrap();

    let producer = builder(&region).producer().unwrap();
    let consumer = builder(&region).consumer().unwrap();
    assert_eq!(consumer.try_receive().unwrap(), None);
    producer.send(b"hello").unwrap();
    assert_eq!(consumer.try_receive().unwrap().unwrap(), b"hello");
}

#[test]
#[serial]
fn processes_creating_the_same_channel_share_it() {
    let region = TestRegion::new("samech");
    let mut children: Vec<_> = (0..8).map(|_| TestChild::with_region(&region, MB)).collect();
    for child in &mut children {
        child.send("producer 5 64");
    }
    for child in &mut children {
        assert_eq!(child.answer(), "ok");
    }
    for child in &mut children {
        child.ok("send 9 10");
    }
    let consumer = channel(&region, 5).consumer().unwrap();
    for _ in 0..8 {
        assert_eq!(consumer.try_receive().unwrap(), Some(vec![9; 10]));
    }
    assert_eq!(consumer.try_receive().unwrap(), None);
}

#[test]
#[serial]
fn geometry_snapshots_wait_for_channel_reuse() {
    use dmxp::MPMC::Buffer::layout::DATA_OFFSET;
    use dmxp::MPMC::Buffer::Slot;

    let region = TestRegion::new("geometry");
    let allocator = open(&region);
    allocator.create_channel(16, Some(0)).unwrap();
    let core = allocator.region();
    let mut guard = core.lock_admin().unwrap();
    core.remove_channel_locked(&mut guard, 0).unwrap();
    std::thread::scope(|scope| {
        let (started, ready) = std::sync::mpsc::channel();
        let (tx, rx) = std::sync::mpsc::channel();
        let reader = &allocator;
        scope.spawn(move || {
            started.send(()).unwrap();
            tx.send(reader.used_memory()).unwrap();
        });
        ready.recv().unwrap();
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        core.create_channel(&mut guard, 64, Some(0)).unwrap();
        drop(guard);
        assert_eq!(rx.recv().unwrap(), DATA_OFFSET + 64 * std::mem::size_of::<Slot>());
    });
    let channels = allocator.get_channels();
    assert_eq!(channels[0].buffer.capacity(), 64);
}

#[test]
#[serial]
fn impossible_channel_metadata_is_an_error_not_a_crash() {
    let region = TestRegion::new("badch");
    let allocator = open(&region);
    allocator.create_channel(16, Some(0)).unwrap();
    let header = allocator.header_ptr() as *mut GlobalHeader;
    // SAFETY, here and below: the entry stays mapped while `allocator` lives.
    let entry: *mut ChannelEntry = unsafe { std::ptr::addr_of_mut!((*header).channels[0]) };
    let (capacity, offset) = unsafe { ((*entry).capacity, (*entry).band_offset) };
    for (bad_capacity, bad_offset) in [
        (0, offset),
        (1, offset),
        (3, offset),
        (1 << 40, offset),
        (1 << 63, offset),
        (u64::MAX, offset),
        (capacity, 0),
        (capacity, offset + 1),
        (capacity, MB as u64 - 128),
        (capacity, u64::MAX - 127),
    ] {
        unsafe {
            (*entry).capacity = bad_capacity;
            (*entry).band_offset = bad_offset;
        }
        let case = format!("{bad_capacity} {bad_offset}");
        assert!(allocator.get_channel(0).is_none(), "{case}");
        let err = allocator.open_channel(0, None, Role::Consumer).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{case}");
        assert!(allocator.create_channel(16, None).is_err(), "{case}");
        assert_eq!(allocator.available_memory(), 0, "{case}");
    }
}

#[test]
#[serial]
fn bad_channel_requests_are_errors() {
    let region = TestRegion::new("badreq");
    let allocator = open(&region);
    // 1 can't work: a published slot and a free one would look the same.
    for capacity in [0, 1, 3, usize::MAX] {
        let err = allocator.create_channel(capacity, None).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{capacity}");
    }
    // Such a channel used to work, and silently overwrite unread messages.
    let err = builder(&region).capacity(1).producer().err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    let err = allocator.create_channel(1 << 63, None).err().unwrap();
    assert_eq!(dmxp_error(&err), &DmxpError::OutOfSharedMemory);
    assert!(allocator.create_channel(16, Some(256)).is_err());
    assert_eq!(allocator.channel_count(), 0);
}

// ── Processes ────────────────────────────────────────────────────────────────

#[test]
#[serial]
fn entries_of_killed_processes_are_reused() {
    let region = TestRegion::new("entries");
    let mine = Region::open(&region.0, MB).unwrap();
    let mut owners = HashSet::new();
    for _ in 0..5 {
        let mut child = TestChild::with_region(&region, MB);
        child.ok("producer 0 16");
        child.ok("claim 0 0");
        let processes = mine.processes();
        let info = processes.iter().find(|p| p.pid == child.pid()).unwrap();
        assert_eq!(info.liveness, Liveness::Alive);
        assert_eq!(info.producing, vec![0]);
        assert_eq!(info.owner.index(), 1, "the entry is reused");
        assert!(owners.insert(info.owner), "but with a new incarnation");
        assert_eq!(mine.claim_cells().count(), 1, "the old claim cell was freed");

        child.kill();
        assert_eq!(mine.liveness(info.owner), Liveness::Dead);
    }
    assert_eq!(mine.recover().unwrap(), 1);
    assert_eq!(mine.recover().unwrap(), 0);
    assert_eq!(mine.processes().len(), 1);
    assert_eq!(mine.claim_cells().count(), 0);
}

#[test]
#[serial]
fn a_clean_close_frees_the_entry_at_once() {
    let region = TestRegion::new("close");
    let mine = Region::open(&region.0, MB).unwrap();
    let mut child = TestChild::with_region(&region, MB);
    assert_eq!(mine.processes().len(), 2);
    child.ok("close");
    assert_eq!(mine.processes().len(), 1);
}

#[test]
#[serial]
fn a_frozen_process_is_alive() {
    let region = TestRegion::new("frozen");
    let mine = Region::open(&region.0, MB).unwrap();
    let mut child = TestChild::with_region(&region, MB);
    child.signal(libc::SIGSTOP);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(liveness_of(&mine, child.pid()), Some(Liveness::Alive));
    assert_eq!(mine.recover().unwrap(), 0);
    child.signal(libc::SIGCONT);
    child.ok("producer 0 16");
}

#[test]
#[serial]
fn a_process_whose_lease_file_is_gone_is_never_recovered() {
    let region = TestRegion::new("nolease");
    let allocator = open(&region);
    let mine = allocator.region();
    let mut child = TestChild::with_region(&region, MB);
    child.ok("producer 0 16");
    std::fs::remove_file(region.names().lock_dir().unwrap().join("lease.1")).unwrap();
    assert_eq!(liveness_of(mine, child.pid()), Some(Liveness::Unknown));
    child.kill();
    // It is dead now, but nothing proves it.
    assert_eq!(liveness_of(mine, child.pid()), Some(Liveness::Unknown));
    assert_eq!(mine.recover().unwrap(), 0);
    assert!(is_busy(allocator.remove_channel(0)));
}

#[test]
#[serial]
fn a_region_whose_lock_files_were_deleted_is_refused() {
    let region = TestRegion::new("nolocks");
    let mut child = TestChild::with_region(&region, MB);
    std::fs::remove_dir_all(region.names().lock_dir().unwrap()).unwrap();
    let err = Region::attach(&region.0).err().unwrap();
    assert!(err.to_string().contains("deleted or replaced"), "{err}");
    assert!(is_busy(Region::reset(&region.0, false)));
    child.kill();
    Region::reset(&region.0, true).unwrap();
}

#[test]
#[serial]
fn a_full_process_table_is_an_error_until_someone_dies() {
    let region = TestRegion::new("full");
    let mut children: Vec<_> = (0..MAX_PROCESSES)
        .map(|_| TestChild::with_region(&region, MB))
        .collect();
    let err = Region::attach(&region.0).err().unwrap();
    assert!(matches!(dmxp_error(&err), DmxpError::TableFull(_)), "{err}");
    children[77].kill();
    let mine = Region::attach(&region.0).unwrap();
    assert_eq!(mine.owner().index(), 77);
}

#[test]
#[serial]
fn a_forked_child_cant_use_or_hide_its_parent() {
    let region = TestRegion::new("fork");
    let mine = Region::open(&region.0, MB).unwrap();
    let mut parent = TestChild::with_region(&region, MB);
    parent.ok("producer 0 16");

    parent.ok("consumer 0");
    parent.ok("send 7 1");
    let answer = parent.ok("fork");
    let (pid, report) = answer.split_once(' ').unwrap();
    let forked: i32 = pid.parse().unwrap();
    assert_eq!(report, format!("{}own:true", "UsedAfterFork ".repeat(8)));
    assert_eq!(parent.ok("receive"), "7 1");
    assert_eq!(parent.ok("receive"), "empty");

    // The parent is unaffected by what its child closed.
    assert_eq!(liveness_of(&mine, parent.pid()), Some(Liveness::Alive));
    parent.ok("send 4 10");

    parent.kill();
    // SAFETY: signal 0 only checks that the process exists.
    assert_eq!(unsafe { libc::kill(forked, 0) }, 0, "the forked child still runs");
    assert_eq!(liveness_of(&mine, parent.pid()), Some(Liveness::Dead));
    // SAFETY: the test just created this process.
    unsafe { libc::kill(forked, libc::SIGKILL) };
}

// ── Maintenance thread ───────────────────────────────────────────────────────

#[test]
#[serial]
fn maintenance_runs_until_the_region_is_closed() {
    let region = TestRegion::new("maint");
    let mine = Region::open(&region.0, MB).unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&runs);
    mine.add_maintenance_task(move |core| {
        assert!(core.check_usable().is_ok());
        counter.fetch_add(1, Ordering::SeqCst);
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while runs.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < deadline, "the task never ran");
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(mine);
    // Closing waits for the thread, which owned the task.
    assert_eq!(Arc::strong_count(&runs), 1);
}

/// Whether the calling thread leaves these signals to other threads.
fn blocks(signals: &[libc::c_int]) -> Vec<bool> {
    // SAFETY: a zeroed `sigset_t` is valid, and with no new mask the call only fills it in.
    unsafe {
        let mut mask: libc::sigset_t = std::mem::zeroed();
        assert_eq!(libc::pthread_sigmask(libc::SIG_BLOCK, std::ptr::null(), &mut mask), 0);
        signals.iter().map(|&signal| libc::sigismember(&mask, signal) == 1).collect()
    }
}

/// Ctrl-C is for the program's threads: if ours takes it, the main thread doesn't wake.
#[test]
#[serial]
fn the_maintenance_thread_takes_no_signals() {
    const SIGNALS: [libc::c_int; 4] = [libc::SIGINT, libc::SIGTERM, libc::SIGUSR1, libc::SIGSEGV];
    let before = blocks(&SIGNALS);
    let region = TestRegion::new("signals");
    let mine = Region::open(&region.0, MB).unwrap();
    assert_eq!(blocks(&SIGNALS), before, "opening changed the caller's signals");

    let (send, receive) = std::sync::mpsc::channel();
    mine.add_maintenance_task(move |_| drop(send.send(blocks(&SIGNALS))));
    // A crash in our thread still has to reach the program's handler.
    let expected = [true, true, true, false];
    assert_eq!(receive.recv_timeout(Duration::from_secs(10)).unwrap(), expected);
}

#[test]
#[serial]
fn the_environment_sets_the_size_of_new_regions() {
    let create = |region: &TestRegion, size: &str, explicit: Option<usize>| {
        // Serialised with every other test that opens a region, so nobody else reads it now.
        std::env::set_var("DMXP_REGION_SIZE", size);
        let builder = ChannelBuilder::new(0).region(&region.0).capacity(16);
        let producer = match explicit {
            Some(size) => builder.region_size(size),
            None => builder,
        }
        .producer();
        std::env::remove_var("DMXP_REGION_SIZE");
        producer.map(|_| Region::attach(&region.0).unwrap().size())
    };
    let region = TestRegion::new("env_size");
    let err = create(&region, "64MB", None).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(err.to_string().contains("DMXP_REGION_SIZE"), "{err}");
    assert_eq!(create(&region, "3M", None).unwrap(), 3 * MB);
    assert_eq!(create(&region, "5M", None).unwrap(), 3 * MB, "it exists already");
    let region = TestRegion::new("code_size");
    assert_eq!(create(&region, "3M", Some(2 * MB)).unwrap(), 2 * MB, "the code decides");
}
