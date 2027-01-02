//! Channels with names: the same name must always find the same channel, whoever opens it first and
//! whoever dies on the way.

mod common;

use common::{TestChild, TestRegion, MB};
use dmxp::Core::alloc::SharedMemoryAllocator;
use dmxp::Core::region::{ChannelStatus, Region, Role};
use dmxp::DmxpError;
use dmxp::MPMC::Buffer::layout::{ChannelInfo, CHANNEL_INFO_OFFSET, MAX_CHANNELS};
use serial_test::serial;
use std::io;

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

fn open(region: &TestRegion) -> SharedMemoryAllocator {
    SharedMemoryAllocator::from_region(Region::open(&region.0, MB).unwrap())
}

/// The number of the channel with this key, which has at least 2 slots afterwards.
fn number(allocator: &SharedMemoryAllocator, key: &str) -> u32 {
    allocator.open_channel(key, Some(2), Role::Producer).unwrap().id()
}

fn error<T>(result: io::Result<T>) -> DmxpError {
    let err = result.err().expect("should fail");
    DmxpError::from_io(&err).unwrap_or_else(|| panic!("not a DmxpError: {err}")).clone()
}

fn names(allocator: &SharedMemoryAllocator) -> Vec<(u32, Option<String>)> {
    allocator.list_channels().unwrap().into_iter().map(|channel| (channel.id, channel.name)).collect()
}

fn named(id: u32, name: &str) -> (u32, Option<String>) {
    (id, Some(name.into()))
}

/// A channel's entry in the shared table.
fn info(allocator: &SharedMemoryAllocator, channel: u32) -> *mut ChannelInfo {
    let base = allocator.header_ptr() as *mut u8;
    // SAFETY: inside the mapping, which lives as long as `allocator`.
    unsafe { base.add(CHANNEL_INFO_OFFSET).cast::<ChannelInfo>().add(channel as usize) }
}

// ── Numbers for names ────────────────────────────────────────────────────────

#[test]
#[serial]
fn a_new_name_gets_the_highest_free_number_and_keeps_it() {
    let region = TestRegion::new("names");
    let allocator = open(&region);
    assert_eq!(number(&allocator, "jobs"), 255);
    assert_eq!(number(&allocator, "253"), 253, "digits are a number");
    assert_eq!(number(&allocator, "Jobs"), 254, "case counts");
    assert_eq!(number(&allocator, "日本"), 252);
    assert_eq!(number(&allocator, "jobs"), 255);
    let expected = [named(252, "日本"), (253, None), named(254, "Jobs"), named(255, "jobs")];
    assert_eq!(names(&allocator), expected);

    // Removing a channel frees its name and its number.
    allocator.remove_channel("jobs").unwrap();
    assert_eq!(names(&allocator), expected[..3]);
    assert_eq!(number(&allocator, "mail"), 255);
    assert_eq!(number(&allocator, "jobs"), 251);
}

#[test]
#[serial]
fn names_and_messages_survive_every_program_exiting() {
    let region = TestRegion::new("restart");
    for kill in [false, true] {
        let mut first = TestChild::with_region(&region, MB);
        first.ok("producer jobs 16");
        first.ok("send 7 10");
        if kill { first.kill() } else { first.exit() }

        let mut second = TestChild::with_region(&region, MB);
        second.ok("consumer jobs");
        assert_eq!(second.ok("receive"), "7 10");
        assert_eq!(names(&open(&region)), [named(255, "jobs")]);
    }
}

#[test]
#[serial]
fn programs_that_open_the_same_new_name_at_once_share_one_channel() {
    const PROGRAMS: usize = 4;
    let region = TestRegion::new("race");
    let allocator = open(&region);
    let mut children: Vec<_> = (0..PROGRAMS).map(|_| TestChild::with_region(&region, MB)).collect();
    for round in 0..30 {
        let key = format!("round{round}");
        for (i, child) in children.iter_mut().enumerate() {
            child.send(&if i % 2 == 0 { format!("producer {key} 2") } else { format!("consumer {key} 2") });
        }
        for child in &mut children {
            assert_eq!(child.answer(), "ok");
        }
        assert_eq!(names(&allocator), [named(255, &key)]);
        for child in &mut children {
            child.ok("close-channel");
        }
        allocator.remove_channel(&*key).unwrap();
    }
}

#[test]
#[serial]
fn a_full_table_has_room_for_no_new_name() {
    let region = TestRegion::new("full");
    let allocator = open(&region);
    for i in 0..MAX_CHANNELS as u32 {
        assert_eq!(number(&allocator, &format!("n{i}")), 255 - i);
    }
    let full = error(allocator.open_channel("one more", Some(2), Role::Producer));
    assert_eq!(full, DmxpError::TableFull("channels"));
    assert_eq!(number(&allocator, "n100"), 155, "the others still work");
    allocator.remove_channel("n100").unwrap();
    assert_eq!(number(&allocator, "one more"), 155);
}

#[test]
#[serial]
fn bad_keys_are_errors_and_create_nothing() {
    let region = TestRegion::new("badkeys");
    let allocator = open(&region);
    let too_long = "x".repeat(65);
    for key in ["", " jobs", "jobs\n", "a\0b", "a\u{7f}", "256", &too_long] {
        let err = allocator.open_channel(key, None, Role::Consumer).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{key:?}: {err}");
    }
    for key in [-1, 256, i32::MAX] {
        let err = allocator.open_channel(key, None, Role::Consumer).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{key}: {err}");
    }
    assert_eq!(allocator.channel_count(), 0);
    let longest = "x".repeat(64);
    number(&allocator, &longest);
    assert_eq!(names(&allocator), [named(255, &longest)]);
}

// ── By number ────────────────────────────────────────────────────────────────

#[test]
#[serial]
fn a_channel_with_a_name_is_not_used_by_its_number() {
    let region = TestRegion::new("bynumber");
    let allocator = open(&region);
    drop(allocator.open_channel("jobs", Some(4), Role::Producer).unwrap());
    for role in [Role::Producer, Role::Consumer] {
        for key in ["255", "0255"] {
            let err = allocator.open_channel(key, Some(8), role).err().unwrap();
            assert!(err.to_string().contains("\"jobs\""), "{err}");
            let expected = DmxpError::ChannelHasName { channel: 255, name: "jobs".into() };
            assert_eq!(DmxpError::from_io(&err), Some(&expected));
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
    }
    // Looking after it works: watching, listing, growing, removing.
    assert_eq!(allocator.get_channel(255).unwrap().capacity, 4);
    assert!(allocator.region().view_channel(255).unwrap().is_some());
    let expected = ChannelStatus {
        id: 255, name: Some("jobs".into()), capacity: 4, head: 0, tail: 0, in_old_ring: 0,
    };
    assert_eq!(allocator.list_channels().unwrap(), [expected]);
    assert_eq!(allocator.grow_channel(255, 8).unwrap(), 8);
    assert_eq!(allocator.grow_channel("jobs", 2).unwrap(), 8);
    allocator.remove_channel(255).unwrap();

    // Now the number belongs to nobody.
    assert_eq!(number(&allocator, "255"), 255);
    assert_eq!(names(&allocator), [(255, None)]);
}

#[test]
#[serial]
fn growing_or_removing_a_missing_channel_says_which() {
    let region = TestRegion::new("missing");
    let allocator = open(&region);
    for result in [allocator.grow_channel("jobs", 8).map(drop), allocator.remove_channel("jobs")] {
        let expected = DmxpError::ChannelNotFound { channel: "jobs".into(), region: region.0.clone() };
        assert_eq!(error(result), expected);
    }
    assert_eq!(allocator.channel_count(), 0);
}

// ── Damaged shared memory ────────────────────────────────────────────────────

#[test]
#[serial]
fn a_damaged_name_is_no_name() {
    let region = TestRegion::new("damaged");
    let allocator = open(&region);
    number(&allocator, "jobs");
    let info = info(&allocator, 255);
    // SAFETY, here and below: inside the mapping, and no other process uses the region.
    let good = unsafe { info.read_volatile() };
    assert_eq!((good.name_len, &good.name[..5]), (4, &b"jobs\0"[..]));
    let damaged = |length: u32, name: &[u8]| {
        let mut bad = good;
        bad.name_len = length;
        bad.name[..name.len()].copy_from_slice(name);
        bad
    };
    for (case, bad) in [
        ("no length", damaged(0, b"jobs")),
        ("length 65", damaged(65, b"jobs")),
        ("the longest length", damaged(u32::MAX, b"jobs")),
        ("not UTF-8", damaged(4, b"jo\xFFs")),
        ("cut in a character", damaged(4, "job\u{e9}".as_bytes())),
        ("control characters", damaged(4, b"\x1b[2J")),
        ("zeros", damaged(6, b"jobs")),
        ("digits", damaged(4, b"1234")),
    ] {
        unsafe { info.write_volatile(bad) };
        assert_eq!(names(&allocator), [(255, None)], "{case}");
        // By now it is a channel with only a number. Nothing panics, and the name is free.
        assert_eq!(number(&allocator, "255"), 255, "{case}");
        assert_eq!(number(&allocator, "jobs"), 254, "{case}");
        allocator.remove_channel("jobs").unwrap();
    }
    unsafe { info.write_volatile(good) };
    assert_eq!(number(&allocator, "jobs"), 255);

    // Damage can make two channels share a name. Then everyone still finds the same one.
    number(&allocator, "mail");
    unsafe { self::info(&allocator, 254).write_volatile(good) };
    assert_eq!(number(&allocator, "jobs"), 255);
}

#[test]
#[serial]
fn a_new_channel_inherits_nothing_from_the_one_before() {
    let region = TestRegion::new("inherit");
    let allocator = open(&region);
    number(&allocator, "a long name");
    // SAFETY: inside the mapping, and no other process uses the region.
    unsafe { info(&allocator, 255).cast::<u8>().write_bytes(0xFF, 128) };
    allocator.remove_channel(255).unwrap();
    number(&allocator, "b");
    // SAFETY: as above.
    let info = unsafe { info(&allocator, 255).read_volatile() };
    let mut name = [0; 64];
    name[0] = b'b';
    assert_eq!((info.name_len, info._reserved, info.name), (1, 0, name));
    assert_eq!((info.schema, info.delivery), ([0; 32], [0; 3]));
}

// ── Killed on the way ────────────────────────────────────────────────────────

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_program_killed_while_naming_a_channel_leaves_all_or_nothing() {
    for (step, exists) in [
        ("channel.initialising", false),
        ("channel.naming", false),
        ("channel.filled", false),
        ("channel.active", true),
    ] {
        for opens in ["producer jobs 4", "consumer jobs 4"] {
            let region = TestRegion::new("naming");
            let allocator = open(&region);
            number(&allocator, "other");
            let mut victim = TestChild::with_failpoint(&region, MB, step);
            victim.send(opens);
            assert_eq!(victim.killed_by(), Some(libc::SIGKILL), "{step}");

            let mut expected = vec![named(255, "other")];
            if exists {
                expected.insert(0, named(254, "jobs"));
            }
            assert_eq!(names(&allocator), expected, "{step}");
            // The next name takes the number that the victim was about to use.
            if !exists {
                assert_eq!(number(&allocator, "mail"), 254, "{step}");
                allocator.remove_channel("mail").unwrap();
            }
            let channel = allocator.open_channel("jobs", Some(4), Role::Producer).unwrap();
            assert_eq!((channel.id(), channel.capacity), (254, 4), "{step}");
            assert_eq!(names(&allocator), [named(254, "jobs"), named(255, "other")], "{step}");
        }
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_program_killed_while_removing_a_channel_leaves_all_or_nothing() {
    for (step, exists) in [
        ("channel.removing", true),
        ("channel.removed", false),
        ("channel.acknowledged", false),
    ] {
        let region = TestRegion::new("removing");
        let allocator = open(&region);
        let mut victim = TestChild::with_failpoint(&region, MB, step);
        victim.ok("producer jobs 4");
        victim.ok("send 1 5000");
        victim.ok("close-channel");
        victim.send("remove jobs");
        assert_eq!(victim.killed_by(), Some(libc::SIGKILL), "{step}");

        let expected = if exists { vec![named(255, "jobs")] } else { vec![] };
        assert_eq!(names(&allocator), expected, "{step}");
        let mut next = TestChild::with_region(&region, MB);
        next.ok("consumer jobs 4");
        assert_eq!(next.ok("receive"), if exists { "1 5000" } else { "empty" }, "{step}");
        assert_eq!(names(&allocator), [named(255, "jobs")], "{step}");
        next.ok("producer jobs 4");
        next.ok("send 2 10");
        assert_eq!(next.ok("receive"), "2 10", "{step}");
    }
}
