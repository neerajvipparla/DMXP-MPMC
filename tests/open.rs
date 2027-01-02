//! Opening channels: in any order, by name or number, with a capacity or without.

mod common;

use common::{TestChild, TestRegion, MB};
use dmxp::Core::alloc::SharedMemoryAllocator;
use dmxp::Core::region::Region;
use dmxp::DmxpError;
use dmxp::MPMC::{ChannelBuilder, Consumer, Producer};
use serial_test::serial;
use std::io;

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

/// Room for a channel of the default size, and for growing it.
const SIZE: usize = 8 * MB;

fn jobs(region: &TestRegion) -> ChannelBuilder {
    ChannelBuilder::new("jobs").region(&region.0).region_size(SIZE)
}

fn capacity(region: &TestRegion) -> usize {
    let allocator = SharedMemoryAllocator::from_region(Region::attach(&region.0).unwrap());
    let channels = allocator.list_channels().unwrap();
    assert_eq!(channels.len(), 1);
    channels[0].capacity
}

#[test]
#[serial]
fn a_consumer_can_start_first() {
    let region = TestRegion::new("first");
    let consumer = jobs(&region).consumer().unwrap();
    assert_eq!(capacity(&region), 1024, "the default");
    assert_eq!((consumer.channel_id(), consumer.channel_name()), (255, Some("jobs")));

    let mut sender = TestChild::with_region(&region, MB);
    sender.ok("producer jobs");
    sender.ok("send 7 10");
    assert_eq!(consumer.try_receive().unwrap(), Some(vec![7; 10]));

    // By number, and in a process that waits before there is a sender.
    let mut waiting = TestChild::with_region(&region, MB);
    waiting.ok("consumer 3 16");
    waiting.send("receive_blocking");
    let producer = ChannelBuilder::new(3).region(&region.0).producer().unwrap();
    assert_eq!((producer.channel_id(), producer.channel_name()), (3, None));
    producer.send([8; 20]).unwrap();
    assert_eq!(waiting.answer(), "8 20");
}

/// The region and its settings come from whoever is first, which can be a consumer.
#[test]
#[serial]
fn a_consumer_creates_the_region_with_its_settings() {
    let region = TestRegion::new("settings");
    let _consumer = jobs(&region).region_size(3 * MB).consumer().unwrap();
    let _producer = jobs(&region).region_size(5 * MB).producer().unwrap();
    assert_eq!(Region::attach(&region.0).unwrap().size(), 3 * MB);
}

#[test]
#[serial]
fn a_producer_that_needs_more_room_grows_the_channel_of_a_waiting_consumer() {
    let region = TestRegion::new("larger");
    let mut consumer = TestChild::with_region(&region, SIZE);
    consumer.ok("consumer jobs");
    consumer.send("receive_blocking");
    let producer = jobs(&region).capacity(4096).producer().unwrap();
    assert_eq!(capacity(&region), 4096);
    for i in 0..4096u32 {
        producer.send([i as u8; 3]).unwrap_or_else(|err| panic!("message {i}: {err}"));
    }
    assert_eq!(consumer.answer(), "0 3");
    assert_eq!(consumer.ok("receive"), "1 3");
}

#[test]
#[serial]
fn a_capacity_means_at_least() {
    let region = TestRegion::new("atleast");
    let producer = jobs(&region).capacity(4).producer().unwrap();
    for (opened, expected) in [(None, 4), (Some(2), 4), (Some(4), 4), (Some(8), 8), (None, 8)] {
        let builder = opened.into_iter().fold(jobs(&region), ChannelBuilder::capacity);
        drop(builder.consumer().unwrap());
        assert_eq!(capacity(&region), expected, "opened with {opened:?}");
    }
    // The producer from before uses the new slots.
    for i in 0..8u8 {
        producer.send([i]).unwrap();
    }
    // There are still messages from before the last growth, so it can't grow yet.
    drop(jobs(&region).capacity(16).producer().unwrap());
    let err = jobs(&region).capacity(32).consumer().err().unwrap();
    assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::GrowthPending { channel: 255 }));
    drop(jobs(&region).capacity(16).consumer().unwrap());
    let consumer = jobs(&region).consumer().unwrap();
    for i in 0..8u8 {
        assert_eq!(consumer.try_receive().unwrap(), Some(vec![i]));
    }
    let err = jobs(&region).capacity(1 << 20).producer().err().unwrap();
    assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::OutOfSharedMemory));
    for bad in [0, 1, 3, 1000] {
        let err = jobs(&region).capacity(bad).producer().err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{bad}: {err}");
    }
    assert_eq!(capacity(&region), 16);
}

#[test]
#[serial]
fn a_bad_key_is_reported_when_opening_and_creates_no_region() {
    let region = TestRegion::new("badkey");
    for builder in [
        ChannelBuilder::new(""),
        ChannelBuilder::new(" jobs"),
        ChannelBuilder::new("300"),
        ChannelBuilder::new(String::from("a\tb")),
        ChannelBuilder::new(-1),
        ChannelBuilder::new(256u32),
    ] {
        let builder = builder.region(&region.0).region_size(MB);
        for err in [builder.clone().producer().err(), builder.consumer().err()] {
            let err = err.expect("a bad key");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
        }
    }
    assert!(Region::attach(&region.0).is_err());
}

/// Without a builder, in the region that the environment names.
#[test]
#[serial]
fn the_short_way_needs_only_a_name() {
    let region = common::isolated_default_region();
    let consumer = Consumer::open("jobs").unwrap();
    let producer = Producer::open(String::from("jobs")).unwrap();
    producer.send("hello").unwrap();
    assert_eq!(consumer.try_receive().unwrap().unwrap(), b"hello");
    assert_eq!(producer.clone().channel_name(), Some("jobs"));
    assert_eq!(Producer::open("7").unwrap().channel_id(), 7);
    assert_eq!(Consumer::open(7).unwrap().channel_name(), None);
    let err = Consumer::open(255).err().unwrap();
    assert!(matches!(DmxpError::from_io(&err), Some(DmxpError::ChannelHasName { .. })));
    assert_eq!(capacity_of_default(&region), 1024);
}

fn capacity_of_default(region: &TestRegion) -> usize {
    let region = Region::attach(&region.0).unwrap();
    region.list_channels().unwrap().last().unwrap().capacity
}
