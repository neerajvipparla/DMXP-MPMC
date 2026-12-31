//! Growing a channel while programs use it, and while they die or are paused. Written from
//! `docs/superpowers/specs/2026-12-30-grow-channel-design.md`.

mod common;

use common::{checked_id, read_log, until, TestChild, TestRegion, MB, PATIENCE};
#[cfg(debug_assertions)]
use common::NoSweeps;
use dmxp_mpmc::Core::alloc::SharedMemoryAllocator;
use dmxp_mpmc::Core::region::{ChannelCounters, ChannelInfo, Region};
use dmxp_mpmc::DmxpError;
use dmxp_mpmc::MPMC::Buffer::layout::{ChannelEntry, GlobalHeader};
use dmxp_mpmc::MPMC::{ChannelBuilder, Consumer, Producer};
use serial_test::serial;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

const SIZE: usize = 8 * MB;
const LARGE: usize = 5000;
/// A region with channel 0 open in this process. Its handles are opened before any growth and
/// never opened again, so they are the ones that must notice it.
struct Setup {
    producer: Producer,
    consumer: Consumer,
    mine: Arc<Region>,
    capacity: usize,
    region: TestRegion,
}

impl Setup {
    fn new(tag: &str, capacity: usize) -> Self {
        Self::over(TestRegion::new(tag), SIZE, capacity)
    }

    fn over(region: TestRegion, size: usize, capacity: usize) -> Self {
        let mine = Region::open(&region.0, size).unwrap();
        let producer = builder(&region, 0).with_capacity(capacity).build_producer().unwrap();
        let consumer = builder(&region, 0).build_consumer().unwrap();
        Self { producer, consumer, mine, capacity, region }
    }

    /// A child with channel 0 open both ways.
    fn child(&self, failpoint: &str) -> TestChild {
        let mut child = TestChild::with_failpoint(&self.region, SIZE, failpoint);
        child.ok(&format!("producer 0 {}", self.capacity));
        child.ok("consumer 0");
        child
    }

    /// A child that only has the region open, to grow a channel with.
    fn grower(&self, failpoint: &str) -> TestChild {
        TestChild::with_failpoint(&self.region, SIZE, failpoint)
    }

    fn allocator(&self) -> SharedMemoryAllocator {
        SharedMemoryAllocator::from_region(Arc::clone(&self.mine))
    }

    fn grow(&self, capacity: usize) -> io::Result<usize> {
        self.allocator().grow_channel(0, capacity)
    }

    fn grown(&self, capacity: usize) {
        assert_eq!(self.grow(capacity).expect("growing"), capacity);
    }

    fn refused(&self, capacity: usize) {
        let err = self.grow(capacity).expect_err("growing with old messages unread");
        assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::GrowthPending { channel: 0 }), "{err}");
        assert_eq!(err.kind(), io::ErrorKind::ResourceBusy);
    }

    /// Takes `admin.lock`, so it waits for a growth and finishes that of a dead process.
    fn info(&self) -> ChannelInfo {
        let info = self.mine.list_channels().unwrap().into_iter().find(|c| c.id == 0).unwrap();
        assert!(info.head <= info.tail && info.tail < 1 << 40, "implausible cursors: {info:?}");
        info
    }

    fn entry(&self) -> &ChannelEntry {
        // SAFETY: the mapping starts with the header and lives as long as `self.mine`.
        unsafe { &(*(self.allocator().header_ptr() as *const GlobalHeader)).channels[0] }
    }

    fn waiters(&self) -> u32 {
        self.entry().waiters.load(SeqCst)
    }

    fn counters(&self) -> ChannelCounters {
        self.mine.channel_counters(0).unwrap()
    }

    fn unacknowledged(&self) -> u64 {
        self.mine.store().shared_stats().unacked_entries
    }

    /// Send message `n` now. False if the channel is full.
    fn try_send(&self, n: u32, length: usize) -> bool {
        match self.producer.send(message(n, length)) {
            Ok(()) => true,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => false,
            Err(err) => panic!("send {n}: {err}"),
        }
    }

    /// Each of these must succeed at the first attempt.
    fn send(&self, numbers: std::ops::Range<u32>, length: usize) {
        for n in numbers {
            assert!(self.try_send(n, length), "no room for message {n}");
        }
    }

    /// Send from `first` on until the channel is full. Returns how many it took.
    fn fill(&self, first: u32) -> u32 {
        let mut n = first;
        while self.try_send(n, 12) {
            n += 1;
            assert!(n - first <= 20_000, "the channel is never full");
        }
        n - first
    }

    /// The next messages, each at the first attempt: they were sent, so they are there.
    fn expect(&self, numbers: std::ops::Range<u32>, length: usize) {
        for n in numbers {
            let got = self.consumer.receive().unwrap();
            assert!(got == Some(message(n, length)), "expected message {n}, got {}", describe(&got));
        }
    }

    fn expect_empty(&self) {
        let got = self.consumer.receive().unwrap();
        assert!(got.is_none(), "an extra message: {}", describe(&got));
    }

    /// The next message, which must consist of one repeated byte, as children send them.
    fn receive_byte(&self) -> (u8, usize) {
        let message = self.consumer.receive_timeout(PATIENCE).unwrap().expect("a message in time");
        assert!(message.iter().all(|&byte| byte == message[0]), "torn message");
        (message[0], message.len())
    }

    /// The channel is empty. It takes exactly `capacity` messages, for two laps, gives them
    /// back in order, and nothing is left claimed.
    fn check_healthy(&self, capacity: usize, context: &str) {
        self.expect_empty();
        for lap in 0..2 {
            let first = 1000 + lap * capacity as u32;
            assert_eq!(self.fill(first) as usize, capacity, "{context}: how much it holds");
            self.expect(first..first + capacity as u32, 12);
        }
        self.expect_empty();
        let info = self.info();
        assert_eq!((info.capacity, info.tail - info.head), (capacity, 0), "{context}");
        self.mine.recover().unwrap();
        let busy = |state: &_| !matches!(state, dmxp_mpmc::Core::region::claims::CellState::Idle { .. });
        assert_eq!(self.mine.claim_cells().filter(|(_, state)| busy(state)).count(), 0, "{context}");
        assert_eq!(self.waiters(), 0, "{context}");
    }
}

fn builder(region: &TestRegion, channel: u32) -> ChannelBuilder {
    ChannelBuilder::new().with_region(&region.0).with_buffer_size(SIZE).with_channel_id(channel)
}

/// Message `n`, the same bytes over and over, so that a torn or mixed one shows.
fn message(n: u32, length: usize) -> Vec<u8> {
    n.to_le_bytes().into_iter().cycle().take(length).collect()
}

fn describe(message: &Option<Vec<u8>>) -> String {
    match message {
        Some(data) if data.len() >= 4 => {
            let n = u32::from_le_bytes(data[..4].try_into().unwrap());
            format!("message {n} of {} bytes", data.len())
        }
        other => format!("{other:?}"),
    }
}

type Received = (io::Result<Vec<u8>>, Instant);

/// Start a blocking receive. If it never ends, `finish` fails instead of hanging the test.
fn receive_blocking(consumer: &Consumer) -> mpsc::Receiver<Received> {
    let (consumer, (tx, rx)) = (consumer.clone(), mpsc::channel());
    std::thread::spawn(move || {
        let result = consumer.receive_blocking();
        drop(consumer);
        let _ = tx.send((result, Instant::now()));
    });
    rx
}

fn finish(blocked: mpsc::Receiver<Received>) -> Received {
    blocked.recv_timeout(PATIENCE).expect("the receiver is still blocked")
}

/// Send on another thread, once. The result comes when `send` returns.
#[cfg(debug_assertions)]
fn send_elsewhere(producer: &Producer, message: Vec<u8>) -> mpsc::Receiver<io::Result<()>> {
    let (producer, (tx, rx)) = (producer.clone(), mpsc::channel());
    std::thread::spawn(move || {
        let result = producer.send(message);
        drop(producer);
        let _ = tx.send(result);
    });
    rx
}

// ── One process ──────────────────────────────────────────────────────────────

#[test]
#[serial]
fn a_full_channel_takes_as_much_again_as_the_new_capacity() {
    for (old, new) in [(2, 4), (4, 8), (4, 1024)] {
        let context = format!("{old} -> {new}");
        let setup = Setup::new("full", old);
        assert_eq!(setup.fill(0) as usize, old, "{context}");
        setup.grown(new);
        let info = setup.info();
        assert_eq!((info.capacity, info.head, info.tail), (new, 0, old as u64), "{context}");
        assert_eq!(setup.fill(old as u32) as usize, new, "{context}: room after growing");
        let info = setup.info();
        assert_eq!((info.head, info.tail), (0, (old + new) as u64), "{context}");
        setup.expect(0..(old + new) as u32, 12);
        setup.check_healthy(new, &context);
        let info = setup.info();
        assert_eq!((info.head, info.tail), ((old + 3 * new) as u64, (old + 3 * new) as u64), "{context}");
        assert_eq!(setup.counters(), ChannelCounters::default(), "{context}");
    }
}

#[test]
#[serial]
fn an_empty_channel_grows() {
    for used_before in [0, 4, 11] {
        let setup = Setup::new("empty", 4);
        for n in 0..used_before {
            setup.send(n..n + 1, 12);
            setup.expect(n..n + 1, 12);
        }
        setup.grown(16);
        setup.expect_empty();
        setup.check_healthy(16, &format!("after {used_before}"));
        // Nothing was in the old ring, so the next growth needn't wait.
        setup.grown(32);
        setup.check_healthy(32, "again");
    }
}

#[test]
#[serial]
fn a_wrapped_and_partly_read_ring_grows() {
    for read in 0..=4 {
        let setup = Setup::new("wrapped", 4);
        setup.send(0..3, 12);
        for n in 0..10 {
            setup.expect(n..n + 1, 12);
            setup.send(n + 3..n + 4, 12);
        }
        setup.send(13..14, 12);
        // Messages 10 to 13 are in the ring; `read` of them get read.
        setup.expect(10..10 + read, 12);
        setup.grown(8);
        assert_eq!(setup.fill(14), 8, "after reading {read}");
        setup.expect(10 + read..22, 12);
        setup.check_healthy(8, "wrapped");
    }
}

#[test]
#[serial]
fn a_capacity_that_is_large_enough_changes_nothing() {
    let setup = Setup::new("same", 8);
    let available = setup.allocator().available_memory();
    setup.send(0..3, 12);
    let before = setup.info();
    for request in [8, 4, 2] {
        assert_eq!(setup.grow(request).unwrap(), 8);
    }
    assert_eq!(setup.info(), before);
    assert_eq!(setup.allocator().available_memory(), available);

    setup.grown(16);
    let (before, available_grown) = (setup.info(), setup.allocator().available_memory());
    assert!(available_grown < available, "the new ring takes memory");
    // Old messages are unread, but nothing has to happen.
    for request in [16, 8, 2] {
        assert_eq!(setup.grow(request).unwrap(), 16, "request {request} with a growth pending");
    }
    assert_eq!(setup.info(), before);
    assert_eq!(setup.allocator().available_memory(), available_grown);
    setup.expect(0..3, 12);
    setup.check_healthy(16, "same");
}

#[test]
#[serial]
fn each_error_of_the_contract_leaves_the_channel_alone() {
    let setup = Setup::over(TestRegion::new("errors"), MB, 8);
    let allocator = setup.allocator();
    let available = allocator.available_memory();
    setup.send(0..3, 12);
    let before = setup.info();

    for capacity in [0, 1, 3, 6, 12, 1000, usize::MAX] {
        let err = setup.grow(capacity).expect_err("not a capacity");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{capacity}: {err}");
    }
    for channel in [1, 99, 1 << 20, u32::MAX] {
        let err = allocator.grow_channel(channel, 16).expect_err("no such channel");
        assert!(
            matches!(DmxpError::from_io(&err), Some(DmxpError::ChannelNotFound { channel: c, .. }) if *c == channel),
            "{channel}: {err:?}"
        );
    }
    assert_eq!(allocator.channel_count(), 1, "it never creates a channel");
    for capacity in [1 << 14, 1 << 30, 1 << 62] {
        let err = setup.grow(capacity).expect_err("more than the region holds");
        assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::OutOfSharedMemory), "{capacity}: {err}");
    }
    assert_eq!(setup.info(), before);
    assert_eq!(allocator.available_memory(), available);

    // The same through the region, with the lock held.
    {
        let mut guard = setup.mine.lock_admin().unwrap();
        let err = setup.mine.grow_channel(&mut guard, 0, 3).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(setup.mine.grow_channel(&mut guard, 0, 16).unwrap(), 16);
    }
    setup.refused(32);
    setup.expect(0..3, 12);
    setup.check_healthy(16, "errors");
}

#[test]
#[serial]
fn the_next_growth_waits_until_the_old_messages_are_received() {
    let setup = Setup::new("pending", 4);
    setup.send(0..4, 12);
    setup.grown(8);
    setup.send(4..6, 12);
    for read in 0..4 {
        let (before, available) = (setup.info(), setup.allocator().available_memory());
        setup.refused(16);
        assert_eq!(setup.info(), before);
        assert_eq!(setup.allocator().available_memory(), available);
        setup.expect(read..read + 1, 12);
    }
    // What was sent since the growth doesn't count.
    setup.grown(16);
    setup.refused(32);
    setup.send(6..8, 12);
    setup.expect(4..6, 12);
    setup.grown(32);
    setup.expect(6..8, 12);
    setup.check_healthy(32, "pending");
}

#[test]
#[serial]
fn the_messages_in_the_old_ring_are_counted() {
    let setup = Setup::new("inold", 4);
    let counts = || {
        let info = setup.info();
        (info.tail - info.head, info.in_old_ring)
    };
    setup.send(0..4, 12);
    setup.expect(0..1, 12);
    // It has never grown, so there is no old ring.
    assert_eq!(counts(), (3, 0));
    setup.grown(8);
    assert_eq!(counts(), (3, 3));
    let sent = setup.fill(4);
    assert_eq!((sent, counts()), (8, (11, 3)), "a full new ring");
    setup.expect(1..3, 12);
    assert_eq!(counts(), (9, 1));
    setup.expect(3..5, 12);
    assert_eq!(counts(), (7, 0));
    // The ring that was new is the old one now.
    setup.grown(16);
    assert_eq!(counts(), (7, 7));
    setup.expect(5..12, 12);
    assert_eq!(counts(), (0, 0));
    setup.check_healthy(16, "in the old ring");
    assert_eq!(counts(), (0, 0));
}

#[test]
#[serial]
fn many_growths_in_a_row_keep_the_order() {
    let setup = Setup::over(TestRegion::new("many"), 16 * MB, 2);
    let (mut sent, mut received) = (0, 0);
    let mut capacity = 2;
    setup.send(0..2, 12);
    sent += 2;
    while capacity < 512 {
        // Everything from before the last growth has been read.
        let before_this_growth = sent;
        capacity *= 2;
        setup.grown(capacity);
        sent += setup.fill(sent);
        assert_eq!(sent - before_this_growth, capacity as u32);
        setup.expect(received..before_this_growth, 12);
        received = before_this_growth;
        let info = setup.info();
        assert_eq!((info.head, info.tail), (received as u64, sent as u64));
    }
    setup.expect(received..sent, 12);
    setup.check_healthy(512, "many");
}

#[test]
#[serial]
fn large_messages_live_in_both_rings_and_leave_nothing_behind() {
    let setup = Setup::new("large", 4);
    setup.send(0..4, LARGE);
    setup.grown(8);
    setup.send(4..12, LARGE);
    assert!(!setup.try_send(12, LARGE));
    assert_eq!(setup.unacknowledged(), 12);
    assert_eq!(setup.consumer.peek().unwrap().unwrap().1, message(0, LARGE));
    setup.expect(0..12, LARGE);
    assert_eq!(setup.unacknowledged(), 0);
    setup.check_healthy(8, "large");
    assert_eq!(setup.counters(), ChannelCounters::default());
}

/// Each message fills most of a chunk of the store, so sending the next one seals it. The
/// search for leftovers must see that the old ring still refers to it.
#[test]
#[serial]
fn the_search_for_leftovers_looks_at_both_rings() {
    const BIG: usize = 20 * MB;
    let setup = Setup::new("search", 2);
    let big = |byte: u8| vec![byte; BIG];
    setup.producer.send(big(1)).unwrap();
    setup.grown(4);
    setup.producer.send(big(2)).unwrap();
    setup.producer.send(big(3)).unwrap();
    assert!(setup.mine.store().shared_stats().sealed_chunks >= 2);
    assert_eq!(setup.mine.free_leftovers().unwrap(), 0, "freed a chunk with an unread message");
    for byte in 1..=3 {
        assert!(setup.consumer.receive().unwrap() == Some(big(byte)), "message {byte}");
    }
    assert_eq!(setup.unacknowledged(), 0);
}

#[test]
#[serial]
fn batches_cross_a_growth() {
    let setup = Setup::new("batches", 4);
    let batch = |numbers: std::ops::Range<u32>| {
        let messages: Vec<_> = numbers.map(|n| message(n, if n % 3 == 0 { LARGE } else { 12 })).collect();
        let slices: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
        setup.producer.send_batch(&slices)
    };
    let expect = |numbers: std::ops::Range<u32>| {
        for n in numbers {
            setup.expect(n..n + 1, if n % 3 == 0 { LARGE } else { 12 });
        }
    };
    batch(0..3).unwrap();
    setup.grown(16);
    // The first thing this sender does with the new ring: more than the old one could hold.
    batch(3..13).expect("a batch bigger than the old capacity");
    batch(13..19).unwrap();
    assert_eq!(batch(19..20).unwrap_err().kind(), io::ErrorKind::WouldBlock);
    let too_many = batch(19..36).unwrap_err();
    assert_eq!(too_many.kind(), io::ErrorKind::InvalidInput, "{too_many}");
    expect(0..19);
    batch(19..35).expect("a batch of the whole new ring");
    expect(19..35);
    assert_eq!(setup.unacknowledged(), 0);
    setup.check_healthy(16, "batches");
}

#[test]
#[serial]
fn peek_crosses_a_growth() {
    let setup = Setup::new("peek", 2);
    let peek = || setup.consumer.peek().unwrap().map(|(_, data)| data);
    setup.send(0..2, 12);
    setup.grown(4);
    setup.send(2..3, 12);
    for n in 0..3 {
        assert_eq!(peek(), Some(message(n, 12)));
        setup.expect(n..n + 1, 12);
    }
    assert_eq!(peek(), None);
    // A peek is the first to meet a message in a ring that this handle doesn't know.
    setup.grown(8);
    setup.send(3..4, 12);
    assert_eq!(peek(), Some(message(3, 12)));
    setup.grown(16);
    setup.expect(3..4, 12);
    setup.grown(32);
    setup.send(4..5, 12);
    let found = setup.consumer.peek_timeout(PATIENCE).unwrap().unwrap().1;
    assert_eq!(found, message(4, 12));
    setup.expect(4..5, 12);
    setup.check_healthy(32, "peek");
}

/// Whether the channel is empty is judged from `tail`, which now holds more than a position.
#[test]
#[serial]
fn a_receiver_is_still_told_when_the_producers_are_gone() {
    let Setup { producer, consumer: _keep, mine, region, .. } = Setup::new("gone", 4);
    let consumer = builder(&region, 0)
        .with_disconnect_after(Some(Duration::from_millis(200)))
        .build_consumer()
        .unwrap();
    producer.send([1]).unwrap();
    SharedMemoryAllocator::from_region(Arc::clone(&mine)).grow_channel(0, 8).unwrap();
    producer.send([2]).unwrap();
    drop(producer);
    assert!(!consumer.is_disconnected());
    for byte in [1, 2] {
        assert_eq!(finish(receive_blocking(&consumer)).0.unwrap(), vec![byte]);
    }
    assert!(consumer.is_disconnected());
    let err = finish(receive_blocking(&consumer)).0.expect_err("no producer is left");
    assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::Disconnected), "{err}");
}

#[test]
#[serial]
fn other_channels_are_unaffected() {
    let setup = Setup::new("others", 4);
    let open = |id| {
        let producer = builder(&setup.region, id).with_capacity(4).build_producer().unwrap();
        (producer, builder(&setup.region, id).build_consumer().unwrap())
    };
    let fill = |(producer, _): &(Producer, Consumer), tag: u32, count: u32| {
        for n in 0..count {
            producer.send(message(tag + n, 900)).unwrap();
        }
        let full = producer.send(message(0, 900)).unwrap_err();
        assert_eq!(full.kind(), io::ErrorKind::WouldBlock);
    };
    let drain = |(_, consumer): &(Producer, Consumer), tag: u32, count: u32| {
        for n in 0..count {
            assert!(consumer.receive().unwrap() == Some(message(tag + n, 900)), "message {}", tag + n);
        }
        assert_eq!(consumer.receive().unwrap(), None);
    };
    let one = open(1);
    fill(&one, 100, 4);
    setup.send(0..4, 900);
    setup.grown(16);
    // Created after the growth: it must not get memory that either ring of channel 0 uses.
    let two = open(2);
    fill(&two, 200, 4);
    setup.send(4..20, 900);
    assert!(!setup.try_send(20, 900));
    assert_eq!(setup.allocator().grow_channel(1, 8).unwrap(), 8);
    let three = open(3);
    fill(&three, 300, 4);
    let channels = setup.mine.list_channels().unwrap();
    let capacities: Vec<_> = channels.iter().map(|c| (c.id, c.capacity)).collect();
    assert_eq!(capacities, [(0, 16), (1, 8), (2, 4), (3, 4)]);
    setup.expect(0..20, 900);
    drain(&one, 100, 4);
    drain(&two, 200, 4);
    drain(&three, 300, 4);
    for id in 1..4 {
        assert_eq!(setup.mine.channel_counters(id), Some(ChannelCounters::default()), "channel {id}");
    }
}

#[test]
#[serial]
fn a_grown_channel_can_be_removed_and_created_again() {
    let region = TestRegion::new("remove");
    let mine = Region::open(&region.0, SIZE).unwrap();
    let allocator = SharedMemoryAllocator::from_region(Arc::clone(&mine));
    let untouched = allocator.available_memory();
    for round in 0..3 {
        let setup = Setup::over(TestRegion(region.0.clone()), SIZE, 4);
        setup.send(0..2, LARGE);
        setup.send(2..4, 12);
        setup.grown(8);
        setup.send(4..7, LARGE);
        setup.send(7..9, 12);
        let Setup { producer, consumer, region: borrowed, .. } = setup;
        std::mem::forget(borrowed); // `region` cleans up.
        drop((producer, consumer));
        assert_eq!(mine.store().shared_stats().unacked_entries, 5, "round {round}");
        allocator.remove_channel(0).unwrap();
        assert_eq!(mine.store().shared_stats().unacked_entries, 0, "round {round}: both rings");
        assert_eq!(allocator.available_memory(), untouched, "round {round}: memory of both rings");
    }
    let setup = Setup::over(region, SIZE, 2);
    setup.check_healthy(2, "created again");
    setup.grown(4);
    setup.check_healthy(4, "and grown");
}

// ── Handles of other processes and threads ───────────────────────────────────

#[test]
#[serial]
fn handles_of_another_process_follow_without_being_reopened() {
    let setup = Setup::new("handles", 4);
    let mut child = setup.child("");
    for byte in 1..=4 {
        child.ok(&format!("send {byte} 10"));
    }
    setup.grown(8);
    // A sender whose ring is full, though the new one is empty.
    for byte in 5..=12 {
        assert_eq!(child.ok(&format!("send {byte} 10")), "ok", "message {byte}");
    }
    assert!(child.ask("send 13 10").starts_with("error WouldBlock"));
    for byte in 1..=12 {
        assert_eq!(child.ask("receive"), format!("{byte} 10"));
    }
    assert_eq!(child.ask("receive"), "empty");

    // A receiver that is the first of its process to meet the new ring.
    setup.grown(16);
    setup.producer.send([20; 6]).unwrap();
    assert_eq!(child.ask("receive"), "20 6", "a polling receiver");
    // A batch bigger than what this sender knows.
    setup.grown(32);
    assert_eq!(child.ask("batch 21 10 20"), "ok");
    for _ in 0..20 {
        assert_eq!(setup.receive_byte(), (21, 10));
    }

    // And handles that are opened now, while old messages are unread.
    setup.producer.send([22; 6]).unwrap();
    setup.grown(64);
    let mut late = setup.child("");
    late.ok("send 23 6");
    assert_eq!(late.ask("receive"), "22 6");
    assert_eq!(child.ask("receive"), "23 6");
    assert_eq!(setup.info().capacity, 64);
}

#[test]
#[serial]
fn a_sleeping_receiver_wakes_at_once_for_the_new_ring() {
    let setup = Setup::new("sleeper", 2);
    let mut child = setup.child("");
    let mut delays: Vec<Duration> = (0..9)
        .map(|round| {
            child.send("receive_blocking");
            until("a sleeper", || (setup.waiters() == 1).then_some(()));
            setup.grown(4 << round);
            let sent = Instant::now();
            setup.producer.send([round as u8; 8]).unwrap();
            assert_eq!(child.answer(), format!("{round} 8"));
            sent.elapsed()
        })
        .collect();
    delays.sort();
    println!("woken after {delays:?}");
    // It looks around by itself only every 100 ms, which would put the middle one near 50.
    assert!(delays[4] < Duration::from_millis(25), "woken by a timeout: {delays:?}");
    assert!(delays[8] < Duration::from_secs(1), "{delays:?}");
}

#[test]
#[serial]
fn cloned_handles_on_many_threads_lose_nothing() {
    const SENDERS: u32 = 3;
    const EACH: u32 = 6000;
    let setup = Setup::new("threads", 2);
    let received = Arc::new(AtomicUsize::new(0));
    let deadline = Instant::now() + Duration::from_secs(30);
    let senders: Vec<_> = (0..SENDERS)
        .map(|sender| {
            let producer = setup.producer.clone();
            std::thread::spawn(move || {
                for n in 0..EACH {
                    let data = message((sender << 24) | n, if n % 97 == 0 { LARGE } else { 12 });
                    while let Err(err) = producer.send(&data) {
                        assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "{err}");
                        assert!(Instant::now() < deadline, "the channel stays full");
                        std::thread::yield_now();
                    }
                }
            })
        })
        .collect();
    let receivers: Vec<_> = (0..3)
        .map(|blocking| {
            let (consumer, received) = (setup.consumer.clone(), Arc::clone(&received));
            std::thread::spawn(move || {
                let mut ids = Vec::new();
                while received.load(SeqCst) < (SENDERS * EACH) as usize {
                    assert!(Instant::now() < deadline, "only {} arrived", received.load(SeqCst));
                    // One of them mostly sleeps.
                    let wait = Duration::from_millis(if blocking == 0 { 50 } else { 0 });
                    let Some(data) = consumer.receive_timeout(wait).unwrap() else { continue };
                    let id = u32::from_le_bytes(data[..4].try_into().unwrap());
                    assert!(data == message(id, data.len()), "torn message");
                    ids.push(id);
                    received.fetch_add(1, SeqCst);
                }
                ids
            })
        })
        .collect();

    let mut capacity = 2;
    while capacity < 512 {
        std::thread::sleep(Duration::from_millis(5));
        match setup.grow(capacity * 2) {
            Ok(now) => {
                assert_eq!(now, capacity * 2);
                capacity = now;
            }
            Err(err) => assert!(
                matches!(DmxpError::from_io(&err), Some(DmxpError::GrowthPending { .. })),
                "{err}"
            ),
        }
        assert!(Instant::now() < deadline, "stuck growing at {capacity}");
    }
    senders.into_iter().for_each(|sender| sender.join().unwrap());
    let mut all = Vec::new();
    for receiver in receivers {
        let ids = receiver.join().unwrap();
        for sender in 0..SENDERS {
            let mine = ids.iter().filter(|&&id| id >> 24 == sender);
            assert!(mine.clone().zip(mine.skip(1)).all(|(a, b)| a < b), "out of order");
        }
        all.extend(ids);
    }
    all.sort_unstable();
    let expected: Vec<u32> = (0..SENDERS).flat_map(|s| (0..EACH).map(move |n| (s << 24) | n)).collect();
    assert!(all == expected, "lost or doubled messages");
    setup.check_healthy(512, "threads");
}

// ── The growing process is killed ────────────────────────────────────────────

/// In order. The growth happens from the second one on.
#[cfg(debug_assertions)]
const STEPS: [&str; 9] = [
    "grow.prepared",
    "grow.logged",
    "grow.sealed",
    "grow.filled",
    "grow.recorded",
    "grow.moved",
    "grow.counted",
    "grow.opened",
    "grow.finished",
];

/// Grow channel 0 to `capacity` in a process that dies at `step`.
#[cfg(debug_assertions)]
fn kill_while_growing(setup: &Setup, step: &str, capacity: usize) {
    let mut grower = setup.grower(step);
    grower.send(&format!("grow 0 {capacity}"));
    assert_eq!(grower.killed_by(), Some(libc::SIGKILL), "{step}");
}

/// Nobody calls recover: sending and receiving is all that happens.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_grower_killed_at_any_step_stops_nobody() {
    for step in STEPS {
        let happens = step != "grow.prepared";
        let setup = Setup::new("killed", 4);
        let mut child = setup.child("");
        setup.send(0..2, 12);
        let available = setup.allocator().available_memory();
        kill_while_growing(&setup, step, 8);

        let mut sent = 2;
        if happens {
            until("room in the new ring", || {
                sent += setup.try_send(sent, 12) as u32;
                (sent == 10).then_some(())
            });
        }
        // Until it stays full for longer than the maintenance thread ever takes.
        let mut full_since = Instant::now();
        while full_since.elapsed() < Duration::from_millis(if happens { 100 } else { 1200 }) {
            if setup.try_send(sent, 12) {
                sent += 1;
                full_since = Instant::now();
                assert!(sent <= 12, "{step}: it holds too much");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        if happens {
            assert!((10..=12).contains(&sent), "{step}: {sent} messages");
        } else {
            assert_eq!(sent, 4, "{step}: nothing was recorded, so nothing may have grown");
        }
        setup.expect(0..sent, 12);
        // The child's handles are as old as ours.
        child.ok("send 7 10");
        assert_eq!(child.ask("receive"), "7 10", "{step}");
        let capacity = if happens { 8 } else { 4 };
        assert_eq!(setup.info().capacity, capacity, "{step}");
        if !happens {
            assert_eq!(setup.allocator().available_memory(), available, "{step}");
        }
        setup.check_healthy(capacity, step);
        assert_eq!(setup.counters(), ChannelCounters::default(), "{step}");
        setup.grown(16);
        setup.check_healthy(16, step);
    }
}

/// A sender keeps trying to get a message into the full channel, and nobody receives.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_blocked_on_a_full_channel_gets_on_when_the_dead_growers_work_is_finished() {
    for step in &STEPS[1..] {
        let setup = Setup::new("blocked", 4);
        assert_eq!(setup.fill(0), 4);
        let (producer, (tx, sent)) = (setup.producer.clone(), mpsc::channel());
        let sender = std::thread::spawn(move || {
            let start = Instant::now();
            loop {
                match producer.send(message(4, 12)) {
                    Ok(()) => return tx.send(()).unwrap(),
                    Err(err) => assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "{err}"),
                }
                assert!(start.elapsed() < PATIENCE, "still blocked");
                std::thread::sleep(Duration::from_micros(100));
            }
        });
        kill_while_growing(&setup, step, 8);
        sent.recv_timeout(PATIENCE).unwrap_or_else(|_| panic!("{step}: the sender is blocked"));
        sender.join().unwrap();
        assert_eq!(setup.fill(5), 7, "{step}");
        setup.expect(0..12, 12);
        setup.check_healthy(8, step);
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sleeping_receiver_gets_the_next_message_after_the_grower_died() {
    for step in STEPS {
        let setup = Setup::new("asleep", 4);
        let mut child = setup.child("");
        child.send("receive_blocking");
        until("a sleeper", || (setup.waiters() == 1).then_some(()));
        kill_while_growing(&setup, step, 8);
        setup.producer.send([5; 10]).unwrap();
        assert_eq!(child.answer(), "5 10", "{step}");
        assert_eq!(setup.info().capacity, if step == STEPS[0] { 4 } else { 8 }, "{step}");
    }
}

/// With no maintenance thread, the sender itself has to finish the growth: at these steps
/// its view is outdated.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_alone_finishes_the_growth_of_a_dead_process() {
    for step in &STEPS[2..] {
        let setup = Setup::new("alone", 4);
        let _no_sweeps = NoSweeps::new(&setup.mine);
        assert_eq!(setup.fill(0), 4);
        kill_while_growing(&setup, step, 8);
        assert!(setup.try_send(4, 12), "{step}: the first send must finish the growth");
        assert_eq!(setup.fill(5), 7, "{step}");
        setup.expect(0..12, 12);
        setup.check_healthy(8, step);
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_second_growth_right_after_a_dead_grower() {
    for step in STEPS {
        for unread in [0, 3] {
            let context = format!("{step}, {unread} unread");
            let setup = Setup::new("regrow", 4);
            let _no_sweeps = NoSweeps::new(&setup.mine);
            setup.send(0..unread, 12);
            kill_while_growing(&setup, step, 8);
            // Whoever takes the lock next finishes the dead growth first.
            if step != STEPS[0] && unread > 0 {
                setup.refused(16);
                assert_eq!(setup.info().capacity, 8, "{context}");
                setup.expect(0..unread, 12);
                setup.grown(16);
            } else {
                setup.grown(16);
                setup.expect(0..unread, 12);
            }
            setup.check_healthy(16, &context);
        }
    }
}

/// One process dies growing, and the one that goes on with its growth dies too, later on.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_finisher_that_is_killed_too_leaves_the_rest_to_the_next() {
    for first in 1..STEPS.len() {
        for second in first + 1..STEPS.len() {
            let context = format!("{} then {}", STEPS[first], STEPS[second]);
            let setup = Setup::new("twice", 4);
            let _no_sweeps = NoSweeps::new(&setup.mine);
            assert_eq!(setup.fill(0), 4);
            // Started before the first death, but opening the region only after it.
            let mut finisher = TestChild::spawn_with(&[("DMXP_FAILPOINT", STEPS[second])]);
            finisher.answer();
            kill_while_growing(&setup, STEPS[first], 8);
            finisher.send(&format!("open {} {SIZE}", setup.region.0));
            assert_eq!(finisher.killed_by(), Some(libc::SIGKILL), "{context}");

            assert!(setup.try_send(4, 12), "{context}: the sender must finish the growth");
            assert_eq!(setup.fill(5), 7, "{context}");
            setup.expect(0..12, 12);
            setup.check_healthy(8, &context);
        }
    }
}

// ── The growing process is paused ────────────────────────────────────────────

#[cfg(debug_assertions)]
#[test]
#[serial]
fn while_a_grower_is_paused_old_messages_arrive_and_senders_wait() {
    for step in ["grow.sealed", "grow.filled", "grow.recorded", "grow.moved", "grow.counted"] {
        let setup = Setup::new("paused", 8);
        setup.send(0..3, 12);
        let mut child = setup.child("");
        let mut grower = setup.grower(&format!("stop:{step}"));
        grower.send("grow 0 16");
        grower.wait_until_stopped();

        let here = send_elsewhere(&setup.producer, message(3, 12));
        child.send("send 7 10");
        let early = here.recv_timeout(Duration::from_millis(300)).ok();
        assert!(!matches!(early, Some(Ok(()))), "{step}: sent into a sealed channel");
        let early_child = child.try_answer(Duration::from_millis(1));
        assert_ne!(early_child.as_deref(), Some("ok"), "{step}: sent into a sealed channel");

        // Neither a live pause nor recovery may disturb the old ring.
        let receiving = Instant::now();
        setup.expect(0..3, 12);
        assert!(receiving.elapsed() < Duration::from_secs(2), "{step}: receivers waited");

        grower.signal(libc::SIGCONT);
        assert_eq!(grower.answer(), "16", "{step}");
        let here = early.unwrap_or_else(|| here.recv_timeout(PATIENCE).expect("the sender is stuck"));
        let there = early_child.unwrap_or_else(|| child.answer());
        let mut expected = Vec::new();
        // A refused send left nothing behind; a successful one arrives once.
        if here.is_ok() {
            expected.push(message(3, 12));
        }
        if there == "ok" {
            expected.push(vec![7; 10]);
        }
        let mut got: Vec<_> = std::iter::from_fn(|| setup.consumer.receive().unwrap()).collect();
        got.sort();
        expected.sort();
        assert_eq!(got, expected, "{step}: {here:?}, {there}");
        setup.check_healthy(16, step);
        assert_eq!(setup.counters(), ChannelCounters::default(), "{step}");
    }
}

/// Past the ten seconds that anyone waits for `admin.lock`: a sender may give up, cleanly.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_that_gives_up_on_a_paused_grower_sends_nothing() {
    let setup = Setup::new("giveup", 4);
    setup.send(0..2, 12);
    let mut grower = setup.grower("stop:grow.sealed");
    grower.send("grow 0 8");
    grower.wait_until_stopped();
    let sending = send_elsewhere(&setup.producer, message(9, LARGE));
    let early = sending.recv_timeout(Duration::from_millis(10_500)).ok();
    // Still nothing may be wrong with receiving.
    setup.expect(0..2, 12);
    let polled = Instant::now();
    assert_eq!(setup.consumer.receive_timeout(Duration::from_millis(100)).unwrap(), None);
    assert!(polled.elapsed() < Duration::from_secs(2));
    grower.signal(libc::SIGCONT);
    assert_eq!(grower.answer(), "8");
    let result = early.unwrap_or_else(|| sending.recv_timeout(PATIENCE).expect("the sender is stuck"));
    match result {
        Ok(()) => setup.expect(9..10, LARGE),
        Err(err) => println!("gave up: {err}"),
    }
    setup.expect_empty();
    assert_eq!(setup.unacknowledged(), 0, "the refused payload stayed in the store");
    setup.check_healthy(8, "gave up");
}

// ── Senders and receivers killed or paused around a growth ───────────────────

#[cfg(debug_assertions)]
#[test]
#[serial]
fn senders_and_receivers_that_died_before_a_growth_block_nobody() {
    for length in [100, LARGE] {
        for (step, receives) in [
            ("send.claimed", false),
            ("send.written", false),
            ("receive.claimed", true),
            ("receive.copied", true),
        ] {
            let context = format!("{length} bytes, {step}");
            let setup = Setup::new("deadthen", 4);
            // So that the growth itself meets the abandoned slot.
            let no_sweeps = NoSweeps::new(&setup.mine);
            let mut victim = setup.child(step);
            setup.send(0..2, length);
            victim.send(&if receives { "receive".into() } else { format!("send 7 {length}") });
            assert_eq!(victim.killed_by(), Some(libc::SIGKILL), "{context}");
            let mut grower = setup.grower("");
            assert_eq!(grower.ask("grow 0 8"), "8", "{context}");
            drop(grower);
            setup.send(2..10, length);
            drop(no_sweeps);

            setup.expect(receives as u32..2, length);
            for n in 2..10 {
                // The first one may have to wait for the dead sender's slot to be skipped.
                let got = setup.consumer.receive_timeout(PATIENCE).unwrap();
                assert!(got == Some(message(n, length)), "{context}: {n}, got {}", describe(&got));
            }
            setup.expect_empty();
            let expected = ChannelCounters {
                lost_messages: receives as u64,
                recovered_slots: 1,
                ..Default::default()
            };
            assert_eq!(setup.counters(), expected, "{context}");
            // The old ring is finished with, so it grows again.
            setup.grown(16);
            setup.check_healthy(16, &context);
            assert_eq!(setup.counters(), expected, "{context}");
        }
    }
}

/// The same, for processes that die in the ring that a growth made.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn senders_and_receivers_that_die_in_the_new_ring_block_nobody() {
    for (step, receives) in [("send.claimed", false), ("receive.claimed", true)] {
        let setup = Setup::new("deadafter", 2);
        // Opened before the growth.
        let mut victim = setup.child(step);
        setup.grown(4);
        victim.send(if receives { "batch 9 10 1" } else { "send 7 10" });
        if receives {
            assert_eq!(victim.answer(), "ok");
            victim.send("receive");
        }
        assert_eq!(victim.killed_by(), Some(libc::SIGKILL), "{step}");
        setup.producer.send([8; 10]).unwrap();
        assert_eq!(setup.receive_byte(), (8, 10), "{step}");
        // A dead receiver's slot holds nobody up yet, so it may still be unrepaired.
        until("the repair", || (setup.counters().recovered_slots == 1).then_some(()));
        let expected = ChannelCounters {
            lost_messages: receives as u64,
            recovered_slots: 1,
            ..Default::default()
        };
        assert_eq!(setup.counters(), expected, "{step}");
        setup.check_healthy(4, step);
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_paused_with_a_claim_keeps_its_slot_in_the_old_ring() {
    for (step, length) in [("send.claimed", 100), ("send.written", 100), ("send.claimed", LARGE)] {
        let context = format!("{length} bytes, {step}");
        let setup = Setup::new("pausedtx", 4);
        let mut child = setup.child(&format!("stop:{step}"));
        setup.send(0..1, 12);
        child.send(&format!("send 7 {length}"));
        child.wait_until_stopped();
        setup.grown(8);
        setup.send(1..3, 12);
        setup.expect(0..1, 12);
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(1200) {
            assert_eq!(setup.mine.recover().unwrap(), 0, "{context}");
            let got = setup.consumer.receive_timeout(Duration::from_millis(30)).unwrap();
            assert!(got.is_none(), "{context}: overtook a live sender: {}", describe(&got));
            setup.refused(16);
        }
        assert_eq!(setup.counters(), ChannelCounters::default(), "{context}");

        child.signal(libc::SIGCONT);
        assert_eq!(child.answer(), "ok", "{context}");
        assert_eq!(setup.receive_byte(), (7, length), "{context}");
        setup.expect(1..3, 12);
        drop(child);
        setup.grown(16);
        setup.check_healthy(16, &context);
        assert_eq!(setup.counters(), ChannelCounters::default(), "{context}");
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_receiver_paused_with_a_claim_keeps_its_slot_in_the_old_ring() {
    for length in [100, LARGE] {
        let setup = Setup::new("pausedrx", 4);
        let mut child = setup.child("stop:receive.claimed");
        setup.producer.send(vec![1; length]).unwrap();
        setup.send(2..5, length);
        child.send("receive");
        child.wait_until_stopped();
        setup.grown(8);
        // The new ring is free, whatever happens in the old one.
        assert_eq!(setup.fill(5), 8);
        setup.expect(2..5, length);
        setup.expect(5..13, 12);
        for _ in 0..50 {
            assert_eq!(setup.mine.recover().unwrap(), 0);
            setup.refused(16);
        }
        child.signal(libc::SIGCONT);
        assert_eq!(child.answer(), format!("1 {length}"), "it still gets the right data");
        drop(child);
        setup.grown(16);
        setup.check_healthy(16, "resumed");
        assert_eq!(setup.counters(), ChannelCounters::default());
    }
}

/// Paused after saying which position it wants, but before taking it. The position is still
/// free when it goes on, and only the rest of `tail` says that the ring is another one.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_paused_before_its_claim_sends_into_the_new_ring() {
    for (step, command, copies) in [
        ("send.announced", "send 7 10", 1),
        ("send.stored", "send 7 5000", 1),
        ("send.announced", "batch 7 10 2", 2),
    ] {
        for (growths, others) in [(1, 0), (1, 2), (2, 0)] {
            let context = format!("{command} at {step}, {growths} growths, {others} others");
            let setup = Setup::new("announcedtx", 2);
            let mut child = setup.child(&format!("stop:{step}"));
            child.send(command);
            child.wait_until_stopped();
            for growth in 1..=growths {
                setup.grown(2 << growth);
            }
            setup.send(0..others, 12);
            child.signal(libc::SIGCONT);
            assert_eq!(child.answer(), "ok", "{context}");
            setup.expect(0..others, 12);
            for _ in 0..copies {
                let got = setup.consumer.receive().unwrap().expect(&context);
                assert_eq!(got[0], 7, "{context}");
            }
            drop(child);
            setup.check_healthy(2 << growths, &context);
        }
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_receiver_paused_before_its_claim_gets_the_next_message() {
    for taken_meanwhile in [false, true] {
        let setup = Setup::new("announcedrx", 4);
        let mut child = setup.child("stop:receive.announced");
        for byte in 1..=3 {
            setup.producer.send([byte; 10]).unwrap();
        }
        child.send("receive");
        child.wait_until_stopped();
        setup.grown(8);
        setup.producer.send([4; 10]).unwrap();
        if taken_meanwhile {
            for byte in 1..=3 {
                assert_eq!(setup.receive_byte(), (byte, 10));
            }
            // Its claim isn't made yet, so it holds nothing up.
            setup.grown(16);
        }
        child.signal(libc::SIGCONT);
        let first = if taken_meanwhile { 4 } else { 1 };
        assert_eq!(child.answer(), format!("{first} 10"));
        for byte in first + 1..=4 {
            assert_eq!(setup.receive_byte(), (byte, 10));
        }
        setup.expect_empty();
        assert_eq!(setup.counters(), ChannelCounters::default());
    }
}

/// Paused on the way to sleep: the growth and the message come in between.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_receiver_paused_on_the_way_to_sleep_finds_the_new_ring() {
    for step in ["wait.registering", "wait.registered", "wait.sleeping", "wait.leaving"] {
        let setup = Setup::new("dozing", 2);
        let mut child = setup.child(&format!("stop:{step}"));
        child.send("receive_blocking");
        child.wait_until_stopped();
        setup.grown(4);
        setup.producer.send([5; 10]).unwrap();
        child.signal(libc::SIGCONT);
        assert_eq!(child.answer(), "5 10", "{step}");
        drop(child);
        setup.check_healthy(4, step);
    }
}

// ── Under load ───────────────────────────────────────────────────────────────

const STRESS_SIZE: usize = 32 * MB;
const FIRST: usize = 16;
const LAST: usize = 4096;

/// Processes that send and receive without end on channel 0, and write down the IDs.
struct Load {
    region: TestRegion,
    logs: PathBuf,
    started: u64,
}

impl Load {
    fn new(tag: &str) -> Self {
        let region = TestRegion::new(tag);
        let logs = std::env::temp_dir().join(format!("dmxp_{}", region.0));
        std::fs::create_dir_all(&logs).unwrap();
        Self { region, logs, started: 0 }
    }

    /// A sender stops by itself after `lasting`, if given, and then answers.
    fn start(&mut self, sends: bool, lasting: Option<Duration>) -> (TestChild, PathBuf) {
        self.started += 1;
        let log = self.logs.join(self.started.to_string());
        let mut child = TestChild::with_region(&self.region, STRESS_SIZE);
        if sends {
            child.ok(&format!("producer 0 {FIRST}"));
            let time = lasting.map_or(String::new(), |time| time.as_millis().to_string());
            child.send(&format!("flood {} {} {time}", self.started, log.display()));
        } else {
            child.ok("consumer 0");
            child.send(&format!("drain {}", log.display()));
        }
        (child, log)
    }
}

impl Drop for Load {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.logs);
    }
}

/// Nothing damaged, nothing twice, and each consumer got each producer's messages in order.
/// Returns every ID, sorted.
fn check_received(logs: &[Vec<u64>]) -> Vec<u64> {
    let mut all = Vec::new();
    for ids in logs {
        let mut last: HashMap<u64, u64> = HashMap::new();
        for &id in ids {
            assert_ne!(id, u64::MAX, "a damaged message");
            if let Some(previous) = last.insert(id >> 32, id) {
                assert!(previous < id, "{id:x} after {previous:x}");
            }
        }
        all.extend_from_slice(ids);
    }
    all.sort_unstable();
    let twice = all.windows(2).filter(|pair| pair[0] == pair[1]).count();
    assert_eq!(twice, 0, "messages delivered twice");
    all
}

fn logged(path: &Path) -> u64 {
    std::fs::metadata(path).map_or(0, |log| log.len() / 8)
}

#[test]
#[serial]
fn growing_under_load_delivers_everything_once_and_in_order() {
    let mut load = Load::new("load");
    let setup = Setup::over(TestRegion(load.region.0.clone()), STRESS_SIZE, FIRST);
    let lasting = Duration::from_secs(9);
    let start = Instant::now();
    let mut senders: Vec<_> = (0..3).map(|_| load.start(true, Some(lasting))).collect();
    let receivers: Vec<_> = (0..2).map(|_| load.start(false, None)).collect();
    let mut grower = setup.grower("");

    for (number, capacity) in std::iter::successors(Some(FIRST * 2), |c| (*c < LAST).then(|| c * 2)).enumerate() {
        std::thread::sleep((Duration::from_millis(900) * (number as u32 + 1)).saturating_sub(start.elapsed()));
        until("the old ring to be read", || {
            let answer = grower.ask(&format!("grow 0 {capacity}"));
            if answer.starts_with("error GrowthPending") {
                return None;
            }
            assert_eq!(answer, capacity.to_string());
            Some(())
        });
    }

    let sent: Vec<u64> = senders
        .iter_mut()
        .flat_map(|(child, log)| {
            assert_eq!(child.answer(), "ok", "a sender failed");
            read_log(log)
        })
        .collect();
    until("every message", || {
        (receivers.iter().map(|(_, log)| logged(log)).sum::<u64>() >= sent.len() as u64).then_some(())
    });
    // Long enough for one too many to show.
    std::thread::sleep(Duration::from_millis(100));
    let received: Vec<Vec<u64>> = receivers
        .into_iter()
        .map(|(mut child, log)| {
            child.kill();
            read_log(&log)
        })
        .collect();
    let received = check_received(&received);
    let mut sent = sent;
    sent.sort_unstable();
    println!("{} messages across 8 growths", sent.len());
    assert!(sent.len() > 2 * LAST, "too little load to mean anything");
    assert!(received == sent, "{} sent, {} received", sent.len(), received.len());
    assert_eq!(setup.info().capacity, LAST);
    drop((senders, grower));
    assert_eq!(setup.counters(), ChannelCounters::default());
    assert_eq!(setup.unacknowledged(), 0);
    setup.check_healthy(LAST, "after the load");
}

/// Like `crash_stress.rs`, with processes that grow the channel and die too.
#[test]
#[serial]
fn growing_under_load_with_random_kills_loses_only_what_is_counted() {
    const ROUNDS: usize = 5;
    const ROUND: Duration = Duration::from_secs(2);
    let seed = std::env::var("DMXP_STRESS_SEED").map_or_else(|_| fastrand::u64(..), |n| n.parse().unwrap());
    println!("DMXP_STRESS_SEED={seed}");
    let mut random = fastrand::Rng::with_seed(seed);
    let mut load = Load::new("loadkill");
    let setup = Setup::over(TestRegion(load.region.0.clone()), STRESS_SIZE, FIRST);
    let marker = u64::MAX - 1;
    let (mut wanted, mut grown, mut growers_died) = (FIRST * 2, 0, 0);

    for round in 0..ROUNDS {
        let before = setup.counters();
        let mut workers: Vec<_> = (0..6).map(|i| (i < 3, load.start(i < 3, None))).collect();
        let (mut sent, mut received) = (Vec::new(), Vec::new());
        let mut killed = [0u64; 2];
        let mut finish = |(sends, (mut child, log)): (bool, (TestChild, PathBuf))| {
            child.kill();
            killed[sends as usize] += 1;
            if sends { sent.push(read_log(&log)) } else { received.push(read_log(&log)) }
        };
        let end = Instant::now() + ROUND;
        let mut next_growth = Instant::now() + Duration::from_millis(random.u64(0..300));
        while Instant::now() < end {
            std::thread::sleep(Duration::from_micros(random.u64(0..30_000)));
            let index = random.usize(..workers.len());
            let sends = workers[index].0;
            finish(std::mem::replace(&mut workers[index], (sends, load.start(sends, None))));

            if Instant::now() < next_growth {
                continue;
            }
            next_growth += Duration::from_millis(random.u64(200..800));
            // Half of them die at a step of their own choosing (only in debug builds), some of
            // the others whenever the kill happens to hit.
            let step = if random.bool() {
                ["prepared", "logged", "sealed", "filled", "recorded", "moved", "counted", "opened", "finished"]
                    [random.usize(..9)]
            } else {
                ""
            };
            let mut grower = TestChild::with_failpoint(&load.region, STRESS_SIZE, &format!("grow.{step}"));
            grower.send(&format!("grow 0 {wanted}"));
            let patience = if step.is_empty() && random.bool() { random.u64(0..2000) } else { 2_000_000 };
            match grower.try_answer(Duration::from_micros(patience)) {
                Some(answer) if answer == wanted.to_string() => {
                    grown += 1;
                    wanted = LAST.min(wanted * 2);
                }
                Some(answer) => assert!(answer.starts_with("error GrowthPending"), "{answer}"),
                None => growers_died += 1,
            }
        }
        workers.into_iter().for_each(&mut finish);

        // Nobody is left. What is queued must come out, and then the channel must work.
        let mut rest = Vec::new();
        until("room for the last message", || {
            match setup.producer.send(marker.to_le_bytes()) {
                Ok(()) => return Some(()),
                Err(err) => assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "{err}"),
            }
            if let Some(message) = setup.consumer.receive().unwrap() {
                rest.push(checked_id(&message));
            }
            None
        });
        loop {
            let message = setup.consumer.receive_timeout(PATIENCE).unwrap();
            let message = message.expect("the channel is blocked for receivers");
            if message == marker.to_le_bytes() {
                break;
            }
            rest.push(checked_id(&message));
        }
        setup.expect_empty();
        received.push(rest);
        let seen = check_received(&received);

        setup.mine.recover().unwrap();
        let after = setup.counters();
        let lost = after.lost_messages - before.lost_messages;
        let recovered = after.recovered_slots - before.recovered_slots;
        let sent: Vec<u64> = sent.into_iter().flatten().collect();
        let missing = sent.iter().filter(|id| seen.binary_search(id).is_err()).count() as u64;
        let context = format!("round {round}: {killed:?} killed, {after:?}");
        // A consumer killed between receiving a message and writing it down also loses it.
        assert!(missing <= lost + killed[0], "{context}: {missing} missing, {lost} counted");
        assert!(lost <= killed[0], "{context}: each consumer holds one slot at most");
        assert!(recovered <= killed[0] + killed[1], "{context}");
        // A sender killed between sending a message and writing it down.
        let unknown = seen.len() as u64 + missing - sent.len() as u64;
        assert!(unknown <= killed[1], "{context}: {unknown} messages that nobody sent");
        assert_eq!(after.corrupt_messages, 0, "{context}");
        assert_eq!(setup.mine.processes().len(), 1, "{context}");
        assert_eq!(setup.waiters(), 0, "{context}");
    }
    let capacity = setup.info().capacity;
    println!("{grown} growths seen through, {growers_died} growers died, capacity {capacity}");
    assert!(capacity >= FIRST << 3, "it hardly grew: {capacity}");
    assert_eq!(setup.grow(LAST).unwrap(), LAST);
    setup.check_healthy(LAST, "after the kills");
}
