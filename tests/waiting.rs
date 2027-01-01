//! Calls that wait: for room in a full channel, and for a message in an empty one. They must
//! succeed as soon as they can, end in time, and notice when waiting has become pointless.

mod common;

use common::{NoSweeps, TestChild, TestRegion, MB, PATIENCE};
use dmxp::Core::alloc::SharedMemoryAllocator;
use dmxp::Core::region::Region;
use dmxp::MPMC::Buffer::layout::ChannelEntry;
use dmxp::MPMC::Buffer::Slot;
use dmxp::{ChannelBuilder, Consumer, DmxpError, Producer};
use serial_test::serial;
use std::io;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

const CAPACITY: usize = 4;
const LARGE: usize = 5000;
/// Long enough for a call that doesn't wait to return, and for one that waits to start.
const SOON: Duration = Duration::from_millis(50);

type Send = fn(&Producer, Duration) -> io::Result<()>;

/// Every way to send within a limit: a small message, a large one, and two at once.
const SENDS: [(&str, Send); 3] = [
    ("one", |producer, limit| producer.send_timeout([9], limit)),
    ("large", |producer, limit| producer.send_timeout([9; LARGE], limit)),
    ("batch", |producer, limit| producer.send_batch_timeout(&[&[9], &[9; LARGE]], limit)),
];

/// A region with channel 0, full of messages 0 to 3, open in this process.
struct Full {
    producer: Producer,
    consumer: Consumer,
    allocator: SharedMemoryAllocator,
    region: TestRegion,
}

impl Full {
    fn new(tag: &str) -> Self {
        let region = TestRegion::new(tag);
        let builder = ChannelBuilder::new(0).region(&region.0).region_size(MB).capacity(CAPACITY);
        let producer = builder.clone().producer().unwrap();
        let consumer = builder.consumer().unwrap();
        let allocator = SharedMemoryAllocator::from_region(Region::open(&region.0, MB).unwrap());
        for i in 0..CAPACITY {
            producer.try_send([i as u8]).unwrap();
        }
        Self { producer, consumer, allocator, region }
    }

    /// Start `send` in another thread, and check that it waits.
    fn blocked(&self, send: Send, limit: Duration) -> mpsc::Receiver<io::Result<()>> {
        let (producer, (tx, rx)) = (self.producer.clone(), mpsc::channel());
        std::thread::spawn(move || {
            let result = send(&producer, limit);
            drop(producer); // So that the region is closed when the test goes on.
            let _ = tx.send(result);
        });
        assert!(rx.recv_timeout(SOON).is_err(), "it doesn't wait");
        rx
    }

    fn drain(&self) -> Vec<(u8, usize)> {
        std::iter::from_fn(|| self.consumer.try_receive().unwrap())
            .map(|message| (message[0], message.len()))
            .collect()
    }

    fn entry(&self) -> &ChannelEntry {
        // SAFETY: the header lives as long as `self.allocator`.
        unsafe { &(*self.allocator.header_ptr()).channels[0] }
    }

    fn slot(&self, index: usize) -> &Slot {
        // SAFETY: inside the channel's slots, which live as long as `self.allocator`.
        unsafe {
            let band = self.allocator.shm().as_ptr().add(self.entry().band_offset as usize);
            &*(band as *const Slot).add(index)
        }
    }
}

fn finish(blocked: mpsc::Receiver<io::Result<()>>) -> io::Result<()> {
    blocked.recv_timeout(PATIENCE).expect("the sender is still blocked")
}

fn error<T>(result: io::Result<T>) -> DmxpError {
    let err = result.err().expect("should fail");
    DmxpError::from_io(&err).unwrap_or_else(|| panic!("not a DmxpError: {err}")).clone()
}

// ── Sending ──────────────────────────────────────────────────────────────────

#[test]
#[serial]
fn a_sender_waits_until_there_is_room() {
    for (case, send) in SENDS {
        let full = Full::new("room");
        let blocked = full.blocked(send, Duration::MAX);
        assert_eq!(full.consumer.receive().unwrap(), [0]);
        let expected = if case == "batch" {
            // One slot isn't enough for two messages, and nothing is sent by halves.
            assert!(blocked.recv_timeout(SOON).is_err(), "{case}");
            assert_eq!(full.entry().tail.load(SeqCst), 4, "{case}");
            assert_eq!(full.consumer.receive().unwrap(), [1]);
            vec![(2, 1), (3, 1), (9, 1), (9, LARGE)]
        } else {
            vec![(1, 1), (2, 1), (3, 1), (9, if case == "large" { LARGE } else { 1 })]
        };
        finish(blocked).unwrap();
        assert_eq!(full.drain(), expected, "{case}");
    }
}

#[test]
#[serial]
fn a_sender_gives_up_in_time_and_leaves_nothing() {
    let full = Full::new("intime");
    let limit = Duration::from_millis(40);
    for (case, send) in SENDS {
        for limit in [Duration::ZERO, Duration::from_nanos(1), Duration::from_micros(20), limit] {
            let start = Instant::now();
            let err = send(&full.producer, limit).unwrap_err();
            let took = start.elapsed();
            assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "{case}");
            assert_eq!(error::<()>(Err(err)), DmxpError::ChannelFull, "{case}");
            assert!(took >= limit && took < limit + Duration::from_secs(1), "{case}: {limit:?}, {took:?}");
        }
    }
    assert_eq!(full.allocator.region().store().shared_stats().unacked_entries, 0);
    assert_eq!(full.drain(), [(0, 1), (1, 1), (2, 1), (3, 1)]);
}

#[test]
#[serial]
fn send_waits_for_five_seconds_and_try_send_not_at_all() {
    let full = Full::new("five");
    let took = |send: &dyn Fn() -> io::Result<()>| {
        let start = Instant::now();
        assert_eq!(error(send()), DmxpError::ChannelFull);
        start.elapsed()
    };
    assert!(took(&|| full.producer.try_send("x")) < Duration::from_secs(1));
    assert!(took(&|| full.producer.try_send_batch(&[b"x"])) < Duration::from_secs(1));
    std::thread::scope(|scope| {
        let one = scope.spawn(|| full.producer.send("x"));
        let waited = took(&|| full.producer.send_batch(&[b"x"]));
        assert!((5.0..7.0).contains(&waited.as_secs_f64()), "{waited:?}");
        assert_eq!(error(one.join().unwrap()), DmxpError::ChannelFull);
    });
}

#[test]
#[serial]
fn waiting_is_pointless_for_some_errors() {
    let full = Full::new("pointless");
    let start = Instant::now();
    for limit in [Duration::ZERO, Duration::MAX] {
        let err = full.producer.send_batch_timeout(&[&b"x"[..]; CAPACITY + 1], limit).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
        let huge = vec![0; 33 * MB];
        let err = error(full.producer.send_timeout(&huge, limit));
        assert!(matches!(err, DmxpError::MessageTooLarge { .. }), "{err}");
        let err = error(full.producer.send_batch_timeout(&[b"x", &huge], limit));
        assert!(matches!(err, DmxpError::MessageTooLarge { .. }), "{err}");
        full.producer.send_batch_timeout(&[], limit).expect("nothing to send is no error");
    }
    assert!(start.elapsed() < Duration::from_secs(4));
}

#[test]
#[serial]
fn a_reset_ends_the_waiting() {
    for (case, send) in SENDS {
        let full = Full::new("reset");
        let blocked = full.blocked(send, Duration::MAX);
        Region::reset(&full.region.0, true).unwrap();
        assert_eq!(error(finish(blocked)), DmxpError::RegionReset, "{case}");
    }
}

#[test]
#[serial]
fn a_growth_ends_the_waiting() {
    for (case, send) in SENDS {
        let full = Full::new("growth");
        let blocked = full.blocked(send, Duration::MAX);
        full.allocator.grow_channel(0, 2 * CAPACITY).unwrap();
        finish(blocked).unwrap();
        assert_eq!(full.drain().len(), if case == "batch" { 6 } else { 5 }, "{case}");
    }
}

/// Memory that no receiver can repair must not make a sender wait for ever.
#[test]
#[serial]
fn damage_ends_the_waiting() {
    for (case, send) in SENDS {
        for damage in ["an older slot", "a slot below zero", "head", "head far behind"] {
            let full = Full::new("damage");
            let blocked = full.blocked(send, Duration::MAX);
            match damage {
                "an older slot" => full.slot(0).sequence.store(3, SeqCst),
                "a slot below zero" => full.slot(0).sequence.store(u64::MAX, SeqCst),
                "head" => full.entry().head.store(5, SeqCst),
                _ => full.entry().head.store(u64::MAX - 20, SeqCst),
            }
            let expected = DmxpError::ChannelDamaged { channel: 0 };
            assert_eq!(error(finish(blocked)), expected, "{case}, {damage}");
        }
    }
}

/// A paused receiver is no damage, and nor is a sender that is still writing.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_waits_for_a_slow_process() {
    let full = Full::new("slow");
    let mut slow = TestChild::with_failpoint(&full.region, MB, "stop:receive.claimed");
    slow.ok("consumer 0");
    slow.send("receive");
    slow.wait_until_stopped();
    let blocked = full.blocked(SENDS[0].1, Duration::MAX);
    for i in 1..CAPACITY {
        assert_eq!(full.consumer.receive().unwrap(), [i as u8]);
    }
    assert!(blocked.recv_timeout(Duration::from_millis(1500)).is_err(), "its slot isn't free");
    slow.signal(libc::SIGCONT);
    finish(blocked).unwrap();
    assert_eq!(slow.answer(), "0 1");
    assert_eq!(full.drain(), [(9, 1)]);
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_waiting_sender_gets_past_a_dead_receivers_slot() {
    for (case, send) in SENDS {
        let full = Full::new("dead");
        let _no_sweeps = NoSweeps::new(full.allocator.region());
        let mut child = TestChild::with_failpoint(&full.region, MB, "receive.claimed");
        child.ok("consumer 0");
        child.send("receive");
        assert_eq!(child.killed_by(), Some(libc::SIGKILL));
        assert_eq!(full.consumer.receive().unwrap(), [1]);
        send(&full.producer, PATIENCE).unwrap_or_else(|err| panic!("{case}: {err}"));
        assert_eq!(full.allocator.region().channel_counters(0).unwrap().lost_messages, 1);
    }
}

#[test]
#[serial]
fn a_sender_killed_while_it_waits_leaves_nothing() {
    let full = Full::new("killed");
    for length in [1, LARGE] {
        let mut child = TestChild::with_region(&full.region, MB);
        child.ok("producer 0");
        child.send(&format!("send_blocking 7 {length}"));
        assert_eq!(child.try_answer(SOON), None, "it waits");
        child.kill();
    }
    full.allocator.region().recover().unwrap();
    assert_eq!(full.drain(), [(0, 1), (1, 1), (2, 1), (3, 1)]);
    full.producer.send("next").unwrap();
    assert_eq!(full.consumer.receive().unwrap(), b"next");
    assert_eq!(full.allocator.region().store().shared_stats().unacked_entries, 0);
}

/// Many more senders and messages than slots. Each waits for room again and again.
#[test]
#[serial]
fn waiting_senders_all_get_their_turn() {
    const SENDERS: u8 = 8;
    const EACH: usize = 2000;
    let full = Full::new("many");
    full.drain();
    std::thread::scope(|scope| {
        for sender in 0..SENDERS {
            let producer = full.producer.clone();
            scope.spawn(move || {
                for _ in 0..EACH / 2 {
                    producer.send([sender]).unwrap();
                    producer.send_batch(&[&[sender]]).unwrap();
                }
            });
        }
        let mut counts = [0; SENDERS as usize];
        for _ in 0..SENDERS as usize * EACH {
            counts[full.consumer.receive_timeout(PATIENCE).unwrap().unwrap()[0] as usize] += 1;
        }
        assert_eq!(counts, [EACH; SENDERS as usize]);
    });
    assert_eq!(full.drain(), []);
}

// ── Receiving ────────────────────────────────────────────────────────────────

#[test]
#[serial]
fn a_receive_waits_as_long_as_it_should() {
    let full = Full::new("receive");
    full.drain();
    let consumer = &full.consumer;
    let start = Instant::now();
    assert_eq!(consumer.try_receive().unwrap(), None);
    assert!(consumer.try_receive_with_meta().unwrap().is_none());
    assert_eq!(consumer.receive_timeout(Duration::ZERO).unwrap(), None);
    assert!(consumer.peek().unwrap().is_none());
    assert!(start.elapsed() < Duration::from_secs(1));

    let limit = Duration::from_millis(100);
    let waits: [&dyn Fn() -> bool; 3] = [
        &|| consumer.receive_timeout(limit).unwrap().is_none(),
        &|| consumer.receive_timeout_with_meta(limit).unwrap().is_none(),
        &|| consumer.peek_timeout(limit).unwrap().is_none(),
    ];
    for wait in waits {
        let start = Instant::now();
        assert!(wait());
        assert!((limit..limit * 20).contains(&start.elapsed()), "{:?}", start.elapsed());
    }

    full.producer.send("x").unwrap();
    let (meta, message) = consumer.peek_timeout(Duration::MAX).unwrap().unwrap();
    assert_eq!((meta.payload_len, &message[..]), (1, &b"x"[..]));
    let (meta, message) = consumer.receive_with_meta().unwrap();
    assert_eq!((meta.payload_len, &message[..]), (1, &b"x"[..]));
}

/// Without `disconnect_after`, a consumer doesn't care whether there is a producer.
#[test]
#[serial]
fn a_receive_waits_for_a_producer_that_comes_later() {
    let Full { producer, consumer, region, .. } = Full::new("later");
    for i in 0..CAPACITY {
        assert_eq!(consumer.receive().unwrap(), [i as u8]);
    }
    drop(producer);
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || tx.send(consumer.receive()));
    // Longer than the time after which this used to fail.
    assert!(rx.recv_timeout(Duration::from_millis(5500)).is_err());
    let mut child = TestChild::with_region(&region, MB);
    child.ok("producer 0");
    child.ok("send 5 10");
    assert_eq!(rx.recv_timeout(PATIENCE).unwrap().unwrap(), [5; 10]);
}
