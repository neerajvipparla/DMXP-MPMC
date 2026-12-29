//! Processes that are killed, or paused, at every step of sending and receiving. The others
//! must carry on with the right data, and get nothing twice.

mod common;

use common::{TestChild, TestRegion, MB};
use dmxp_mpmc::Core::region::claims::ClaimKind;
use dmxp_mpmc::Core::region::{ChannelCounters, Liveness, Region};
use dmxp_mpmc::DmxpError;
use dmxp_mpmc::MPMC::Buffer::layout::{ChannelEntry, GlobalHeader, RecoveryLog, RECOVERY_LOG_OFFSET};
use dmxp_mpmc::MPMC::{ChannelBuilder, Consumer, Producer};
use serial_test::serial;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

const CAPACITY: usize = 4;
const LARGE: usize = 5000;
/// Far more than recovery needs, even on a busy machine.
const PATIENCE: Duration = Duration::from_secs(10);

/// A region with channel 0 open in this process.
struct Setup {
    producer: Producer,
    consumer: Consumer,
    mine: Arc<Region>,
    region: TestRegion,
}

impl Setup {
    fn new(tag: &str) -> Self {
        Self::over(TestRegion::new(tag))
    }

    fn over(region: TestRegion) -> Self {
        let mine = Region::open(&region.0, MB).unwrap();
        let producer = builder(&region).with_capacity(CAPACITY).build_producer().unwrap();
        let consumer = builder(&region).build_consumer().unwrap();
        Self { producer, consumer, mine, region }
    }

    /// A child that is killed or paused at `failpoint`, with channel 0 open both ways.
    fn child(&self, failpoint: &str) -> TestChild {
        let mut child = TestChild::with_failpoint(&self.region, MB, failpoint);
        child.ok(&format!("producer 0 {CAPACITY}"));
        child.ok("consumer 0");
        child
    }

    fn entry(&self) -> &ChannelEntry {
        // SAFETY: the mapping starts with the header and lives as long as `self.mine`.
        unsafe { &(*(self.base() as *const GlobalHeader)).channels[0] }
    }

    fn base(&self) -> *const u8 {
        let allocator = dmxp_mpmc::Core::alloc::SharedMemoryAllocator::from_region(Arc::clone(&self.mine));
        allocator.header_ptr() as *const u8
    }

    fn counters(&self) -> ChannelCounters {
        self.mine.channel_counters(0).unwrap()
    }

    /// Send, retrying while the channel is full.
    fn send(&self, byte: u8, length: usize) {
        until("room for a message", || match self.producer.send(vec![byte; length]) {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => None,
            result => Some(result.unwrap()),
        });
    }

    /// The next message, which must consist of one repeated byte.
    fn receive(&self) -> (u8, usize) {
        let message = self.consumer.receive_timeout(PATIENCE).unwrap().expect("a message in time");
        assert!(message.iter().all(|&byte| byte == message[0]), "torn message");
        (message[0], message.len())
    }

    /// Everything works, for several laps, and nobody but us is left in the tables.
    fn check_healthy(&self, context: &str) {
        assert_eq!(self.consumer.receive().unwrap(), None, "{context}: an extra message");
        for i in 0..3 * CAPACITY {
            let length = if i % 3 == 0 { LARGE } else { 10 };
            self.send(i as u8, length);
            assert_eq!(self.receive(), (i as u8, length), "{context}");
        }
        for i in 0..CAPACITY {
            self.producer.send([i as u8]).unwrap_or_else(|err| panic!("{context}: {err}"));
        }
        for i in 0..CAPACITY {
            assert_eq!(self.receive().0, i as u8, "{context}");
        }
        self.mine.recover().unwrap();
        assert_eq!(self.mine.processes().len(), 1, "{context}");
        let busy = |state: &_| !matches!(state, dmxp_mpmc::Core::region::claims::CellState::Idle { .. });
        assert_eq!(self.mine.claim_cells().filter(|(_, state)| busy(state)).count(), 0, "{context}");
        assert_eq!(self.entry().waiters.load(SeqCst), 0, "{context}");
    }
}

fn builder(region: &TestRegion) -> ChannelBuilder {
    ChannelBuilder::new().with_region(&region.0).with_buffer_size(MB)
}

fn until<T>(what: &str, mut attempt: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(value) = attempt() {
            return value;
        }
        assert!(start.elapsed() < PATIENCE, "waited too long for {what}");
        std::thread::sleep(Duration::from_micros(200));
    }
}

type Received = (io::Result<Vec<u8>>, Instant);

/// Start a blocking receive. If it never ends, `finish` fails instead of hanging the test.
fn receive_blocking(consumer: &Consumer) -> mpsc::Receiver<Received> {
    let (consumer, (tx, rx)) = (consumer.clone(), mpsc::channel());
    std::thread::spawn(move || {
        let result = consumer.receive_blocking();
        drop(consumer); // So that the region is closed when the test goes on.
        let _ = tx.send((result, Instant::now()));
    });
    rx
}

fn finish(blocked: mpsc::Receiver<Received>) -> Received {
    blocked.recv_timeout(PATIENCE).expect("the receiver is still blocked")
}

fn is_blocked(blocked: &mpsc::Receiver<Received>) -> bool {
    blocked.try_recv().is_err()
}

fn is_disconnected<T: std::fmt::Debug>(result: io::Result<T>) -> bool {
    matches!(result, Err(err) if DmxpError::from_io(&err) == Some(&DmxpError::Disconnected))
}

/// Keeps every maintenance thread from looking for dead processes, by pretending that another
/// one just did. What still works then is due to the stuck senders and receivers themselves.
struct NoSweeps(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);

impl NoSweeps {
    fn new(setup: &Setup) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let (stopped, region) = (Arc::clone(&stop), Arc::clone(&setup.mine));
        let base = setup.base() as usize;
        let thread = std::thread::spawn(move || {
            // SAFETY: inside the mapping, which `region` keeps alive.
            let log = unsafe { &*((base + RECOVERY_LOG_OFFSET) as *const RecoveryLog) };
            while !stopped.load(SeqCst) {
                let mut now = libc::timespec { tv_sec: 0, tv_nsec: 0 };
                // SAFETY: a valid destination.
                unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
                log.last_sweep_ns.store(now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64, SeqCst);
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(region);
        });
        // Let a sweep that already started finish.
        std::thread::sleep(Duration::from_millis(20));
        Self(stop, Some(thread))
    }
}

impl Drop for NoSweeps {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
        self.1.take().unwrap().join().unwrap();
    }
}

// ── Killed while sending ─────────────────────────────────────────────────────

/// Send `command` to a child that dies at `step`, with one message before and one after it.
/// Expect `delivered` messages from the child, and `recovered` repaired slots.
#[cfg(debug_assertions)]
fn check_killed_sender(step: &str, command: &str, length: usize, delivered: usize, recovered: u64) {
    let context = format!("{command} killed at {step}");
    let setup = Setup::new("send");
    setup.send(1, 10);
    let mut child = setup.child(step);
    child.send(command);
    assert_eq!(child.killed_by(), Some(libc::SIGKILL), "{context}");

    assert_eq!(setup.receive(), (1, 10), "{context}");
    setup.send(2, 10);
    for _ in 0..delivered {
        assert_eq!(setup.receive(), (7, length), "{context}");
    }
    assert_eq!(setup.receive(), (2, 10), "{context}");
    setup.check_healthy(&context);
    let expected = ChannelCounters { recovered_slots: recovered, ..Default::default() };
    assert_eq!(setup.counters(), expected, "{context}");
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_killed_at_any_step_blocks_nobody() {
    for (step, delivered, recovered) in [
        ("send.stored", 0, 0),
        ("cell.changing", 0, 0),
        ("send.announced", 0, 0),
        ("send.claimed", 0, 1),
        ("send.written", 0, 1),
        ("send.published", 1, 0),
        ("cell.clearing", 1, 0),
    ] {
        check_killed_sender(step, "send 7 100", 100, delivered, recovered);
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_of_a_large_message_killed_at_any_step_blocks_nobody() {
    for (step, delivered, recovered) in [
        ("send.storing", 0, 0),
        ("send.stored", 0, 0),
        ("send.announced", 0, 0),
        ("send.claimed", 0, 1),
        ("send.written", 0, 1),
        ("send.published", 1, 0),
    ] {
        check_killed_sender(step, "send 7 5000", LARGE, delivered, recovered);
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_batch_sender_killed_at_any_step_blocks_nobody() {
    for (step, delivered, recovered) in [
        ("send.announced", 0, 0),
        ("send.claimed", 0, 3),
        ("send.published", 1, 2),
        ("send.written@1", 1, 2),
        ("send.published@1", 2, 1),
        ("send.published@2", 3, 0),
    ] {
        check_killed_sender(step, "batch 7 100 3", 100, delivered, recovered);
    }
}

/// Without help from the maintenance thread, and with another message already behind the
/// abandoned slot, so that no wakeup is coming.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_blocked_receiver_gets_past_a_dead_senders_slot() {
    let setup = Setup::new("blockedrx");
    let _no_sweeps = NoSweeps::new(&setup);
    let mut child = setup.child("stop:send.claimed");
    child.send("send 7 10");
    until("the claim", || (setup.entry().tail.load(SeqCst) == 1).then_some(()));
    let blocked = receive_blocking(&setup.consumer);
    setup.send(2, 10);
    std::thread::sleep(Duration::from_millis(150));
    assert!(is_blocked(&blocked), "nobody may overtake a live sender");
    child.kill();
    let killed = Instant::now();
    let (message, received) = finish(blocked);
    assert_eq!(message.unwrap(), vec![2; 10]);
    println!("unblocked {:?} after the kill", received - killed);
    assert!(received - killed < Duration::from_secs(2));
    // A peek gets past it as well, and doesn't take the message.
    let mut child = setup.child("send.claimed");
    child.send("send 7 10");
    child.killed_by();
    setup.send(3, 10);
    assert_eq!(setup.consumer.peek_timeout(PATIENCE).unwrap().unwrap().1, vec![3; 10]);
    assert_eq!(setup.receive(), (3, 10));
}

// ── Killed while receiving ───────────────────────────────────────────────────

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_receiver_killed_at_any_step_blocks_nobody() {
    for length in [100, LARGE] {
        for (step, taken, lost) in [
            ("cell.changing", false, 0),
            ("receive.announced", false, 0),
            ("receive.claimed", true, 1),
            ("receive.copied", true, 1),
            ("receive.acknowledged", true, 1),
            // Too late to tell whether the application got it, so not counted.
            ("receive.released", true, 0),
            ("cell.clearing", true, 0),
            ("receive.finished", true, 0),
        ] {
            let context = format!("{length} bytes, {step}");
            let setup = Setup::new("receive");
            let mut child = setup.child(step);
            for byte in 1..=CAPACITY {
                setup.send(byte as u8, length);
            }
            child.send("receive");
            assert_eq!(child.killed_by(), Some(libc::SIGKILL), "{context}");

            for byte in 1 + taken as usize..=CAPACITY {
                assert_eq!(setup.receive(), (byte as u8, length), "{context}");
            }
            setup.check_healthy(&context);
            let expected = ChannelCounters { lost_messages: lost, recovered_slots: lost, ..Default::default() };
            assert_eq!(setup.counters(), expected, "{context}");
        }
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_gets_past_a_dead_receivers_slot() {
    let setup = Setup::new("blockedtx");
    let _no_sweeps = NoSweeps::new(&setup);
    // One small message, a large one and a batch: each has its own check for room.
    let sends: [&dyn Fn() -> io::Result<()>; 3] = [
        &|| setup.producer.send([9]),
        &|| setup.producer.send([9; LARGE]),
        &|| setup.producer.send_batch(&[&[9], &[9]]),
    ];
    for send in sends {
        let mut child = setup.child("receive.claimed");
        for byte in 1..=CAPACITY {
            setup.send(byte as u8, 10);
        }
        child.send("receive");
        child.killed_by();
        // For the batch, make room for one more behind the abandoned slot.
        assert_eq!(setup.receive().0, 2);
        until("the slot to be released", || match send() {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => None,
            result => Some(result.unwrap()),
        });
        while setup.consumer.receive().unwrap().is_some() {}
    }
    assert_eq!(setup.counters().lost_messages, 3);
}

/// The dead consumer had only claimed the marker that an earlier crash left.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_receiver_killed_on_an_abandoned_slot_lost_nothing() {
    let setup = Setup::new("marker");
    let mut receiver = setup.child("receive.claimed");
    let mut sender = setup.child("send.claimed");
    sender.send("send 7 10");
    sender.killed_by();
    setup.mine.recover().unwrap();
    assert_eq!(setup.counters().recovered_slots, 1);
    receiver.send("receive");
    assert_eq!(receiver.killed_by(), Some(libc::SIGKILL));
    setup.check_healthy("marker");
    let expected = ChannelCounters { recovered_slots: 2, ..Default::default() };
    assert_eq!(setup.counters(), expected);
}

/// Large messages of other channels that share the store's first chunk with those of channel 0.
/// The store frees a chunk once it counts as many acknowledgements as messages. So if recovery
/// acknowledges anything a second time, the chunk goes while `kept` is still unread.
#[cfg(debug_assertions)]
struct SharedChunk {
    kept: Consumer,
    sweep: Arc<sfb::PinnedBlobStore>,
    _others: (Producer, Consumer),
}

#[cfg(debug_assertions)]
impl SharedChunk {
    /// Call after sending what channel 0 needs: this moves the writer on to the next chunk.
    fn new(setup: &Setup) -> Self {
        let open = |id| {
            let builder = || builder(&setup.region).with_channel_id(id).with_capacity(CAPACITY);
            (builder().build_producer().unwrap(), builder().build_consumer().unwrap())
        };
        let (keeper, kept) = open(1);
        keeper.send([42; LARGE]).unwrap();
        let (filler, reader) = open(2);
        let blob = vec![3; 17 * MB];
        filler.send(&blob).unwrap();
        filler.send(&blob).unwrap();
        assert_eq!(reader.receive().unwrap().unwrap().len(), blob.len());
        let sweep = dmxp_mpmc::Core::sfu::BlobStoreBuilder::new()
            .with_shared_attach(&setup.region.names().store_namespace(), 32 * MB)
            .with_decay_timeout(0)
            .with_ttl(u64::MAX)
            .with_cleanup_interval(None)
            .build()
            .unwrap();
        Self { kept, sweep, _others: (filler, reader) }
    }

    fn check_not_acknowledged_twice(&self) {
        assert_eq!(self.sweep.cleanup_shared(), 0, "freed a chunk with an unread message");
        assert_eq!(self.kept.receive().unwrap(), Some(vec![42; LARGE]));
        assert_eq!(self.sweep.cleanup_shared(), 1, "everything in it has been read now");
    }
}

/// The dead sender's slot still holds the large message of the previous lap.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn an_old_large_message_in_an_abandoned_slot_is_not_acknowledged_again() {
    for peek in [false, true] {
        let setup = Setup::new("stale");
        for byte in 0..CAPACITY {
            setup.send(byte as u8, LARGE);
            assert_eq!(setup.receive(), (byte as u8, LARGE));
        }
        let chunk = SharedChunk::new(&setup);
        // SAFETY: the band lies inside the mapping, and nobody writes to the slot right now.
        let overflow = || unsafe {
            let slot = setup.base().add(setup.entry().band_offset as usize);
            (*(slot as *const dmxp_mpmc::MPMC::Buffer::Slot)).meta.overflow
        };
        assert_eq!(overflow(), 1, "the test needs an old handle in the slot");
        let mut child = setup.child("send.claimed");
        child.send("send 7 10");
        assert_eq!(child.killed_by(), Some(libc::SIGKILL));
        setup.send(8, 10);
        if peek {
            assert_eq!(setup.consumer.peek_timeout(PATIENCE).unwrap().unwrap().1, vec![8; 10]);
        }
        assert_eq!(setup.receive(), (8, 10));
        assert_ne!(overflow(), 1);
        chunk.check_not_acknowledged_twice();
        let expected = ChannelCounters { recovered_slots: 1, ..Default::default() };
        assert_eq!(setup.counters(), expected);
    }
}

/// It acknowledged the message itself, just before it could release the slot.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_dead_receivers_large_message_is_not_acknowledged_again() {
    let setup = Setup::new("acked");
    setup.send(1, LARGE);
    let chunk = SharedChunk::new(&setup);
    let mut child = setup.child("receive.acknowledged");
    child.send("receive");
    assert_eq!(child.killed_by(), Some(libc::SIGKILL));
    until("the slot to be recovered", || (setup.counters().recovered_slots == 1).then_some(()));
    assert_eq!(setup.counters().lost_messages, 1);
    chunk.check_not_acknowledged_twice();
    for i in 0..2 * CAPACITY {
        setup.send(i as u8, 10);
        assert_eq!(setup.receive(), (i as u8, 10));
    }
}

// ── Killed while recovering ──────────────────────────────────────────────────

/// Three processes die: one sending a batch, one receiving, one holding a message for a C
/// caller. A fourth dies while cleaning up after them. The fifth must end up with exactly the
/// right counts.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_recovery_killed_at_any_step_is_completed_by_the_next() {
    for step in [
        "recover.started",
        "recover.logging",
        "recover.logged",
        "recover.logged@1",
        "recover.logged@3",
        "recover.marked",
        "recover.marked@1",
        "recover.applied",
        "recover.applied@1",
        "recover.applied@3",
        "recover.counted",
        "recover.counted@2",
        "recover.cleared",
        "recover.cleared@1",
        "recover.repaired",
        "recover.repaired@1",
        "recover.released",
        "recover.released@2",
    ] {
        let region = TestRegion::new("recover");
        // This process stays out of the region, so that only the children can recover it.
        let mut first = TestChild::with_region(&region, MB);
        first.ok("producer 0 8");
        for byte in 1..=3 {
            first.ok(&format!("send {byte} 10"));
        }
        let mut sender = TestChild::with_failpoint(&region, MB, "send.claimed");
        sender.ok("producer 0 8");
        let mut receiver = TestChild::with_failpoint(&region, MB, "receive.claimed");
        receiver.ok("consumer 0");
        let mut holder = TestChild::with_region(&region, MB);
        let mut recoverer = TestChild::spawn_with(&[("DMXP_FAILPOINT", step)]);
        recoverer.answer();
        // Pause the one that stays alive, so that it doesn't recover anything itself.
        first.signal(libc::SIGSTOP);
        assert_eq!(holder.ask("hold 0"), "-2 10", "{step}: message 1 is held");
        receiver.send("receive"); // message 2
        sender.send("batch 7 10 2");
        receiver.killed_by();
        sender.killed_by();
        holder.kill();
        recoverer.send(&format!("open {} {MB}", region.0));
        assert_eq!(recoverer.killed_by(), Some(libc::SIGKILL), "{step}");
        first.kill();

        let setup = Setup::over(region);
        let expected = ChannelCounters { lost_messages: 2, recovered_slots: 3, ..Default::default() };
        assert_eq!(setup.counters(), expected, "{step}");
        assert_eq!(setup.mine.processes().len(), 1, "{step}");
        assert_eq!(setup.receive(), (3, 10), "{step}");
        assert_eq!(setup.consumer.receive().unwrap(), None, "{step}");
        for i in 0..20 {
            setup.send(i, 10);
            assert_eq!(setup.receive(), (i, 10), "{step}");
        }
        assert_eq!(setup.counters(), expected, "{step}");
    }
}

// ── Paused, not dead ─────────────────────────────────────────────────────────

/// Look for abandoned slots in every way there is, for a while.
fn provoke_recovery(setup: &Setup) {
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(1200) {
        assert_eq!(setup.mine.recover().unwrap(), 0);
        assert_eq!(setup.consumer.receive().unwrap(), None);
        assert_eq!(setup.consumer.receive_timeout(Duration::from_millis(30)).unwrap(), None);
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_paused_sender_keeps_its_slots() {
    for (step, command, messages) in [
        ("stop:send.claimed", "send 7 100", 1),
        ("stop:send.written", "send 7 5000", 1),
        ("stop:send.claimed", "batch 7 100 3", 3),
    ] {
        let setup = Setup::new("pausedtx");
        let mut child = setup.child(step);
        child.send(command);
        until("the claim", || (setup.entry().tail.load(SeqCst) == messages).then_some(()));
        setup.producer.send([b'b'; 6]).unwrap();
        provoke_recovery(&setup);
        assert_eq!(setup.counters(), ChannelCounters::default(), "{step}");

        child.signal(libc::SIGCONT);
        assert_eq!(child.answer(), "ok");
        for _ in 0..messages {
            assert_eq!(setup.receive().0, 7);
        }
        assert_eq!(setup.receive().0, b'b');
        drop(child);
        setup.check_healthy(step);
        assert_eq!(setup.counters(), ChannelCounters::default(), "{step}");
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_paused_receiver_keeps_its_slot() {
    for length in [100, LARGE] {
        let setup = Setup::new("pausedrx");
        let mut child = setup.child("stop:receive.claimed");
        for byte in 1..=CAPACITY {
            setup.send(byte as u8, length);
        }
        child.send("receive");
        until("the claim", || (setup.entry().head.load(SeqCst) == 1).then_some(()));
        for byte in 2..=CAPACITY {
            assert_eq!(setup.receive(), (byte as u8, length));
        }
        // Its slot is the next one to be reused.
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(1200) {
            let err = setup.producer.send(b"too early").unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
            assert_eq!(setup.mine.recover().unwrap(), 0);
            std::thread::sleep(Duration::from_millis(5));
        }
        child.signal(libc::SIGCONT);
        assert_eq!(child.answer(), format!("1 {length}"), "it still gets the right data");
        drop(child);
        setup.check_healthy("resumed");
        assert_eq!(setup.counters(), ChannelCounters::default());
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_slot_is_kept_while_a_live_or_unknown_process_covers_it() {
    let setup = Setup::new("covered");
    // Announces position 0, but the other child is the one that claims it.
    let mut bystander = setup.child("");
    bystander.ok("claim 0 0");
    let mut child = setup.child("send.claimed");
    child.send("send 7 10");
    child.killed_by();
    setup.producer.send([b'b'; 6]).unwrap();
    provoke_after_death(&setup);
    assert_eq!(setup.counters().recovered_slots, 0, "a live cell covers it");
    bystander.kill();
    assert_eq!(setup.receive().0, b'b');
    assert_eq!(setup.counters().recovered_slots, 1);

    // Now a dead process that can't be proved dead.
    let mut child = setup.child("send.claimed");
    let index = setup.mine.processes().iter().find(|p| p.pid == child.pid()).unwrap().owner.index();
    child.send("send 7 10");
    child.killed_by();
    // If maintenance was faster, there is nothing left to test this time.
    let lease = setup.region.names().lock_dir().unwrap().join(format!("lease.{index}"));
    std::fs::remove_file(lease).unwrap();
    if setup.mine.processes().iter().any(|p| p.liveness == Liveness::Unknown) {
        setup.producer.send([b'b'; 6]).unwrap();
        provoke_after_death(&setup);
        assert_eq!(setup.counters().recovered_slots, 1);
    }
}

/// The bystander never opens the channel that needs recovery.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_process_frozen_at_any_step_doesnt_stop_recovery_of_other_channels() {
    for step in ["cell.changing", "send.announced", "send.claimed", "cell.clearing"] {
        for lease_lost in [false, true] {
            let context = format!("{step}, lease lost: {lease_lost}");
            let setup = Setup::new("frozen");
            let mut bystander = TestChild::with_failpoint(&setup.region, MB, &format!("stop:{step}"));
            bystander.ok("producer 1 4");
            let index = setup.mine.processes().iter().find(|p| p.pid == bystander.pid()).unwrap().owner.index();
            bystander.send("send 1 10");
            bystander.wait_until_stopped();
            if lease_lost {
                let lease = setup.region.names().lock_dir().unwrap().join(format!("lease.{index}"));
                std::fs::remove_file(lease).unwrap();
            }

            let mut victim = setup.child("send.claimed");
            victim.send("send 7 10");
            victim.killed_by();
            setup.producer.send([b'b'; 6]).unwrap();
            let received = setup.consumer.receive_timeout(PATIENCE).unwrap();
            assert_eq!(received, Some(vec![b'b'; 6]), "{context}");
            assert_eq!(setup.counters().recovered_slots, 1, "{context}");
        }
    }
}

fn provoke_after_death(setup: &Setup) {
    setup.mine.recover().unwrap();
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(300) {
        assert_eq!(setup.consumer.receive().unwrap(), None);
        setup.mine.recover().unwrap();
    }
}

// ── Sleeping consumers ───────────────────────────────────────────────────────

#[test]
#[serial]
fn a_consumer_killed_asleep_is_not_counted_for_ever() {
    let setup = Setup::new("asleep");
    let waiters = || setup.entry().waiters.load(SeqCst);
    let mut victims = [setup.child(""), setup.child("")];
    let mut survivor = setup.child("");
    for child in victims.iter_mut().chain([&mut survivor]) {
        child.send("receive_blocking");
    }
    until("three sleepers", || (waiters() == 3).then_some(()));
    victims.iter_mut().for_each(TestChild::kill);
    // The survivor stops waiting for an instant every 100 ms.
    until("the dead to be forgotten", || (waiters() == 1).then_some(()));
    setup.send(5, 10);
    assert_eq!(survivor.answer(), "5 10");
    until("nobody waiting", || (waiters() == 0).then_some(()));
    drop(survivor);
    setup.check_healthy("asleep");
}

/// Taking a live sleeper off the count would cost it its next wakeup.
#[test]
#[serial]
fn live_sleepers_stay_counted() {
    let setup = Setup::new("sleepers");
    let mut sleeper = setup.child("");
    sleeper.send("receive_blocking");
    until("a sleeper", || (setup.entry().waiters.load(SeqCst) == 1).then_some(()));
    let counted = (0..500)
        .filter(|_| {
            setup.mine.recover().unwrap();
            std::thread::sleep(Duration::from_millis(1));
            setup.entry().waiters.load(SeqCst) == 1
        })
        .count();
    // It looks around every 100 ms, and isn't counted while it does.
    assert!(counted > 450, "counted only {counted} times out of 500");
    setup.send(5, 10);
    assert_eq!(sleeper.answer(), "5 10");
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_consumer_killed_at_any_step_of_waiting_is_not_counted_for_ever() {
    for step in
        ["wait.registering", "wait.registered", "wait.sleeping", "wait.leaving", "wait.left"]
    {
        let setup = Setup::new("wait");
        let mut child = setup.child(step);
        child.send("receive_blocking");
        assert_eq!(child.killed_by(), Some(libc::SIGKILL), "{step}");
        let waiters = || setup.entry().waiters.load(SeqCst);
        until("no waiters", || (setup.mine.processes().len() == 1 && waiters() == 0).then_some(()));
        setup.check_healthy(step);
    }
}

// ── Producers gone ───────────────────────────────────────────────────────────

#[test]
#[serial]
fn a_blocked_receiver_is_told_when_every_producer_is_gone() {
    let region = TestRegion::new("gone");
    let mine = Region::open(&region.0, MB).unwrap();
    let grace = Duration::from_millis(400);
    let mut killed = TestChild::with_region(&region, MB);
    let mut closed = TestChild::with_region(&region, MB);
    let mut paused = TestChild::with_region(&region, MB);
    for child in [&mut killed, &mut closed, &mut paused] {
        child.ok("producer 0 8");
    }
    killed.ok("send 1 10");
    let consumer = builder(&region).with_disconnect_after(Some(grace)).build_consumer().unwrap();
    let patient = builder(&region).with_disconnect_after(None).build_consumer().unwrap();
    paused.signal(libc::SIGSTOP);
    killed.kill();
    closed.ok("close");
    assert!(mine.has_producer(0), "a paused producer is alive");

    // What a dead producer sent still arrives.
    assert_eq!(finish(receive_blocking(&consumer)).0.unwrap(), vec![1; 10]);
    let blocked = receive_blocking(&consumer);
    std::thread::sleep(grace * 3);
    assert!(is_blocked(&blocked), "one producer is only paused");
    paused.kill();
    let killed = Instant::now();
    let (result, ended) = finish(blocked);
    assert!(is_disconnected(result));
    assert!(ended - killed >= grace, "not before the grace period is over");
    assert!(!mine.has_producer(0));
    assert!(is_disconnected(consumer.peek_blocking()));

    // Only blocking calls fail.
    assert_eq!(consumer.receive().unwrap(), None);
    assert_eq!(consumer.receive_timeout(grace * 2).unwrap(), None);

    // The handle works again as soon as there is a producer. `None` waits for it for ever.
    let blocked = receive_blocking(&patient);
    std::thread::sleep(grace * 2);
    assert!(is_blocked(&blocked));
    builder(&region).build_producer().unwrap().send([5]).unwrap();
    assert_eq!(finish(blocked).0.unwrap(), vec![5]);
    builder(&region).build_producer().unwrap().send([6]).unwrap();
    assert_eq!(finish(receive_blocking(&consumer)).0.unwrap(), vec![6]);
}

/// The process table still lists the dead producer: nobody has recovered it yet.
#[test]
#[serial]
fn a_dead_producer_counts_as_gone_before_it_is_recovered() {
    let setup = Setup::new("goneearly");
    let _no_sweeps = NoSweeps::new(&setup);
    let mut child = TestChild::with_region(&setup.region, MB);
    child.ok("producer 0 4");
    let Setup { producer, mine, region, .. } = setup;
    drop(producer);
    let grace = Duration::from_millis(200);
    let consumer = builder(&region).with_disconnect_after(Some(grace)).build_consumer().unwrap();
    child.kill();
    assert!(is_disconnected(finish(receive_blocking(&consumer)).0));
    assert_eq!(mine.processes().len(), 2, "the test needs it to be still listed");
}

// ── Counting ─────────────────────────────────────────────────────────────────

#[test]
#[serial]
fn messages_held_for_a_c_caller_are_lost_with_its_process() {
    let setup = Setup::new("held");
    setup.send(1, 10);
    setup.send(2, 10);
    let mut child = setup.child("");
    assert_eq!(child.ask("hold 0"), "-2 10");
    let held = |(_, state): &(usize, _)| {
        matches!(state, dmxp_mpmc::Core::region::claims::CellState::Claimed(claim)
            if claim.kind == ClaimKind::Holding && claim.count == 1)
    };
    assert_eq!(setup.mine.claim_cells().filter(held).count(), 1);
    assert_eq!(setup.counters().lost_messages, 0);
    child.kill();
    until("the message to be counted", || (setup.counters().lost_messages == 1).then_some(()));
    assert_eq!(setup.receive(), (2, 10));
    setup.check_healthy("held");
    assert_eq!(setup.counters().lost_messages, 1);
}

#[test]
#[serial]
fn unreadable_messages_are_counted() {
    let setup = Setup::new("corrupt");
    setup.send(1, 10);
    // SAFETY: the band lies inside the mapping, and nobody else uses the channel.
    unsafe {
        let slot = setup.base().add(setup.entry().band_offset as usize) as *mut dmxp_mpmc::MPMC::Buffer::Slot;
        (*slot).meta.payload_len = u32::MAX;
    }
    assert!(setup.consumer.receive().is_err());
    assert_eq!(setup.counters(), ChannelCounters { corrupt_messages: 1, ..Default::default() });
    setup.check_healthy("corrupt");
}
