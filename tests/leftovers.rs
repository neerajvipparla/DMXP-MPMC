//! Large messages that nobody will ever receive, because a process was killed, must not take up
//! the store for ever. And no message that someone can still receive may be freed.

mod common;

use common::{TestChild, TestRegion, MB};
use dmxp_mpmc::Core::region::claims::ClaimKind;
use dmxp_mpmc::Core::region::{CreateOptions, Liveness, Region};
use dmxp_mpmc::DmxpError;
use dmxp_mpmc::MPMC::{ChannelBuilder, Consumer, Producer};
use serial_test::serial;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Not a test: the entry point of child processes.
#[test]
fn child_process() {
    common::run_child();
}

const CAPACITY: usize = 8;
/// Only one of these fits in a chunk, so storing a second one seals the first one's chunk.
const BIG: usize = 20 * MB;
/// Far more than anything here needs, even on a busy machine.
const PATIENCE: Duration = Duration::from_secs(10);

/// A region with channel 0 open in this process.
struct Setup {
    producer: Producer,
    consumer: Consumer,
    mine: Arc<Region>,
    region: TestRegion,
}

impl Setup {
    fn new(tag: &str, max_store_chunks: u32) -> Self {
        let region = TestRegion::new(tag);
        let options = CreateOptions { max_store_chunks, ..CreateOptions::new(MB) };
        let mine = Region::open_with(&region.names(), Some(options)).unwrap();
        let builder = || ChannelBuilder::new().with_region(&region.0).with_buffer_size(MB);
        let producer = builder().with_capacity(CAPACITY).build_producer().unwrap();
        let consumer = builder().build_consumer().unwrap();
        Self { producer, consumer, mine, region }
    }

    /// A child that is killed or paused at `failpoint`, with channel 0 open both ways.
    fn child(&self, failpoint: &str) -> TestChild {
        let mut child = TestChild::with_failpoint(&self.region, MB, failpoint);
        child.ok(&format!("producer 0 {CAPACITY}"));
        child.ok("consumer 0");
        child
    }

    /// Run `command` in a child that dies at `failpoint`.
    fn killed_at(&self, failpoint: &str, command: &str) {
        let mut child = self.child(failpoint);
        child.send(command);
        until_dead(&child, &format!("{command} to die at {failpoint}"));
        assert_eq!(child.killed_by(), Some(libc::SIGKILL), "{command} at {failpoint}");
    }

    /// Leave two sealed chunks with one leftover each, and a third one that is still open.
    fn leave_two_sealed_leftovers(&self) {
        let (_, sealed) = self.unread_and_sealed();
        self.killed_at("send.announced", &format!("batch 8 {BIG} 3"));
        assert!(self.unread_and_sealed().1 >= sealed + 2);
    }

    fn unread_and_sealed(&self) -> (u64, u32) {
        let stats = self.mine.store().shared_stats();
        (stats.unacked_entries, stats.sealed_chunks)
    }

    fn free(&self) -> usize {
        self.mine.free_leftovers().unwrap()
    }

    fn freed_chunks(&self) -> u64 {
        self.mine.store_counters().freed_chunks
    }

    /// The next message, which must consist of one repeated byte.
    fn receive(&self) -> (u8, usize) {
        let message = self.consumer.receive_timeout(PATIENCE).unwrap().expect("a message in time");
        // Much faster than byte by byte in a debug build.
        assert!(message == vec![message[0]; message.len()], "torn message");
        (message[0], message.len())
    }

    /// Large messages still get through.
    fn check_healthy(&self) {
        assert_eq!(self.consumer.receive().unwrap(), None, "an extra message");
        for byte in 0..4 {
            self.producer.send(vec![byte; BIG]).unwrap();
            assert_eq!(self.receive(), (byte, BIG));
        }
    }
}

/// Ends the other threads of a test, even if it panics.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

fn until<T>(what: &str, mut attempt: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(value) = attempt() {
            return value;
        }
        assert!(start.elapsed() < PATIENCE, "waited too long for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Whether `child` has changed as `options` says. It can still be waited for afterwards.
fn has(child: &TestChild, options: i32) -> bool {
    // SAFETY: all zeros is valid, a valid destination, and our own child.
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        let options = options | libc::WNOHANG | libc::WNOWAIT;
        let result = libc::waitid(libc::P_PID, child.pid(), &mut info, options);
        result == 0 && info.si_signo == libc::SIGCHLD
    }
}

/// Wait until `child` has stopped itself at its failpoint.
fn wait_until_paused(child: &TestChild) {
    until("the child to pause", || has(child, libc::WSTOPPED).then_some(()));
}

fn until_dead(child: &TestChild, what: &str) {
    until(what, || has(child, libc::WEXITED).then_some(()));
}

// ── Freeing what nobody refers to ────────────────────────────────────────────

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_killed_between_storing_and_claiming_leaves_nothing_for_ever() {
    // Not claimed, claimed, and written but not published: never delivered either way.
    for step in ["send.announced", "send.claimed", "send.written"] {
        let setup = Setup::new("sender", 8);
        setup.killed_at(step, &format!("batch 8 {BIG} 3"));
        assert_eq!(setup.unread_and_sealed(), (3, 2), "{step}");
        assert_eq!(setup.free(), 2, "{step}");
        // The third is in a chunk that is still open, so it stays for now.
        assert_eq!(setup.unread_and_sealed(), (1, 0), "{step}");
        assert_eq!((setup.free(), setup.freed_chunks()), (0, 2), "{step}");
        setup.check_healthy();
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_receiver_killed_before_acknowledging_leaves_nothing_for_ever() {
    for step in ["receive.claimed", "receive.copied"] {
        let setup = Setup::new("receiver", 8);
        for byte in 1..=3 {
            setup.producer.send(vec![byte; BIG]).unwrap();
        }
        setup.killed_at(step, "receive");
        // Message 2 is unread, in a sealed chunk of its own.
        assert_eq!(setup.free(), 1, "{step}");
        assert_eq!(setup.mine.channel_counters(0).unwrap().lost_messages, 1, "{step}");
        assert_eq!(setup.receive(), (2, BIG), "{step}");
        assert_eq!(setup.receive(), (3, BIG), "{step}");
        assert_eq!((setup.free(), setup.freed_chunks()), (0, 1), "{step}");
        setup.check_healthy();
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_store_full_of_leftovers_still_accepts_messages() {
    let setup = Setup::new("full", 2);
    let small = vec![1; 5000];
    // More rounds than the store has chunks. One send at a time, then batches.
    for round in 0..4u8 {
        for _ in 0..2 {
            // The later rounds need room themselves.
            setup.killed_at("send.stored", &format!("send 9 {BIG}"));
        }
        let message = vec![round; BIG];
        if round % 2 == 0 {
            setup.producer.send(&message).unwrap();
        } else {
            setup.producer.send_batch(&[&message[..], &small]).unwrap();
        }
        assert_eq!(setup.receive(), (round, BIG));
        if round % 2 == 1 {
            assert_eq!(setup.receive(), (1, 5000));
        }
    }
    assert!(setup.freed_chunks() >= 6, "{}", setup.freed_chunks());
}

/// A store that is full of messages someone still has to read is just full.
#[test]
#[serial]
fn a_full_store_gives_up_no_unread_message() {
    let setup = Setup::new("fullunread", 2);
    for byte in 1..=2 {
        setup.producer.send(vec![byte; BIG]).unwrap();
    }
    let start = Instant::now();
    let mut attempts = 0;
    while start.elapsed() < Duration::from_millis(500) {
        let err = setup.producer.send(vec![3; BIG]).unwrap_err();
        assert_eq!(DmxpError::from_io(&err), Some(&DmxpError::OutOfSharedMemory));
        attempts += 1;
    }
    println!("{attempts} failed sends in 500 ms");
    assert_eq!(setup.freed_chunks(), 0);
    assert_eq!((setup.receive(), setup.receive()), ((1, BIG), (2, BIG)));
    setup.check_healthy();
}

// ── Keeping what someone may still need ──────────────────────────────────────

/// Its chunk also holds a leftover, and can go only after the message is read.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn an_old_unread_message_survives() {
    let setup = Setup::new("unread", 8);
    let mut child = setup.child("send.announced@1");
    child.ok(&format!("send 7 {}", 5 * MB));
    child.send(&format!("batch 8 {BIG} 3"));
    until_dead(&child, "the batch");
    assert_eq!(setup.unread_and_sealed(), (4, 2));

    assert_eq!(setup.free(), 1, "only the chunk without the message");
    assert_eq!(setup.free(), 0);
    assert_eq!(setup.consumer.peek().unwrap().unwrap().1, vec![7; 5 * MB]);
    assert_eq!(setup.receive(), (7, 5 * MB));
    assert_eq!(setup.free(), 1);
    assert_eq!(setup.freed_chunks(), 2);
    setup.check_healthy();
}

/// Every channel is searched, not only the one that crashed.
#[test]
#[serial]
fn unread_messages_in_any_channel_survive() {
    let setup = Setup::new("channels", 8);
    let other = |channel| {
        ChannelBuilder::new().with_region(&setup.region.0).with_channel_id(channel).with_capacity(2)
    };
    let producers: Vec<_> = (1..4).map(|channel| other(channel).build_producer().unwrap()).collect();
    for (byte, producer) in producers.iter().enumerate() {
        producer.send(vec![byte as u8; BIG]).unwrap();
    }
    assert_eq!(setup.free(), 0);
    for (byte, channel) in (1..4).enumerate() {
        let message = other(channel).build_consumer().unwrap().receive().unwrap().unwrap();
        assert!(message == vec![byte as u8; BIG]);
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_paused_senders_messages_survive() {
    for step in ["send.announced", "send.claimed", "send.written", "send.published"] {
        let setup = Setup::new("pausedtx", 8);
        let mut child = setup.child(&format!("stop:{step}"));
        child.send(&format!("batch 7 {BIG} 3"));
        wait_until_paused(&child);
        assert_eq!(setup.unread_and_sealed(), (3, 2), "{step}");
        for _ in 0..3 {
            assert_eq!(setup.free(), 0, "{step}");
        }
        child.signal(libc::SIGCONT);
        assert_eq!(child.answer(), "ok", "{step}");
        assert_eq!(setup.free(), 0, "{step}: now they are unread messages");
        for _ in 0..3 {
            assert_eq!(setup.receive(), (7, BIG), "{step}");
        }
        assert_eq!(setup.freed_chunks(), 0, "{step}");
    }
}

/// Once the paused sender is killed, nothing protects them any more.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_killed_while_paused_leaves_leftovers() {
    let setup = Setup::new("pausedkill", 8);
    let mut child = setup.child("stop:send.announced");
    child.send(&format!("batch 7 {BIG} 3"));
    wait_until_paused(&child);
    assert_eq!(setup.free(), 0);
    child.kill();
    assert_eq!(setup.free(), 2);
    setup.check_healthy();
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_paused_receivers_message_survives() {
    let setup = Setup::new("pausedrx", 8);
    let mut child = setup.child("stop:receive.claimed");
    for byte in 1..=3 {
        setup.producer.send(vec![byte; BIG]).unwrap();
    }
    child.send("receive");
    wait_until_paused(&child);
    assert_eq!((setup.receive(), setup.receive()), ((2, BIG), (3, BIG)));
    for _ in 0..3 {
        assert_eq!(setup.free(), 0);
    }
    child.signal(libc::SIGCONT);
    assert_eq!(child.answer(), format!("1 {BIG}"), "it still gets the right data");
    assert_eq!(setup.freed_chunks(), 0);
    drop(child);
    setup.check_healthy();
}

/// We can't tell whether it is alive, so it may still send what it stored.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn an_unknown_senders_messages_survive() {
    let setup = Setup::new("unknown", 8);
    let mut child = setup.child("stop:send.announced");
    child.send(&format!("batch 7 {BIG} 3"));
    wait_until_paused(&child);
    let process = setup.mine.processes().into_iter().find(|p| p.pid == child.pid()).unwrap();
    let lease = setup.region.names().lock_dir().unwrap().join(format!("lease.{}", process.owner.index()));
    std::fs::remove_file(lease).unwrap();
    assert_eq!(setup.mine.liveness(process.owner), Liveness::Unknown);
    assert_eq!(setup.free(), 0);
    child.signal(libc::SIGCONT);
    assert_eq!(child.answer(), "ok");
    for _ in 0..3 {
        assert_eq!(setup.receive(), (7, BIG));
    }
}

/// It may be about to do anything, so its cell protects everything. That may only delay the
/// cleanup: sending and receiving go on.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_process_frozen_while_announcing_delays_only_the_cleanup() {
    let setup = Setup::new("frozen", 4);
    setup.leave_two_sealed_leftovers();
    // Or the child would do it, and freeze then.
    setup.mine.recover().unwrap();
    let mut child = setup.child("stop:cell.changing");
    child.send("send 7 100");
    wait_until_paused(&child);
    assert_eq!(setup.free(), 0);
    for byte in 0..30 {
        let start = Instant::now();
        setup.producer.send(vec![byte; 5 * MB]).unwrap();
        assert_eq!(setup.receive(), (byte, 5 * MB));
        assert!(start.elapsed() < Duration::from_secs(1), "blocked");
    }
    assert_eq!(setup.freed_chunks(), 0);
    child.kill();
    assert!(setup.free() >= 2);
}

/// While any send that began before the search is still going on, we can't know what it
/// stored. A finished one doesn't count, even if its thread is busy again.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn only_sends_from_before_the_search_delay_it() {
    let setup = Setup::new("busy", 8);
    setup.leave_two_sealed_leftovers();
    let mut storing = setup.mine.begin_operation().unwrap();
    storing.announce(ClaimKind::Storing, 0, 0, 0);
    assert_eq!(setup.free(), 0);
    storing.finish();

    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !stop.load(SeqCst) {
                let mut storing = setup.mine.begin_operation().unwrap();
                storing.announce(ClaimKind::Storing, 0, 0, 0);
                std::thread::sleep(Duration::from_micros(100));
            }
        });
        let _stop = StopOnDrop(&stop);
        let freed = until("a search among busy senders", || Some(setup.free()).filter(|&n| n > 0));
        assert_eq!(freed, 2);
    });
}

// ── Several cleaners, and dying ones ─────────────────────────────────────────

#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_cleaner_killed_at_any_step_is_completed_by_the_next() {
    for (step, freed, counted) in [
        ("leftovers.listed", 0, 0),
        ("leftovers.noted", 0, 0),
        ("leftovers.searched", 0, 0),
        // The chunk that was freed last isn't counted.
        ("leftovers.freed", 1, 0),
        ("leftovers.counted", 1, 1),
        ("leftovers.freed@1", 2, 1),
    ] {
        let setup = Setup::new("cleaner", 8);
        setup.producer.send(vec![1; BIG]).unwrap();
        setup.leave_two_sealed_leftovers();
        // One more if the child happened to share, and so to seal, our message's chunk.
        let (_, sealed) = setup.unread_and_sealed();
        setup.killed_at(step, "free-leftovers");
        assert_eq!(setup.unread_and_sealed().1, sealed - freed, "{step}");
        assert_eq!(setup.freed_chunks(), counted, "{step}");
        assert_eq!(setup.free() as u32, 2 - freed, "{step}");
        assert_eq!(setup.receive(), (1, BIG), "{step}");
        setup.check_healthy();
    }
}

/// The sender itself is the cleaner, and dies while making room.
#[cfg(debug_assertions)]
#[test]
#[serial]
fn a_sender_killed_while_making_room_harms_nobody() {
    for step in ["leftovers.listed", "leftovers.noted", "leftovers.searched", "leftovers.freed"] {
        let setup = Setup::new("room", 2);
        for _ in 0..2 {
            setup.killed_at("send.stored", &format!("send 9 {BIG}"));
        }
        setup.killed_at(step, &format!("send 8 {BIG}"));
        setup.producer.send(vec![1; BIG]).unwrap();
        assert_eq!(setup.receive(), (1, BIG), "{step}");
    }
}

#[cfg(debug_assertions)]
#[test]
#[serial]
fn cleaners_that_run_at_once_free_each_chunk_once() {
    let setup = Setup::new("cleaners", 16);
    for _ in 0..3 {
        setup.killed_at("send.announced", &format!("batch 8 {BIG} 3"));
    }
    let leftovers = setup.unread_and_sealed().1 as usize;
    let mut children: Vec<_> = (0..3).map(|_| setup.child("")).collect();
    children.iter_mut().for_each(|child| child.send("free-leftovers"));
    let mine = setup.free();
    let theirs: usize = children.iter_mut().map(|c| c.answer().parse::<usize>().unwrap()).sum();
    assert_eq!(mine + theirs, leftovers);
    assert_eq!(setup.freed_chunks(), leftovers as u64);
    setup.check_healthy();
}

/// Senders and receivers of large messages in two processes, against a cleaner that never
/// rests. Freeing one message too early shows as an error.
#[test]
#[serial]
fn a_busy_cleaner_never_frees_a_message_in_transit() {
    let setup = Setup::new("transit", 6);
    let mut child = setup.child("");
    let (stop, received, searches) = (AtomicBool::new(false), AtomicU64::new(0), AtomicU64::new(0));
    std::thread::scope(|scope| {
        let _stop = StopOnDrop(&stop);
        for _ in 0..2 {
            scope.spawn(|| {
                let messages = [5, 9, 13].map(|size| vec![size as u8; size * MB]);
                for message in messages.iter().cycle() {
                    if stop.load(SeqCst) {
                        return;
                    }
                    if let Err(err) = setup.producer.send(message) {
                        assert!(is_full(&err), "{err}");
                    }
                }
            });
        }
        scope.spawn(|| {
            while !stop.load(SeqCst) {
                let answer = child.ask(&format!("send 7 {}", 3 * MB));
                assert!(!answer.contains("Missing"), "{answer}");
                child.ok("receive");
            }
        });
        scope.spawn(|| {
            while !stop.load(SeqCst) {
                setup.free();
                searches.fetch_add(1, SeqCst);
            }
        });
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            if let Some(message) = setup.consumer.receive().unwrap() {
                // Checking every byte would take most of the time.
                assert_eq!((message[0], message.last()), (message[message.len() / 2], message.first()));
                received.fetch_add(1, SeqCst);
            }
        }
    });
    while setup.consumer.receive().unwrap().is_some() {}
    println!("{received:?} received here, {searches:?} searches");
    assert_eq!(setup.freed_chunks(), 0, "nothing was left over");
    assert_eq!(setup.mine.store().shared_stats().unacked_entries, 0);
}

fn is_full(err: &io::Error) -> bool {
    err.kind() == io::ErrorKind::WouldBlock
        || DmxpError::from_io(err) == Some(&DmxpError::OutOfSharedMemory)
}

/// Takes over 30 seconds, so it only runs when asked for: `--ignored`.
#[cfg(debug_assertions)]
#[test]
#[serial]
#[ignore = "takes 35 seconds"]
fn the_maintenance_thread_frees_leftovers_but_no_unread_message() {
    let setup = Setup::new("maintenance", 8);
    setup.producer.send(vec![1; BIG]).unwrap();
    setup.producer.send(vec![2; BIG]).unwrap();
    setup.leave_two_sealed_leftovers();
    let start = Instant::now();
    while setup.freed_chunks() < 2 {
        assert!(start.elapsed() < Duration::from_secs(70), "nobody freed them");
        std::thread::sleep(Duration::from_millis(100));
    }
    println!("freed after {:?}", start.elapsed());
    assert!(start.elapsed() > Duration::from_secs(29), "too eager");
    assert_eq!((setup.receive(), setup.receive()), ((1, BIG), (2, BIG)));
    setup.check_healthy();
}
