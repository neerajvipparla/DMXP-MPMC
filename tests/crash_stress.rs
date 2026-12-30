//! Random `kill -9` of senders and receivers under full load.
//!
//! `DMXP_STRESS_SECONDS` sets how long (default 30), and `DMXP_STRESS_SEED` repeats the same
//! choice of victims and delays, though not the same timing.

mod common;

use common::{stress_message, TestChild, TestRegion};
use dmxp_mpmc::Core::region::Region;
use dmxp_mpmc::MPMC::Buffer::layout::GlobalHeader;
use dmxp_mpmc::MPMC::ChannelBuilder;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[test]
fn child_process() {
    common::run_child();
}

const SIZE: usize = 16 * 1024 * 1024;
const CAPACITY: usize = 64;
const PRODUCERS: usize = 3;
const CONSUMERS: usize = 3;
const ROUND: Duration = Duration::from_secs(2);
const PATIENCE: Duration = Duration::from_secs(10);

struct Worker {
    child: TestChild,
    log: PathBuf,
    sends: bool,
}

/// Every ID in a log. A last one that was cut off by the kill doesn't count.
fn read_log(path: &PathBuf) -> Vec<u64> {
    let bytes = std::fs::read(path).unwrap_or_default();
    let _ = std::fs::remove_file(path);
    bytes.chunks_exact(8).map(|id| u64::from_le_bytes(id.try_into().unwrap())).collect()
}

#[test]
fn random_kills_lose_only_what_is_counted() {
    let seconds = std::env::var("DMXP_STRESS_SECONDS").map_or(30, |n| n.parse().unwrap());
    let seed = std::env::var("DMXP_STRESS_SEED").map_or_else(|_| fastrand::u64(..), |n| n.parse().unwrap());
    println!("DMXP_STRESS_SEED={seed}");
    let mut random = fastrand::Rng::with_seed(seed);

    let region = TestRegion::new("stress");
    let logs = std::env::temp_dir().join(format!("dmxp_stress_{}", std::process::id()));
    std::fs::create_dir_all(&logs).unwrap();
    let mine = Region::open(&region.0, SIZE).unwrap();
    let channel = || ChannelBuilder::new().with_region(&region.0).with_capacity(CAPACITY);
    let producer = channel().build_producer().unwrap();
    let consumer = channel().build_consumer().unwrap();

    let mut number = 0;
    let mut start = |sends: bool| {
        number += 1;
        let log = logs.join(number.to_string());
        let mut child = TestChild::with_region(&region, SIZE);
        if sends {
            child.ok(&format!("producer 0 {CAPACITY}"));
            child.send(&format!("flood {number} {}", log.display()));
        } else {
            child.ok("consumer 0");
            child.send(&format!("drain {}", log.display()));
        }
        Worker { child, log, sends }
    };

    let end = Instant::now() + Duration::from_secs(seconds);
    let (mut total_sent, mut total_missing, mut total_killed) = (0, 0, [0; 2]);
    while Instant::now() < end {
        let before = mine.channel_counters(0).unwrap();
        let mut workers: Vec<Worker> = (0..PRODUCERS + CONSUMERS).map(|i| start(i < PRODUCERS)).collect();
        let (mut sent, mut received) = (Vec::new(), Vec::new());
        let mut killed = [0u64; 2];
        let mut finish = |mut worker: Worker| {
            worker.child.kill();
            killed[worker.sends as usize] += 1;
            let ids = read_log(&worker.log);
            if worker.sends { sent.push(ids) } else { received.push(ids) }
        };
        let round_end = Instant::now() + ROUND;
        while Instant::now() < round_end {
            std::thread::sleep(Duration::from_micros(random.u64(0..30_000)));
            let index = random.usize(..workers.len());
            let sends = workers[index].sends;
            finish(std::mem::replace(&mut workers[index], start(sends)));
        }
        workers.into_iter().for_each(&mut finish);

        // Nobody is left. What is still in the queue must come out, past every dead slot, and
        // then the channel must work.
        let mut rest = Vec::new();
        let marker = u64::MAX - 1;
        let sending = Instant::now();
        loop {
            // The queue may be full of messages, or of dead consumers' slots.
            match producer.send(marker.to_le_bytes()) {
                Ok(()) => break,
                Err(err) => assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock, "{err}"),
            }
            assert!(sending.elapsed() < PATIENCE, "the channel is blocked for senders");
            if let Some(message) = consumer.receive().unwrap() {
                rest.push(checked_id(&message));
            }
        }
        loop {
            let message = consumer.receive_timeout(PATIENCE).unwrap();
            let message = message.expect("the channel is blocked for receivers");
            if message == marker.to_le_bytes() {
                break;
            }
            rest.push(checked_id(&message));
        }
        assert_eq!(consumer.receive().unwrap(), None);
        received.push(rest);

        // Nothing twice, nothing damaged, and in order from each producer to each consumer.
        let mut seen: HashMap<u64, u32> = HashMap::new();
        for ids in &received {
            let mut last: HashMap<u64, u64> = HashMap::new();
            for &id in ids {
                assert_ne!(id, u64::MAX, "a damaged message");
                *seen.entry(id).or_default() += 1;
                if let Some(previous) = last.insert(id >> 32, id) {
                    assert!(previous < id, "{id:x} after {previous:x}");
                }
            }
        }
        let twice = seen.values().filter(|&&count| count > 1).count();
        assert_eq!(twice, 0, "messages delivered twice");

        mine.recover().unwrap();
        let after = mine.channel_counters(0).unwrap();
        let lost = after.lost_messages - before.lost_messages;
        let recovered = after.recovered_slots - before.recovered_slots;
        let sent: Vec<u64> = sent.into_iter().flatten().collect();
        let missing = sent.iter().filter(|id| !seen.contains_key(id)).count() as u64;
        // A consumer killed between receiving a message and writing it down also loses it.
        assert!(missing <= lost + killed[0], "{missing} missing, {lost} counted, {killed:?} killed");
        assert!(lost <= killed[0], "each consumer holds one slot at most");
        assert!(recovered <= killed[0] + killed[1]);
        // A sender killed between sending a message and writing it down.
        let unknown = seen.len() as u64 + missing - sent.len() as u64;
        assert!(unknown <= killed[1], "{unknown} messages that nobody sent");
        assert_eq!(after.corrupt_messages, 0);

        assert_eq!(mine.processes().len(), 1);
        // SAFETY: the mapping starts with the header and lives as long as `mine`.
        let waiters = unsafe {
            let allocator = dmxp_mpmc::Core::alloc::SharedMemoryAllocator::from_region(Arc::clone(&mine));
            (*(allocator.header_ptr() as *const GlobalHeader)).channels[0].waiters.load(SeqCst)
        };
        assert_eq!(waiters, 0);
        total_sent += sent.len();
        total_missing += missing;
        total_killed[0] += killed[0];
        total_killed[1] += killed[1];
    }
    let _ = std::fs::remove_dir_all(&logs);
    let counters = mine.channel_counters(0).unwrap();
    println!(
        "{total_sent} sent, {total_missing} missing; killed {} receivers and {} senders; {counters:?}",
        total_killed[0], total_killed[1]
    );
    assert!(counters.recovered_slots > 0 || seconds < 10, "no kill hit a claimed slot");
}

fn checked_id(message: &[u8]) -> u64 {
    let id = u64::from_le_bytes(message[..8].try_into().unwrap());
    assert!(message == stress_message(id), "a damaged message");
    id
}
