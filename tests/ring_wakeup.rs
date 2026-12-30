//! Waiting receivers must wake promptly, across processes, and never miss a message.
mod ring_support;

use dmxp_mpmc::MPMC::{ChannelBuilder, Consumer};
use ring_support::{within, Channel, REGION_SIZE};
use serial_test::serial;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Sleeps are capped at 100 ms, so a wait that only ends through the cap averages
/// about 50 ms. A median below this can only come from real wakes. Shared CI Macs have
/// needed 10 ms.
const PROMPT: Duration = Duration::from_millis(20);

fn now_ns() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64
}

fn median(mut latencies: Vec<Duration>) -> Duration {
    latencies.sort_unstable();
    latencies[latencies.len() / 2]
}

fn wait_for_waiters(ch: &Channel, count: u32) {
    let start = Instant::now();
    while ch.entry().waiters.load(Ordering::SeqCst) < count {
        assert!(start.elapsed() < Duration::from_secs(10), "nobody went to sleep");
        std::thread::yield_now();
    }
    // Registered; give them time to be really asleep in the kernel.
    std::thread::sleep(Duration::from_millis(2));
}

// ── Another process ──────────────────────────────────────────────────────

const CHILD: &str = "DMXP_RING_TEST_CHILD";
const PINGS: usize = 40;

/// Not a test by itself: the other process of `wakes_a_receiver_in_another_process`.
/// It answers each message on channel 1 with how long the message took.
#[test]
fn child_receiver() {
    let Ok(mode) = std::env::var(CHILD) else { return };
    let channel = |id| ChannelBuilder::new().with_buffer_size(REGION_SIZE).with_channel_id(id);
    let c: Consumer = channel(0).build_consumer().unwrap();
    let p = channel(1).build_producer().unwrap();
    for _ in 0..PINGS {
        let msg = match mode.as_str() {
            "blocking" => c.receive_blocking().unwrap(),
            _ => c.receive_timeout(Duration::from_secs(20)).unwrap().expect("a message"),
        };
        let sent = u64::from_le_bytes(msg.try_into().unwrap());
        p.send(now_ns().saturating_sub(sent).to_le_bytes()).unwrap();
    }
}

struct KillOnDrop(Child);
impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn check_other_process(mode: &'static str) {
    within(40, move || {
        let ch = Channel::new(8);
        ch.region.create_channel(8, Some(1)).unwrap();
        let p = ch.producer();
        let answers = ChannelBuilder::new()
            .with_region(ch.region.region().name())
            .with_buffer_size(REGION_SIZE)
            .with_channel_id(1)
            .build_consumer()
            .unwrap();
        let mut child = KillOnDrop(
            Command::new(std::env::current_exe().unwrap())
                .args(["child_receiver", "--exact", "--test-threads=1"])
                .env(CHILD, mode)
                .env("DMXP_REGION", ch.region.region().name())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let latencies = (0..PINGS)
            .map(|_| {
                wait_for_waiters(&ch, 1);
                p.send(now_ns().to_le_bytes()).unwrap();
                let answer = answers.receive_timeout(Duration::from_secs(10)).unwrap();
                let ns = u64::from_le_bytes(answer.expect("an answer").try_into().unwrap());
                Duration::from_nanos(ns)
            })
            .collect();
        assert!(child.0.wait().unwrap().success());
        let median = median(latencies);
        println!("{mode}: median wake-up in another process {median:?}");
        assert!(median < PROMPT, "median {median:?}: not woken, only timed out");
        assert_eq!(ch.entry().waiters.load(Ordering::SeqCst), 0);
    });
}

#[test]
#[serial]
fn wakes_a_receiver_in_another_process() {
    check_other_process("blocking");
}

#[test]
#[serial]
fn wakes_a_timed_receiver_in_another_process() {
    check_other_process("timed");
}

// ── Several waiters ──────────────────────────────────────────────────────

/// Park `sleepers` receivers, run `send`, and return how long each took to receive.
fn wake_round(ch: &Channel, sleepers: usize, send: impl FnOnce()) -> Vec<Duration> {
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..sleepers)
            .map(|_| {
                s.spawn(|| {
                    ch.consumer().receive_blocking().unwrap();
                    Instant::now()
                })
            })
            .collect();
        wait_for_waiters(ch, sleepers as u32);
        let sent = Instant::now();
        send();
        handles.into_iter().map(|h| h.join().unwrap().duration_since(sent)).collect()
    })
}

#[test]
#[serial]
fn a_batch_wakes_a_receiver_for_every_message() {
    within(60, || {
        let ch = Channel::new(8);
        let p = ch.producer();
        let slowest = (0..20)
            .map(|_| {
                let took = wake_round(&ch, 4, || p.send_batch(&[b"a", b"b", b"c", b"d"]).unwrap());
                took.into_iter().max().unwrap()
            })
            .collect();
        let median = median(slowest);
        assert!(median < PROMPT, "median {median:?} for the last of 4 receivers");
    });
}

#[test]
#[serial]
fn messages_published_out_of_order_still_wake_everyone() {
    // Producer A claims slot 0 and stalls. B publishes slot 1 and wakes a receiver,
    // which finds nothing at the head and sleeps again. When A publishes, it wakes only
    // one receiver. That one has to pass the wake on for B's message.
    within(60, || {
        let ch = Channel::new(8);
        let p = ch.producer();
        let slowest = (0..20)
            .map(|round| {
                let took = wake_round(&ch, 2, || {
                    let first = round * 2;
                    ch.entry().tail.fetch_add(1, Ordering::SeqCst);
                    p.send(b"B").unwrap();
                    std::thread::sleep(Duration::from_millis(2));
                    // A's half of a send, by hand.
                    unsafe {
                        let slot = &mut *ch.slot(first);
                        slot.meta.overflow = 0;
                        slot.meta.payload_len = 1;
                        slot.sequence.store(first + 1, Ordering::SeqCst);
                    }
                    ch.region.get_channel(0).unwrap().buffer().signal_consumers(1);
                });
                took.into_iter().max().unwrap()
            })
            .collect();
        let median = median(slowest);
        assert!(median < PROMPT, "median {median:?} for the second receiver");
    });
}

#[test]
#[serial]
fn a_peeker_does_not_use_up_a_receivers_wake() {
    within(60, || {
        let ch = Channel::new(8);
        let p = ch.producer();
        let took = (0..20)
            .map(|_| {
                std::thread::scope(|s| {
                    let peeker = s.spawn(|| ch.consumer().peek_timeout(Duration::from_secs(10)));
                    // The kernel wakes in arrival order, so the peeker must be first.
                    wait_for_waiters(&ch, 1);
                    let took = wake_round_with_peeker(&ch, || p.send(b"x").unwrap());
                    // The receiver may win the race; then the peeker needs its own message.
                    p.send(b"y").unwrap();
                    peeker.join().unwrap().unwrap().expect("a message to peek at");
                    while ch.consumer().receive().unwrap().is_some() {}
                    took
                })
            })
            .collect();
        let median = median(took);
        assert!(median < PROMPT, "median {median:?} for the receiver behind a peeker");
    });
}

fn wake_round_with_peeker(ch: &Channel, send: impl FnOnce()) -> Duration {
    std::thread::scope(|s| {
        let receiver = s.spawn(|| {
            ch.consumer().receive_blocking().unwrap();
            Instant::now()
        });
        wait_for_waiters(ch, 2);
        let sent = Instant::now();
        send();
        receiver.join().unwrap().duration_since(sent)
    })
}

// ── Stress ───────────────────────────────────────────────────────────────

#[test]
#[serial]
fn no_wakeup_is_missed_under_stress() {
    // Consumers sleep all the time because the producers pause at random. A missed wake
    // doesn't hang, because sleeps are capped, but it leaves a message lying for up to
    // 100 ms with a consumer asleep. So look for messages that waited that long.
    within(100, || {
        const PRODUCERS: u64 = 4;
        const CONSUMERS: u64 = 4;
        const EACH: u64 = 20_000;
        const LATE: u64 = 60_000_000;
        let ch = Channel::new(64);
        let (sum, count, late) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
        let start = Instant::now();
        std::thread::scope(|s| {
            let producers: Vec<_> = (0..PRODUCERS)
                .map(|id| {
                    let ch = &ch;
                    s.spawn(move || {
                        let p = ch.producer();
                        let mut random = fastrand::Rng::with_seed(id);
                        for i in 0..EACH {
                            let value = id * EACH + i + 1;
                            let mut msg = [0; 16];
                            msg[..8].copy_from_slice(&value.to_le_bytes());
                            loop {
                                msg[8..].copy_from_slice(&now_ns().to_le_bytes());
                                if p.send(msg).is_ok() {
                                    break;
                                }
                                std::thread::yield_now();
                            }
                            for _ in 0..random.u32(0..2000) {
                                std::hint::spin_loop();
                            }
                        }
                    })
                })
                .collect();
            for _ in 0..CONSUMERS {
                s.spawn(|| {
                    let c = ch.consumer();
                    loop {
                        let msg = c.receive_blocking().unwrap();
                        let value = u64::from_le_bytes(msg[..8].try_into().unwrap());
                        if value == 0 {
                            break;
                        }
                        let sent = u64::from_le_bytes(msg[8..].try_into().unwrap());
                        if now_ns().saturating_sub(sent) > LATE {
                            late.fetch_add(1, Ordering::Relaxed);
                        }
                        sum.fetch_add(value, Ordering::Relaxed);
                        count.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
            producers.into_iter().for_each(|h| h.join().unwrap());
            let p = ch.producer();
            (0..CONSUMERS).for_each(|_| p.send([0; 16]).unwrap());
        });
        let total = PRODUCERS * EACH;
        let late = late.into_inner();
        println!("{total} messages in {:?}, {late} late", start.elapsed());
        assert_eq!(count.into_inner(), total);
        assert_eq!(sum.into_inner(), total * (total + 1) / 2, "lost or duplicated messages");
        // A busy machine can delay a few; missed wakes would delay many.
        assert!(late < 200, "{late} messages waited over {} ms", LATE / 1_000_000);
        assert_eq!(ch.entry().waiters.load(Ordering::SeqCst), 0);
    });
}

#[test]
#[serial]
fn a_message_sent_as_the_consumer_falls_asleep_wakes_it() {
    // Producers take turns, and each waits until the last message was received. So if a
    // wake is missed, nothing else wakes the consumer before the 100 ms cap. The pauses
    // are spread around the time it takes the consumer to go to sleep.
    within(100, || {
        const PRODUCERS: u64 = 3;
        const TURNS: u64 = 150_000;
        // A consumer that was woken may still wait for a core. On a virtual Mac with 3 cores,
        // up to 7 messages per run were over 20 ms late. No wake was missed: with a cap of 1 s
        // instead of 100 ms, they weren't any later.
        // This finds wakes that are missed often. `loom_model.rs` covers the rare ones.
        const MAX_LATE: u64 = 20;
        let ch = Channel::new(8);
        let (received, late) = (AtomicU64::new(0), AtomicU64::new(0));
        std::thread::scope(|s| {
            for id in 0..PRODUCERS {
                let (ch, received, late) = (&ch, &received, &late);
                s.spawn(move || {
                    let p = ch.producer();
                    let mut random = fastrand::Rng::with_seed(id);
                    for turn in (id..TURNS).step_by(PRODUCERS as usize) {
                        // The others' turns: leave the core to the consumer.
                        while received.load(Ordering::Acquire) < turn {
                            std::thread::yield_now();
                        }
                        let pause = Duration::from_nanos(random.u64(0..6000));
                        let start = Instant::now();
                        while start.elapsed() < pause {}
                        p.send(turn.to_le_bytes()).unwrap();
                        while received.load(Ordering::Acquire) <= turn {
                            std::hint::spin_loop();
                        }
                        if start.elapsed() > Duration::from_millis(60) {
                            let late = late.fetch_add(1, Ordering::Relaxed);
                            assert!(late < MAX_LATE, "wakes are missed: turn {turn}");
                        }
                    }
                });
            }
            let c = ch.consumer();
            for turn in 0..TURNS {
                match c.receive_timeout(Duration::from_secs(5)).unwrap() {
                    Some(msg) => assert_eq!(msg, turn.to_le_bytes()),
                    // A producer has failed; its panic says why.
                    None => break,
                }
                received.store(turn + 1, Ordering::Release);
            }
            // Let the producers finish if we stopped early.
            received.store(u64::MAX, Ordering::Release);
        });
        println!("{} of {TURNS} messages late", late.into_inner());
    });
}

// ── Timeouts ─────────────────────────────────────────────────────────────

#[test]
#[serial]
fn timed_calls_return_on_time() {
    within(30, || {
        let ch = Channel::new(8);
        let c = ch.consumer();
        for ms in [0u64, 1, 30, 250] {
            let limit = Duration::from_millis(ms);
            for peek in [false, true] {
                let start = Instant::now();
                let empty = match peek {
                    true => c.peek_timeout(limit).unwrap().is_none(),
                    false => c.receive_timeout(limit).unwrap().is_none(),
                };
                let took = start.elapsed();
                assert!(empty && took >= limit, "gave up after {took:?} of {limit:?}");
                assert!(took < limit + Duration::from_secs(1), "{took:?} for {limit:?}");
            }
        }
        // "Forever" must not overflow the clock.
        ch.producer().send(b"x").unwrap();
        assert!(c.peek_timeout(Duration::MAX).unwrap().is_some());
        assert!(c.receive_timeout(Duration::MAX).unwrap().is_some());
        assert_eq!(ch.entry().waiters.load(Ordering::SeqCst), 0);
    });
}

#[test]
#[serial]
fn a_send_without_waiters_leaves_the_signal_alone() {
    within(10, || {
        let ch = Channel::new(8);
        ch.producer().send(b"x").unwrap();
        assert_eq!(ch.entry().signal.load(Ordering::SeqCst), 0, "no wake was needed");
        // A dead process may leave the count too high. That must stay harmless.
        ch.entry().waiters.store(1000, Ordering::SeqCst);
        ch.producer().send_batch(&[b"y", b"z"]).unwrap();
        for expected in [b"x", b"y", b"z"] {
            assert_eq!(ch.consumer().receive_blocking().unwrap(), expected);
        }
    });
}
