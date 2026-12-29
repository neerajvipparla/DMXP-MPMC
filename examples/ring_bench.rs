//! Send/receive speed through the public API. Run in release mode:
//!
//!     cargo run --release --example ring_bench
//!
//! Every mode uses a producer and a consumer that each map the region
//! themselves, as two processes would.
use dmxp_mpmc::Core::alloc::SharedMemoryAllocator;
use dmxp_mpmc::MPMC::{ChannelBuilder, Consumer, Producer};
use std::io::ErrorKind;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const REGION: usize = 32 * 1024 * 1024;
const CAPACITY: usize = 1024;

/// Both ends run in this process, so they can share a monotonic clock.
fn now_ns() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

fn pair(channel: u32) -> (Producer, Consumer) {
    let build = || {
        ChannelBuilder::new()
            .with_buffer_size(REGION)
            .with_capacity(CAPACITY)
            .with_channel_id(channel)
    };
    (build().build_producer().unwrap(), build().build_consumer().unwrap())
}

fn send(p: &Producer, msg: &[u8]) {
    while let Err(e) = p.send(msg) {
        assert_eq!(e.kind(), ErrorKind::WouldBlock, "{e}");
        std::hint::spin_loop();
    }
}

fn percentiles(name: &str, mut ns: Vec<u64>) {
    ns.sort_unstable();
    let at = |q: f64| ns[((ns.len() - 1) as f64 * q) as usize] as f64 / 1000.0;
    println!("{name:<34} p50 {:>9.2} us   p99 {:>9.2} us", at(0.5), at(0.99));
}

/// One thread sends then receives: the bare cost of the path, no waiting.
fn round_trip(channel: u32, size: usize, n: usize) {
    let (p, c) = pair(channel);
    let msg = vec![7u8; size];
    let mut ns = Vec::with_capacity(n);
    let start = Instant::now();
    for _ in 0..n {
        let t = Instant::now();
        send(&p, &msg);
        assert_eq!(c.receive().unwrap().unwrap().len(), size);
        ns.push(t.elapsed().as_nanos() as u64);
    }
    let rate = n as f64 / start.elapsed().as_secs_f64();
    percentiles(&format!("{size} B send+receive, same thread"), ns);
    println!("{:<34} {rate:>12.0} msg/s", "");
}

/// Two threads flat out; the consumer polls, so nobody sleeps.
fn throughput(channel: u32, size: usize, n: usize) {
    let (p, c) = pair(channel);
    let msg = vec![7u8; size];
    let start = Instant::now();
    std::thread::scope(|s| {
        s.spawn(|| (0..n).for_each(|_| send(&p, &msg)));
        let mut got = 0;
        while got < n {
            match c.receive().unwrap() {
                Some(m) => {
                    assert_eq!(m.len(), size);
                    got += 1;
                }
                None => std::hint::spin_loop(),
            }
        }
    });
    let rate = n as f64 / start.elapsed().as_secs_f64();
    println!("{:<34} {rate:>12.0} msg/s", format!("{size} B polling consumer"));
}

/// The producer pauses between messages, so the consumer has to wait each time.
/// Uses the timed receive because the blocking one never woke on macOS before.
fn wake_latency(channel: u32, size: usize, n: usize, pause: Duration) {
    let (p, c) = pair(channel);
    let mut ns = Vec::with_capacity(n);
    let mut send_ns = Vec::with_capacity(n);
    std::thread::scope(|s| {
        let sender = s.spawn(|| {
            let mut msg = vec![7u8; size];
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                let start = Instant::now();
                if pause > Duration::from_micros(50) {
                    std::thread::sleep(pause);
                }
                while start.elapsed() < pause {
                    std::hint::spin_loop();
                }
                msg[..8].copy_from_slice(&now_ns().to_le_bytes());
                let t = Instant::now();
                send(&p, &msg);
                out.push(t.elapsed().as_nanos() as u64);
            }
            out
        });
        for _ in 0..n {
            let m = c.receive_timeout(Duration::from_secs(5)).unwrap().expect("message");
            let sent = u64::from_le_bytes(m[..8].try_into().unwrap());
            ns.push(now_ns().saturating_sub(sent));
        }
        send_ns = sender.join().unwrap();
    });
    percentiles(&format!("{size} B waiting, every {pause:?}"), ns);
    percentiles("    cost of that send", send_ns);
}

fn main() {
    let _region = SharedMemoryAllocator::new(REGION).unwrap();
    let mut channel = 0;
    let mut next = || {
        channel += 1;
        channel
    };
    for size in [64, 4096] {
        let n = if size == 64 { 1_000_000 } else { 200_000 };
        for _ in 0..3 {
            round_trip(next(), size, n);
        }
        for _ in 0..3 {
            throughput(next(), size, n);
        }
        for (pause_us, n) in [(1, 20_000), (3, 20_000), (20, 5_000), (500, 1_000)] {
            wake_latency(next(), size, n, Duration::from_micros(pause_us));
        }
    }
}
