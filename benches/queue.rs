//! Queue throughput and delivery latency through the public API.
//!
//! Run with `cargo bench --bench queue`, or `scripts/bench.sh` to save results.
//! **Deletes the default DMXP region**, or the one named by `DMXP_REGION`. It refuses to
//! start while another process has that region open.
//!
//! Each `row` line is: case, million messages/s, then p50, p99 and p99.9 latency in µs.
//! Throughput is measured flat out. Latency is measured separately at a fixed send
//! rate, because flat out it would only show how full the ring is. Consumers poll.

use criterion::Criterion;
use dmxp_mpmc::Core::region::{Region, RegionName};
use dmxp_mpmc::MPMC::{ChannelBuilder, Consumer, Producer};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Barrier;
use std::thread;
use std::time::Duration;

const REGION_BYTES: usize = 32 << 20;
const CAPACITY: usize = 1024;
const DEADLINE_NS: u64 = 30_000_000_000;
const CHILD_ENV: &str = "DMXP_BENCH_CHILD";
const WARMUP_SAMPLES: usize = 1_000;

#[derive(Clone, Copy)]
struct Load {
    size: usize,
    count: usize,
    /// Time between sends across all producers; `None` sends flat out.
    interval_ns: Option<u64>,
}

/// Message counts bound the large-message store: at most 200 MB per case.
const SIZES: [(&str, Load, Load); 2] = [
    (
        "64B",
        Load {
            size: 64,
            count: 1_000_000,
            interval_ns: None,
        },
        Load {
            size: 64,
            count: 50_000,
            interval_ns: Some(20_000),
        },
    ),
    (
        "4KB",
        Load {
            size: 4096,
            count: 50_000,
            interval_ns: None,
        },
        Load {
            size: 4096,
            count: 10_000,
            interval_ns: Some(100_000),
        },
    ),
];

struct Stats {
    mmsg_per_s: f64,
    /// p50, p99, p99.9 in µs.
    latency_us: [f64; 3],
}

/// Raw monotonic time: nanosecond steps, and comparable across processes.
fn now_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid place for the result.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

fn builder(channel: u32) -> ChannelBuilder {
    ChannelBuilder::new()
        .with_buffer_size(REGION_BYTES)
        .with_channel_id(channel)
        .with_capacity(CAPACITY)
}

fn produce(producer: &Producer, load: Load, count: usize, interval_ns: Option<u64>) {
    let mut message = vec![0u8; load.size];
    let start = now_ns();
    for i in 0..count as u64 {
        if let Some(interval) = interval_ns {
            while now_ns() < start + i * interval {
                std::hint::spin_loop();
            }
        }
        message[..8].copy_from_slice(&now_ns().to_le_bytes());
        while let Err(e) = producer.send(&message) {
            assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock, "send: {e}");
            assert!(now_ns() - start < DEADLINE_NS, "producer timed out");
            std::hint::spin_loop();
        }
    }
}

#[derive(Default)]
struct Received {
    latencies_ns: Vec<u64>,
    first_sent: u64,
    last_received: u64,
}

fn consume(consumer: &Consumer, load: Load, received: &AtomicUsize) -> Received {
    let start = now_ns();
    let mut out = Received {
        first_sent: u64::MAX,
        ..Received::default()
    };
    loop {
        match consumer.receive().expect("receive") {
            Some(message) => {
                let now = now_ns();
                assert_eq!(message.len(), load.size, "wrong message length");
                let sent = u64::from_le_bytes(message[..8].try_into().unwrap());
                out.latencies_ns.push(now.saturating_sub(sent));
                out.first_sent = out.first_sent.min(sent);
                out.last_received = now;
                // Relaxed: only counts messages; results are read after joining.
                received.fetch_add(1, Ordering::Relaxed);
            }
            None => {
                if received.load(Ordering::Relaxed) >= load.count {
                    return out;
                }
                assert!(now_ns() - start < DEADLINE_NS, "consumer timed out");
                std::hint::spin_loop();
            }
        }
    }
}

fn summarise(parts: Vec<Received>) -> Stats {
    let first = parts.iter().map(|p| p.first_sent).min().unwrap_or(0);
    let last = parts.iter().map(|p| p.last_received).max().unwrap_or(0);
    let total: usize = parts.iter().map(|p| p.latencies_ns.len()).sum();
    let mut latencies: Vec<u64> = parts
        .into_iter()
        .flat_map(|p| {
            let skip = WARMUP_SAMPLES.min(p.latencies_ns.len() / 10);
            p.latencies_ns.into_iter().skip(skip)
        })
        .collect();
    latencies.sort_unstable();
    let percentile = |p: f64| {
        let rank = (p * latencies.len() as f64).ceil() as usize;
        latencies[rank.clamp(1, latencies.len()) - 1] as f64 / 1e3
    };
    Stats {
        mmsg_per_s: total as f64 * 1e3 / (last - first) as f64,
        latency_us: [percentile(0.50), percentile(0.99), percentile(0.999)],
    }
}

fn run_threads(channel: u32, producers: usize, consumers: usize, load: Load) -> Stats {
    // The first producer creates the region and channel before any consumer attaches.
    let producers: Vec<Producer> = (0..producers)
        .map(|_| builder(channel).build_producer().expect("producer"))
        .collect();
    let consumers: Vec<Consumer> = (0..consumers)
        .map(|_| builder(channel).build_consumer().expect("consumer"))
        .collect();
    let per_producer = load.count / producers.len();
    let interval = load.interval_ns.map(|i| i * producers.len() as u64);
    let barrier = Barrier::new(producers.len() + consumers.len());
    let received = AtomicUsize::new(0);

    let parts = thread::scope(|s| {
        let handles: Vec<_> = consumers
            .iter()
            .map(|c| {
                let (barrier, received) = (&barrier, &received);
                s.spawn(move || {
                    barrier.wait();
                    consume(c, load, received)
                })
            })
            .collect();
        for p in &producers {
            let barrier = &barrier;
            s.spawn(move || {
                barrier.wait();
                produce(p, load, per_producer, interval);
            });
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    summarise(parts)
}

/// One producer here, one consumer in a re-executed copy of this program.
fn run_processes(channel: u32, load: Load) -> Stats {
    let producer = builder(channel).build_producer().expect("producer");
    let mut child = Command::new(std::env::current_exe().expect("current_exe"))
        .arg("--bench")
        .env(CHILD_ENV, format!("{channel}:{}:{}", load.size, load.count))
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn consumer process");
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut next_line = move || lines.next().expect("consumer exited").expect("read");
    assert_eq!(next_line(), "ready");

    produce(&producer, load, load.count, load.interval_ns);

    let values: Vec<f64> = next_line()
        .split(' ')
        .map(|v| v.parse().expect("number from consumer"))
        .collect();
    assert!(child.wait().expect("wait").success(), "consumer failed");
    Stats {
        mmsg_per_s: values[0],
        latency_us: [values[1], values[2], values[3]],
    }
}

fn child_main(spec: &str) {
    let mut fields = spec.split(':').map(|f| f.parse::<usize>().expect("spec"));
    let mut field = || fields.next().expect("spec field");
    let (channel, size, count) = (field() as u32, field(), field());
    let consumer = builder(channel).build_consumer().expect("consumer");
    println!("ready");
    std::io::stdout().flush().expect("flush");

    let load = Load {
        size,
        count,
        interval_ns: None,
    };
    let stats = summarise(vec![consume(&consumer, load, &AtomicUsize::new(0))]);
    let [p50, p99, p999] = stats.latency_us;
    println!("{} {p50} {p99} {p999}", stats.mmsg_per_s);
}

/// Remove the region and large-message store so every run starts from nothing.
/// Fails if another process is using them.
fn remove_shared_memory() {
    let name = RegionName::from_env().expect("region name");
    Region::reset_named(&name, false).expect("stop other DMXP processes first");
}

fn main() {
    if let Ok(spec) = std::env::var(CHILD_ENV) {
        return child_main(&spec);
    }
    // `cargo test --all-targets` also runs bench binaries, without `--bench`.
    if !std::env::args().any(|a| a == "--bench") {
        return;
    }
    remove_shared_memory();

    println!("row case Mmsg/s p50_us p99_us p99.9_us");
    let mut channel = 0;
    for (label, flat_out, paced) in SIZES {
        for (topology, threads) in [("1p1c-threads", 1), ("4p4c-threads", 4), ("1p1c-procs", 0)] {
            let mut run = |load| {
                channel += 1;
                match threads {
                    0 => run_processes(channel, load),
                    n => run_threads(channel, n, n, load),
                }
            };
            let rate = run(flat_out).mmsg_per_s;
            let [p50, p99, p999] = run(paced).latency_us;
            println!("row {label}/{topology} {rate:.3} {p50:.2} {p99:.2} {p999:.2}");
        }
    }

    // Uncontended cost of one send plus one receive on a single thread.
    let producer = builder(100).build_producer().expect("producer");
    let consumer = builder(100).build_consumer().expect("consumer");
    let message = [7u8; 64];
    let mut criterion = Criterion::default()
        .warm_up_time(Duration::from_millis(300))
        .measurement_time(Duration::from_secs(1))
        .sample_size(30)
        .without_plots();
    criterion.bench_function("send_receive_64B", |b| {
        b.iter(|| {
            producer.send(message).expect("send");
            consumer.receive().expect("receive").expect("message")
        })
    });
    criterion.final_summary();

    drop((producer, consumer)); // A region can't be reset while it is open.
    remove_shared_memory();
}
