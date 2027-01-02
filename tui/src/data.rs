use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dmxp::Core::alloc::SharedMemoryAllocator;

/// How many history samples to keep per channel for sparkline graphs.
pub const HISTORY_LEN: usize = 120;

/// A point-in-time snapshot of a single channel.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct ChannelSnapshot {
    pub id: u32,
    pub name: Option<String>,
    /// Total slot capacity of the ring buffer.
    pub capacity: u64,
    /// Number of slots currently occupied (tail - head).
    pub fill: u64,
    /// Fill percentage 0.0 – 100.0.
    pub fill_pct: f64,
    /// Messages produced per second (delta tail / delta time).
    pub msgs_per_sec: f64,
    /// Whether any messages in the last sample were overflowed to SFB.
    pub has_overflow: bool,
}

/// A point-in-time snapshot of the SFB (Stable Fragmented Buffer).
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct SfbSnapshot {
    pub active_pages: usize,
    pub active_capacity_bytes: u64,
    pub active_data_bytes: u64,
    pub free_space_bytes: u64,
    /// Fragmentation ratio 0.0 – 1.0.
    pub fragmentation_ratio: f64,
    pub total_appends: u64,
    pub appends_per_sec: f64,
}

/// Full state snapshot used by the UI on each render tick.
#[derive(Debug, Clone)]
pub struct AppSnapshot {
    pub channels: Vec<ChannelSnapshot>,
    pub sfb: SfbSnapshot,
    /// Rolling throughput history per channel (indexed by position in channels vec).
    pub throughput_history: Vec<VecDeque<f64>>,
    /// Total shared memory size in bytes.
    pub shm_total_bytes: usize,
    /// Total shared memory used in bytes.
    pub shm_used_bytes: usize,
    /// Why the latest poll failed. The rest is then from the last one that worked.
    pub error: Option<String>,
}

/// Internal per-channel state for computing deltas between polls.
struct ChannelPrev {
    tail: u64,
    instant: Instant,
    throughput: VecDeque<f64>,
}

/// Internal SFB state for computing deltas between polls.
struct SfbPrev {
    total_appends: u64,
    instant: Instant,
}

/// Background poller. Runs in its own thread and deposits snapshots into a
/// shared `Mutex<AppSnapshot>` that the UI reads on each render tick.
pub struct Poller {
    snapshot: Arc<Mutex<AppSnapshot>>,
}

impl Poller {
    pub fn new(
        allocator: Arc<SharedMemoryAllocator>,
        interval: Duration,
    ) -> Self {
        let snapshot = Arc::new(Mutex::new(AppSnapshot {
            channels: vec![],
            sfb: SfbSnapshot {
                active_pages: 0,
                active_capacity_bytes: 0,
                active_data_bytes: 0,
                free_space_bytes: 0,
                fragmentation_ratio: 0.0,
                total_appends: 0,
                appends_per_sec: 0.0,
            },
            throughput_history: vec![],
            shm_total_bytes: 0,
            shm_used_bytes: 0,
            error: None,
        }));

        let snapshot_clone = snapshot.clone();

        thread::spawn(move || {
            // By channel number. Places in the list change, because a new name gets a lower number.
            let mut prev_channels: HashMap<u32, ChannelPrev> = HashMap::new();
            let mut prev_sfb = SfbPrev {
                total_appends: allocator.sfu().shared_stats().total_entries,
                instant: Instant::now(),
            };

            loop {
                // Don't open the channels: that would keep others from removing them.
                let region = allocator.region();
                let polled = region.list_channels().and_then(|list| Ok((list, region.used()?)));
                let (channels, used) = match polled {
                    Ok(polled) => polled,
                    Err(err) => {
                        if let Ok(mut snap) = snapshot_clone.lock() {
                            snap.error = Some(err.to_string());
                        }
                        thread::sleep(interval);
                        continue;
                    }
                };
                // Read from shared memory, so it covers every process.
                let store = allocator.sfu().shared_stats();

                // A removed channel's number can come back as another channel.
                prev_channels.retain(|id, _| channels.iter().any(|ch| ch.id == *id));

                let now = Instant::now();

                // Build per-channel snapshots.
                let channel_snaps: Vec<ChannelSnapshot> = channels
                    .iter()
                    .map(|ch| {
                        let tail = ch.tail;
                        let capacity = ch.capacity as u64;
                        let fill = ch.waiting().min(capacity);
                        let fill_pct = if capacity > 0 {
                            fill as f64 / capacity as f64 * 100.0
                        } else {
                            0.0
                        };

                        let prev = prev_channels.entry(ch.id).or_insert_with(|| ChannelPrev {
                            tail,
                            instant: now,
                            throughput: VecDeque::with_capacity(HISTORY_LEN),
                        });
                        let delta_msgs = tail.saturating_sub(prev.tail) as f64;
                        let delta_secs = now.duration_since(prev.instant).as_secs_f64();
                        let msgs_per_sec = if delta_secs > 0.0 { delta_msgs / delta_secs } else { 0.0 };
                        (prev.tail, prev.instant) = (tail, now);

                        // Update sparkline history.
                        prev.throughput.push_back(msgs_per_sec);
                        if prev.throughput.len() > HISTORY_LEN {
                            prev.throughput.pop_front();
                        }

                        ChannelSnapshot {
                            id: ch.id,
                            name: ch.name.clone(),
                            capacity,
                            fill,
                            fill_pct,
                            msgs_per_sec,
                            has_overflow: false, // updated below via SFB appends delta
                        }
                    })
                    .collect();

                // SFB snapshot.
                let sfb_appends_per_sec = {
                    let delta = store.total_entries.saturating_sub(prev_sfb.total_appends) as f64;
                    let secs = now.duration_since(prev_sfb.instant).as_secs_f64();
                    if secs > 0.0 { delta / secs } else { 0.0 }
                };
                prev_sfb = SfbPrev {
                    total_appends: store.total_entries,
                    instant: now,
                };

                let free = store.capacity_bytes.saturating_sub(store.used_bytes);
                let sfb_snap = SfbSnapshot {
                    active_pages: store.live_chunks as usize,
                    active_capacity_bytes: store.capacity_bytes,
                    active_data_bytes: store.used_bytes,
                    free_space_bytes: free,
                    fragmentation_ratio: free as f64 / store.capacity_bytes.max(1) as f64,
                    total_appends: store.total_entries,
                    appends_per_sec: sfb_appends_per_sec,
                };

                // Write into shared snapshot.
                if let Ok(mut snap) = snapshot_clone.lock() {
                    snap.channels = channel_snaps;
                    snap.sfb = sfb_snap;
                    snap.throughput_history = channels.iter().map(|ch| prev_channels[&ch.id].throughput.clone()).collect();
                    snap.shm_total_bytes = region.size();
                    snap.shm_used_bytes = used;
                    snap.error = None;
                }

                thread::sleep(interval);
            }
        });

        Self { snapshot }
    }

    /// Get a clone of the latest snapshot. Cheap — only called on UI render ticks.
    pub fn latest(&self) -> AppSnapshot {
        self.snapshot.lock().unwrap().clone()
    }
}
