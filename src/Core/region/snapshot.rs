//! Looking at a region without opening it. Nothing here writes to shared memory.

use std::io;
use std::sync::atomic::Ordering;
use std::time::Duration;

use sfb::backend::shared::SharedBackend;
use sfb::SharedOptions;

use super::locks::{AdminGuard, LockDir};
use super::mapping::{self, Found, Geometry, Mapping};
use super::{check_admin_lock, fork, RegionName};
use crate::status::{
    ChannelReport, ChannelState, ChannelUse, ProcessStatus, RegionStatus, StoreStatus,
};
use crate::Core::sfu;
use crate::DmxpError;
use crate::MPMC::Buffer::layout::{
    tail_position, LAYOUT_VERSION, MAX_CHANNELS, MAX_CLAIM_CELLS,
};

/// Shorter than `ADMIN_LOCK_TIMEOUT`, because somebody is looking at the screen.
const LOCK_TIMEOUT: Duration = Duration::from_secs(3);

/// See [`RegionStatus::read`].
pub(crate) fn read(name: &RegionName) -> io::Result<RegionStatus> {
    fork::install_handlers()?;
    let ready = |found| -> io::Result<Mapping> {
        match found {
            Found::Ready(map) => Ok(map),
            Found::Nothing | Found::Unfinished(_) => {
                Err(DmxpError::RegionNotFound(name.as_str().to_owned()).into())
            }
        }
    };
    // Without the lock, this is only good for finding out that there is nothing to look at, or
    // nothing that we can read. Locking creates a missing lock file, so check that as well.
    ready(mapping::inspect(name)?)?;
    let path = name.lock_dir()?;
    if !path.join("admin.lock").exists() {
        return Err(io::Error::other(format!(
            "the lock files of region {:?} were deleted; \
             stop all processes using it, then reset it with force",
            name.as_str()
        )));
    }
    let dir = LockDir::new(path);
    let guard = dir.lock_admin(LOCK_TIMEOUT)?;
    let map = ready(mapping::inspect(name)?)?;
    check_admin_lock(&map, &guard, name)?;

    let channels = (0..MAX_CHANNELS).filter_map(|channel| map.report(&guard, channel)).collect();
    let used = map.used(&guard).ok();
    let store = store(name, map.region_id()).map_err(|err| err.to_string());
    // Looking at processes opens a file for each, and doesn't need the lock.
    drop(guard);
    let processes = map.processes(&dir).into_iter().map(|process| ProcessStatus {
        pid: process.pid,
        started_at_ms: process.started_at_ms,
        liveness: process.liveness,
        sends_to: process.producing,
        receives_from: process.consuming,
    });
    Ok(RegionStatus {
        region: name.as_str().to_owned(),
        layout_version: LAYOUT_VERSION,
        size: map.size(),
        used,
        store,
        // Relaxed: only a count.
        threads: (0..MAX_CLAIM_CELLS)
            .filter(|&index| map.claim_cell(index).owner.load(Ordering::Relaxed) != 0)
            .count(),
        processes: processes.collect(),
        channels,
    })
}

/// Opening a store changes nothing in it, and without `start_cleanup` nothing runs in the
/// background.
fn store(name: &RegionName, region_id: u64) -> io::Result<StoreStatus> {
    let options = SharedOptions { store_id: region_id, ..SharedOptions::default() };
    let store = SharedBackend::open_with(&name.store_namespace(), 1.0, options)
        .map_err(sfu::open_error)?;
    let stats = store.stats();
    Ok(StoreStatus {
        chunks: stats.live_chunks,
        max_chunks: stats.max_chunks,
        chunk_size: stats.chunk_size,
        used: stats.used_bytes,
    })
}

impl Mapping {
    /// `None` if there is no such channel.
    fn report(&self, guard: &AdminGuard, channel: usize) -> Option<ChannelReport> {
        let state = match self.geometry(guard, channel) {
            Ok(None) => return None,
            Ok(Some(geometry)) => self.counts(channel, &geometry),
            // We have the lock, so whoever began this repair is dead.
            Err(_) if self.recovery_log().action.load(Ordering::Acquire) != 0 => {
                ChannelState::Interrupted
            }
            Err(_) => ChannelState::Damaged,
        };
        Some(ChannelReport {
            number: channel as u32,
            name: self.channel_name(guard, channel),
            state,
        })
    }

    fn counts(&self, channel: usize, Geometry { entry, view, .. }: &Geometry) -> ChannelState {
        // SAFETY: `geometry` checked the entry, and the table stays mapped.
        let entry = unsafe { &**entry };
        // Others go on sending and receiving. Only if the head stays where it is do the two belong
        // together. A channel that is too busy for that isn't damaged.
        let mut head = entry.head.load(Ordering::Acquire);
        let mut tail;
        let mut tries = 0;
        let stable = loop {
            tail = tail_position(entry.tail.load(Ordering::Acquire));
            let now = entry.head.load(Ordering::Acquire);
            if now == head {
                break true;
            }
            tries += 1;
            if tries == 1000 {
                break false;
            }
            head = now;
        };
        if stable && !view.can_hold(head, tail) {
            return ChannelState::Damaged;
        }
        let before_growth = view.start.saturating_sub(head);
        let most = before_growth.saturating_add(view.current.capacity as u64);
        let ext = self.channel_ext(channel);
        // Relaxed: these are only statistics.
        ChannelState::Usable(ChannelUse {
            capacity: view.current.capacity,
            waiting: tail.saturating_sub(head).min(most),
            waiting_from_before_growth: before_growth,
            sent: tail,
            lost: ext.lost_messages.load(Ordering::Relaxed),
            corrupt: ext.corrupt_messages.load(Ordering::Relaxed),
        })
    }
}
