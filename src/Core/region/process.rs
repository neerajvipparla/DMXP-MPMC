//! The process table: who has the region open, and whether they are still alive.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use super::failpoint::failpoint;
use super::locks::{AdminGuard, FileId, Liveness, LockDir, LockFile};
use super::mapping::Mapping;
use crate::DmxpError;
use crate::MPMC::Buffer::layout::{process_state, ProcessEntry, MAX_CHANNELS, MAX_PROCESSES};

/// One run of one process: its entry in the process table and that entry's incarnation.
/// Never zero, so shared memory can use 0 for "nobody".
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OwnerId(u64);

impl OwnerId {
    const INDEX_BITS: u32 = 8;

    fn pack(index: usize, incarnation: u64) -> u64 {
        incarnation << Self::INDEX_BITS | index as u64
    }

    /// Decode a value read from shared memory. `None` if it is 0 or impossible.
    pub fn from_raw(raw: u64) -> Option<Self> {
        let owner = Self(raw);
        (owner.index() < MAX_PROCESSES && owner.incarnation() > 0).then_some(owner)
    }

    pub fn raw(self) -> u64 {
        self.0
    }

    pub fn index(self) -> usize {
        (self.0 & ((1 << Self::INDEX_BITS) - 1)) as usize
    }

    pub fn incarnation(self) -> u64 {
        self.0 >> Self::INDEX_BITS
    }
}

/// What a handle uses a channel for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Producer,
    Consumer,
}

/// A process that has the region open, or had it open when it died.
#[derive(Clone, Debug)]
pub struct ProcessInfo {
    pub owner: OwnerId,
    /// As the process saw itself. It can be wrong in another container.
    pub pid: u32,
    pub started_at_ms: u64,
    pub liveness: Liveness,
    pub producing: Vec<u32>,
    pub consuming: Vec<u32>,
}

impl ProcessEntry {
    pub(super) fn channels(&self, role: Role) -> &[AtomicU64; MAX_CHANNELS / 64] {
        match role {
            Role::Producer => &self.producing,
            Role::Consumer => &self.consuming,
        }
    }

    pub(super) fn has_open(&self, channel: usize, role: Role) -> bool {
        // Acquire pairs with `set_open`, so whoever sees a bit cleared also sees everything
        // the owner did with the channel before that.
        self.channels(role)[channel / 64].load(Ordering::Acquire) >> (channel % 64) & 1 == 1
    }

    pub(super) fn set_open(&self, channel: usize, role: Role, open: bool) {
        let word = &self.channels(role)[channel / 64];
        let bit = 1 << (channel % 64);
        if open {
            word.fetch_or(bit, Ordering::Release);
        } else {
            word.fetch_and(!bit, Ordering::Release);
        }
    }

    fn list_open(&self, role: Role) -> Vec<u32> {
        (0..MAX_CHANNELS)
            .filter(|&channel| self.has_open(channel, role))
            .map(|channel| channel as u32)
            .collect()
    }

    fn lease_id(&self) -> FileId {
        FileId {
            dev: self.lease_dev.load(Ordering::Relaxed),
            ino: self.lease_ino.load(Ordering::Relaxed),
        }
    }
}

impl Mapping {
    /// The current owner of an entry, if it has one.
    pub(super) fn owner_of(&self, index: usize) -> Option<OwnerId> {
        let entry = self.process(index);
        // Acquire pairs with the release store in `register`, so the identity is complete.
        if entry.state.load(Ordering::Acquire) != process_state::IN_USE {
            return None;
        }
        let incarnation = entry.incarnation.load(Ordering::Relaxed);
        OwnerId::from_raw(OwnerId::pack(index, incarnation))
    }

    /// Is this owner still running? Works with or without `admin.lock`.
    ///
    /// An owner that closed the region, or whose entry now belongs to someone else, is dead.
    pub(super) fn liveness(&self, dir: &LockDir, owner: OwnerId) -> Liveness {
        if self.owner_of(owner.index()) != Some(owner) {
            return Liveness::Dead;
        }
        let lease = self.process(owner.index()).lease_id();
        let result = dir.probe_lease(owner.index(), lease);
        // If the entry changed hands meanwhile, we may have probed the next owner's lease.
        if self.owner_of(owner.index()) != Some(owner) {
            return Liveness::Dead;
        }
        result
    }

    /// Processes that died without closing the region. Works with or without `admin.lock`.
    pub(super) fn dead_processes<'a>(&'a self, dir: &'a LockDir) -> impl Iterator<Item = OwnerId> + 'a {
        (0..MAX_PROCESSES)
            .filter_map(|index| self.owner_of(index))
            .filter(|&owner| self.liveness(dir, owner) == Liveness::Dead)
    }

    /// Whether any process that may be alive has `channel` open for sending.
    pub(super) fn has_producer(&self, dir: &LockDir, channel: usize) -> bool {
        (0..MAX_PROCESSES)
            .filter(|&index| self.process(index).has_open(channel, Role::Producer))
            .filter_map(|index| self.owner_of(index))
            .any(|owner| self.liveness(dir, owner) != Liveness::Dead)
    }

    /// Take a free entry and its lease for this process. Call `recover_dead` first.
    pub(super) fn register(
        &self,
        dir: &LockDir,
        _guard: &AdminGuard,
    ) -> io::Result<(OwnerId, LockFile)> {
        for index in 0..MAX_PROCESSES {
            let entry = self.process(index);
            if entry.state.load(Ordering::Acquire) != process_state::FREE {
                continue;
            }
            // The lease can be taken although the entry is free: its owner may be closing right
            // now, or may still use a region that was reset. Then try the next one.
            let Some(lease) = dir.take_lease(index)? else {
                continue;
            };
            // Relaxed is enough for all of these: the release store of the state publishes them.
            let incarnation = entry.incarnation.load(Ordering::Relaxed).wrapping_add(1).max(1);
            entry.incarnation.store(incarnation, Ordering::Relaxed);
            entry.pid.store(std::process::id(), Ordering::Relaxed);
            entry.lease_dev.store(lease.id().dev, Ordering::Relaxed);
            entry.lease_ino.store(lease.id().ino, Ordering::Relaxed);
            entry.started_at_ms.store(now_ms(), Ordering::Relaxed);
            for word in entry.producing.iter().chain(&entry.consuming) {
                word.store(0, Ordering::Relaxed);
            }
            failpoint!("process.filled");
            entry.state.store(process_state::IN_USE, Ordering::Release);
            failpoint!("process.registered");
            return Ok((OwnerId(OwnerId::pack(index, incarnation)), lease));
        }
        Err(DmxpError::TableFull("processes using this region").into())
    }

    /// Give up an entry. Either `owner` is this process and is closing the region, or it is
    /// dead and the caller holds `admin.lock`.
    pub(super) fn release_process(&self, owner: OwnerId) {
        self.release_claim_cells(owner);
        let entry = self.process(owner.index());
        for word in entry.producing.iter().chain(&entry.consuming) {
            word.store(0, Ordering::Release);
        }
        // Last, so that a crash before this point leaves the entry to be recovered again.
        entry.state.store(process_state::FREE, Ordering::Release);
    }

    pub(super) fn processes(&self, dir: &LockDir) -> Vec<ProcessInfo> {
        (0..MAX_PROCESSES)
            .filter_map(|index| {
                let owner = self.owner_of(index)?;
                let entry = self.process(index);
                Some(ProcessInfo {
                    owner,
                    pid: entry.pid.load(Ordering::Relaxed),
                    started_at_ms: entry.started_at_ms.load(Ordering::Relaxed),
                    liveness: self.liveness(dir, owner),
                    producing: entry.list_open(Role::Producer),
                    consuming: entry.list_open(Role::Consumer),
                })
            })
            .collect()
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}
