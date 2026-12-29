//! Helpers shared by the `ring_*` tests.
#![allow(dead_code)]

use dmxp_mpmc::Core::alloc::SharedMemoryAllocator;
use dmxp_mpmc::Core::region::Region;

#[path = "../common/mod.rs"]
mod common;
use dmxp_mpmc::MPMC::Buffer::layout::ChannelEntry;
use dmxp_mpmc::MPMC::Buffer::{RingBuffer, Slot};
use dmxp_mpmc::MPMC::{ChannelBuilder, Consumer, Producer};
use sfb::PinnedBlobStore;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

pub const REGION_SIZE: usize = 16 * 1024 * 1024;

/// Run `f`, but fail instead of hanging if it takes longer than `secs`.
pub fn within<T: Send + 'static>(secs: u64, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    let worker = std::thread::spawn(move || drop(tx.send(f())));
    match rx.recv_timeout(Duration::from_secs(secs)) {
        Ok(value) => value,
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("still blocked after {secs} s"),
        // The closure panicked: report its message, not ours.
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(worker.join().unwrap_err())
        }
    }
}

/// A fresh region holding one channel.
pub struct Channel {
    pub region: SharedMemoryAllocator,
    pub id: u32,
    _cleanup: common::TestRegion,
}

impl Channel {
    pub fn new(capacity: usize) -> Self {
        let name = common::TestRegion::new(&format!("ring_{:016x}", fastrand::u64(..)));
        let region = SharedMemoryAllocator::from_region(Region::open(&name.0, REGION_SIZE).expect("region"));
        region.create_channel(capacity, Some(0)).expect("channel");
        Self { region, id: 0, _cleanup: name }
    }

    fn builder(&self) -> ChannelBuilder {
        ChannelBuilder::new()
            .with_region(self.region.region().name())
            .with_buffer_size(REGION_SIZE)
            .with_channel_id(self.id)
    }

    pub fn producer(&self) -> Producer {
        self.builder().build_producer().expect("producer")
    }

    pub fn consumer(&self) -> Consumer {
        self.builder().build_consumer().expect("consumer")
    }

    pub fn entry(&self) -> &ChannelEntry {
        unsafe { &(*self.region.header_ptr()).channels[self.id as usize] }
    }

    /// Raw access to a slot, to simulate a crashed or misbehaving process.
    pub fn slot(&self, position: u64) -> *mut Slot {
        let index = (position % self.entry().capacity) as usize;
        unsafe {
            let base = self.region.shm().as_ptr().add(self.entry().band_offset as usize);
            (base as *mut Slot).add(index)
        }
    }
}

/// A ring in private memory, for tests that need their own overflow store.
pub struct HeapRing {
    pub ring: RingBuffer,
    _entry: Box<ChannelEntry>,
    _slots: Vec<Slot>,
}

// The raw pointers in `ring` point into the two boxes, which move with it.
unsafe impl Send for HeapRing {}
unsafe impl Sync for HeapRing {}

impl HeapRing {
    pub fn new(capacity: usize, store: Arc<PinnedBlobStore>) -> Self {
        let mut slots: Vec<Slot> = (0..capacity).map(|_| unsafe { std::mem::zeroed() }).collect();
        let mut entry: Box<ChannelEntry> = Box::new(unsafe { std::mem::zeroed() });
        entry.capacity = capacity as u64;
        let ring = unsafe { RingBuffer::new(&*entry, slots.as_mut_ptr() as *mut u8, store) };
        unsafe { ring.init_slots() };
        Self { ring, _entry: entry, _slots: slots }
    }
}

impl std::ops::Deref for HeapRing {
    type Target = RingBuffer;
    fn deref(&self) -> &RingBuffer {
        &self.ring
    }
}

/// How many chunks of a store exist.
pub fn chunk_files(store: &str) -> usize {
    (0..10_000)
        .filter(|i| {
            let name = std::ffi::CString::new(format!("/{store}_data_{i}")).unwrap();
            let fd = unsafe { libc::shm_open(name.as_ptr(), libc::O_RDONLY, 0) };
            if fd >= 0 {
                unsafe { libc::close(fd) };
            }
            fd >= 0
        })
        .count()
}

/// A store name no other test process uses. Short, because macOS allows 31 characters.
pub fn store_name() -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    format!("dmxpt{}_{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed))
}
