use std::io;
use std::mem::{size_of, MaybeUninit};
use std::ptr;
use std::sync::atomic::fence;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst};
use std::sync::Arc;
use std::time::Duration;

use sfb::PinnedBlobStore;

use super::layout::ChannelEntry;
use super::Buffer::{RingBuffer, Slot, MSG_INLINE};
use crate::error::DmxpError;
use crate::Core::futex::{futex_wait, futex_wake};
use crate::Core::sfu::append_error;
use crate::MPMC::Structs::Buffer_Structs::MessageMeta;

/// Metadata and payload of one message.
type Message = (MessageMeta, Vec<u8>);

/// The longest single sleep. A backstop: if the process that should have woken us died
/// first, or used up the wake and then died, we still look again after this long.
pub const MAX_SLEEP: Duration = Duration::from_millis(100);

/// A payload in the form its slot will hold.
enum Body<'a> {
    Inline(&'a [u8]),
    Stored(sfb::OverflowHandle),
}

/// Whether a payload goes to the large-message store. The caller's overflow flag asks
/// for it, but size has the last word: a slot can't hold more than MSG_INLINE, and
/// the store can't hold an empty message.
#[inline]
fn needs_store(meta: &MessageMeta, payload: &[u8]) -> bool {
    payload.len() > MSG_INLINE || (meta.is_overflow() && !payload.is_empty())
}

impl RingBuffer {
    /// Create a ring buffer view over an existing memory region.
    ///
    /// # Safety
    /// Caller must ensure `metadata` and `buffer_base` remain valid and the band is reserved
    /// for this channel until the last clone of the ring is dropped.
    /// The `sfu` store must be the SAME `Arc` shared between producer and consumer
    /// RingBuffer instances for overflow to work correctly.
    pub unsafe fn new(metadata: *const ChannelEntry, buffer_base: *mut u8, sfu: Arc<PinnedBlobStore>) -> Self {
        let capacity = (*metadata).capacity as usize;
        Self::from_parts(metadata, buffer_base, capacity, sfu, None)
    }

    /// As for `new`, with capacity taken from the same checked snapshot as the band.
    pub(crate) unsafe fn from_parts(
        metadata: *const ChannelEntry,
        buffer_base: *mut u8,
        capacity: usize,
        sfu: Arc<PinnedBlobStore>,
        handle: Option<Arc<crate::Core::region::ChannelHandle>>,
    ) -> Self {
        Self {
            metadata,
            buffer_base,
            capacity,
            mask: capacity - 1,
            sfu,
            handle,
        }
    }

    /// Size in bytes of one slot stride in memory.
    #[inline]
    pub fn slot_stride() -> usize {
        size_of::<Slot>()
    }

    /// Initialize per-slot sequence numbers to k for k in 0..capacity.
    /// This should ONLY be called by the creator process.
    ///
    /// # Safety
    /// Caller guarantees the underlying memory is allocated and writable.
    pub unsafe fn init_slots(&self) {
        for k in 0..self.capacity {
            let slot = self.slot_mut(k);
            (*slot).sequence.store(k as u64, Relaxed);
        }
    }

    #[inline]
    unsafe fn slot_mut(&self, index: usize) -> *mut Slot {
        let base = self.buffer_base.add(index * Self::slot_stride());
        base as *mut Slot
    }

    /// Check before touching slots or the store, and again on contention.
    /// The raw constructor leaves the lifetime checks to its unsafe caller.
    #[inline]
    fn check_usable(&self) -> io::Result<()> {
        if let Some(handle) = &self.handle {
            handle.check_usable()?;
        }
        Ok(())
    }

    /// Add one message. Returns the index of its slot.
    ///
    /// Fails with `WouldBlock` if the ring is full. Other errors carry a [`DmxpError`].
    /// A failed call leaves nothing behind.
    pub fn enqueue(&self, meta: MessageMeta, payload: &[u8]) -> io::Result<usize> {
        self.check_usable()?;
        if needs_store(&meta, payload) {
            self.check_size(payload)?;
            if !self.has_room(1) {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        let body = self.store_body(&meta, payload)?;
        self.commit(&[(&meta, body)])
    }

    /// Add several messages in consecutive slots, or none of them.
    /// Returns the index of the first slot. Errors are as for `enqueue`.
    pub fn enqueue_batch(&self, messages: &[(&MessageMeta, &[u8])]) -> io::Result<usize> {
        self.check_usable()?;
        if messages.is_empty() {
            return Ok(0);
        }
        let mut any_stored = false;
        for (meta, payload) in messages {
            if needs_store(meta, payload) {
                self.check_size(payload)?;
                any_stored = true;
            }
        }
        if messages.len() > self.capacity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "batch has more messages than the channel has slots",
            ));
        }
        if any_stored && !self.has_room(messages.len()) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let mut items = Vec::with_capacity(messages.len());
        for &(meta, payload) in messages {
            match self.store_body(meta, payload) {
                Ok(body) => items.push((meta, body)),
                Err(e) => {
                    self.discard(&items);
                    return Err(e);
                }
            }
        }
        self.commit(&items)
    }

    /// Checked before looking for room: a message that can never fit must not be reported as
    /// a full channel, or the caller would retry forever.
    fn check_size(&self, payload: &[u8]) -> Result<(), DmxpError> {
        let (size, max) = (payload.len(), self.sfu.max_payload());
        if size > max {
            return Err(DmxpError::MessageTooLarge { size, max });
        }
        Ok(())
    }

    /// Get a payload ready for its slot. Everything that can fail happens here,
    /// before a slot is claimed: a claimed slot that is never published blocks
    /// every consumer.
    fn store_body<'a>(&self, meta: &MessageMeta, payload: &'a [u8]) -> io::Result<Body<'a>> {
        if !needs_store(meta, payload) {
            return Ok(Body::Inline(payload));
        }
        self.sfu.append_shared(payload).map(Body::Stored).map_err(append_error)
    }

    /// Give back stored payloads that will not be sent.
    fn discard(&self, items: &[(&MessageMeta, Body)]) {
        for (_, body) in items {
            if let Body::Stored(handle) = body {
                self.sfu.acknowledge_shared(handle);
            }
        }
    }

    /// Claim slots for `items`, fill them and publish them. After the claim there are
    /// only memory copies, so nothing can fail or panic.
    fn commit(&self, items: &[(&MessageMeta, Body)]) -> io::Result<usize> {
        let first = self.claim_tail(items.len()).inspect_err(|_| self.discard(items))?;
        for (position, (meta, body)) in (0..).map(|i| first.wrapping_add(i)).zip(items) {
            let (bytes, overflow) = match body {
                Body::Inline(payload) => (*payload, 0),
                Body::Stored(handle) => (handle.as_bytes(), 1),
            };
            let slot = self.slot(position);
            // SAFETY: we claimed this position and haven't published it, so no one else
            // uses the slot. `needs_store` keeps inline payloads within MSG_INLINE.
            unsafe {
                (*slot).meta = MessageMeta {
                    payload_len: bytes.len() as u32,
                    overflow,
                    ..**meta
                };
                let target = ptr::addr_of_mut!((*slot).payload) as *mut u8;
                ptr::copy_nonoverlapping(bytes.as_ptr(), target, bytes.len());
            }
            self.publish(position);
        }
        Ok(first as usize & self.mask)
    }

    /// Whether `count` messages would fit right now.
    fn has_room(&self, count: usize) -> bool {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let tail = unsafe { &(*self.metadata).tail }.load(Relaxed);
        (0..count as u64).all(|i| self.sequence_distance(tail.wrapping_add(i), 0) >= 0)
    }

    /// How far the slot at `position` is ahead of (positive) or behind (negative) the
    /// sequence `position + offset`. A producer needs offset 0 and a consumer 1.
    /// Wrapping, so damaged cursors can't cause an overflow panic.
    #[inline]
    fn sequence_distance(&self, position: u64, offset: u64) -> i64 {
        // SAFETY: `slot` is in bounds. Atomics are always valid to read.
        // Acquire: pairs with `publish` and `release`, which hand the slot over.
        let sequence = unsafe { &(*self.slot(position)).sequence }.load(Acquire);
        sequence.wrapping_sub(position.wrapping_add(offset)) as i64
    }

    /// Producer side: take `count` consecutive free slots. Returns the first position,
    /// or `WouldBlock` if they aren't all free. Every one must then be passed to `publish`.
    #[inline]
    fn claim_tail(&self, count: usize) -> io::Result<u64> {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let tail_atomic = unsafe { &(*self.metadata).tail };
        'retry: loop {
            let tail = tail_atomic.load(Relaxed);
            for i in 0..count as u64 {
                match self.sequence_distance(tail.wrapping_add(i), 0) {
                    0 => {}
                    // Another producer got here first, so `tail` is stale.
                    1.. => {
                        std::hint::spin_loop();
                        self.check_usable()?;
                        continue 'retry;
                    }
                    // A consumer hasn't released this slot yet.
                    _ => return Err(io::ErrorKind::WouldBlock.into()),
                }
            }
            if tail_atomic
                .compare_exchange_weak(tail, tail.wrapping_add(count as u64), AcqRel, Relaxed)
                .is_ok()
            {
                return Ok(tail);
            }
            std::hint::spin_loop();
            self.check_usable()?;
        }
    }

    /// Producer side: hand a filled slot to consumers.
    #[inline]
    fn publish(&self, position: u64) {
        // SAFETY: `slot` is in bounds and the caller claimed `position`.
        // Release: a consumer that sees this value also sees the message.
        unsafe { &(*self.slot(position)).sequence }.store(position.wrapping_add(1), Release);
    }

    /// Take the next message. `None` if nothing is ready.
    ///
    /// An unreadable message is returned as an error, once. Its slot is released like
    /// any other, so the next call continues with the message after it.
    pub fn dequeue(&self) -> io::Result<Option<Message>> {
        let Some(position) = self.claim_head()? else {
            return Ok(None);
        };
        let slot = self.slot(position);
        // SAFETY: we claimed this position and haven't released it, so no one else
        // writes to the slot, and any bytes are valid for these types.
        let (meta, payload) = unsafe { (&(*slot).meta, &(*slot).payload) };
        let result = self.decode(meta, payload);
        if let Ok((_, Some(handle))) = &result {
            self.sfu.acknowledge_shared(handle);
        }
        // Only after the copy: from here on a producer may overwrite the slot.
        self.release(position);
        self.pass_on_wake();
        let (message, _) = result?;
        Ok(Some(message))
    }

    /// Consumer side: take the next published slot. Returns its position, or `None`
    /// if nothing is ready. It must then be passed to `release`.
    #[inline]
    fn claim_head(&self) -> io::Result<Option<u64>> {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let head_atomic = unsafe { &(*self.metadata).head };
        loop {
            self.check_usable()?;
            let head = head_atomic.load(Relaxed);
            match self.sequence_distance(head, 1) {
                0 => {
                    if head_atomic
                        .compare_exchange_weak(head, head.wrapping_add(1), AcqRel, Relaxed)
                        .is_ok()
                    {
                        return Ok(Some(head));
                    }
                }
                // Another consumer got here first, so `head` is stale.
                1.. => std::hint::spin_loop(),
                _ => return Ok(None),
            }
        }
    }

    /// Consumer side: hand a slot back to producers, for one lap later.
    #[inline]
    fn release(&self, position: u64) {
        let next = position.wrapping_add(self.capacity as u64);
        // SAFETY: `slot` is in bounds and the caller claimed `position`.
        // Release: the producer that sees this value also sees that we're done reading.
        unsafe { &(*self.slot(position)).sequence }.store(next, Release);
    }

    // ── Monitoring accessors (read-only, used by TUI) ──────────────────────

    /// Current producer cursor (tail). Used by external monitors to compute fill level.
    pub fn tail(&self) -> u64 {
        unsafe { (*self.metadata).tail.load(Acquire) }
    }

    /// Current consumer cursor (head). Used by external monitors to compute fill level.
    pub fn head(&self) -> u64 {
        unsafe { (*self.metadata).head.load(Acquire) }
    }

    /// Slot capacity of this ring buffer.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    // ── Sleeping and waking ──────────────────────────────────────────────────
    //
    // A producer publishes, then looks for waiters. A consumer registers as a waiter,
    // then looks for messages. If both could miss the other's write, the consumer would
    // sleep on a ready message. Release/Acquire allows that (each side's write may still
    // be in its store buffer), so each side has a SeqCst fence between its write and its
    // read. The fences have one global order, and whoever comes second sees the other:
    //
    //   producer: publish slot;  fence(SeqCst);  read `waiters`  -> change `signal`, wake
    //   consumer: read `signal`; waiters += 1;   fence(SeqCst);  read slot -> sleep
    //
    // The consumer reads `signal` first, so if the producer changes it at any time after
    // that, the kernel refuses to sleep. `signal` only changes when someone is waiting.

    /// Tell sleeping consumers about `messages` newly published messages.
    /// Without sleepers this costs a fence and a load, and no system call.
    pub fn signal_consumers(&self, messages: usize) {
        // Pairs with the fence in `wait_for_data`.
        fence(SeqCst);
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let waiters = unsafe { &(*self.metadata).waiters }.load(Relaxed);
        self.wake((messages as u64).min(waiters as u64) as u32);
    }

    fn wake(&self, consumers: u32) {
        if consumers > 0 {
            // SAFETY: as above.
            let signal = unsafe { &(*self.metadata).signal };
            // Release: a consumer that sees the new value also sees the messages.
            signal.fetch_add(1, Release);
            futex_wake(signal, consumers);
        }
    }

    /// If a message is ready and someone sleeps, wake one more consumer.
    ///
    /// A wake can be spent on a consumer that can't use it: it looked while an earlier
    /// slot was still being written, or it only peeked. So whoever finds a message
    /// passes the wake on.
    ///
    /// No fence is needed. Whoever was woken has just changed `waiters`, so it sees every
    /// waiter from before that. A later waiter sees, through that same change, what the
    /// woken consumer saw, so it finds the message itself instead of sleeping.
    pub(crate) fn pass_on_wake(&self) {
        // SAFETY: as above.
        let waiters = unsafe { &(*self.metadata).waiters }.load(Relaxed);
        if waiters > 0 && self.has_message() {
            self.wake(1);
        }
    }

    /// Whether a message is ready. It may be gone by the time the caller tries to take it.
    #[inline]
    pub(crate) fn has_message(&self) -> bool {
        // SAFETY: as above.
        let head = unsafe { &(*self.metadata).head }.load(Relaxed);
        // More than 0 means `head` was stale, so it's worth another look.
        self.sequence_distance(head, 1) >= 0
    }

    /// Sleep until there may be a message, for at most `timeout` or MAX_SLEEP.
    /// May return early, so call it in a loop around `dequeue` or `peek`.
    pub fn wait_for_data(&self, timeout: Duration) {
        // SAFETY: as above.
        let (signal, waiters) = unsafe { (&(*self.metadata).signal, &(*self.metadata).waiters) };
        // Acquire: pairs with `wake`.
        let seen = signal.load(Acquire);
        // If reset changed the signal first, the acquire sees RETIRED. Otherwise
        // the changed word prevents sleep or reset wakes us in the kernel.
        if self.check_usable().is_err() {
            return;
        }
        // AcqRel, here and below: see `pass_on_wake`.
        waiters.fetch_add(1, AcqRel);
        // Pairs with the fence in `signal_consumers`.
        fence(SeqCst);
        if !self.has_message() {
            futex_wait(signal, seen, timeout.min(MAX_SLEEP));
        }
        waiters.fetch_sub(1, AcqRel);
    }

    /// Copy the next message without consuming it. `None` if nothing is ready.
    ///
    /// A bad message is reported but stays in place: only `dequeue` may release a slot.
    pub fn peek(&self) -> io::Result<Option<Message>> {
        loop {
            self.check_usable()?;
            // SAFETY: `metadata` points at a live channel entry for the life of this view.
            let head_atomic = unsafe { &(*self.metadata).head };
            // Acquire: see the release (and slot reuse) that came before this head value.
            let head = head_atomic.load(Acquire);
            let slot = self.slot(head);
            match self.sequence_distance(head, 1) {
                0 => {}
                // The slot moved on, so `head` was stale.
                1.. => continue,
                // Nothing published at the head yet.
                _ => return Ok(None),
            }

            // A consumer may take this message, and a producer may refill the slot,
            // while we copy. So copy first, then check that neither happened.
            let mut meta = MaybeUninit::<MessageMeta>::uninit();
            let mut payload = [0u8; MSG_INLINE];
            // SAFETY: source and destinations are valid for these sizes and don't overlap.
            // Every bit pattern is a valid integer, and a torn copy is thrown away below.
            let meta = unsafe {
                ptr::copy_nonoverlapping(ptr::addr_of!((*slot).meta), meta.as_mut_ptr(), 1);
                ptr::copy_nonoverlapping(
                    ptr::addr_of!((*slot).payload) as *const u8,
                    payload.as_mut_ptr(),
                    MSG_INLINE,
                );
                meta.assume_init()
            };
            let unchanged = || {
                // Keeps the copy above from being reordered after these loads.
                fence(Acquire);
                self.sequence_distance(head, 1) == 0 && head_atomic.load(Relaxed) == head
            };
            if !unchanged() {
                continue;
            }

            match self.decode(&meta, &payload) {
                Ok((message, _)) => return Ok(Some(message)),
                // A large message may have been received, and its data freed, since the
                // check above. Then this isn't an error: look at the new head instead.
                Err(_) if !unchanged() => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// The slot for a cursor position. The mask keeps the pointer inside the buffer.
    #[inline]
    fn slot(&self, position: u64) -> *mut Slot {
        // SAFETY: the index is below `capacity`, and `new` requires that many slots.
        unsafe { self.slot_mut(position as usize & self.mask) }
    }

    /// Turn a slot's contents into a message, trusting nothing in them. For a large
    /// message, also returns the handle, which the receiver must acknowledge.
    fn decode(
        &self,
        meta: &MessageMeta,
        payload: &[u8; MSG_INLINE],
    ) -> Result<(Message, Option<sfb::OverflowHandle>), DmxpError> {
        let bytes = payload
            .get(..meta.payload_len as usize)
            .ok_or(DmxpError::CorruptMessage("length is larger than a slot"))?;
        if !meta.is_overflow() {
            return Ok(((*meta, bytes.to_vec()), None));
        }
        let handle = sfb::OverflowHandle::from_bytes(bytes)
            .ok_or(DmxpError::CorruptMessage("bad large-message handle"))?;
        let data = self.sfu.resolve(&handle).ok_or(DmxpError::PayloadMissing)?;
        let mut meta = *meta;
        meta.payload_len = data.len() as u32;
        Ok(((meta, data), Some(handle)))
    }
}
