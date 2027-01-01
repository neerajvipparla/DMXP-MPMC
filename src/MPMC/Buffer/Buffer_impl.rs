use std::io;
use std::mem::{size_of, MaybeUninit};
use std::ptr;
use std::sync::atomic::fence;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst};
use std::sync::Arc;
use std::time::Duration;

use sfb::PinnedBlobStore;

use super::layout::{tail_growths, tail_position, ChannelEntry};
use super::patience::Patience;
use super::stall::STALL_LIMIT;
use super::view::{Band, View, Views};
use super::Buffer::{RingBuffer, Slot, MSG_INLINE};
use crate::error::DmxpError;
use crate::Core::futex::{futex_wait, futex_wake};
use crate::Core::region::claims::{ClaimKind, Operation};
use crate::Core::region::failpoint::failpoint;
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

/// Why nothing was sent.
enum Refused {
    /// The slot at this position is still in use from the previous lap.
    Full(u64),
    /// The channel has grown, or is growing, since the view was made.
    Outdated,
    Failed(io::Error),
}

impl From<io::Error> for Refused {
    fn from(err: io::Error) -> Self {
        Self::Failed(err)
    }
}

/// One send or receive, which tells other processes what it claims so that they can clean up
/// if we die. See [`crate::Core::region::claims`] for the rules. Drop it only once every
/// claimed slot is published or released.
struct Claims<'r> {
    /// `None` for a ring outside a region, where nobody could recover anything.
    operation: Option<Operation<'r>>,
    channel: u32,
}

impl Claims<'_> {
    #[inline]
    fn announce(&mut self, kind: ClaimKind, position: u64, count: usize) {
        if let Some(operation) = &mut self.operation {
            operation.announce(kind, self.channel, position, count as u64);
        }
    }

    /// Call before putting anything in the store.
    fn announce_storing(&mut self) {
        self.announce(ClaimKind::Storing, 0, 0);
        // Whoever sees that a chunk is sealed, after we reserved space in it, must also see the
        // announcement. The store reserves with a relaxed compare-and-swap, so it needs this.
        // See `Core::region::leftovers`.
        fence(Release);
    }

    /// See `Operation::wait_step`.
    fn wait_step(&mut self) {
        if let Some(operation) = &mut self.operation {
            operation.wait_step(self.channel);
        }
    }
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
        let band = Band { slots: buffer_base.cast(), capacity };
        Self::from_parts(metadata, View::single(band), sfu, None)
    }

    /// As for `new`, with a view that was checked under `admin.lock`.
    pub(crate) unsafe fn from_parts(
        metadata: *const ChannelEntry,
        view: View,
        sfu: Arc<PinnedBlobStore>,
        handle: Option<Arc<crate::Core::region::ChannelHandle>>,
    ) -> Self {
        Self {
            metadata,
            views: Arc::new(Views::new(view)),
            sfu,
            handle,
            receive_stall: Arc::default(),
            send_stall: Arc::default(),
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
        let band = self.view().current;
        for k in 0..band.capacity as u64 {
            band.sequence(k).store(k, Relaxed);
        }
    }

    /// Load this before `head`: then `head` can't be from before the old ring.
    #[inline]
    fn view(&self) -> &View {
        self.views.newest()
    }

    /// Whether the channel has grown since `view` was made. While a channel looks empty, this
    /// decides whether it is.
    #[inline]
    fn is_outdated(&self, view: &View) -> bool {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        // Acquire: whoever learned of a message in the new ring also sees the growth.
        unsafe { &(*self.metadata).ext }.growths.load(Acquire) != view.growths
    }

    /// Look up where the slots are now. If the channel is growing, this waits until it is done, or
    /// finishes it if the process that did it died. Our own claim cell must be idle: whoever has
    /// `admin.lock` may be waiting for it.
    #[cold]
    fn update_view(&self) -> io::Result<()> {
        // A ring outside a region can't grow.
        let handle = self.handle.as_ref().ok_or(io::ErrorKind::InvalidData)?;
        let known = self.view().growths;
        let view = handle.region().view_of(handle.channel())?;
        // A channel never has fewer growths than before. `add` would ignore such a view, and the
        // caller would come back here forever.
        if view.growths < known {
            return Err(self.damaged());
        }
        self.views.add(view);
        Ok(())
    }

    /// The error for memory that no program using DMXP could have left like this.
    ///
    /// Everyone moves `head` or `tail` past a position first, and gives the slot a later number
    /// only then, with release ordering. So whoever has seen (with acquire ordering) a slot that is
    /// ahead also sees that the cursor has moved. If it hasn't, looking again won't help.
    #[cold]
    fn damaged(&self) -> io::Error {
        let channel = self.handle.as_ref().map_or(0, |handle| handle.channel());
        DmxpError::ChannelDamaged { channel }.into()
    }

    /// Start a send or receive. Fails if the region can't be used any more, or if too many
    /// threads are using it.
    #[inline]
    fn begin(&self) -> io::Result<Claims<'_>> {
        let Some(handle) = &self.handle else {
            return Ok(Claims { operation: None, channel: 0 });
        };
        let operation = Some(handle.region().begin_operation()?);
        Ok(Claims { operation, channel: handle.channel() })
    }

    /// `begin` checks this too. Check again on contention.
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
    /// Fails with [`DmxpError::ChannelFull`] if the ring is full. A failed call leaves nothing
    /// behind.
    pub fn enqueue(&self, meta: MessageMeta, payload: &[u8]) -> io::Result<usize> {
        self.enqueue_within(Duration::ZERO, meta, payload)
    }

    /// Like `enqueue`, but if the ring is full, waits for room for as long as `limit`.
    /// `Duration::MAX` waits for ever.
    pub(crate) fn enqueue_within(
        &self,
        limit: Duration,
        meta: MessageMeta,
        payload: &[u8],
    ) -> io::Result<usize> {
        self.with_room(limit, || self.try_enqueue(meta, payload))
    }

    /// Try to send. If the ring is full, try again until `limit` is over. Each attempt also
    /// notices a reset and a fork. If the store is full, free what dead processes left there and
    /// try once more. If the channel has grown, try again in the new ring.
    fn with_room(
        &self,
        limit: Duration,
        send: impl Fn() -> Result<usize, Refused>,
    ) -> io::Result<usize> {
        let mut made_room = false;
        let mut patience = Patience::new(limit);
        loop {
            match (send(), &self.handle) {
                (Ok(index), _) => return Ok(index),
                (Err(Refused::Outdated), _) => self.update_view()?,
                (Err(Refused::Failed(err)), Some(handle))
                    if !made_room
                        && DmxpError::from_io(&err) == Some(&DmxpError::OutOfSharedMemory) =>
                {
                    made_room = true;
                    handle.region().make_room();
                }
                (Err(Refused::Failed(err)), _) => return Err(err),
                (Err(Refused::Full(position)), _) => {
                    self.check_send_stall(position);
                    if patience.is_thin() && self.is_full_by_damage(position) {
                        return Err(self.damaged());
                    }
                    if !patience.pause() {
                        return Err(DmxpError::ChannelFull.into());
                    }
                }
            }
        }
    }

    fn try_enqueue(&self, meta: MessageMeta, payload: &[u8]) -> Result<usize, Refused> {
        let mut claims = self.begin()?;
        if needs_store(&meta, payload) {
            self.check_size(payload).map_err(io::Error::from)?;
            self.check_room(1)?;
            claims.announce_storing();
            failpoint!("send.storing");
        }
        let body = self.store_body(&meta, payload)?;
        failpoint!("send.stored");
        self.commit(&mut claims, &[(&meta, body)])
    }

    /// Add several messages in consecutive slots, or none of them.
    /// Returns the index of the first slot. Errors are as for `enqueue`.
    ///
    /// Only a crash can split a batch: the messages published by then are delivered.
    pub fn enqueue_batch(&self, messages: &[(&MessageMeta, &[u8])]) -> io::Result<usize> {
        self.enqueue_batch_within(Duration::ZERO, messages)
    }

    /// As `enqueue_within` is to `enqueue`.
    pub(crate) fn enqueue_batch_within(
        &self,
        limit: Duration,
        messages: &[(&MessageMeta, &[u8])],
    ) -> io::Result<usize> {
        self.with_room(limit, || self.try_enqueue_batch(messages))
    }

    fn try_enqueue_batch(&self, messages: &[(&MessageMeta, &[u8])]) -> Result<usize, Refused> {
        let mut claims = self.begin()?;
        if messages.is_empty() {
            return Ok(0);
        }
        let mut any_stored = false;
        for (meta, payload) in messages {
            if needs_store(meta, payload) {
                self.check_size(payload).map_err(io::Error::from)?;
                any_stored = true;
            }
        }
        let view = self.view();
        if messages.len() > view.current.capacity {
            if self.is_outdated(view) {
                return Err(Refused::Outdated);
            }
            return Err(Refused::Failed(io::Error::new(
                io::ErrorKind::InvalidInput,
                "batch has more messages than the channel has slots",
            )));
        }
        if any_stored {
            self.check_room(messages.len())?;
            claims.announce_storing();
        }
        let mut items = Vec::with_capacity(messages.len());
        for &(meta, payload) in messages {
            match self.store_body(meta, payload) {
                Ok(body) => items.push((meta, body)),
                Err(e) => {
                    self.discard(&items);
                    return Err(e.into());
                }
            }
        }
        self.commit(&mut claims, &items)
    }

    /// The slot at `position` isn't free. If that is because a dead consumer never released it,
    /// this is where that ends. Our own claim cell must be idle.
    fn check_send_stall(&self, position: u64) {
        // Unread messages are the usual reason, and not a consumer's fault.
        let taken_but_not_released = || {
            let view = self.view();
            let previous = position.wrapping_sub(view.current.capacity as u64);
            // SAFETY: `metadata` points at a live channel entry for the life of this view.
            let head = unsafe { &(*self.metadata).head }.load(Relaxed);
            head.wrapping_sub(previous) as i64 > 0 && view.sequence_distance(previous, 1) == 0
        };
        if let Some(handle) = &self.handle {
            if self.send_stall.is_stuck(position, taken_but_not_released) {
                handle.region().unblock(handle.channel());
            }
        }
    }

    /// Whether the slot at `position` isn't free for a reason that no receiver can change, because
    /// its number or a cursor is one that DMXP never writes there. Reads what others are writing,
    /// so only for a sender that has waited for a while.
    fn is_full_by_damage(&self, position: u64) -> bool {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let (head, tail) = unsafe { (&(*self.metadata).head, &(*self.metadata).tail) };
        let view = self.view();
        // Acquire, in this order: a later `tail` is never below an earlier `head`, and a later
        // `head` is never more than the ring behind an earlier `tail`.
        let head_before = head.load(Acquire);
        let word = tail.load(Acquire);
        let tail = tail_position(word);
        let head_after = head.load(Acquire).min(tail);
        if tail_growths(word) != view.growths {
            return false; // Or growing. The next attempt finds out.
        }
        if head_before > tail || !view.can_hold(head_after, tail) {
            return true;
        }
        let capacity = view.current.capacity as u64;
        if position.wrapping_sub(tail) >= capacity {
            return false; // Others have sent something meanwhile.
        }
        // Everything before `tail` is claimed, so the slot's previous message is either being
        // written or published. Anything later than that is free or already in use again.
        // One load: a second one can be from after the slot became free.
        let distance = view.sequence_distance(position, 0);
        let previous = -(capacity as i64);
        distance < 0 && distance != previous && distance != previous + 1
    }

    /// Nothing was ready at `head`. If that is because a dead producer never published the
    /// slot, this is where that ends. Our own claim cell must be idle.
    fn check_receive_stall(&self, head: u64) {
        if let Some(handle) = &self.handle {
            if self.receive_stall.is_stuck(head, || self.is_claimed_unpublished(head)) {
                handle.region().unblock(handle.channel());
            }
        }
    }

    fn is_claimed_unpublished(&self, position: u64) -> bool {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let tail = tail_position(unsafe { &(*self.metadata).tail }.load(Relaxed));
        tail.wrapping_sub(position) as i64 > 0 && self.view().sequence_distance(position, 0) == 0
    }

    /// Whether every message ever sent has been taken.
    pub(crate) fn is_empty(&self) -> bool {
        // `head` first, so that it can't pass `tail` in between.
        let head = self.head();
        self.tail() == head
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
    fn commit(
        &self,
        claims: &mut Claims<'_>,
        items: &[(&MessageMeta, Body)],
    ) -> Result<usize, Refused> {
        let view = self.view();
        let first = self.claim_tail(view, claims, items.len()).inspect_err(|_| self.discard(items))?;
        failpoint!("send.claimed");
        for (position, (meta, body)) in (0..).map(|i| first.wrapping_add(i)).zip(items) {
            let (bytes, overflow) = match body {
                Body::Inline(payload) => (*payload, 0),
                Body::Stored(handle) => (handle.as_bytes(), 1),
            };
            let slot = view.slot(position);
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
            failpoint!("send.written");
            Self::publish(view, position);
            failpoint!("send.published");
        }
        Ok(first as usize & (view.current.capacity - 1))
    }

    /// Whether `count` messages would fit right now.
    fn check_room(&self, count: usize) -> Result<(), Refused> {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let tail = unsafe { &(*self.metadata).tail }.load(Relaxed);
        let view = self.view();
        if tail_growths(tail) != view.growths {
            return Err(Refused::Outdated);
        }
        let full = (0..count as u64)
            .map(|i| tail_position(tail).wrapping_add(i))
            .find(|&position| view.sequence_distance(position, 0) < 0);
        full.map_or(Ok(()), |position| Err(Refused::Full(position)))
    }

    /// Producer side: take `count` consecutive free slots. Returns the first position,
    /// or `Full` if they aren't all free. Every one must then be passed to `publish`.
    #[inline]
    fn claim_tail(
        &self,
        view: &View,
        claims: &mut Claims<'_>,
        count: usize,
    ) -> Result<u64, Refused> {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let tail_atomic = unsafe { &(*self.metadata).tail };
        'retry: loop {
            let tail = tail_atomic.load(Relaxed);
            if tail_growths(tail) != view.growths {
                return Err(Refused::Outdated);
            }
            let first = tail_position(tail);
            for position in (0..count as u64).map(|i| first.wrapping_add(i)) {
                match view.sequence_distance(position, 0) {
                    0 => {}
                    // Another producer got here first, so `tail` is stale.
                    1.. => {
                        if tail_atomic.load(Relaxed) == tail {
                            return Err(Refused::Failed(self.damaged()));
                        }
                        std::hint::spin_loop();
                        self.check_usable()?;
                        continue 'retry;
                    }
                    // A consumer hasn't released this slot yet.
                    _ => return Err(Refused::Full(position)),
                }
            }
            claims.announce(ClaimKind::Producing, first, count);
            failpoint!("send.announced");
            // The release half makes the announcement visible to whoever sees the claim. This fails
            // if the channel grew meanwhile, because `tail` also counts growths.
            if tail_atomic
                .compare_exchange_weak(tail, tail.wrapping_add(count as u64), AcqRel, Relaxed)
                .is_ok()
            {
                return Ok(first);
            }
            std::hint::spin_loop();
            self.check_usable()?;
        }
    }

    /// Producer side: hand a filled slot to consumers.
    #[inline]
    fn publish(view: &View, position: u64) {
        // Release: a consumer that sees this value also sees the message.
        view.band(position).sequence(position).store(position.wrapping_add(1), Release);
    }

    /// Take the next message. `None` if nothing is ready.
    ///
    /// An unreadable message is returned as an error, once. Its slot is released like
    /// any other, so the next call continues with the message after it.
    pub fn dequeue(&self) -> io::Result<Option<Message>> {
        loop {
            let mut claims = self.begin()?;
            let view = self.view();
            let position = match self.claim_head(view, &mut claims)? {
                Ok(position) => position,
                Err(head) => {
                    drop(claims);
                    if self.is_outdated(view) {
                        self.update_view()?;
                        continue;
                    }
                    self.check_receive_stall(head);
                    return Ok(None);
                }
            };
            failpoint!("receive.claimed");
            let slot = view.slot(position);
            // SAFETY: we claimed this position and haven't released it, so no one else
            // writes to the slot, and any bytes are valid for these types.
            let (meta, payload) = unsafe { (&(*slot).meta, &(*slot).payload) };
            if meta.is_abandoned() {
                Self::release(view, position);
                continue;
            }
            let result = self.decode(meta, payload);
            failpoint!("receive.copied");
            if let Ok((_, Some(handle))) = &result {
                self.sfu.acknowledge_shared(handle);
            }
            failpoint!("receive.acknowledged");
            // Only after the copy: from here on a producer may overwrite the slot.
            Self::release(view, position);
            failpoint!("receive.released");
            drop(claims);
            failpoint!("receive.finished");
            self.pass_on_wake();
            if result.is_err() {
                // SAFETY: `metadata` points at a live channel entry for the life of this view.
                unsafe { &(*self.metadata).ext }.corrupt_messages.fetch_add(1, Relaxed);
            }
            let (message, _) = result?;
            return Ok(Some(message));
        }
    }

    /// Consumer side: take the next published slot. Returns its position, which must then be
    /// passed to `release`. The inner error is the position where nothing is ready.
    #[inline]
    fn claim_head(&self, view: &View, claims: &mut Claims<'_>) -> io::Result<Result<u64, u64>> {
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let head_atomic = unsafe { &(*self.metadata).head };
        loop {
            let head = head_atomic.load(Relaxed);
            match view.sequence_distance(head, 1) {
                0 => {
                    claims.announce(ClaimKind::Consuming, head, 1);
                    failpoint!("receive.announced");
                    // The release half is as in `claim_tail`.
                    if head_atomic
                        .compare_exchange_weak(head, head.wrapping_add(1), AcqRel, Relaxed)
                        .is_ok()
                    {
                        return Ok(Ok(head));
                    }
                }
                // Another consumer got here first, so `head` is stale.
                1.. => {
                    if head_atomic.load(Relaxed) == head {
                        return Err(self.damaged());
                    }
                    std::hint::spin_loop();
                }
                _ => return Ok(Err(head)),
            }
            self.check_usable()?;
        }
    }

    /// Take the slot at `position` out of the way if it is still next, and holds no message.
    fn skip_abandoned(&self, position: u64) -> io::Result<()> {
        let mut claims = self.begin()?;
        claims.announce(ClaimKind::Consuming, position, 1);
        // SAFETY: `metadata` points at a live channel entry for the life of this view.
        let head = unsafe { &(*self.metadata).head };
        // Cursors never return to an old value, so success means that nothing has changed.
        if head.compare_exchange(position, position.wrapping_add(1), AcqRel, Relaxed).is_ok() {
            Self::release(self.view(), position);
        }
        Ok(())
    }

    /// Consumer side: hand a slot back to producers, for one lap later.
    #[inline]
    fn release(view: &View, position: u64) {
        let band = view.band(position);
        // Release: the producer that sees this value also sees that we're done reading.
        band.sequence(position).store(band.released(position), Release);
    }

    // ── Monitoring accessors (read-only, used by TUI) ──────────────────────

    /// Current producer cursor (tail). Used by external monitors to compute fill level.
    pub fn tail(&self) -> u64 {
        tail_position(unsafe { (*self.metadata).tail.load(Acquire) })
    }

    /// Current consumer cursor (head). Used by external monitors to compute fill level.
    pub fn head(&self) -> u64 {
        unsafe { (*self.metadata).head.load(Acquire) }
    }

    /// Slot capacity of this ring buffer. If the channel has grown since this process last found
    /// it full or empty, this is still the old value.
    pub fn capacity(&self) -> usize {
        self.view().current.capacity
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
        let view = self.view();
        // SAFETY: as above.
        let head = unsafe { &(*self.metadata).head }.load(Relaxed);
        // More than 0 means `head` was stale, so it's worth another look. So is a new ring.
        view.sequence_distance(head, 1) >= 0 || self.is_outdated(view)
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
        let mut claims = match self.begin() {
            Ok(claims) => claims,
            Err(_) if self.check_usable().is_err() => return,
            Err(_) => {
                // No claim cell is free, so we may not register: if we were killed, nobody
                // could tell. Look again soon instead.
                std::thread::sleep(timeout.min(Duration::from_millis(1)));
                return;
            }
        };
        // Record each change of `waiters`, in case we are killed while asleep.
        claims.wait_step();
        failpoint!("wait.registering");
        // AcqRel, here and below: see `pass_on_wake` and `Mapping::leaked_waiters`.
        waiters.fetch_add(1, AcqRel);
        failpoint!("wait.registered");
        claims.wait_step();
        // Pairs with the fence in `signal_consumers`.
        fence(SeqCst);
        if !self.has_message() {
            // If the next slot is claimed, its owner may be dead: see `check_receive_stall`.
            // SAFETY: as above.
            let head = unsafe { &(*self.metadata).head }.load(Relaxed);
            let limit = if self.is_claimed_unpublished(head) { STALL_LIMIT } else { MAX_SLEEP };
            failpoint!("wait.sleeping");
            futex_wait(signal, seen, timeout.min(limit));
        }
        claims.wait_step();
        failpoint!("wait.leaving");
        // Never below zero: memory that a crash or a stray write damaged must not turn into
        // four billion waiters.
        let _ = waiters.fetch_update(AcqRel, Relaxed, |waiters| waiters.checked_sub(1));
        failpoint!("wait.left");
        claims.wait_step();
    }

    /// Copy the next message without consuming it. `None` if nothing is ready.
    ///
    /// A bad message is reported but stays in place: only `dequeue` may release a slot.
    pub fn peek(&self) -> io::Result<Option<Message>> {
        loop {
            self.check_usable()?;
            let view = self.view();
            // SAFETY: `metadata` points at a live channel entry for the life of this view.
            let head_atomic = unsafe { &(*self.metadata).head };
            // Acquire: see the release (and slot reuse) that came before this head value.
            let head = head_atomic.load(Acquire);
            let slot = view.slot(head);
            match view.sequence_distance(head, 1) {
                0 => {}
                // The slot moved on, so `head` was stale.
                1.. if head_atomic.load(Relaxed) != head => continue,
                1.. => return Err(self.damaged()),
                // Nothing published at the head yet.
                _ if self.is_outdated(view) => {
                    self.update_view()?;
                    continue;
                }
                _ => {
                    self.check_receive_stall(head);
                    return Ok(None);
                }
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
                view.sequence_distance(head, 1) == 0 && head_atomic.load(Relaxed) == head
            };
            if !unchanged() {
                continue;
            }
            if meta.is_abandoned() {
                self.skip_abandoned(head)?;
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
