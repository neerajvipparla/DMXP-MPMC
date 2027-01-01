//! The C interface, declared in `include/dmxp.h`.
//!
//! Every function catches panics, so none unwinds into the caller. Handles may
//! be shared between threads, but must not be used during or after `free`.

use crate::error::DmxpError;
use crate::ChannelKey;
use crate::Core::region::claims::HeldMessages;
use crate::Core::region::{Region, RegionName};
use crate::MPMC::Structs::Buffer_Structs::MessageMeta;
use crate::MPMC::{ChannelBuilder, Consumer, Producer, SEND_LIMIT};
use parking_lot::Mutex;
use std::any::Any;
use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::ffi::{c_char, CStr};
use std::io;
use std::mem::{offset_of, size_of, MaybeUninit};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

// Error codes. Keep in step with include/dmxp.h; never renumber.
pub(crate) const DMXP_SUCCESS: i32 = 0;
pub(crate) const DMXP_ERROR_NULL_POINTER: i32 = -1;
pub(crate) const DMXP_ERROR_INVALID_ARG: i32 = -2;
pub(crate) const DMXP_ERROR_CHANNEL_FULL: i32 = -4;
pub(crate) const DMXP_ERROR_EMPTY: i32 = -5;
pub(crate) const DMXP_ERROR_INTERNAL: i32 = -6;
pub(crate) const DMXP_ERROR_TIMEOUT: i32 = -7;
pub(crate) const DMXP_ERROR_MESSAGE_TOO_LARGE: i32 = -8;
pub(crate) const DMXP_ERROR_CORRUPT: i32 = -9;
pub(crate) const DMXP_ERROR_DISCONNECTED: i32 = -10;
pub(crate) const DMXP_ERROR_INCOMPATIBLE_VERSION: i32 = -11;
pub(crate) const DMXP_ERROR_OUT_OF_MEMORY: i32 = -12;
pub(crate) const DMXP_ERROR_NOT_FOUND: i32 = -13;
pub(crate) const DMXP_ERROR_BUSY: i32 = -14;

/// Handle to a producer instance (opaque pointer)
pub struct ProducerHandle {
    inner: Producer,
}

/// Handle to a consumer instance (opaque pointer)
pub struct ConsumerHandle {
    inner: Consumer,
    /// Messages taken off the queue that the caller has not received yet,
    /// because their buffer was too small. Oldest first.
    pending: Mutex<Pending>,
    /// `pending.len()`, so the normal receive path takes no lock.
    pending_len: AtomicUsize,
}

type Message = (MessageMeta, Vec<u8>);

#[derive(Default)]
struct Pending {
    messages: VecDeque<Message>,
    /// Lets others count these messages as lost if this process dies. Exists only while there
    /// are any, and not if the shared table is full.
    shared_count: Option<HeldMessages>,
}

impl Pending {
    /// Call after each change.
    fn update_count(&mut self, consumer: &Consumer) {
        if self.messages.is_empty() {
            self.shared_count = None;
            return;
        }
        if self.shared_count.is_none() {
            self.shared_count = consumer.held_messages().ok().flatten();
        }
        if let Some(count) = &mut self.shared_count {
            count.set(self.messages.len());
        }
    }
}

/// Structure to return metadata to FFI caller
/// Must match simple layout for C
#[repr(C)]
pub struct FFIMessageMeta {
    pub message_id: u64,
    pub timestamp_ns: u64,
    pub channel_id: u32,
    pub message_type: u32,
    pub sender_pid: u32,
    pub sender_runtime: u16,
    pub flags: u16,
    pub payload_len: u32,
}

impl From<&MessageMeta> for FFIMessageMeta {
    fn from(meta: &MessageMeta) -> Self {
        Self {
            message_id: meta.message_id,
            timestamp_ns: meta.timestamp_ns,
            channel_id: meta.channel_id,
            message_type: meta.message_type,
            sender_pid: meta.sender_pid,
            sender_runtime: meta.sender_runtime,
            flags: meta.flags,
            payload_len: meta.payload_len,
        }
    }
}

// -----------------------------------------------------------------------------
// Errors and panics
// -----------------------------------------------------------------------------

thread_local! {
    /// Code and text.
    static LAST_ERROR: RefCell<(i32, Cow<'static, str>)> =
        const { RefCell::new((DMXP_SUCCESS, Cow::Borrowed(""))) };
}

/// Record why a call failed and return its code.
pub(crate) fn fail(code: i32, text: impl Into<Cow<'static, str>>) -> i32 {
    // try_with: may run while the thread is exiting.
    let _ = LAST_ERROR.try_with(|last| *last.borrow_mut() = (code, text.into()));
    code
}

/// The same for a library error.
pub(crate) fn fail_io(err: &io::Error) -> i32 {
    fail(error_code(err), err.to_string())
}

fn null_argument() -> i32 {
    fail(DMXP_ERROR_NULL_POINTER, "a required argument is null")
}

fn buffer_too_small(needed: usize) -> i32 {
    fail(
        DMXP_ERROR_INVALID_ARG,
        format!("the buffer is too small; the message is {needed} bytes"),
    )
}

/// The one mapping from a library error to a C code.
fn error_code(err: &io::Error) -> i32 {
    use DmxpError as E;
    match DmxpError::from_io(err) {
        Some(E::MessageTooLarge { .. }) => DMXP_ERROR_MESSAGE_TOO_LARGE,
        Some(E::ChannelFull) => DMXP_ERROR_CHANNEL_FULL,
        Some(E::CorruptMessage(_) | E::PayloadMissing) => DMXP_ERROR_CORRUPT,
        Some(E::Disconnected) => DMXP_ERROR_DISCONNECTED,
        Some(E::IncompatibleVersion { .. } | E::IncompatibleStore) => DMXP_ERROR_INCOMPATIBLE_VERSION,
        Some(E::OutOfSharedMemory | E::TableFull(_)) => DMXP_ERROR_OUT_OF_MEMORY,
        Some(E::RegionNotFound(_) | E::ChannelNotFound { .. }) => DMXP_ERROR_NOT_FOUND,
        Some(E::GrowthPending { .. } | E::Busy(_)) => DMXP_ERROR_BUSY,
        Some(E::DeliveryModeMismatch | E::ChannelHasName { .. }) => DMXP_ERROR_INVALID_ARG,
        Some(
            // Not CORRUPT, which means: keep receiving.
            E::ChannelDamaged { .. }
            | E::UsedAfterFork
            | E::RegionReset
            | E::StaleDelivery
            | E::StoreUnusable(_),
        ) => DMXP_ERROR_INTERNAL,
        None => match err.kind() {
            io::ErrorKind::WouldBlock => DMXP_ERROR_CHANNEL_FULL,
            io::ErrorKind::OutOfMemory => DMXP_ERROR_OUT_OF_MEMORY,
            // Ours, about an argument. The system's EINVAL has the same kind.
            io::ErrorKind::InvalidInput if err.raw_os_error().is_none() => DMXP_ERROR_INVALID_ARG,
            _ => DMXP_ERROR_INTERNAL,
        },
    }
}

/// Run the body of an exported function. A panic records its message and
/// yields `on_panic` instead of unwinding into C.
pub(crate) fn guard<T>(on_panic: T, body: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|payload: Box<dyn Any + Send>| {
        let text = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("unknown cause");
        fail(DMXP_ERROR_INTERNAL, format!("internal panic: {text}"));
        on_panic
    })
}

/// Copy the text of this thread's last failure into `buf`, truncated to fit and
/// null-terminated. Returns the length of the whole text, without the
/// terminator (as `snprintf` does); 0 if nothing has failed on this thread.
/// Successful calls, `EMPTY` and `TIMEOUT` leave the text unchanged.
///
/// # Safety
/// `buf` must be null or valid for writes of `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn dmxp_last_error(buf: *mut c_char, len: usize) -> usize {
    guard(0, || {
        LAST_ERROR
            .try_with(|last| {
                let (_, text) = &*last.borrow();
                if !buf.is_null() && len > 0 {
                    let mut n = text.len().min(len - 1);
                    while !text.is_char_boundary(n) {
                        n -= 1;
                    }
                    // SAFETY: n + 1 <= len bytes, which the caller says are writable.
                    unsafe {
                        ptr::copy_nonoverlapping(text.as_ptr(), buf.cast::<u8>(), n);
                        *buf.add(n) = 0;
                    }
                }
                text.len()
            })
            .unwrap_or(0)
    })
}

/// The code of this thread's last failure, for functions that return a null pointer.
/// `DMXP_SUCCESS` if nothing has failed on this thread. Unchanged by success.
#[no_mangle]
pub extern "C" fn dmxp_last_error_code() -> i32 {
    LAST_ERROR.try_with(|last| last.borrow().0).unwrap_or(DMXP_SUCCESS)
}

// -----------------------------------------------------------------------------
// Arguments that name something
// -----------------------------------------------------------------------------

/// Borrow a string argument. `what` names it in the error text.
///
/// # Safety
/// `text` must be null or a null-terminated string that stays unchanged for `'a`.
unsafe fn text_arg<'a>(text: *const c_char, what: &str) -> Result<&'a str, i32> {
    if text.is_null() {
        return Err(fail(DMXP_ERROR_INVALID_ARG, format!("the {what} is null")));
    }
    // SAFETY: not null, and a string per this function's contract.
    unsafe { CStr::from_ptr(text) }
        .to_str()
        .map_err(|_| fail(DMXP_ERROR_INVALID_ARG, format!("the {what} is not valid UTF-8")))
}

/// The region that the caller means: null is the one named by `DMXP_REGION`, or the default.
///
/// # Safety
/// As `text_arg`.
pub(crate) unsafe fn region_arg(region: *const c_char) -> Result<RegionName, i32> {
    let name = if region.is_null() {
        RegionName::from_env()
    } else {
        // SAFETY: the same contract.
        RegionName::new(unsafe { text_arg(region, "region name") }?)
    };
    name.map_err(|e| fail_io(&e))
}

/// # Safety
/// As `text_arg`.
unsafe fn channel_arg(channel: *const c_char) -> Result<ChannelKey, i32> {
    // SAFETY: the same contract.
    let key = ChannelKey::from(unsafe { text_arg(channel, "channel name") }?);
    key.check().map_err(|e| fail_io(&e))?;
    Ok(key)
}

/// `dmxp_options` in the header. New fields go at the end, and then a caller that was compiled
/// before has a smaller `size`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct DmxpOptions {
    pub size: usize,
    pub region: *const c_char,
    pub capacity: u32,
    pub disconnect_after_ms: i32,
}

impl DmxpOptions {
    /// Where a field ends: the sizes that `size` can have.
    const SIZES: [usize; 4] = [
        offset_of!(Self, region),
        offset_of!(Self, capacity),
        offset_of!(Self, disconnect_after_ms),
        size_of::<Self>(),
    ];

    /// Copy the caller's options. Fields that it doesn't have are zero, which is their default.
    ///
    /// # Safety
    /// `options` must be null, or point to a `size` and as many bytes as that says.
    unsafe fn read(options: *const Self) -> Result<Self, i32> {
        let mut copy = MaybeUninit::<Self>::zeroed();
        if !options.is_null() {
            // SAFETY: `size` is the first field, and always there.
            let size = unsafe { options.cast::<usize>().read() };
            if !Self::SIZES.contains(&size) {
                let text = format!(
                    "dmxp_options.size is {size}; set it to sizeof(dmxp_options), which is {} in \
                     this version of the library",
                    size_of::<Self>()
                );
                return Err(fail(DMXP_ERROR_INVALID_ARG, text));
            }
            // SAFETY: the caller has `size` bytes, and `copy` at least as many.
            unsafe {
                ptr::copy_nonoverlapping(options.cast::<u8>(), copy.as_mut_ptr().cast(), size);
            }
        }
        // SAFETY: only numbers and a pointer, for which zero is valid.
        Ok(unsafe { copy.assume_init() })
    }
}

/// What to open. Creates nothing yet.
///
/// # Safety
/// `channel` must be as for `text_arg`, and `options` as for `DmxpOptions::read`, with a `region`
/// as for `text_arg`.
unsafe fn builder(
    channel: *const c_char,
    options: *const DmxpOptions,
) -> Result<ChannelBuilder, i32> {
    // SAFETY: the same contract.
    let (channel, options) = unsafe { (channel_arg(channel)?, DmxpOptions::read(options)?) };
    // SAFETY: the same contract.
    let region = unsafe { region_arg(options.region) }?;
    let mut builder = ChannelBuilder::new(channel).region(region.as_str());
    if options.capacity != 0 {
        builder = builder.capacity(options.capacity as usize);
    }
    match u64::try_from(options.disconnect_after_ms) {
        Ok(0) => Ok(builder),
        Ok(ms) => Ok(builder.disconnect_after(Duration::from_millis(ms))),
        Err(_) => Err(fail(
            DMXP_ERROR_INVALID_ARG,
            format!("disconnect_after_ms can't be negative: {}", options.disconnect_after_ms),
        )),
    }
}

/// The code of a result without a value.
fn result_code(result: io::Result<()>) -> i32 {
    match result {
        Ok(()) => DMXP_SUCCESS,
        Err(e) => fail_io(&e),
    }
}

/// A limit in milliseconds, where a negative one means none.
fn limit(timeout_ms: i32) -> Duration {
    u64::try_from(timeout_ms).map_or(Duration::MAX, Duration::from_millis)
}

// -----------------------------------------------------------------------------
// Looking after channels
// -----------------------------------------------------------------------------

/// Make sure that a channel has at least `capacity` slots (a power of two, at least 2),
/// while programs send and receive. Creates no region or channel. The channel is left as it
/// is if it is large enough already. A number also means a channel that has a name.
///
/// On success, writes the capacity that the channel has now to `*capacity_out`, unless that
/// is null. `DMXP_ERROR_BUSY` means that messages from before the last growth are still
/// unread or being received.
///
/// # Safety
/// `region` must be null or a string, and `channel` a string. `capacity_out` must be null or
/// valid for writes.
#[no_mangle]
pub unsafe extern "C" fn dmxp_channel_grow(
    region: *const c_char,
    channel: *const c_char,
    capacity: u32,
    capacity_out: *mut u32,
) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: strings, per this function's contract.
        let (region, channel) = match unsafe { existing_channel_args(region, channel) } {
            Ok(names) => names,
            Err(code) => return code,
        };
        let grown = Region::open_named(&region, None)
            .and_then(|region| region.grow_channel(channel, capacity as usize));
        result_code(grown.map(|now| {
            if !capacity_out.is_null() {
                // SAFETY: not null, and writable per this function's contract.
                unsafe { *capacity_out = now as u32 };
            }
        }))
    })
}

/// Remove a channel, its name and the messages in it. A number also means a channel that has a
/// name. `DMXP_ERROR_BUSY` means that a live process has it open.
///
/// # Safety
/// `region` must be null or a string, and `channel` a string.
#[no_mangle]
pub unsafe extern "C" fn dmxp_channel_remove(region: *const c_char, channel: *const c_char) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: strings, per this function's contract.
        match unsafe { existing_channel_args(region, channel) } {
            Ok((region, channel)) => result_code(
                Region::open_named(&region, None).and_then(|region| region.remove_channel(channel)),
            ),
            Err(code) => code,
        }
    })
}

/// # Safety
/// As `text_arg`, for both.
unsafe fn existing_channel_args(
    region: *const c_char,
    channel: *const c_char,
) -> Result<(RegionName, ChannelKey), i32> {
    // SAFETY: the same contract.
    unsafe { Ok((region_arg(region)?, channel_arg(channel)?)) }
}

// -----------------------------------------------------------------------------
// Producer API
// -----------------------------------------------------------------------------

/// Borrow a caller's message. An empty one may be a null pointer.
///
/// # Safety
/// Unless `len` is 0 or `data` is null, `data` must be valid for reads of `len`
/// bytes for `'a`.
unsafe fn message<'a>(data: *const u8, len: usize) -> Result<&'a [u8], i32> {
    if len == 0 {
        return Ok(&[]);
    }
    if data.is_null() {
        return Err(null_argument());
    }
    // The wire format holds a u32, and a slice can't exceed isize::MAX.
    if len > (u32::MAX as usize).min(isize::MAX as usize) {
        return Err(fail(
            DMXP_ERROR_MESSAGE_TOO_LARGE,
            format!("message is {len} bytes, which is too large"),
        ));
    }
    // SAFETY: not null, and readable for len bytes per the caller.
    Ok(unsafe { std::slice::from_raw_parts(data, len) })
}

/// Open a channel for sending, creating the region and the channel if needed. Returns null on
/// failure.
///
/// # Safety
/// `channel` must be null or a string. `options` must be null or point to `dmxp_options`, whose
/// `region` is null or a string.
#[no_mangle]
pub unsafe extern "C" fn dmxp_producer_open(
    channel: *const c_char,
    options: *const DmxpOptions,
) -> *mut ProducerHandle {
    guard(ptr::null_mut(), || {
        // SAFETY: the same contract.
        let opened = unsafe { builder(channel, options) }
            .and_then(|builder| builder.producer().map_err(|e| fail_io(&e)));
        match opened {
            Ok(inner) => Box::into_raw(Box::new(ProducerHandle { inner })),
            Err(_) => ptr::null_mut(),
        }
    })
}

/// Send one message. If the channel is full, wait up to 5 seconds for room, and then return
/// `DMXP_ERROR_CHANNEL_FULL`.
///
/// # Safety
/// `handle` must be null or from `dmxp_producer_open`; `data` must be valid for
/// reads of `len` bytes, or anything if `len` is 0.
#[no_mangle]
pub unsafe extern "C" fn dmxp_producer_send(
    handle: *mut ProducerHandle,
    data: *const u8,
    len: usize,
) -> i32 {
    // SAFETY: the same contract.
    unsafe { send(handle, data, len, SEND_LIMIT) }
}

/// `dmxp_producer_send` with a limit of its own: 0 never waits, and a negative one waits for ever.
///
/// # Safety
/// As `dmxp_producer_send`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_producer_send_timeout(
    handle: *mut ProducerHandle,
    data: *const u8,
    len: usize,
    timeout_ms: i32,
) -> i32 {
    // SAFETY: the same contract.
    unsafe { send(handle, data, len, limit(timeout_ms)) }
}

/// # Safety
/// As `dmxp_producer_send`.
unsafe fn send(
    handle: *mut ProducerHandle,
    data: *const u8,
    len: usize,
    limit: Duration,
) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: null or a live handle, per this function's contract.
        let Some(handle) = (unsafe { handle.as_ref() }) else {
            return null_argument();
        };
        // SAFETY: per this function's contract.
        match unsafe { message(data, len) } {
            Ok(data) => result_code(handle.inner.send_timeout(data, limit)),
            Err(code) => code,
        }
    })
}

/// Send `count` messages, all or none. Waits for room as `dmxp_producer_send` does. More messages
/// than the channel has slots are refused at once.
///
/// # Safety
/// `handle` must be null or from `dmxp_producer_open`. Unless `count` is 0,
/// `data_ptrs` and `data_lens` must hold `count` entries, and each pair must be
/// as in `dmxp_producer_send`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_producer_send_batch(
    handle: *mut ProducerHandle,
    data_ptrs: *const *const u8,
    data_lens: *const usize,
    count: usize,
) -> i32 {
    // SAFETY: the same contract.
    unsafe { send_batch(handle, data_ptrs, data_lens, count, SEND_LIMIT) }
}

/// `dmxp_producer_send_batch` with a limit, as `dmxp_producer_send_timeout` has.
///
/// # Safety
/// As `dmxp_producer_send_batch`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_producer_send_batch_timeout(
    handle: *mut ProducerHandle,
    data_ptrs: *const *const u8,
    data_lens: *const usize,
    count: usize,
    timeout_ms: i32,
) -> i32 {
    // SAFETY: the same contract.
    unsafe { send_batch(handle, data_ptrs, data_lens, count, limit(timeout_ms)) }
}

/// # Safety
/// As `dmxp_producer_send_batch`.
unsafe fn send_batch(
    handle: *mut ProducerHandle,
    data_ptrs: *const *const u8,
    data_lens: *const usize,
    count: usize,
    limit: Duration,
) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: null or a live handle, per this function's contract.
        let Some(handle) = (unsafe { handle.as_ref() }) else {
            return null_argument();
        };
        if count > 0 && (data_ptrs.is_null() || data_lens.is_null()) {
            return null_argument();
        }
        let mut messages: Vec<&[u8]> = Vec::new();
        // An absurd count must be an error, not an abort in the allocator.
        if messages.try_reserve_exact(count).is_err() {
            return fail(DMXP_ERROR_INVALID_ARG, "the batch count is too large");
        }
        for i in 0..count {
            // SAFETY: both arrays hold `count` entries, per this function's contract.
            match unsafe { message(*data_ptrs.add(i), *data_lens.add(i)) } {
                Ok(data) => messages.push(data),
                Err(code) => return code,
            }
        }
        result_code(handle.inner.send_batch_timeout(&messages, limit))
    })
}

/// The channel's number, or a negative error code.
///
/// # Safety
/// `handle` must be null or from `dmxp_producer_open`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_producer_channel_id(handle: *mut ProducerHandle) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: null or a live handle, per this function's contract.
        unsafe { handle.as_ref() }.map_or_else(null_argument, |h| h.inner.channel_id() as i32)
    })
}

/// Close a producer.
///
/// # Safety
/// `handle` must be null or from `dmxp_producer_open`, and not used again.
#[no_mangle]
pub unsafe extern "C" fn dmxp_producer_free(handle: *mut ProducerHandle) {
    guard((), || {
        if !handle.is_null() {
            // SAFETY: made by Box::into_raw and owned by the caller until now.
            drop(unsafe { Box::from_raw(handle) });
        }
    })
}

// -----------------------------------------------------------------------------
// Consumer API
// -----------------------------------------------------------------------------

/// The caller's output parameters.
struct Out {
    buf: *mut u8,
    len: *mut usize,
    meta: *mut FFIMessageMeta,
}

impl Out {
    /// Null if `len` is null.
    ///
    /// # Safety
    /// While the value lives: `len` must be null or valid; `buf` null or
    /// writable for `*len` bytes; `meta` null or writable.
    unsafe fn new(buf: *mut u8, len: *mut usize, meta: *mut FFIMessageMeta) -> Option<Self> {
        (!len.is_null()).then_some(Self { buf, len, meta })
    }

    /// Copy a message out. If it doesn't fit, only its size is written and the
    /// code is `DMXP_ERROR_INVALID_ARG`. A null `buf` holds only an empty message.
    fn write(&self, (meta, data): &Message) -> i32 {
        // SAFETY: the pointers are valid per the contract of `new`.
        unsafe {
            let fits = if self.buf.is_null() {
                data.is_empty()
            } else {
                data.len() <= *self.len
            };
            *self.len = data.len();
            if !fits {
                return buffer_too_small(data.len());
            }
            if !data.is_empty() {
                ptr::copy_nonoverlapping(data.as_ptr(), self.buf, data.len());
            }
            if !self.meta.is_null() {
                ptr::write(self.meta, FFIMessageMeta::from(meta));
            }
        }
        DMXP_SUCCESS
    }
}

impl ConsumerHandle {
    /// Deliver the oldest pending message, if there is one. It stays pending
    /// when it doesn't fit, or when `keep` is set (peek).
    fn take_pending(&self, out: &Out, keep: bool) -> Option<i32> {
        // Acquire pairs with the Release in `deliver`.
        if self.pending_len.load(Ordering::Acquire) == 0 {
            return None;
        }
        // This path bypasses the ring. Check before touching a mutex that may
        // have been locked by another thread at fork.
        if let Err(err) = self.inner.check_usable() {
            return Some(fail_io(&err));
        }
        let mut pending = self.pending.lock();
        let code = out.write(pending.messages.front()?);
        if code == DMXP_SUCCESS && !keep {
            pending.messages.pop_front();
            pending.update_count(&self.inner);
            self.pending_len.store(pending.messages.len(), Ordering::Release);
        }
        Some(code)
    }

    /// Deliver a message just taken off the queue, keeping it if it doesn't fit.
    fn deliver(&self, out: &Out, message: Message) -> i32 {
        let code = out.write(&message);
        if code != DMXP_SUCCESS {
            let mut pending = self.pending.lock();
            pending.messages.push_back(message);
            pending.update_count(&self.inner);
            self.pending_len.store(pending.messages.len(), Ordering::Release);
        }
        code
    }
}

/// Open a channel for receiving, creating the region and the channel if needed. Returns null on
/// failure.
///
/// # Safety
/// As `dmxp_producer_open`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_consumer_open(
    channel: *const c_char,
    options: *const DmxpOptions,
) -> *mut ConsumerHandle {
    guard(ptr::null_mut(), || {
        // SAFETY: the same contract.
        let opened = unsafe { builder(channel, options) }
            .and_then(|builder| builder.consumer().map_err(|e| fail_io(&e)));
        match opened {
            Ok(inner) => Box::into_raw(Box::new(ConsumerHandle {
                inner,
                pending: Mutex::default(),
                pending_len: AtomicUsize::new(0),
            })),
            Err(_) => ptr::null_mut(),
        }
    })
}

/// The channel's number, or a negative error code.
///
/// # Safety
/// `handle` must be null or from `dmxp_consumer_open`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_consumer_channel_id(handle: *mut ConsumerHandle) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: null or a live handle, per this function's contract.
        unsafe { handle.as_ref() }.map_or_else(null_argument, |h| h.inner.channel_id() as i32)
    })
}

/// Receive a message with full metadata.
///
/// # Arguments
/// * `timeout_ms` -
///     - negative: Wait for ever. With `disconnect_after_ms`, `DMXP_ERROR_DISCONNECTED` once the
///       channel is empty and has had no live producer for so long; call again to keep waiting
///     -  0: Non-blocking (return immediately)
///     - >0: Wait for X milliseconds
/// * `out_len` - In: the size of `out_buf`. Out: the size of the message.
/// * `out_meta` - Filled in on success; may be null.
///
/// If the message doesn't fit, returns `DMXP_ERROR_INVALID_ARG` with its size in
/// `*out_len`; a later receive on this handle gets it. A null `out_buf` asks for
/// the size in this way (an empty message is simply delivered).
///
/// # Safety
/// `handle` must be null or from `dmxp_consumer_open`; `out_len` null or valid;
/// `out_buf` null or writable for `*out_len` bytes; `out_meta` null or writable.
#[no_mangle]
pub unsafe extern "C" fn dmxp_consumer_receive_ext(
    handle: *mut ConsumerHandle,
    timeout_ms: i32,
    out_buf: *mut u8,
    out_len: *mut usize,
    out_meta: *mut FFIMessageMeta,
) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: null or valid, per this function's contract.
        let (Some(handle), Some(out)) =
            (unsafe { (handle.as_ref(), Out::new(out_buf, out_len, out_meta)) })
        else {
            return null_argument();
        };
        if let Some(code) = handle.take_pending(&out, false) {
            return code;
        }
        let consumer = &handle.inner;
        let received = match u64::try_from(timeout_ms) {
            Err(_) => consumer.receive_with_meta().map(Some),
            Ok(0) => consumer.try_receive_with_meta(),
            Ok(ms) => consumer.receive_timeout_with_meta(Duration::from_millis(ms)),
        };
        match received {
            Ok(Some(message)) => handle.deliver(&out, message),
            Ok(None) if timeout_ms == 0 => DMXP_ERROR_EMPTY,
            Ok(None) => DMXP_ERROR_TIMEOUT,
            Err(e) => fail_io(&e),
        }
    })
}

/// `dmxp_consumer_receive_ext` without metadata, blocking or not.
///
/// # Safety
/// As `dmxp_consumer_receive_ext`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_consumer_receive(
    handle: *mut ConsumerHandle,
    blocking: bool,
    out_buf: *mut u8,
    out_len: *mut usize,
) -> i32 {
    let timeout = if blocking { -1 } else { 0 };
    // SAFETY: the same contract.
    unsafe { dmxp_consumer_receive_ext(handle, timeout, out_buf, out_len, ptr::null_mut()) }
}

/// Peek at a message without consuming it: `dmxp_consumer_peek_timeout` with a
/// timeout of 0.
///
/// # Safety
/// As `dmxp_consumer_receive_ext`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_consumer_peek(
    handle: *mut ConsumerHandle,
    out_buf: *mut u8,
    out_len: *mut usize,
    out_meta: *mut FFIMessageMeta,
) -> i32 {
    // SAFETY: the same contract.
    unsafe { dmxp_consumer_peek_timeout(handle, 0, out_buf, out_len, out_meta) }
}

/// Copy the next message without consuming it. A negative `timeout_ms` waits for ever, also with
/// `disconnect_after_ms`.
///
/// # Safety
/// As `dmxp_consumer_receive_ext`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_consumer_peek_timeout(
    handle: *mut ConsumerHandle,
    timeout_ms: i32,
    out_buf: *mut u8,
    out_len: *mut usize,
    out_meta: *mut FFIMessageMeta,
) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: null or valid, per this function's contract.
        let (Some(handle), Some(out)) =
            (unsafe { (handle.as_ref(), Out::new(out_buf, out_len, out_meta)) })
        else {
            return null_argument();
        };
        if let Some(code) = handle.take_pending(&out, true) {
            return code;
        }
        let peeked = match timeout_ms {
            0 => handle.inner.peek(),
            _ => handle.inner.peek_timeout(limit(timeout_ms)),
        };
        match peeked {
            Ok(Some(message)) => out.write(&message),
            Ok(None) if timeout_ms == 0 => DMXP_ERROR_EMPTY,
            Ok(None) => DMXP_ERROR_TIMEOUT,
            Err(e) => fail_io(&e),
        }
    })
}

/// Whether nothing is left to receive and no live process has a producer for the channel.
/// Returns 1 or 0, or a negative error code.
///
/// # Safety
/// `handle` must be null or from `dmxp_consumer_open`.
#[no_mangle]
pub unsafe extern "C" fn dmxp_consumer_disconnected(handle: *mut ConsumerHandle) -> i32 {
    guard(DMXP_ERROR_INTERNAL, || {
        // SAFETY: null or valid, per this function's contract.
        let Some(handle) = (unsafe { handle.as_ref() }) else {
            return null_argument();
        };
        if let Err(e) = handle.inner.check_usable() {
            return fail_io(&e);
        }
        let pending = handle.pending_len.load(Ordering::Acquire) > 0;
        i32::from(!pending && handle.inner.is_disconnected())
    })
}

/// Close a consumer. A message still pending because no buffer was large enough
/// is discarded, and reported through `dmxp_last_error`.
///
/// # Safety
/// `handle` must be null or from `dmxp_consumer_open`, and not used again.
#[no_mangle]
pub unsafe extern "C" fn dmxp_consumer_free(handle: *mut ConsumerHandle) {
    guard((), || {
        if !handle.is_null() {
            // SAFETY: made by Box::into_raw and owned by the caller until now.
            let handle = unsafe { Box::from_raw(handle) };
            let lost = handle.pending_len.load(Ordering::Acquire);
            if lost > 0 {
                fail(DMXP_ERROR_INTERNAL, format!("discarded {lost} undelivered message(s)"));
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_becomes_an_error_instead_of_unwinding() {
        let code = guard(DMXP_ERROR_INTERNAL, || -> i32 { panic!("boom {}", 7) });
        assert_eq!(code, DMXP_ERROR_INTERNAL);
        LAST_ERROR.with(|e| assert_eq!(e.borrow().1, "internal panic: boom 7"));
        assert_eq!(dmxp_last_error_code(), code);
    }

    #[test]
    fn header_has_the_same_codes() {
        let header = include_str!("../include/dmxp.h");
        let source = include_str!("ffi.rs");
        let mut checked = 0;
        for line in source.lines().filter(|l| l.starts_with("pub(crate) const DMXP_")) {
            let (name, value) = line["pub(crate) const ".len()..].split_once(": i32 = ").unwrap();
            let value: i32 = value.trim_end_matches(';').parse().unwrap();
            let defined = header.lines().find_map(|l| {
                let mut words = l.strip_prefix("#define ")?.split_whitespace();
                (words.next() == Some(name)).then(|| words.next())?
            });
            assert_eq!(
                defined.and_then(|v| v.trim_matches(['(', ')']).parse().ok()),
                Some(value),
                "{name}"
            );
            checked += 1;
        }
        assert_eq!(checked, 14);
    }

    #[test]
    fn every_error_has_its_code() {
        use DmxpError as E;
        let cases = [
            (E::MessageTooLarge { size: 2, max: 1 }, -8),
            (E::CorruptMessage("x"), -9),
            (E::PayloadMissing, -9),
            (E::ChannelDamaged { channel: 1 }, -6),
            (E::Disconnected, -10),
            (E::RegionNotFound("r".into()), -13),
            (E::ChannelNotFound { channel: 1.into(), region: "r".into() }, -13),
            (E::ChannelHasName { channel: 1, name: "n".into() }, -2),
            (
                E::IncompatibleVersion {
                    found: 1,
                    expected: 2,
                },
                -11,
            ),
            (E::OutOfSharedMemory, -12),
            (E::TableFull("threads"), -12),
            (E::GrowthPending { channel: 1 }, -14),
            (E::DeliveryModeMismatch, -2),
            (E::Busy("x"), -14),
            (E::UsedAfterFork, -6),
            (E::RegionReset, -6),
            (E::StaleDelivery, -6),
        ];
        for (err, code) in cases {
            assert_eq!(error_code(&err.clone().into()), code, "{err:?}");
        }
        assert_eq!(error_code(&DmxpError::ChannelFull.into()), -4);
        assert_eq!(error_code(&io::ErrorKind::WouldBlock.into()), -4);
        assert_eq!(error_code(&io::ErrorKind::OutOfMemory.into()), -12);
        assert_eq!(error_code(&io::ErrorKind::NotFound.into()), -6);
    }
}
