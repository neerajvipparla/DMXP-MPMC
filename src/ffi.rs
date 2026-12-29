use crate::error::DmxpError;
use crate::Core::alloc::SharedMemoryAllocator;
use crate::MPMC::ChannelBuilder;
use crate::MPMC::Consumer;
use crate::MPMC::Producer;
use crate::MPMC::Structs::Buffer_Structs::MessageMeta;
use parking_lot::Mutex;
use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::ffi::c_char;
use std::io;
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

// Error codes
const DMXP_SUCCESS: i32 = 0;
const DMXP_ERROR_NULL_POINTER: i32 = -1;
const DMXP_ERROR_INVALID_ARG: i32 = -2;
const DMXP_ERROR_CHANNEL_FULL: i32 = -4;
const DMXP_ERROR_EMPTY: i32 = -5;
const DMXP_ERROR_INTERNAL: i32 = -6;
const DMXP_ERROR_TIMEOUT: i32 = -7;
const DMXP_ERROR_MESSAGE_TOO_LARGE: i32 = -8;
const DMXP_ERROR_CORRUPT: i32 = -9;
const DMXP_ERROR_DISCONNECTED: i32 = -10;
const DMXP_ERROR_INCOMPATIBLE_VERSION: i32 = -11;
const DMXP_ERROR_OUT_OF_MEMORY: i32 = -12;

thread_local! {
    static LAST_ERROR: RefCell<Cow<'static, str>> = const { RefCell::new(Cow::Borrowed("")) };
}

fn set_last_error(text: impl Into<Cow<'static, str>>) {
    // try_with: may run while the thread is exiting.
    let _ = LAST_ERROR.try_with(|last| *last.borrow_mut() = text.into());
}

/// Record why a call failed and return its code.
fn fail(code: i32, text: impl Into<Cow<'static, str>>) -> i32 {
    set_last_error(text);
    code
}

fn fail_io(err: &io::Error) -> i32 {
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

/// Copy the text of this thread's last failure into `buf`, truncated to fit and
/// null-terminated. Returns the length of the whole text, without the
/// terminator (as `snprintf` does); 0 if nothing has failed on this thread.
///
/// # Safety
/// `buf` must be null or valid for writes of `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn dmxp_last_error(buf: *mut c_char, len: usize) -> usize {
    LAST_ERROR
        .try_with(|last| {
            let text = last.borrow();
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
}

/// The one mapping from a library error to a C code.
fn error_code(err: &io::Error) -> i32 {
    use DmxpError as E;
    match DmxpError::from_io(err) {
        Some(E::MessageTooLarge { .. }) => DMXP_ERROR_MESSAGE_TOO_LARGE,
        Some(E::CorruptMessage(_) | E::PayloadMissing) => DMXP_ERROR_CORRUPT,
        Some(E::Disconnected) => DMXP_ERROR_DISCONNECTED,
        Some(E::IncompatibleVersion { .. }) => DMXP_ERROR_INCOMPATIBLE_VERSION,
        Some(E::OutOfSharedMemory | E::TableFull(_)) => DMXP_ERROR_OUT_OF_MEMORY,
        Some(E::DeliveryModeMismatch) => DMXP_ERROR_INVALID_ARG,
        Some(E::Busy(_) | E::UsedAfterFork | E::StaleDelivery) => DMXP_ERROR_INTERNAL,
        None => match err.kind() {
            io::ErrorKind::WouldBlock => DMXP_ERROR_CHANNEL_FULL,
            io::ErrorKind::OutOfMemory => DMXP_ERROR_OUT_OF_MEMORY,
            _ => DMXP_ERROR_INTERNAL,
        },
    }
}

/// Handle to a producer instance (opaque pointer)
pub struct ProducerHandle {
    inner: Producer,
}

/// Handle to a consumer instance (opaque pointer)
pub struct ConsumerHandle {
    inner: Consumer,
    /// Messages taken off the queue that the caller has not received yet,
    /// because their buffer was too small. Oldest first.
    pending: Mutex<VecDeque<Message>>,
    /// `pending.len()`, so the normal receive path takes no lock.
    pending_len: AtomicUsize,
}

type Message = (MessageMeta, Vec<u8>);

/// The caller's output parameters, already checked: `len` is not null.
struct Out {
    buf: *mut u8,
    len: *mut usize,
    meta: *mut FFIMessageMeta,
}

impl Out {
    /// Copy a message out. Returns false, having written only the needed size,
    /// if it doesn't fit. A null `buf` holds nothing but an empty message.
    ///
    /// # Safety
    /// `len` must be valid; `buf` must be null or hold `*len` bytes; `meta` must be
    /// null or valid for writes.
    unsafe fn write(&self, (meta, data): &Message) -> bool {
        // SAFETY: guaranteed by the caller of this function.
        unsafe {
            let fits = if self.buf.is_null() {
                data.is_empty()
            } else {
                data.len() <= *self.len
            };
            *self.len = data.len();
            if !fits {
                return false;
            }
            if !data.is_empty() {
                ptr::copy_nonoverlapping(data.as_ptr(), self.buf, data.len());
            }
            if !self.meta.is_null() {
                ptr::write(self.meta, FFIMessageMeta::from(meta));
            }
        }
        true
    }
}

impl ConsumerHandle {
    /// Deliver the oldest pending message, if there is one. It stays pending
    /// when it doesn't fit, or when `keep` is set (peek).
    ///
    /// # Safety
    /// As [`Out::write`].
    unsafe fn take_pending(&self, out: &Out, keep: bool) -> Option<i32> {
        // Acquire pairs with the Release in `stash`.
        if self.pending_len.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut pending = self.pending.lock();
        let message = pending.front()?;
        // SAFETY: guaranteed by the caller of this function.
        if !unsafe { out.write(message) } {
            return Some(buffer_too_small(message.1.len()));
        }
        if !keep {
            pending.pop_front();
            self.pending_len.store(pending.len(), Ordering::Release);
        }
        Some(DMXP_SUCCESS)
    }

    /// Deliver a message just taken off the queue, keeping it if it doesn't fit.
    ///
    /// # Safety
    /// As [`Out::write`].
    unsafe fn deliver(&self, out: &Out, message: Message) -> i32 {
        // SAFETY: guaranteed by the caller of this function.
        if unsafe { out.write(&message) } {
            return DMXP_SUCCESS;
        }
        let needed = message.1.len();
        let mut pending = self.pending.lock();
        pending.push_back(message);
        self.pending_len.store(pending.len(), Ordering::Release);
        drop(pending);
        buffer_too_small(needed)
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
// Allocator / Utils
// -----------------------------------------------------------------------------

/// Get the number of active channels.
#[no_mangle]
pub extern "C" fn dmxp_channel_count() -> i32 {
    const SHM_SIZE: usize = 128 * 1024 * 1024;
    match SharedMemoryAllocator::attach(SHM_SIZE) {
        Ok(allocator) => allocator.channel_count() as i32,
        // -1 predates the error codes; keep it unless the cause is specific.
        Err(e) => {
            let code = fail_io(&e);
            DmxpError::from_io(&e).map_or(-1, |_| code)
        }
    }
}

/// Get a list of active channel IDs.
///
/// # Arguments
/// * `out_buf` - Buffer to write u32 channel IDs into.
/// * `max_count` - Maximum number of IDs to write.
/// * `out_count` - Output: Actual number of IDs written.
///
/// # Returns
/// * 0 on success.
#[no_mangle]
pub extern "C" fn dmxp_list_channels(
    out_buf: *mut u32,
    max_count: usize,
    out_count: *mut usize,
) -> i32 {
    const SHM_SIZE: usize = 128 * 1024 * 1024;

    if out_count.is_null() {
        return null_argument();
    }

    match SharedMemoryAllocator::attach(SHM_SIZE) {
        Ok(allocator) => {
            let channels = allocator.get_channels();
            let count = std::cmp::min(channels.len(), max_count);

            unsafe { *out_count = count };

            if !out_buf.is_null() {
                for i in 0..count {
                    unsafe { *out_buf.add(i) = channels[i].id() };
                }
            }
            DMXP_SUCCESS
        }
        Err(e) => fail_io(&e),
    }
}

// -----------------------------------------------------------------------------
// Producer API
// -----------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn dmxp_producer_new(channel_id: u32, capacity: u32) -> *mut ProducerHandle {
    const SHM_SIZE: usize = 128 * 1024 * 1024;

    // Ensure allocator exists (attach or create)
    let _ =
        SharedMemoryAllocator::attach(SHM_SIZE).or_else(|_| SharedMemoryAllocator::new(SHM_SIZE));

    match ChannelBuilder::new()
        .with_channel_id(channel_id)
        .with_capacity(capacity as usize)
        .build_producer()
    {
        Ok(producer) => {
            let handle = Box::new(ProducerHandle { inner: producer });
            Box::into_raw(handle)
        }
        Err(e) => {
            set_last_error(format!("failed to build producer: {e}"));
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub extern "C" fn dmxp_producer_send_batch(
    handle: *mut ProducerHandle,
    data_ptrs: *const *const u8,
    data_lens: *const usize,
    count: usize,
) -> i32 {
    if handle.is_null() || data_ptrs.is_null() || data_lens.is_null() {
        return null_argument();
    }

    let producer = unsafe { &(*handle).inner };

    // Convert arrays of pointers to Vec<&[u8]>
    // This involves a loop and slice creation, but it's much faster than individual FFI calls.
    // We assume all pointers and lengths are valid for 'count'.

    let mut messages: Vec<&[u8]> = Vec::with_capacity(count);

    unsafe {
        for i in 0..count {
            let ptr = *data_ptrs.add(i);
            let len = *data_lens.add(i);
            if ptr.is_null() {
                return null_argument();
            }
            let slice = std::slice::from_raw_parts(ptr, len);
            messages.push(slice);
        }
    }

    match producer.send_batch(&messages) {
        Ok(_) => DMXP_SUCCESS,
        Err(e) => fail_io(&e),
    }
}

#[no_mangle]
pub extern "C" fn dmxp_producer_send(
    handle: *mut ProducerHandle,
    data: *const u8,
    len: usize,
) -> i32 {
    if handle.is_null() || data.is_null() {
        return null_argument();
    }

    let producer = unsafe { &(*handle).inner };
    let slice = unsafe { std::slice::from_raw_parts(data, len) };

    match producer.send(slice) {
        Ok(_) => DMXP_SUCCESS,
        Err(e) => fail_io(&e),
    }
}

#[no_mangle]
pub extern "C" fn dmxp_producer_free(handle: *mut ProducerHandle) {
    if !handle.is_null() {
        unsafe {
            let _ = Box::from_raw(handle);
        }
    }
}

// -----------------------------------------------------------------------------
// Consumer API
// -----------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn dmxp_consumer_new(channel_id: u32) -> *mut ConsumerHandle {
    match ChannelBuilder::new()
        .with_channel_id(channel_id)
        .build_consumer()
    {
        Ok(consumer) => {
            let handle = Box::new(ConsumerHandle {
                inner: consumer,
                pending: Mutex::new(VecDeque::new()),
                pending_len: AtomicUsize::new(0),
            });
            Box::into_raw(handle)
        }
        Err(e) => {
            set_last_error(format!("failed to build consumer: {e}"));
            ptr::null_mut()
        }
    }
}

/// Receive a message with full metadata.
///
/// # Arguments
/// * `timeout_ms` -
///     - -1: Blocking (wait forever)
///     -  0: Non-blocking (return immediately)
///     - >0: Wait for X milliseconds
/// * `out_meta` - Pointer to `FFIMessageMeta` struct to fill.
///
/// If the message doesn't fit, returns `DMXP_ERROR_INVALID_ARG` with its size in
/// `*out_len`; the next receive on this handle gets it.
#[no_mangle]
pub extern "C" fn dmxp_consumer_receive_ext(
    handle: *mut ConsumerHandle,
    timeout_ms: i32,
    out_buf: *mut u8,
    out_len: *mut usize,
    out_meta: *mut FFIMessageMeta,
) -> i32 {
    if handle.is_null() || out_len.is_null() {
        return null_argument();
    }

    let handle = unsafe { &*handle };
    let out = Out {
        buf: out_buf,
        len: out_len,
        meta: out_meta,
    };
    if let Some(code) = unsafe { handle.take_pending(&out, false) } {
        return code;
    }
    let consumer = &handle.inner;

    let message = if timeout_ms < 0 {
        // Blocking
        match consumer.receive_blocking_with_meta() {
            Ok(res) => res,
            Err(e) => return fail_io(&e),
        }
    } else if timeout_ms == 0 {
        // Non-blocking
        match consumer.receive_with_meta() {
            Ok(Some(res)) => res,
            Ok(None) => return DMXP_ERROR_EMPTY,
            Err(e) => return fail_io(&e),
        }
    } else {
        // Timeout
        match consumer
            .receive_timeout_with_meta(Duration::from_millis(timeout_ms as u64))
        {
            Ok(Some(res)) => res,
            Ok(None) => return DMXP_ERROR_TIMEOUT,
            Err(e) => return fail_io(&e),
        }
    };

    unsafe { handle.deliver(&out, message) }
}

/// Same as above but strictly for backwards compatibility/simplicity
#[no_mangle]
pub extern "C" fn dmxp_consumer_receive(
    handle: *mut ConsumerHandle,
    blocking: bool,
    out_buf: *mut u8,
    out_len: *mut usize,
) -> i32 {
    let timeout = if blocking { -1 } else { 0 };
    dmxp_consumer_receive_ext(handle, timeout, out_buf, out_len, ptr::null_mut())
}

/// Peek at a message without consuming it.
/// Returns a copy of the message data, but leaves the message in the queue.
#[no_mangle]
pub extern "C" fn dmxp_consumer_peek(
    handle: *mut ConsumerHandle,
    out_buf: *mut u8,
    out_len: *mut usize,
    out_meta: *mut FFIMessageMeta,
) -> i32 {
    dmxp_consumer_peek_timeout(handle, 0, out_buf, out_len, out_meta)
}

/// Peek at a message with timeout without consuming it.
/// Returns a copy of the message data, but leaves the message in the queue.
/// A negative timeout blocks.
#[no_mangle]
pub extern "C" fn dmxp_consumer_peek_timeout(
    handle: *mut ConsumerHandle,
    timeout_ms: i32,
    out_buf: *mut u8,
    out_len: *mut usize,
    out_meta: *mut FFIMessageMeta,
) -> i32 {
    if handle.is_null() || out_len.is_null() {
        return null_argument();
    }

    let handle = unsafe { &*handle };
    let out = Out {
        buf: out_buf,
        len: out_len,
        meta: out_meta,
    };
    if let Some(code) = unsafe { handle.take_pending(&out, true) } {
        return code;
    }
    let consumer = &handle.inner;

    let result = match timeout_ms {
        0 => consumer.peek(),
        // negative: no deadline
        ms => consumer.peek_timeout(u64::try_from(ms).map_or(Duration::MAX, Duration::from_millis)),
    };

    match result {
        Ok(Some(message)) => {
            if unsafe { out.write(&message) } {
                DMXP_SUCCESS
            } else {
                buffer_too_small(message.1.len())
            }
        }
        Ok(None) if timeout_ms > 0 => DMXP_ERROR_TIMEOUT,
        Ok(None) => DMXP_ERROR_EMPTY,
        Err(e) => fail_io(&e),
    }
}

#[no_mangle]
pub extern "C" fn dmxp_consumer_free(handle: *mut ConsumerHandle) {
    if !handle.is_null() {
        unsafe {
            let _ = Box::from_raw(handle);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_error_has_its_code() {
        use DmxpError as E;
        let cases = [
            (E::MessageTooLarge { size: 2, max: 1 }, -8),
            (E::CorruptMessage("x"), -9),
            (E::PayloadMissing, -9),
            (E::Disconnected, -10),
            (E::IncompatibleVersion { found: 1, expected: 2 }, -11),
            (E::OutOfSharedMemory, -12),
            (E::TableFull("threads"), -12),
            (E::DeliveryModeMismatch, -2),
            (E::Busy("x"), -6),
            (E::UsedAfterFork, -6),
            (E::StaleDelivery, -6),
        ];
        for (err, code) in cases {
            assert_eq!(error_code(&err.clone().into()), code, "{err:?}");
        }
        assert_eq!(error_code(&io::ErrorKind::WouldBlock.into()), -4);
        assert_eq!(error_code(&io::ErrorKind::OutOfMemory.into()), -12);
        assert_eq!(error_code(&io::ErrorKind::NotFound.into()), -6);
    }
}
